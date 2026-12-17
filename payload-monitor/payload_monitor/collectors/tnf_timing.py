"""Fetch exact-build TNF timing streams and track retries per artifact."""

from __future__ import annotations

import logging
import re
from collections import Counter
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from time import monotonic

import requests

from ..config import TimelineArtifact, TNFTimingLane
from ..models import TimelineRetry, TimelineStream, TimingRun, TNFTimeline
from ..tnf_timing import (
    BUCKETS,
    CI_RESULTS,
    JOB_PATTERN,
    MAX_BYTES,
    MAX_STREAMS,
    STREAM_PATTERN,
    matches,
    parse_artifact,
    utc_timestamp,
    valid_run_id,
)

logger = logging.getLogger(__name__)
_MAX_RUNS = 20
_RESERVED_RETRIES = 5
_WORKERS = 4
_BATCH_SECONDS = 30
_FETCH_SECONDS = 8
_RETRY_DELAYS = (timedelta(minutes=15), timedelta(hours=6))
_RETRY_WINDOW = timedelta(hours=48)


@dataclass(frozen=True)
class ArtifactRequest:
    run_id: str
    run: TimingRun
    bucket: str
    artifact: TimelineArtifact
    expires: datetime
    previous_retry: TimelineRetry | None

    @property
    def url(self) -> str:
        return (
            f"https://storage.googleapis.com/{self.bucket}/logs/"
            f"{self.run.job_name}/{self.run_id}/{self.artifact.path}"
        )


@dataclass(frozen=True)
class FetchResult:
    stream: TimelineStream
    retryable: bool = False
    retry_after: str | None = None


def valid_lane(job_name: str, lane: TNFTimingLane) -> bool:
    ids = {artifact.stream_id for artifact in lane.artifacts}
    return (
        matches(JOB_PATTERN, job_name) and lane.bucket in BUCKETS
        and lane.enabled_after.utcoffset() == timedelta(0)
        and len(ids) == len(lane.artifacts) <= MAX_STREAMS
        and any(artifact.expected for artifact in lane.artifacts)
        and all(
            matches(STREAM_PATTERN, artifact.stream_id)
            and artifact.path.startswith("artifacts/") and len(artifact.path) <= 512
            and all(matches(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*", part) for part in artifact.path.split("/"))
            for artifact in lane.artifacts
        )
    )


def load_retries(raw: object) -> dict[str, TimelineRetry]:
    if not isinstance(raw, dict):
        return {}
    retries = {}
    for stream_id, retry in raw.items():
        if not matches(STREAM_PATTERN, stream_id) or not isinstance(retry, dict):
            continue
        path, attempts = retry.get("path"), retry.get("attempts")
        checked, due = retry.get("last_checked_at"), retry.get("next_retry_at")
        if (
            isinstance(path, str) and len(path) <= 512 and type(attempts) is int
            and 1 <= attempts <= 3 and utc_timestamp(checked)
            and (due is None or (attempts <= len(_RETRY_DELAYS) and utc_timestamp(due)))
        ):
            retries[stream_id] = TimelineRetry(path, attempts, checked, due)
    return retries


def _failed_fetch(expected: bool) -> FetchResult:
    return FetchResult(TimelineStream("fetch_error", expected), retryable=True)


def fetch_artifact(request: ArtifactRequest, batch_deadline: float) -> FetchResult | None:
    """One HTTP request, bounded by socket timeouts and a streaming deadline."""
    remaining = batch_deadline - monotonic()
    if remaining <= 0:
        return None
    deadline = monotonic() + min(remaining, _FETCH_SECONDS)
    artifact = request.artifact
    try:
        # requests.get uses a fresh session without the legacy collector's automatic retries.
        with requests.get(
            request.url, stream=True, allow_redirects=False, headers={"Accept-Encoding": "identity"},
            timeout=(min(2, remaining), min(5, remaining)),
        ) as response:
            status = response.status_code
            if status == 404:
                return FetchResult(TimelineStream("missing", artifact.expected), retryable=True)
            if status in (401, 403):
                return FetchResult(TimelineStream("inaccessible", artifact.expected))
            if status == 429 or status >= 500:
                return replace(_failed_fetch(artifact.expected), retry_after=response.headers.get("Retry-After"))
            if status != 200:
                return FetchResult(TimelineStream("fetch_error", artifact.expected))
            # Request an uncompressed object so the byte cap also bounds decoded data.
            if response.headers.get("Content-Encoding", "identity").lower() != "identity":
                return FetchResult(TimelineStream("invalid", artifact.expected))
            content = bytearray()
            for chunk in response.iter_content(chunk_size=8192):
                if monotonic() >= deadline:
                    return _failed_fetch(artifact.expected)
                content.extend(chunk)
                if len(content) > MAX_BYTES:
                    return FetchResult(TimelineStream(
                        "invalid", artifact.expected, reasons={"artifact_limit": 1},
                    ))
            if monotonic() >= deadline:
                return _failed_fetch(artifact.expected)
    except requests.RequestException:
        return _failed_fetch(artifact.expected)
    stream = parse_artifact(
        bytes(content), request.run.job_name, request.run_id, artifact.stream_id,
        expected=artifact.expected, required_phases=artifact.required_phases,
    )
    return FetchResult(stream, retryable=stream.coverage == "partial" and not stream.finalized)


def _requests_for_run(
    run_id: str, run: TimingRun, lane: TNFTimingLane, now: datetime, days: int,
) -> list[ArtifactRequest]:
    start = utc_timestamp(run.start_time)
    if start is None or start < max(lane.enabled_after, now - timedelta(days=days)):
        return []
    # The base collector stores Sippy's run duration when the summary is available.
    # This is used only for the retry window; it is never a phase timestamp.
    result = run.timeline_result or run.result
    duration = run.duration_seconds
    if not isinstance(result, str) or result not in CI_RESULTS:
        return []
    expires = start + _RETRY_WINDOW
    if type(duration) in (int, float) and 0 < duration <= 7 * 86400:
        expires += timedelta(seconds=duration)
    if run.tnf_timeline and run.tnf_timeline.bucket != lane.bucket:
        run.tnf_timeline = None
        run.timeline_retries.clear()
    streams = run.tnf_timeline.streams if run.tnf_timeline else {}
    for stream_id in list(streams.keys() | run.timeline_retries.keys()):
        configured = next((artifact for artifact in lane.artifacts if artifact.stream_id == stream_id), None)
        retry = run.timeline_retries.get(stream_id)
        if configured is None or (retry and retry.path != configured.path):
            streams.pop(stream_id, None)
            run.timeline_retries.pop(stream_id, None)
    if not streams:
        run.tnf_timeline = None

    pending = []
    for artifact in lane.artifacts:
        retry = run.timeline_retries.get(artifact.stream_id)
        if retry:
            due = utc_timestamp(retry.next_retry_at)
            if due is None or not due <= now <= expires:
                continue
        elif artifact.stream_id in streams:
            continue
        pending.append(ArtifactRequest(run_id, run, lane.bucket, artifact, expires, retry))
    return pending


def _retry_after(value: str | None, now: datetime) -> datetime:
    if value and re.fullmatch(r"[0-9]{1,9}", value):
        return now + timedelta(seconds=int(value))
    if value:
        try:
            date = parsedate_to_datetime(value)
            if date.tzinfo is not None:
                return date.astimezone(UTC)
        except (TypeError, ValueError, OverflowError):
            pass
    return now


def _keeps_prefix(previous: TimelineStream, current: TimelineStream) -> bool:
    # A growing stream may close an open interval or add records to the prefix.
    # A response that loses observations cannot replace a cached prefix.
    closed = set(current.phases)
    starts = {replace(phase, end=None, elapsed_ms=None, outcome=None, clock_regressed=False) for phase in closed}
    return all(phase in (starts if phase.end is None else closed) for phase in previous.phases)


def _apply_result(request: ArtifactRequest, result: FetchResult, now: datetime) -> None:
    run = request.run
    stream_id = request.artifact.stream_id
    if run.tnf_timeline is None:
        run.tnf_timeline = TNFTimeline(request.bucket)
    old = run.tnf_timeline.streams.get(stream_id)
    stream = result.stream
    if old and old.phases and stream.coverage != "present" and not _keeps_prefix(old, stream):
        stream = replace(old, reasons={**old.reasons, "refresh_failed": 1})
    run.tnf_timeline.streams[stream_id] = stream
    attempts = request.previous_retry.attempts + 1 if request.previous_retry else 1
    due = None
    if result.retryable and attempts <= len(_RETRY_DELAYS):
        retry_at = max(now + _RETRY_DELAYS[attempts - 1], _retry_after(result.retry_after, now))
        if retry_at <= request.expires:
            due = retry_at.isoformat().replace("+00:00", "Z")
    run.timeline_retries[stream_id] = TimelineRetry(
        request.artifact.path, attempts, now.isoformat().replace("+00:00", "Z"), due,
    )


def refresh_timelines(
    runs: dict[str, TimingRun], lanes: dict[str, TNFTimingLane], versions: list[str], days: int,
    identity_conflicts: set[str], *, clock=lambda: datetime.now(UTC), fetch=fetch_artifact,
) -> None:
    """Refresh new or due streams, including runs only present in the cache."""
    if not lanes:
        return
    now = clock()
    fresh, retries = [], []
    for run_id, run in sorted(runs.items(), key=lambda item: (item[1].start_time, item[0]), reverse=True):
        lane = lanes.get(run.job_name)
        if (
            not lane or run.topology != "TNF" or run.release not in versions
            or not valid_run_id(run_id) or run_id in identity_conflicts
        ):
            # Suppress stale or disabled lanes without deleting their cached data.
            continue
        requests_for_run = _requests_for_run(run_id, run, lane, now, days)
        if requests_for_run:
            group = retries if any(req.previous_retry for req in requests_for_run) else fresh
            group.append(requests_for_run)

    reserved = min(len(retries), _RESERVED_RETRIES)
    fresh_count = min(len(fresh), _MAX_RUNS - reserved)
    # Start with reserved retries so the wall budget cannot starve them.
    selected = retries[:reserved] + fresh[:fresh_count] + retries[reserved:_MAX_RUNS - fresh_count]
    pending = {}
    counts = Counter()
    if selected:
        # First visit one object from each run, then its other configured objects.
        requests_in_order = iter(
            group[index] for index in range(MAX_STREAMS) for group in selected if index < len(group)
        )
        deadline = monotonic() + _BATCH_SECONDS
        pool = ThreadPoolExecutor(max_workers=_WORKERS)
        try:
            while monotonic() < deadline:
                while len(pending) < _WORKERS and monotonic() < deadline:
                    request = next(requests_in_order, None)
                    if request is None:
                        break
                    pending[pool.submit(fetch, request, deadline)] = request
                if not pending:
                    break
                done, _ = wait(pending, timeout=max(0, deadline - monotonic()), return_when=FIRST_COMPLETED)
                for future in done:
                    request = pending.pop(future)
                    try:
                        result = future.result()
                    except Exception as error:  # noqa: BLE001 - isolate artifact workers from base timing
                        logger.warning("TNF timing worker failed (%s)", type(error).__name__)
                        result = _failed_fetch(request.artifact.expected)
                    if result is not None:
                        _apply_result(request, result, clock())
                        counts[result.stream.coverage] += 1
        finally:
            # Never wait for a request stuck in transport teardown past the batch deadline.
            pool.shutdown(wait=False, cancel_futures=True)
        for future, request in pending.items():
            if not future.cancelled():
                _apply_result(request, _failed_fetch(request.artifact.expected), clock())
                counts["fetch_error"] += 1

    eligible = sum(len(group) for group in fresh + retries)
    attempted = sum(counts.values())
    logger.info(
        "TNF timing: eligible=%d attempted=%d deferred=%d results=%s",
        eligible, attempted, eligible - attempted, dict(counts),
    )
