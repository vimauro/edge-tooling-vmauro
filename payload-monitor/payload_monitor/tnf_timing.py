"""Validation and normalization for the TNF timing artifact and report formats."""

from __future__ import annotations

import json
import re
from collections import Counter
from datetime import datetime, timedelta

from .models import TimelinePhase, TimelineStream, TNFTimeline, TNFTimingRow

SCHEMA_VERSION = 1
MAX_BYTES = 256 * 1024
MAX_LINE_BYTES = 8 * 1024
MAX_LINES = 512
MAX_STREAMS = 3
BUCKETS = ("test-platform-results", "test-platform-results-public")
CI_RESULTS = {"S": "passed", **dict.fromkeys(("F", "f", "U", "I", "N", "n"), "failed")}

PHASE_LABELS = {
    "provisioning": "Provisioning",
    "bootstrap": "Bootstrap",
    "cluster_install": "Cluster install",
    "tnf_setup": "TNF setup",
    "install_to_tnf_ready": "Install start to TNF ready",
    "cvo_rollout": "CVO rollout",
    "upgrade_to_tnf_ready": "Upgrade request to TNF ready",
    "node_drain": "Node drain",
    "node_reboot": "Node reboot",
    "node_ready": "Node ready",
    "tnf_update_setup": "TNF update setup",
    "fence_execution": "Fence execution",
    "fence_recovery": "Fence recovery",
}
SOURCE_BASES = {
    "runner": ("monotonic", "observed_poll"),
    "cluster_version": ("api_timestamp",),
    "kube_job": ("api_timestamp", "observed_poll"),
    "node_observation": ("observed_poll",),
    "pacemaker_observation": ("observed_poll",),
}
COVERAGE = (
    "present", "partial", "missing", "inaccessible", "unsupported", "invalid", "fetch_error",
    "deferred",
)
REASON_LABELS = {
    "identity_mismatch": "Artifact identity does not match the Prow run or stream.",
    "invalid_header": "Invalid artifact header.",
    "artifact_limit": "Artifact exceeded the size or record limit.",
    "invalid_record": "Invalid records were omitted.",
    "unknown_phase": "Unrecognized phases were omitted.",
    "conflicting_events": "Conflicting phase records were omitted.",
    "end_without_start": "A phase end had no matching start.",
    "inconsistent_timestamps": "Phase timestamps or API duration were inconsistent.",
    "stream_open": "The writer did not finalize the stream.",
    "truncated_line": "The final record was truncated.",
    "open_phase": "One or more phases have no observed end.",
    "required_phase_missing": "An expected phase was not observed.",
    "no_phases": "No usable phase observations were recorded.",
    "elapsed_unknown": "An elapsed time could not be measured.",
    "clock_regressed": "The wall clock moved backward during a phase.",
    "invalid_metadata": "Invalid optional artifact metadata was omitted.",
    "refresh_failed": "A later fetch lost observations. The earlier timeline is shown.",
}
UTC_PATTERN = r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?Z"
JOB_PATTERN = r"periodic-[a-z0-9][a-z0-9_.-]{0,253}"
STREAM_PATTERN = r"[a-z0-9][a-z0-9_-]{0,47}"
PAYLOAD_PATTERN = (
    r"(?:[0-9]+\.[0-9]+\.[0-9]+(?:-0\.(?:ci|nightly)(?:-arm64|-multi)?"
    r"-[0-9]{4}-[0-9]{2}-[0-9]{2}-[0-9]{6})?|sha256:[a-f0-9]{64})"
)
PREDICATE_PATTERN = r"tnf-(?:install-|upgrade-)?ready-v[1-9][0-9]{0,3}"


def matches(pattern: str, value: object) -> bool:
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def valid_run_id(value: object) -> bool:
    return matches(r"[0-9]{1,20}", value)


def utc_timestamp(value: object) -> datetime | None:
    if matches(UTC_PATTERN, value):
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            pass
    return None


def _positive_int(value: object, limit: int) -> bool:
    return type(value) is int and 0 < value <= limit


def _metadata(data: dict) -> dict:
    fields = {
        "from_payload": matches(PAYLOAD_PATTERN, data.get("from_payload")),
        "to_payload": matches(PAYLOAD_PATTERN, data.get("to_payload")),
        "poll_interval_ms": _positive_int(data.get("poll_interval_ms"), 3_600_000),
        "predicate_version": matches(PREDICATE_PATTERN, data.get("predicate_version")),
    }
    return {name: data[name] for name, valid in fields.items() if valid}


def _phase_identity(data: dict) -> bool:
    source = data.get("source")
    return (
        isinstance(data.get("phase"), str)
        and data["phase"] in PHASE_LABELS
        and data.get("node") in (None, "node-0", "node-1")
        and "node" in data
        and _positive_int(data.get("attempt"), 2**31 - 1)
        and isinstance(source, str)
        and data.get("time_basis") in SOURCE_BASES.get(source, ())
        and (data["phase"] != "cvo_rollout" or source == "cluster_version")
        and (source != "cluster_version" or (data["phase"] == "cvo_rollout" and data["node"] is None))
        and (
            data["phase"] not in ("tnf_setup", "install_to_tnf_ready", "upgrade_to_tnf_ready")
            or (source == "runner" and data["node"] is None)
        )
    )


def _valid_end(outcome: object, elapsed: object) -> bool:
    return outcome in ("ok", "failed", "timeout", "aborted") and (
        elapsed is None or (type(elapsed) is int and 0 <= elapsed <= 2**53 - 1)
    )


def _interval(data: dict) -> TimelinePhase | None:
    start, end = utc_timestamp(data.get("start")), utc_timestamp(data.get("end"))
    outcome, elapsed = data.get("outcome"), data.get("elapsed_ms")
    if not _phase_identity(data) or start is None:
        return None
    if data.get("end") is None:
        if outcome is not None or elapsed is not None:
            return None
    else:
        if end is None or not _valid_end(outcome, elapsed):
            return None
        if data["phase"] == "cvo_rollout" and outcome != "ok":
            return None
        if data["time_basis"] == "api_timestamp" and (
            end < start or (elapsed is not None and elapsed != (end - start) // timedelta(milliseconds=1))
        ):
            return None
    return TimelinePhase(
        phase=data["phase"], node=data["node"], attempt=data["attempt"], source=data["source"],
        time_basis=data["time_basis"], start=data["start"], end=data.get("end"),
        elapsed_ms=elapsed, outcome=outcome, clock_regressed=end is not None and end < start,
    )


def phase_sort_key(phase: TimelinePhase) -> tuple:
    return (
        utc_timestamp(phase.start), phase.phase, phase.node or "", phase.attempt, phase.source,
    )


def _json_object(line: bytes) -> dict:
    try:
        record = json.loads(line.decode("utf-8"))
    except (ValueError, RecursionError):
        return {}
    return record if isinstance(record, dict) else {}


def parse_artifact(
    content: bytes, job_name: str, run_id: str, stream_id: str, *, expected: bool = True,
    required_phases: tuple[str, ...] = (),
) -> TimelineStream:
    """Parse a stream without mixing events from separate writers or attempts."""
    if len(content) > MAX_BYTES or content.count(b"\n") > MAX_LINES:
        return TimelineStream("invalid", expected, reasons={"artifact_limit": 1})
    lines = content.split(b"\n")
    header = _json_object(lines[0]) if len(lines[0]) <= MAX_LINE_BYTES and len(lines) > 1 else {}
    if header.get("record") != "header" or type(header.get("schema_version")) is not int:
        return TimelineStream("invalid", expected, reasons={"invalid_header": 1})
    if (
        header.get("prow_id") != run_id or not valid_run_id(run_id)
        or header.get("job_name") != job_name or header.get("topology") != "TNF"
        or header.get("stream_id") != stream_id
    ):
        return TimelineStream("invalid", expected, reasons={"identity_mismatch": 1})
    if header["schema_version"] != SCHEMA_VERSION:
        return TimelineStream("unsupported", expected)

    metadata = _metadata(header)
    invalid_metadata = sum(header.get(name) is not None and name not in metadata for name in (
        "from_payload", "to_payload", "poll_interval_ms", "predicate_version",
    ))
    warnings = Counter()
    if invalid_metadata:
        warnings["invalid_metadata"] = invalid_metadata
    if lines[-1]:
        warnings["truncated_line"] += 1
    events: dict[tuple, dict[str, tuple]] = {}
    conflicts = set()
    finalized = False
    for line in lines[1:-1]:
        record = _json_object(line) if len(line) <= MAX_LINE_BYTES else {}
        if finalized:
            warnings["invalid_record"] += 1
            continue
        if record.get("record") == "stream_end":
            finalized = True
            continue
        if record.get("record") != "phase":
            warnings["invalid_record"] += 1
            continue
        if isinstance(record.get("phase"), str) and record["phase"] not in PHASE_LABELS:
            warnings["unknown_phase"] += 1
            continue
        if not _phase_identity(record) or not utc_timestamp(record.get("at")):
            warnings["invalid_record"] += 1
            continue
        event = record.get("event")
        if event == "start" and "outcome" not in record and "elapsed_ms" not in record:
            data = (record["at"], record["time_basis"])
        elif event == "end" and "elapsed_ms" in record and _valid_end(
            record.get("outcome"), record["elapsed_ms"],
        ):
            data = (record["at"], record["time_basis"], record["outcome"], record["elapsed_ms"])
        else:
            warnings["invalid_record"] += 1
            continue
        key = tuple(record[name] for name in ("phase", "node", "attempt", "source"))
        pair = events.setdefault(key, {})
        if pair.setdefault(event, data) != data:
            conflicts.add(key)

    phases = []
    for key, pair in events.items():
        start, end = pair.get("start"), pair.get("end")
        if key in conflicts or (start and end and start[1] != end[1]):
            warnings["conflicting_events"] += 1
            continue
        if start is None:
            warnings["end_without_start"] += 1
            continue
        interval = dict(zip(("phase", "node", "attempt", "source"), key, strict=True))
        interval.update(start=start[0], time_basis=start[1])
        if end:
            interval.update(end=end[0], outcome=end[2], elapsed_ms=end[3])
        phase = _interval(interval)
        if phase is None:
            warnings["inconsistent_timestamps"] += 1
            continue
        phases.append(phase)
        if phase.end is None:
            warnings["open_phase"] += 1
        elif phase.elapsed_ms is None:
            warnings["elapsed_unknown"] += 1
        if phase.clock_regressed:
            warnings["clock_regressed"] += 1
    if not finalized:
        warnings["stream_open"] += 1
    if not phases:
        warnings["no_phases"] += 1
    missing = set(required_phases) - {phase.phase for phase in phases}
    if missing:
        warnings["required_phase_missing"] = len(missing)
    coverage = "partial" if warnings else "present"
    return TimelineStream(
        coverage, expected, finalized, tuple(sorted(phases, key=phase_sort_key)), dict(warnings),
        **metadata,
    )


def load_timeline(raw: object) -> TNFTimeline | None:
    """Read the normalized projection from cache or a report, validating each stream."""
    if (
        not isinstance(raw, dict) or raw.get("bucket") not in BUCKETS
        or type(raw.get("schema_version")) is not int or raw["schema_version"] != SCHEMA_VERSION
    ):
        return None
    streams = raw.get("streams")
    if not isinstance(streams, dict) or len(streams) > MAX_STREAMS:
        return None
    parsed = {}
    for stream_id, stream in streams.items():
        if not matches(STREAM_PATTERN, stream_id) or not isinstance(stream, dict):
            continue
        coverage = stream.get("coverage")
        expected, finalized = stream.get("expected"), stream.get("finalized")
        intervals, reasons = stream.get("phases"), stream.get("reasons")
        if (
            coverage not in COVERAGE or type(expected) is not bool or type(finalized) is not bool
            or not isinstance(intervals, (list, tuple)) or len(intervals) > MAX_LINES
            or not isinstance(reasons, dict)
        ):
            continue
        phases = [_interval(phase) if isinstance(phase, dict) else None for phase in intervals]
        if None in phases or (phases and coverage not in ("present", "partial")):
            continue
        keys = {(p.phase, p.node, p.attempt, p.source) for p in phases}
        if len(keys) != len(phases):
            continue
        reasons = {
            k: v for k, v in reasons.items() if k in REASON_LABELS and _positive_int(v, MAX_LINES)
        }
        if coverage == "present" and (
            not finalized or not phases or any(p.end is None or p.elapsed_ms is None for p in phases)
        ):
            continue
        parsed[stream_id] = TimelineStream(
            coverage, expected, finalized, tuple(sorted(phases, key=phase_sort_key)), reasons,
            **_metadata(stream),
        )
    return TNFTimeline(raw["bucket"], parsed) if parsed else None


def load_timing_snapshot(raw: object) -> dict[str, TNFTimingRow]:
    if not isinstance(raw, dict) or type(raw.get("schema_version")) is not int:
        return {}
    if raw["schema_version"] != SCHEMA_VERSION or not isinstance(raw.get("runs"), dict):
        return {}
    rows = {}
    for run_id, row in raw["runs"].items():
        if not valid_run_id(run_id) or not isinstance(row, dict):
            continue
        timeline = load_timeline(row.get("timeline"))
        if (
            not timeline or not matches(JOB_PATTERN, row.get("job_name"))
            or not matches(r"[0-9]+\.[0-9]+", row.get("release"))
            or not utc_timestamp(row.get("start_time"))
            or row.get("result") not in ("passed", "failed", "unknown")
            or row.get("run_type") not in ("install", "upgrade")
        ):
            continue
        variant = row.get("variant")
        if not isinstance(variant, dict):
            variant = {}
        variant = {
            key: value for key, value in variant.items()
            if key in ("network", "feature", "install_method", "scenario")
            and value in (
                "ipv4", "ipv6", "dualstack", "standard", "techpreview", "assisted",
                "agent", "metal", "recovery", "degraded",
            )
        }
        rows[run_id] = TNFTimingRow(
            row["job_name"], row["release"], row["start_time"], row["result"], row["run_type"],
            variant, timeline,
        )
    return rows
