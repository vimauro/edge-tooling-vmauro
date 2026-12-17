"""Contract, late uploads, and collector isolation for TNF timing."""

import json
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, Mock

import pytest
from payload_monitor.collectors import timing
from payload_monitor.collectors import tnf_timing as collector
from payload_monitor.config import Config, TimelineArtifact, TNFTimingLane
from payload_monitor.models import TimelineStream, TimingReport, TimingRun
from payload_monitor.tnf_timing import (
    MAX_BYTES,
    MAX_LINE_BYTES,
    load_timeline,
    parse_artifact,
)

JOB = "periodic-ci-openshift-release-main-nightly-4.23-e2e-metal-ovn-two-node-fencing-upgrade"
BUILD = "2112472192640880640"
BUCKET = "test-platform-results-public"
START = "2026-12-16T10:00:00Z"
CVO_START = "2026-12-16T10:00:30Z"
CVO_END = "2026-12-16T10:10:30Z"
END = "2026-12-16T10:12:00Z"
HEADER = {
    "record": "header", "schema_version": 1, "prow_id": BUILD, "job_name": JOB,
    "topology": "TNF", "stream_id": "upgrade", "from_payload": "4.22.1",
    "to_payload": "4.23.0-0.nightly-2026-12-16-100000", "predicate_version": "tnf-ready-v1",
    "poll_interval_ms": 10000,
}
ARTIFACT = TimelineArtifact(
    "upgrade", "artifacts/upgrade/timing.jsonl",
    required_phases=("cvo_rollout", "upgrade_to_tnf_ready"),
)
CLOCK = datetime(2026, 12, 16, 13, tzinfo=UTC)
LANE = TNFTimingLane(CLOCK - timedelta(days=1), BUCKET, (ARTIFACT,))


def records(*events, header=HEADER, end=True):
    return b"".join(
        item + b"\n" if isinstance(item, bytes) else (json.dumps(item) + "\n").encode()
        for item in (header, *events, *([{"record": "stream_end"}] if end else []))
    )


def phase(name, at, event="start", **kwargs):
    cvo = name == "cvo_rollout"
    return {
        "record": "phase", "phase": name, "node": None, "attempt": 1,
        "source": "cluster_version" if cvo else "runner",
        "time_basis": "api_timestamp" if cvo else "monotonic",
        "event": event, "at": at, **kwargs,
    }


CI_EVENTS = (
    phase("upgrade_to_tnf_ready", START),
    phase("cvo_rollout", CVO_START),
    phase("cvo_rollout", CVO_END, "end", outcome="ok", elapsed_ms=600000),
    phase("upgrade_to_tnf_ready", END, "end", outcome="ok", elapsed_ms=720000),
)


def parse(content):
    return parse_artifact(content, JOB, BUILD, "upgrade", required_phases=ARTIFACT.required_phases)


def run(**kwargs):
    return TimingRun(**{
        "job_name": JOB, "topology": "TNF", "release": "4.23", "start_time": START,
        "duration_seconds": 7200, "result": "S", "run_type": "upgrade", **kwargs,
    })


def test_normalized_cvo_and_runner_observations_have_distinct_boundaries():
    stream = parse(records(*CI_EVENTS, CI_EVENTS[-1]))
    assert stream.coverage == "present"
    assert stream.from_payload == "4.22.1"
    assert [row.elapsed_ms for row in stream.phases] == [720000, 600000]
    assert [row.source for row in stream.phases] == ["runner", "cluster_version"]


@pytest.mark.parametrize(("changes", "coverage", "reasons"), [
    ({"schema_version": 2}, "unsupported", {}),
    ({"schema_version": True}, "invalid", {"invalid_header": 1}),
    ({"prow_id": "100"}, "invalid", {"identity_mismatch": 1}),
    ({"job_name": "periodic-other"}, "invalid", {"identity_mismatch": 1}),
    ({"topology": "SNO"}, "invalid", {"identity_mismatch": 1}),
    ({"stream_id": "install"}, "invalid", {"identity_mismatch": 1}),
])
def test_unusable_header_produces_no_observations(changes, coverage, reasons):
    stream = parse(records(*CI_EVENTS, header={**HEADER, **changes}))
    assert stream.coverage == coverage
    assert stream.reasons == reasons
    assert not stream.phases
    assert stream.from_payload is None


def test_partial_stream_preserves_good_intervals_and_does_not_invent_completion():
    content = records(*CI_EVENTS[:-1], b"bad", b"x" * (MAX_LINE_BYTES + 1), end=False)
    stream = parse(content + b'{"record":')
    assert stream.coverage == "partial"
    assert stream.reasons == {
        "truncated_line": 1, "invalid_record": 2, "open_phase": 1, "stream_open": 1,
    }
    assert stream.phases[0].end is None
    assert stream.phases[0].elapsed_ms is None
    assert stream.phases[1].elapsed_ms == 600000
    assert parse(b"x" * (MAX_BYTES + 1)).reasons == {"artifact_limit": 1}
    assert parse(b"\n" * 513).reasons == {"artifact_limit": 1}


def test_attempts_and_parallel_nodes_are_independent():
    stream = parse(records(
        *CI_EVENTS,
        phase("node_ready", START, node="node-0", attempt=2),
        phase("node_ready", END, "end", node="node-0", attempt=2, outcome="timeout", elapsed_ms=720000),
        phase("node_ready", CVO_START, node="node-1"),
        phase("node_ready", END, "end", node="node-1", outcome="ok", elapsed_ms=690000),
        phase("node_ready", CVO_START, node="node-0", attempt=3),
    ))
    assert stream.coverage == "partial"
    assert {(p.node, p.attempt, p.outcome) for p in stream.phases if p.node} == {
        ("node-0", 2, "timeout"), ("node-1", 1, "ok"), ("node-0", 3, None),
    }


def test_mixed_records_exclude_conflicts_unknowns_and_untrusted_fields():
    stream = parse(records(
        *CI_EVENTS[:2],
        {**CI_EVENTS[2], "elapsed_ms": 1},
        phase("upgrade_to_tnf_ready", "2026-12-16T09:59:59Z", "end", outcome="ok", elapsed_ms=1000),
        phase("node_ready", START, node="unsafe.example.com"),
        phase("node_ready", CVO_START, node="node-0", attempt=True),
        phase("node_ready", CVO_START, node="node-0", source="node_observation", time_basis="monotonic"),
        phase("node_reboot", END, "end", outcome="ok", elapsed_ms=None),
        phase("node_drain", START),
        phase("node_drain", CVO_START),
        phase("made_up_phase", START),
        header={**HEADER, "from_payload": "<script>alert(1)</script>"},
    ))
    assert stream.reasons == {
        "clock_regressed": 1, "inconsistent_timestamps": 1, "invalid_record": 3,
        "end_without_start": 1, "conflicting_events": 1, "unknown_phase": 1,
        "invalid_metadata": 1, "required_phase_missing": 1,
    }
    assert len(stream.phases) == 1
    assert stream.phases[0].clock_regressed
    assert stream.phases[0].elapsed_ms == 1000
    assert stream.from_payload is None


def test_multistream_retry_preserves_other_stream_and_failed_refresh(tmp_path):
    install = TimelineArtifact("install", "artifacts/install/timing.jsonl")
    lane = replace(LANE, artifacts=(install, ARTIFACT))
    runs = {BUILD: run(result="U")}
    cache_path = tmp_path / "timing_cache.json"
    assert load_timeline({"schema_version": 2, "bucket": BUCKET, "streams": {}}) is None

    def missing():
        return collector.FetchResult(TimelineStream("missing"), retryable=True)

    def fetch(request, _deadline):
        if request.artifact == install:
            return collector.FetchResult(parse_artifact(
                records(phase("tnf_setup", START), header={**HEADER, "stream_id": "install"}),
                JOB, BUILD, "install",
            ))
        return missing()

    collector.refresh_timelines(runs, {JOB: lane}, ["4.23"], 7, set(), clock=lambda: CLOCK, fetch=fetch)
    assert runs[BUILD].tnf_timeline.streams["upgrade"].coverage == "missing"
    assert runs[BUILD].tnf_timeline.streams["install"].phases[0].end is None
    timing.save_cache(TimingReport(runs=runs), cache_path)
    runs = timing.load_cache(cache_path).runs
    prefix = collector.FetchResult(parse(records(*CI_EVENTS[:3], end=False)), retryable=True)
    fetch = Mock(return_value=prefix)
    collector.refresh_timelines(runs, {JOB: lane}, ["4.23"], 7, set(), clock=lambda: CLOCK, fetch=fetch)
    fetch.assert_not_called()
    collector.refresh_timelines(
        runs, {JOB: lane}, ["4.23"], 7, set(), clock=lambda: CLOCK + timedelta(hours=1), fetch=fetch,
    )
    assert fetch.call_args.args[0].artifact == ARTIFACT
    fetch.return_value = missing()
    collector.refresh_timelines(
        runs, {JOB: lane}, ["4.23"], 7, set(), clock=lambda: CLOCK + timedelta(hours=8), fetch=fetch,
    )
    latest = runs[BUILD]
    assert latest.tnf_timeline.streams["upgrade"].phases == prefix.stream.phases
    assert latest.tnf_timeline.streams["upgrade"].reasons["refresh_failed"] == 1
    assert latest.timeline_retries["upgrade"].attempts == 3
    assert latest.timeline_retries["upgrade"].next_retry_at is None
    assert latest.timeline_retries["install"].attempts == 1


def test_lane_filters_and_retry_reservation():
    first = run()
    collector.refresh_timelines(
        {BUILD: first}, {JOB: LANE}, ["4.23"], 7, set(), clock=lambda: CLOCK,
        fetch=lambda *_: collector.FetchResult(TimelineStream("missing"), retryable=True),
    )
    runs = {str(n): run() for n in range(100, 130)}
    runs.update({
        BUILD: first, "10": run(topology="SNO"), "11": run(release="4.22"),
        "12": run(start_time="2026-12-10T00:00:00Z"), "13": run(job_name=JOB + "-retry"),
        "14": run(result="R"), "15": run(), "../16": run(),
    })
    fetch = Mock(return_value=collector.FetchResult(TimelineStream("inaccessible")))
    collector.refresh_timelines(
        runs, {JOB: LANE}, ["4.23"], 7, {"15"}, clock=lambda: CLOCK + timedelta(hours=1), fetch=fetch,
    )
    ids = {call.args[0].run_id for call in fetch.call_args_list}
    assert len(ids) == 20
    assert BUILD in ids
    assert not ids.intersection({"10", "11", "12", "13", "14", "15", "../16"})


def test_retry_after_and_expired_window():
    runs = {BUILD: run()}
    fetch = Mock(return_value=collector.FetchResult(
        TimelineStream("fetch_error"), retryable=True, retry_after="14400",
    ))
    collector.refresh_timelines(runs, {JOB: LANE}, ["4.23"], 7, set(), clock=lambda: CLOCK, fetch=fetch)
    assert runs[BUILD].timeline_retries["upgrade"].next_retry_at == "2026-12-16T17:00:00Z"
    collector.refresh_timelines(
        runs, {JOB: LANE}, ["4.23"], 7, set(), clock=lambda: CLOCK + timedelta(hours=49), fetch=fetch,
    )
    assert fetch.call_count == 1


def test_transport_uses_exact_public_bucket_and_blocks_redirects(monkeypatch):
    req = collector.ArtifactRequest(BUILD, run(), BUCKET, ARTIFACT, CLOCK, None)
    response = Mock(status_code=200, headers={})
    response.iter_content.return_value = iter([records(*CI_EVENTS)])
    client = MagicMock()
    client.return_value.__enter__.return_value = response
    monkeypatch.setattr(collector.requests, "get", client)
    result = collector.fetch_artifact(req, collector.monotonic() + 10)
    assert result.stream.coverage == "present"
    assert client.call_args.args == (f"https://storage.googleapis.com/{BUCKET}/logs/{JOB}/{BUILD}/{ARTIFACT.path}",)
    assert client.call_args.kwargs["allow_redirects"] is False
    response.status_code = 302
    assert not collector.fetch_artifact(req, collector.monotonic() + 10).retryable
    assert client.call_count == 2


def test_collect_refreshes_cached_terminal_run_and_skip_preserves_cache(tmp_path, monkeypatch):
    cache = tmp_path / "timing_cache.json"
    now = datetime.now(UTC)
    start = now.isoformat().replace("+00:00", "Z")
    base_run = run(start_time=start, result="R", step_durations={"install": 740})
    timing.save_cache(TimingReport(runs={BUILD: base_run}), cache)
    config = Config(tnf_timing_lanes={JOB: replace(LANE, enabled_after=now - timedelta(days=1))})

    monkeypatch.setattr(timing, "fetch_edge_jobs", lambda *_: [{"name": JOB, "_topology": "TNF"}])
    monkeypatch.setattr(timing, "fetch_job_runs", lambda *_: [
        {"prow_id": BUILD, "timestamp": start, "overall_result": "U"},
    ])
    monkeypatch.setattr(timing, "fetch_phase_durations", lambda *_: {"50": 700})
    fetch = Mock(return_value=collector.FetchResult(parse(records(*CI_EVENTS[:3]))))
    refresh = collector.refresh_timelines
    monkeypatch.setattr(collector, "refresh_timelines", lambda *args: refresh(*args, fetch=fetch))

    report = timing.collect(config, ["4.23"], cache)
    assert fetch.call_count == 1
    assert report.runs[BUILD].result == "R"
    assert report.runs[BUILD].timeline_result == "U"
    assert report.runs[BUILD].tnf_timeline is not None
    assert report.runs[BUILD].step_durations == {"install": 740}
    assert report.phase_durations
    for use_config, allow in [(config, False), (Config(), True), (config, True)]:
        updated = timing.collect(use_config, ["4.23"], cache, allow_tnf_artifacts=allow)
        assert bool(updated.runs[BUILD].tnf_timeline) == (allow and use_config is config)
        assert fetch.call_count == 1
        assert timing.load_cache(cache).runs[BUILD].tnf_timeline is not None
        assert updated.phase_durations == report.phase_durations

    raw = json.loads(cache.read_text())
    raw["runs"][BUILD]["tnf_timeline"]["streams"]["upgrade"]["phases"] = [{}]
    cache.write_text(json.dumps(raw))
    restored = timing.load_cache(cache).runs[BUILD]
    assert restored.tnf_timeline is None
    assert restored.step_durations == base_run.step_durations
    assert asdict(restored)["timeline_retries"] == {}
