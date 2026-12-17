"""Presentation and export for the shared TNF timing panel."""

from __future__ import annotations

from dataclasses import asdict

from ..models import MonitorReport, TimelinePhase, TNFTimingRow
from ..tnf_timing import (
    CI_RESULTS,
    PHASE_LABELS,
    REASON_LABELS,
    SCHEMA_VERSION,
    load_timing_snapshot,
    phase_sort_key,
    utc_timestamp,
)

DISPLAY_LIMIT = 20
COVERAGE_LABELS = {
    "present": "Complete",
    "partial": "Partial",
    "missing": "Artifact missing",
    "inaccessible": "Artifact inaccessible",
    "unsupported": "Unsupported artifact version",
    "invalid": "Invalid artifact",
    "fetch_error": "Artifact fetch failed",
    "deferred": "Awaiting collection",
}
SOURCE_LABELS = {
    "runner": "CI runner",
    "cluster_version": "ClusterVersion history",
    "kube_job": "Kubernetes Job",
    "node_observation": "Node status",
    "pacemaker_observation": "Pacemaker status",
}
BASIS_LABELS = {
    "monotonic": "Monotonic elapsed time",
    "api_timestamp": "API timestamps",
    "observed_poll": "Poll observation",
}


def timing_rows(report: MonitorReport) -> dict[str, TNFTimingRow]:
    if report.skip_prow or report.skip_timing:
        return {}
    if report.timing_report is None:
        runs = {run_id: asdict(row) for run_id, row in report.tnf_timing_snapshot.items()}
    else:
        runs = {
            run_id: {
                "job_name": run.job_name, "release": run.release, "start_time": run.start_time,
                "result": CI_RESULTS.get(run.timeline_result or run.result, "unknown"),
                "run_type": run.run_type, "variant": run.variant, "timeline": asdict(run.tnf_timeline),
            }
            for run_id, run in report.timing_report.runs.items()
            if run.topology == "TNF" and run.tnf_timeline is not None
        }
    return load_timing_snapshot({"schema_version": SCHEMA_VERSION, "runs": runs})


def _duration(phase: TimelinePhase) -> str:
    if phase.elapsed_ms is None:
        return "Not measured"
    minutes, millis = divmod(phase.elapsed_ms, 60_000)
    seconds = f"{millis / 1000:.3f}".rstrip("0").rstrip(".")
    return f"{minutes}m {seconds}s" if minutes else f"{seconds}s"


def _phase_view(phase: TimelinePhase, stream_id: str) -> dict:
    outcome = {"ok": "Completed", "failed": "Failed", "timeout": "Timed out", "aborted": "Aborted"}
    return {
        "label": PHASE_LABELS[phase.phase],
        "node": phase.node,
        "attempt": phase.attempt,
        "start": phase.start,
        "end": phase.end,
        "duration": _duration(phase),
        "outcome": outcome.get(phase.outcome, "Incomplete"),
        "source": SOURCE_LABELS[phase.source],
        "basis": BASIS_LABELS[phase.time_basis],
        "stream": stream_id,
    }


def _row_view(run_id: str, row: TNFTimingRow) -> dict:
    timeline = row.timeline
    streams = {
        key: stream for key, stream in sorted(timeline.streams.items())
        if stream.expected or stream.coverage != "missing"
    }
    phases = sorted(
        ((phase, stream_id) for stream_id, stream in streams.items() for phase in stream.phases),
        key=lambda item: (*phase_sort_key(item[0]), item[1]),
    )
    coverage = {stream.coverage for stream in streams.values()}
    coverage_label = (
        COVERAGE_LABELS[next(iter(coverage))] if len(coverage) == 1
        else "Partial" if coverage & {"present", "partial"} else "Unavailable"
    )
    observed = max(
        (
            (at, PHASE_LABELS[phase.phase], event)
            for phase, _ in phases
            for at, event in ((phase.start, "started"), (phase.end, "ended"))
            if at
        ),
        key=lambda item: utc_timestamp(item[0]), default=None,
    )
    return {
        "id": run_id,
        "row": row,
        "prow_url": f"https://prow.ci.openshift.org/view/gs/{timeline.bucket}/logs/{row.job_name}/{run_id}",
        "coverage": coverage_label,
        "latest_observation": observed,
        "streams": [
            {
                "id": stream_id, "stream": stream, "coverage": COVERAGE_LABELS[stream.coverage],
                "reasons": [(REASON_LABELS[key], count) for key, count in sorted(stream.reasons.items())],
            }
            for stream_id, stream in streams.items()
        ],
        "phases": [_phase_view(phase, stream_id) for phase, stream_id in phases],
        "measurements": [
            {
                "label": PHASE_LABELS[phase_name],
                "attempts": [_phase_view(phase, stream_id) for phase, stream_id in phases if phase.phase == phase_name],
            }
            for phase_name in (
                ("cvo_rollout", "upgrade_to_tnf_ready") if row.run_type == "upgrade"
                else ("cluster_install", "install_to_tnf_ready")
            )
        ],
    }


def build_timing_view(report: MonitorReport) -> tuple[list[dict], int]:
    rows = timing_rows(report)
    ordered = sorted(
        rows.items(), key=lambda item: (utc_timestamp(item[1].start_time), item[0]), reverse=True,
    )
    return [_row_view(run_id, row) for run_id, row in ordered[:DISPLAY_LIMIT]], len(rows)
