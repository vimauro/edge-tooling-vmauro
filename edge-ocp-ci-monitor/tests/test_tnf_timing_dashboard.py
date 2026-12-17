"""Both dashboards render and replay the same versioned timing projection."""

import json
from dataclasses import replace

import pytest
from click.testing import CliRunner
from edge_ocp_ci_monitor import report as edge_report
from edge_ocp_ci_monitor.__main__ import main as edge_cli
from payload_monitor.__main__ import main as payload_cli
from payload_monitor.models import (
    MonitorReport,
    TimelinePhase,
    TimelineRetry,
    TimelineStream,
    TimingReport,
    TimingRun,
    TNFTimeline,
)
from payload_monitor.report import generator as payload_report

JOB = "periodic-ci-openshift-release-main-nightly-4.23-e2e-metal-ovn-two-node-fencing-upgrade"
START = "2026-12-16T10:00:00Z"
CVO_START = "2026-12-16T10:00:30Z"
CVO_END = "2026-12-16T10:10:30Z"
END = "2026-12-16T10:12:00Z"


@pytest.fixture
def report():
    cvo = TimelinePhase("cvo_rollout", None, 1, "cluster_version", "api_timestamp",
                        CVO_START, CVO_END, 600_000, "ok")
    ready = TimelinePhase("upgrade_to_tnf_ready", None, 1, "runner", "monotonic",
                          START, END, 720_000, "ok")
    passing = TimingRun(
        JOB, "TNF", "4.23", START, 7200, "S", "upgrade",
        tnf_timeline=TNFTimeline("test-platform-results-public", {
            "upgrade": TimelineStream("present", finalized=True, phases=(ready, cvo), from_payload="4.22.1"),
        }),
        timeline_retries={"upgrade": TimelineRetry("artifacts/upgrade/timing.jsonl", 1, END, None)},
    )
    failed = replace(passing, result="U", tnf_timeline=TNFTimeline("test-platform-results-public", {
        "upgrade": TimelineStream("partial", phases=(
            replace(ready, end=None, elapsed_ms=None, outcome=None), cvo,
        ), reasons={"open_phase": 1}),
    }))
    missing = replace(passing, result="I", tnf_timeline=TNFTimeline("test-platform-results-public", {
        "upgrade": TimelineStream("inaccessible"),
    }))
    return MonitorReport(timing_report=TimingReport(runs={"101": passing, "102": failed, "103": missing}))


def panel(html):
    return html.split("<h2>TNF Run Timelines</h2>")[1].split("</section>")[0]


def test_both_shells_render_same_timeline_and_preserve_it_through_analysis(report, tmp_path):
    before = panel(payload_report.generate_html(report))
    assert before == panel(edge_report.generate_html(report, ai_warnings=["Chai unavailable"]))
    assert all(fragment in before for fragment in (
        "CI passed · Complete", "CI failed · Partial", "Artifact inaccessible", "10m 0s", "12m 0s",
        "Latest observed milestone (UTC) · " + CVO_END + " · CVO rollout ended",
        "One or more phases have no observed end.",
        "Not measured", f"/test-platform-results-public/logs/{JOB}/102",
    ))
    edge_report.merge_analysis_data(report, {})
    output = tmp_path / "report.html"
    edge_report.generate_html(report, output)
    import_path = tmp_path / "analysis.json"
    import_path.write_text("{}")
    edge_report.patch_analysis_html(output, import_path)
    assert panel(output.read_text()) == before


@pytest.mark.parametrize(("writer", "cli"), [
    (payload_report.generate_json, payload_cli), (edge_report.generate_json, edge_cli),
])
def test_command_line_replay_preserves_timing_without_manufacturing_legacy_data(
    report, writer, cli, tmp_path, monkeypatch,
):
    monkeypatch.setenv("CHAI_MCP_TOKEN", "test-token-for-this-test")
    report.timing_report.runs.pop("101")
    path = tmp_path / "report.json"
    writer(report, path)
    raw = json.loads(path.read_text())
    assert raw["tnf_timing"]["schema_version"] == 1
    assert raw["tnf_timing"]["runs"]["102"]["result"] == "failed"
    assert "next_retry_at" not in path.read_text()
    assert payload_report.load_json(path).timing_report is None

    html = tmp_path / "replay.html"
    result = CliRunner().invoke(cli, ["--from-json", str(path), "--output", str(html)])
    assert result.exit_code == 0, result.output
    assert panel(html.read_text()) == panel(payload_report.generate_html(report))
    assert "Timing trends are unavailable in this report." in html.read_text()

    result = CliRunner().invoke(cli, ["--from-json", str(path), "--output", str(html), "--skip-prow"])
    assert result.exit_code == 0, result.output
    assert "<h2>TNF Run Timelines</h2>" not in html.read_text()

    # Snapshot validation rejects unsafe job names, identity keys, and untrusted labels.
    raw["tnf_timing"]["runs"]["102"]["job_name"] = "https://not-a-prow-job.example"
    raw["tnf_timing"]["runs"]["103"]["timeline"]["streams"]["upgrade"]["to_payload"] = "<img onerror=abc>"
    raw["tnf_timing"]["runs"]["../../x"] = raw["tnf_timing"]["runs"]["103"]
    path.write_text(json.dumps(raw))
    replay = payload_report.load_json(path)
    assert set(replay.tnf_timing_snapshot) == {"103"}
    assert "<img onerror=abc>" not in panel(edge_report.generate_html(replay))


def test_skip_prow_omits_timeline_from_html_and_export(report, tmp_path):
    report.skip_prow = True
    destination = tmp_path / "report.json"
    edge_report.generate_json(report, destination)
    assert "tnf_timing" not in json.loads(destination.read_text())
    html = edge_report.generate_html(report)
    assert "Install &amp; Upgrade Timing" in html
    assert "<h2>TNF Run Timelines</h2>" not in html
