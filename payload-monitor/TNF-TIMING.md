# TNF CI timing

Payload Monitor and Edge OCP CI Monitor share the artifact collector and the TNF Run Timelines panel. Both use `--with-timing` for live collection, and both can replay a report exported with `--json` using `--from-json`. A run's CI result and its telemetry coverage are displayed separately. `--skip-prow` hides timeline details and suppresses their export and artifact requests.

## Pilot setup

The allowlist in `payload_monitor/config.py` starts empty. A lane entry specifies the exact periodic job name, a UTC cutover, the verified storage bucket, and up to three relative artifact paths with distinct stream IDs. Use one stream per writer. A stream can be conditional, such as the upgrade stage of a job that may fail during install.

The 4.23 nightly bare-metal fencing upgrade job is a candidate. Its workflow installs and then upgrades TNF, with install setup in `baremetalds-devscripts-setup` and the upgrade suite in `baremetalds-e2e-test`. In the current step definition, the latter invokes `openshift-tests run-upgrade`, which means the shell invocation measures the test suite envelope. The upgrade-request milestone needs an observation at the component that submits the request. [Workflow and dependencies](https://github.com/openshift/release/blob/main/ci-operator/step-registry/baremetalds/two-node/fencing/upgrade/baremetalds-two-node-fencing-upgrade-workflow.yaml), [Prow job history](https://prow.ci.openshift.org/job-history/test-platform-results-public/logs/periodic-ci-openshift-release-main-nightly-4.23-e2e-metal-ovn-two-node-fencing-upgrade)

Before enabling a lane, reconcile the monitor's Sippy rows and terminal outcomes with Prow build IDs for a pass and a failed or timed-out run. Confirm the writer can record the exact job name and string build ID, and verify the actual uploaded path and readable bucket for both outcomes. CI steps publish files from `ARTIFACT_DIR` under their step artifact roots. A timeout or pod termination can prevent upload, so check that a failed run with partial telemetry is retrievable. Verify the deployed monitor's invocation and that the next periodic run loads the published timing cache. [OpenShift CI step artifacts](https://docs.ci.openshift.org/architecture/step-registry/#exposing-artifacts)

## Proposed producer contract, schema 1

Write UTF-8 JSON Lines using a newline after every record. Write the header before phase events and append `stream_end` once the writer finalizes. Use UTC timestamps with `Z` and up to six fractional digits. The monitor accepts an uncompressed object of up to 256 KiB with at most 512 lines and 8 KiB per record.

```jsonl
{"record":"header","schema_version":1,"prow_id":"12345","job_name":"periodic-example-tnf-upgrade","topology":"TNF","stream_id":"upgrade","from_payload":"4.22.1","to_payload":"4.23.0","poll_interval_ms":10000,"predicate_version":"tnf-ready-v1"}
{"record":"phase","phase":"upgrade_to_tnf_ready","node":null,"attempt":1,"source":"runner","time_basis":"observed_poll","event":"start","at":"2026-12-16T10:00:00Z"}
{"record":"phase","phase":"cvo_rollout","node":null,"attempt":1,"source":"cluster_version","time_basis":"api_timestamp","event":"start","at":"2026-12-16T10:00:30Z"}
{"record":"phase","phase":"cvo_rollout","node":null,"attempt":1,"source":"cluster_version","time_basis":"api_timestamp","event":"end","at":"2026-12-16T10:10:30Z","outcome":"ok","elapsed_ms":600000}
{"record":"phase","phase":"upgrade_to_tnf_ready","node":null,"attempt":1,"source":"runner","time_basis":"observed_poll","event":"end","at":"2026-12-16T10:12:00Z","outcome":"ok","elapsed_ms":720000}
{"record":"stream_end"}
```

- The header binds the stream to the exact Prow run. Optional payload values are OpenShift release tags or bare SHA-256 digests. Record the polling interval and predicate version for readiness observations. Keep registry paths, hostnames, commands and raw logs out of the artifact.
- Phase events use one-based attempts and `null`, `node-0`, or `node-1` for the node slot. Pair starts and ends within a single stream using phase, node, attempt and source. End events carry an outcome of `ok`, `failed`, `timeout` or `aborted`, and integer milliseconds or `null`. For API timestamps, truncate the positive interval to whole milliseconds. Use a single process's monotonic clock for runner-measured durations, including elapsed time to a readiness observation.
- Upload a prefix when an end cannot be observed. An open phase displays its recorded start and an incomplete status. `stream_end` describes the writer's lifecycle. A measured failed or timed-out phase displays elapsed time to that outcome. Several phases can overlap.
- Configure required phases per stream around the writer's actual execution boundary. For example, an upgrade stream can be conditional on reaching the upgrade step, then report missing milestones if that stream starts and the producer cannot observe them.

## Phase boundaries to verify with the producer

| Phase | Start and end |
| --- | --- |
| `provisioning` | Start the CI environment or host acquisition operation and finish when the expected hosts are usable by the installer. |
| `bootstrap` | Start the installer bootstrap operation and finish when the installer reports bootstrap complete. |
| `cluster_install` | Start the installation command and finish when the installer reports installation complete. |
| `tnf_setup` | Start the TNF-specific setup operation and finish when that operation reports successful completion or a measured failure. Pin the exact operation in the selected runner before enabling collection. |
| `install_to_tnf_ready` | Start the installation and finish at the first successful runner observation of the installed payload, two expected Ready node slots and the release-verified TNF health predicate. |
| `cvo_rollout` | Use the start and completion timestamps from the same completed ClusterVersion history entry for the requested image and attempt window. Prefer image digest identity. An observed partial entry can supply the start. |
| `upgrade_to_tnf_ready` | Record the runner's upgrade request and end at the first observation where the requested rollout is complete, both expected Kubernetes nodes are Ready and the release-verified TNF health predicate passes. |

The parser also recognizes node drain, reboot, ready, TNF update setup, fence execution and fence recovery. Enable those phases once the producer has verified their boundaries. For example, expose a reboot when the producer observes a changed boot ID, and bind Kubernetes Job timestamps to the exact Job UID and attempt window. Version the readiness predicate so polling observations from different releases can be compared accurately.

The existing SNO and TNA Timing Insights still use Sippy and CI step durations. Their detailed timelines can reuse the same collection and report architecture once their producers define topology-specific readiness, node slots and artifact paths.
