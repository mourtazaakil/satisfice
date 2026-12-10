# Design

## The expert server

The server encodes how an experienced data engineer triages an alert: start from the alerted dataset, follow the
lineage upstream through anomalous datasets only, read a log last and only where the lineage points, and stop as soon
as the facts say there is nothing to investigate. The agent receives conclusions and the next step, never the raw
platform.

| Level | Tool | Answers |
|---|---|---|
| 0 | `get_overview` | which of the given datasets are problematic; if none, whether their upstream is, and which failed assertions were false alarms |
| 1 | `get_dataset_health` | the facts behind a diagnosis: landing time, row count against the median, latest run |
| 1 | `get_root_cause` | where the anomalies of a dataset start: the anomalous upstream datasets none of whose inputs are anomalous |
| 1 | `get_blast_radius` | the datasets computed from a root cause, high-criticality ones by default, with their owners |
| 2 | `get_execution_log_analysis` | why a run failed: main finding, errors extracted from the log, routine noise counted and ignored |
| - | `request_deeper_access` | pages a human with a justification; it never opens raw access |

Three mechanisms make the agent lazy in the right way:

* **Stop rules.** The answers that decide where to go (`get_overview`, `get_root_cause`, `request_deeper_access`)
  carry a `next_step`; the others hold the facts the agent asked for. When nothing is wrong in the datasets or anywhere
  upstream, it says to stop; when an alert is contradicted by the facts (the partition completed later, or was on
  time), the answer names it a false alarm.
* **Pruning by the server.** Healthy datasets are left out of answers and healthy branches of the lineage are not
  walked: the agent never pays to read what does not matter.
* **Progressive unlocking.** A log can only be analyzed for a run of a dataset that an earlier answer flagged, so logs
  are read last and only where the lineage points.

A partition is judged on four dimensions, each giving a finding in plain words:

* **Timeliness**: landed before the deadline of the dataset; not judged when the backend has no deadlines.
* **Completeness**: row count within `completeness_tolerance` (20% by default), above or below, of the median of the
  previous partitions. The check is symmetric: a duplicated delivery is as anomalous as a partial one.
* **Execution**: the latest run succeeded; a failed attempt that no retry fixed, or a run held back because a task
  upstream failed, is an anomaly.
* **Content**: the share of rows changed since the previous partition (a row is unchanged when an identical row was
  in it) falls below the median of that share in the previous partitions by no more than `content_tolerance` (half of
  it by default). A table whose rows stopped changing (a stale dimension, a re-delivered file) is anomalous; one that
  changes more than usual is not, as a business change does that, and one whose median is under 5% barely changes and
  is not judged. Comparing rows is the costliest check, so it runs only when the other three find nothing.

Everything the agent reads (server instructions, tool descriptions, next steps, findings, errors) lives in
`src/satisfice/server/texts.toml`, and the log patterns in `src/satisfice/server/log_patterns.toml`: the agent-facing
text of the server can be reviewed in one place.

## Ports and adapters

```
satisfice.server  ──reads──▶  Backend (port, satisfice.backend)  ◀──implements──  satisfice.live
        │                              │
        └──────── values of satisfice.model: Dataset, Partition, Run, AssertionResult ────────┘
```

The server depends on the `Backend` protocol and the values of `satisfice.model` only. `satisfice.live` implements it
for DataHub (catalog, ownership, criticality tags, lineage, and the Airflow task that produces each dataset), Airflow 2
(DAG runs, task attempts, logs) and a Postgres warehouse (rows per `ds`, and rows compared with the previous `ds`). It
reads a snapshot when created, and fetches logs and compares rows on demand. With `as_of`, runs and partitions after that day are invisible, which replays a past day exactly as it
was. Tests implement the port with small hand-written platforms.

## The benchmark

The benchmark compares where the expertise lives, everything else being equal.

* **Same agent, same budget.** Every condition runs the same OpenCode version and model on the same prompt
  (`bench/prompt.md`), in a fresh work dir with every built-in tool off and file, shell and web access denied, under
  the same timeout. Only the MCP servers and the skill differ.
* **Isolated skills.** User-level skills and instructions are disabled; a condition can load its own skill and no other.
* **Faults from outside.** Incidents are injected by `bench/chaos/` from the host, the way the real world injects them:
  partners deliver late, partial, duplicated or corrupt files, the object store goes down, a bad model is deployed then
  rolled back. Nothing in the DAGs, Airflow variables, dbt projects or DataHub mentions a fault, because an agent with
  raw access reads all of them. `bench/report.py` still excludes any run whose tool answers show injection material.
* **Held-out scenarios.** `dev` scenarios were used while building the expert server; `heldout` scenarios never were,
  and results are reported per set.
* **Grading.** The agent ends with a JSON verdict (`incident` or `no_incident`), root cause and impacted
  high-criticality datasets; a run is exact when all three match the ground truth. Runs that measure the stack rather
  than the agent (platform unreachable, provider error, no tool call and no answer, no final step) are excluded with
  their reason.

Known limits of the measurement: one platform and nine scenarios, a few runs per cell, and the Airflow webserver of
the local stack limits campaigns to about three concurrent runs.
