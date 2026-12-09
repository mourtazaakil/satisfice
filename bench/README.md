# Benchmark

The same agent ([OpenCode][opencode]) investigates the same data incidents under five conditions; every run is graded
against ground truth. The platform is the docker stack of `infra/`. Faults are injected from the host by
`chaos/chaos.py`, so an agent with raw access cannot read the answer in DAG code, Airflow or DataHub.

## Conditions

| ID | MCP servers | Skill |
|---|---|---|
| `raw` | DataHub (`mcp-server-datahub==0.8.0`), Postgres (`postgres-mcp==0.3.0`, restricted), Airflow (`mcp-server-apache-airflow==0.2.11`, read-only) | none |
| `raw-skill` | as `raw` | `skills/data-incident-triage`: the method of the expert server, as advice |
| `raw-recipes` | as `raw` | `skills/data-incident-triage-plus`: concrete recipes for the raw tools |
| `expert` | `satisfice-mcp --as-of <scenario day>` | none |
| `expert-decision` | as `expert` | `skills/incident-decision`: verdict rules and what counts as impacted |

Every condition runs in a fresh git work dir outside the repository: all OpenCode built-in tools are off, file, shell
and web access is denied, and only the skill of the condition can be loaded. The community servers run in the frozen
environments of `locks/` and see the platform as it is at run time, later days included; only the expert server is
pinned to the scenario day (`--as-of`).

## Scenarios

`scenarios.json` holds, per scenario: `ds` (the day), `chaos` (the faults `chaos.py` injects), `alert` (given to the
agent through `prompt.md`), `truth` (verdict, root cause, impacted high-criticality datasets) and `set` (`dev`
scenarios were used while building the expert server, `heldout` ones never were). `chaos` keys:

| Key | Fault |
|---|---|
| `skip` | sources the partner does not deliver |
| `faults` | source -> `duplicate`, `corrupt`, `partial:<fraction>`, `late` or `paused:<fraction>` (`chaos/partner_drop.py --fault`) |
| `outage` | the object store is down when the ingest tasks first run, back before their retry |
| `late_upload` | sources whose parts withheld by `late` are uploaded after the platform run |
| `bad_deploy` | `chaos/dim_campaigns.stale_deploy.sql` replaces `dim_campaigns.sql` for the run, then is rolled back |

## Reproduce

Prerequisites: Docker with about 10 GB of memory, [uv][uv], Python 3.12+, OpenCode 1.19.6 (`npm install -g opencode-ai@1.19.6`) and
an OpenCode API key in the environment (`OPENCODE_API_KEY`; never stored by the scripts). From the repository root:

1. Start DataHub, then the platform (details in `infra/datahub/README.md` and `infra/platform/README.md`):

   ```sh
   docker network create satisfice
   docker compose -f infra/datahub/docker-compose.yml up -d
   docker compose -f infra/platform/docker-compose.yml up -d --build
   ```

2. Play the healthy history, then the scenario days, in order (about 5 minutes per day; `--list` prints the scenarios,
   `--dry-run` the plan):

   ```sh
   python3 bench/chaos/chaos.py --from 2026-11-30 --to 2026-12-14
   ```

3. One run: `uv run bench/run.py missing-file expert --model opencode-go/deepseek-v4.1-flash` writes
   `bench/runs/<scenario>.<condition>.<model>.<n>/` (`meta.json`, `events.jsonl`, `stderr.txt`). `--dry-run` only prepares
   the work dir and prints it with the prompt. `meta.json` also records the revision of the repository and the start
   time.
4. The matrix: `bench/campaign.sh`, resumable, configured by `SCENARIOS`, `CONDITIONS`, `MODELS`, `REPEATS` (3),
   `PARALLEL` (3) and `RUNS_DIR` (`bench/runs`).
5. Grade: `uv run bench/report.py [RUNS_DIR] [--runs]` prints, per scenario and per set, exact answers, verdict and root cause
   accuracy, impacted precision and recall, and the median / 90th percentile of tool calls, input tokens, peak context
   and seconds. Runs that do not measure the agent are excluded with their reason (`LEAK`, `API-ERROR`, `INFRA`,
   `NO-RUN`, `INCOMPLETE`).

Endpoints default to the local stack and are overridden by `SATISFICE_DATAHUB_URL`, `SATISFICE_WAREHOUSE_DSN`,
`SATISFICE_AIRFLOW_URL`, `SATISFICE_AIRFLOW_USER` and `SATISFICE_AIRFLOW_PASSWORD`, read by `run.py` (for both the raw
servers and the expert server). `chaos.py` reads the three Airflow ones, and `MINIO_ROOT_USER` and
`MINIO_ROOT_PASSWORD` for the object store.

[opencode]: https://opencode.ai
[uv]: https://docs.astral.sh/uv/
