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
| `faults` | source -> fault kind (`chaos/partner_drop.py --fault`), on the sources of either DAG: see below |
| `outage` | the object store is down when the ingest tasks first run, back before their retry |
| `late_upload` | sources whose parts withheld by `late` are uploaded after the platform run |
| `bad_deploy` | `chaos/dim_campaigns.stale_deploy.sql` replaces `dim_campaigns.sql` for the run, then is rolled back |

Fault kinds of `faults` (a fraction `F` is in `]0, 1]`):

| Kind | Sources | The partner delivers |
|---|---|---|
| `duplicate` | any | every file twice, the copy under another name |
| `late` | any | only the first part; the others with `late_upload` |
| `partial:F` | any | a share `F` of the rows, in normal-looking files |
| `corrupt` | `campaign_snapshots` | budgets as text, some of them `N/A` (the load fails) |
| `paused:F` | `campaign_snapshots` | a share `F` of the campaigns paused (a legitimate business change) |
| `upper_ids` | `click_events`, `impression_events`, `campaign_snapshots` | campaign ids in upper case (a new export format) |
| `vat_included` | `billing_invoices` | gross amounts (net + VAT) in `net_amount_eur`; `vat_eur` stays right |
| `resend:F` | `email_events` | an evening resend of one email campaign to a share `F` of its non-openers (legitimate) |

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
   python3 bench/chaos/chaos.py --from 2026-11-30 --to 2026-12-17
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

## Results

Campaign of December 2026: OpenCode 1.19.6, two models served by OpenCode Go, DeepSeek v4.1 flash and GLM 5.3 flash,
3 runs per scenario, condition and model, on the expert server of revision `7bfec08`, frozen before the heldout
scenarios were written by another agent. 353 of the 360 runs are valid. The 7 excluded runs are all GLM under a raw
condition and all hit the 20-minute limit without a final answer (`INCOMPLETE`); none is excluded for a leak, a
provider error or the platform. Costs are medians.

### Dev set

Nine scenarios, used while building the expert server.

| Condition | Model | Exact | Verdict and root right | Tool calls | Input tokens | Seconds |
| --- | --- | --- | --- | --- | --- | --- |
| raw | DeepSeek | 22/27 | 23/27 | 49 | 1,023 k | 189 |
| raw | GLM | 11/26 | 20/26 | 35 | 806 k | 181 |
| raw-skill | DeepSeek | 22/27 | 24/27 | 41 | 994 k | 208 |
| raw-skill | GLM | 7/25 | 18/25 | 35 | 1,117 k | 192 |
| raw-recipes | DeepSeek | 23/27 | 26/27 | 19 | 294 k | 77 |
| raw-recipes | GLM | 13/24 | 20/24 | 28 | 656 k | 182 |
| expert | DeepSeek | 24/27 | 27/27 | 4 | 16 k | 21 |
| expert | GLM | 24/27 | 27/27 | 4 | 15 k | 14 |
| expert-decision | DeepSeek | 24/27 | 27/27 | 5 | 23 k | 24 |
| expert-decision | GLM | 24/27 | 27/27 | 5 | 19 k | 16 |

The expert server has the verdict and the root cause right in every run, with both models, for about 1/65 of the
input tokens of `raw`. Its three inexact answers per model are all on `stale-dimension`: the blast radius lists the
7 high-criticality datasets downstream in the lineage, while the truth counts the 4 whose values change. Counted as
failures, the excluded runs put GLM at 11/27 (`raw`), 7/27 (`raw-skill`) and 13/27 (`raw-recipes`).

### Heldout set

Three scenarios written after the server was frozen. `email-resend` is left out of the main figures: its truth (no
incident, the resend is real) does not tell the conditions apart. The raw agents establish the facts and most of them
then label the resend an incident (13 of 18 runs); the expert server answers "no incident" because it does not judge
values at all. The figures with it are given in the last column.

| Condition | Model | Exact | `campaign-id-case` | `gross-in-net` | Exact, with `email-resend` | Input tokens |
| --- | --- | --- | --- | --- | --- | --- |
| raw | DeepSeek | 6/6 | 3/3 | 3/3 | 7/9 | 1,197 k |
| raw | GLM | 3/6 | 2/3 | 1/3 | 4/9 | 853 k |
| raw-skill | DeepSeek | 6/6 | 3/3 | 3/3 | 6/9 | 1,014 k |
| raw-skill | GLM | 3/6 | 2/3 | 1/3 | 3/9 | 1,093 k |
| raw-recipes | DeepSeek | 6/6 | 3/3 | 3/3 | 8/9 | 501 k |
| raw-recipes | GLM | 4/5 | 2/3 | 2/2 | 5/8 | 991 k |
| expert | DeepSeek | 0/6 | 0/3 | 0/3 | 3/9 | 12 k |
| expert | GLM | 0/6 | 0/3 | 0/3 | 3/9 | 7 k |
| expert-decision | DeepSeek | 2/6 | 2/3 | 0/3 | 5/9 | 66 k |
| expert-decision | GLM | 0/6 | 0/3 | 0/3 | 3/9 | 12 k |

Both faults change values, not volumes, timing or runs: campaign ids arrive in upper case, invoice amounts include
VAT. The tables are rewritten every day, so the share of changed rows stays at 100%, its usual value. Every dimension
of the expert server is healthy, and it stops on "no incident" in 1 to 4 calls. With the raw servers, both models get
the verdict and the root cause right in every valid run; GLM misses impacted datasets (recall 0.73 to 0.92), hence
its lower exact counts. With the decision skill, DeepSeek doubts the "all healthy" overview and finds
`campaign-id-case` twice out of three.

### Caveats

* **One platform, few scenarios.** 12 scenarios, 3 runs per cell, two small models: a gap of one or two runs is not
  significant, and the heldout figures are a clear signal (0/12 against 18/18 for DeepSeek with raw servers), not a
  rate.
* **As-of asymmetry.** The expert server is pinned to the scenario day; the raw servers see the platform as it is at
  run time, later days included. 75% of the 209 valid raw runs saw a later day in a tool output and 54% queried one,
  mostly through `ds` history queries with no upper bound and Airflow run listings. It seems to hurt them rather than
  help: on `transient-retry`, 3 runs blame `raw.campaign_snapshots`, whose fault exists only on a later day; on
  `paused-wave`, every `raw` and `raw-skill` run looked at the next day, where the pause reverts, and every one is
  wrong, while the `raw-recipes` runs, whose queries stop at the scenario day, are all right (exposure coincides
  with the condition there, so the cause is not established). Within the same cell, runs that used later days score
  9 points lower (17 cells, 50 runs, permutation p about 0.26: not significant). `gross-in-net`, the last day, has
  no later data. The expert's advantage on `transient-retry` and `paused-wave` may be inflated; the heldout value
  faults are not affected.
* **Blast radius.** The truth counts the high-criticality datasets whose values change; the expert server lists
  every one downstream in the lineage. This costs it `stale-dimension`.
* **Excluded runs.** All 7 are GLM under a raw condition: leaving them out flatters those conditions slightly.

### Threshold sensitivity

Measured without a model: the expert server is called in process on every day from 2026-12-02 to 2026-12-17, pinned
to that day, for completeness tolerances from 0.05 to 0.5 and content tolerances from 0.2 to 0.9 (the full cross).
False positives are counted on the overview of every high-criticality dataset on the days without an incident.

* **Content tolerance (default 0.5):** no verdict changes anywhere on the grid. The only content anomaly,
  `core.dim_campaigns` on `stale-dimension`, has 0% of rows changed against a median of 100%; the lowest ratio of any
  other table on any day is 0.913, so false positives start below a tolerance of about 0.09. Most tables are rebuilt
  every day, so this rests on a few slowly changing dimensions.
* **Completeness tolerance (default 0.2):** the 9 dev verdicts are right with no false positive only between 11.3% and
  24.4%. The lower edge is `paused-wave` (-11.3% impressions after a legitimate pause); the upper edge is
  `silent-partial` (-24.4%). 0.1 gives 6 false positives, 0.3 misses `silent-partial`.
* **The default is not centred, and `silent-partial` is partly luck.** The fault removes 13.5% of the rows; the
  scenario day was also about 12.6% below the median volume. On a median day the same fault would be -13.5%, missed
  at 0.2 and caught only between 0.113 and 0.135.
* **Heldout value faults:** no threshold detects them for the right reason.

### Per run

`uv run bench/report.py bench/runs/v2 --runs` grades every run. The runs themselves (53 MB of traces) are not in
the repository; ten of them are, in [`demo/`](demo/README.md).

## Replay

`replay.py` replays a run in the terminal, offline: each tool call with a compact input and the first lines of its
output, the running tool calls, input tokens and seconds, then the final answer and its grade by `report.py`.

```sh
uv run bench/replay.py bench/demo/paused-wave/expert
uv run bench/replay.py bench/demo/paused-wave/raw --speed 20
uv run bench/replay.py bench/runs/v2/late-file.expert.deepseek-v4.1-flash.1 --speed 0 --max-output-lines 2
```

Pauses follow the original timestamps divided by `--speed` (1 is real time, 0 no pause). [`demo/`](demo/README.md)
holds ten traces for a demonstration without network, platform or model.

[opencode]: https://opencode.ai
[uv]: https://docs.astral.sh/uv/
