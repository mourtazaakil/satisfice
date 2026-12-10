---
name: data-incident-triage-plus
description: Triage a data alert on this platform (Postgres warehouse + Airflow platform_daily/domains_daily + DataHub dbt lineage) with the raw datahub_*, warehouse_* and airflow_* tools. Exact tool recipes, an upstream funnel, stop and false-alarm rules. Use as soon as an alert names a dataset, a test or a task.
---

# Data incident triage on this platform: raw tools, few calls

Goal: decide **incident / no_incident**, the **root cause** (`schema.table` where the damage starts) and the
**impacted** HIGH-criticality datasets. A good triage takes 6-12 small calls. Each call below is the cheapest one
that answers its question; do not replace it with a broader one. In every recipe, `<schema.table>`, `<raw_table>`,
`<key_column>`, `<model>`, `<task_id>` are placeholders: fill them from the alert, the lineage answers and the
naming rules below.

## 0. What you must know about the platform (do not rediscover it)

- Layers: partner files -> `raw.*` (task `ingest_raw_<source>`) -> dbt `staging.*` -> `core.*` -> `mart.*`.
  Every model has an Airflow task `dbt.<model>.run` then `dbt.<model>.test` (tests such as `not_null`/`unique` on the
  key for the day, and a row-count test against the median of previous partitions).
  When a test fails, every task downstream of it is `upstream_failed` and its partition for D is not rebuilt.
- Every table is partitioned by `ds` (date). The warehouse also holds days AFTER the alert day: always filter
  `ds = <D>` for today and `ds < <D>` for history. Never look at later partitions.
- DAG ownership is by name prefix: models and raw sources of the finance, CRM, inventory, marketing-email domains
  (prefixes `fin_`, `crm_`, `inv_`, `mkt_`, and their raw sources) run in `domains_daily`; everything else runs in
  `platform_daily`. Domain models read some platform core/mart tables, so a platform fault can fail domain
  tests too. That is propagation, not a second root cause. Confirm the DAG of a task by looking up the dataset's
  run in R5 for `platform_daily` first; if the task is not found there, use `domains_daily`.
- DataHub URN of a dataset (build it, never search for it):
  `urn:li:dataset:(urn:li:dataPlatform:dbt,warehouse.<schema>.<table>,PROD)`.
  Criticality is the tag `urn:li:tag:criticality:high|medium`; owner is in the results.
- Raw tables carry `_source_file` (one value per partner file) and `_loaded_at`. Timestamps (`_loaded_at`, task
  `end_date`) are replay times of a backfill: never judge lateness from them. A partition is missing when it
  has 0 rows or its task is not `success`.
- What a healthy dataset looks like: row counts close to the median of the previous partitions, 0 duplicate keys,
  0 null keys, stable number of source files, values that change from one day to the next, related tables that
  agree with each other. Learn the baseline from the previous partitions of the SAME table (R1/R3), not from
  assumptions.
- Entity-keyed tables (dims, snapshots, per-entity aggregates) have a near-constant row count, and a row count is
  blind to missing facts (left joins keep the row with 0): check a measure (sum of a metric) instead (R2).
- Healthy logs contain ERROR/Traceback noise (see 4): it is not a failure.

## 1. The funnel (follow it in order, stop as soon as a STOP rule applies)

**Step 1 - read the alert.** Extract: dataset `schema.table` (a test name like `unique_<model>_<key>` or
`row_count_within_median_<model>_` names its model; a task `dbt.<model>.test` too), the day D, the kind of alert
(volume, failed task/test, freshness, values).

**Step 2 - the alerted dataset only (2-3 calls).**
- R1 row count vs median (one query, up to several tables at once; recipe in 2). For an entity-keyed table, use R2.
- Airflow state of its tasks for D: R5 (run id) then R6 on `dbt.<model>.run` and `dbt.<model>.test`
  (or `ingest_raw_<source>` for a raw table). Optionally R7 to list only failed tasks of the run.
- If volume and tasks are normal, run R4b on it; if the alert is about values (not volume), also run the R4 checks
  relevant to the alert.
- If the alerted dataset is normal on all of this, do Step 3 anyway, on ALL its inputs and theirs up to the raw
  tables, healthy or not (R8 + R1 + R4b per hop): a value can be wrong because an input is.

**STOP: no_incident** if the partition of D and every dataset upstream of it are within normal variation (R1/R2),
their tasks are `success` (after retries), their rows changed vs the previous day as usual (R4b), and no value check
found anything. Say which alert fired and which fact contradicts it.

**Step 3 - upstream, one hop at a time, anomalous branches only.**
- R8 direct inputs of the anomalous dataset (lineage, 1 hop). Then ONE R1 query covering all of them, and R4b on
  those whose volume is normal.
- Keep only anomalous inputs; a healthy input closes its branch. Repeat R8 + R1 + R4b on each anomalous input.
- Root cause = **the first anomalous dataset whose inputs are all healthy** (a `raw.*` table has no input in the
  warehouse: if it is anomalous, it is the root). If the alerted dataset is anomalous and all its inputs are
  healthy, the alerted dataset itself is the root (run R4 on it to characterise).
- A staging model is a thin copy of its raw source: if the damage is already identical in the raw table, the raw
  table is the root.

**Step 4 - characterise the root (1-2 calls).** Raw root: R3 profile. Model root: R6 on its run/test task and the
R4 checks. Read ONE log (R9) only if the cause is still unexplained, and only for the root's own task.

**Step 5 - impact last (1 call).** R10 downstream of the root, filtered on HIGH criticality.
Impacted = the high-criticality datasets returned, EXCLUDING the root itself.

## 2. Recipes (exact calls; replace `<D>` like `2026-12-03`, keep everything else)

**R1 row count of day D vs median of the previous 7 partitions, several tables in one query.**
`percentile_cont` is REJECTED by the restricted SQL validator; this window-function form is accepted:
```
warehouse_execute_sql  sql:
with c as (
  select '<schema.table_a>' t, ds, count(*) n from <schema.table_a> where ds between date '<D>' - 10 and date '<D>' group by ds
  union all select '<schema.table_b>', ds, count(*) from <schema.table_b> where ds between date '<D>' - 10 and date '<D>' group by ds
), p as (select t, n, row_number() over (partition by t order by ds desc) rk from c where ds < date '<D>'),
h as (select t, n, row_number() over (partition by t order by n) r, count(*) over (partition by t) k from p where rk <= 7)
select x.t, coalesce((select n from c where c.t = x.t and c.ds = date '<D>'), 0) as rows_ds,
       (select avg(n) from h where h.t = x.t and r in ((k + 1) / 2, (k + 2) / 2))::int as median_prev7,
       (select count(*) from h where h.t = x.t) as prev_partitions
from (select distinct t from c) x order by 1
```
One `union all` line per table. Deviation = rows_ds / median_prev7 - 1. A table absent from the output has no
partition at all in the window.

**R2 entity-keyed table: row count AND a measure, last 8 partitions** (get column names with R2b if unknown):
```
warehouse_execute_sql  sql: select ds, count(*) as n_rows, sum(<measure_1>) as m1, sum(<measure_2>) as m2
  from <schema.table> where ds between date '<D>' - 7 and date '<D>' group by ds order by ds
R2b  warehouse_execute_sql  sql: select column_name from information_schema.columns
  where table_schema = '<schema>' and table_name = '<table>'
```
Pick measures that are additive numeric columns of the table (counts, amounts).

**R3 raw partition profile (volume, files, duplicates, nulls), last 8 days in one query.**
`<key_column>` is the unique identifier of a row of `<raw_table>` (get it from R2b, usually `<entity>_id`, or the
column named in a `unique_*` test; for a composite key use `count(distinct (a, b))`).
```
warehouse_execute_sql  sql: select ds, count(*) as n_rows, count(distinct _source_file) as files,
  count(*) - count(distinct <key_column>) as dup_keys,
  count(*) filter (where <key_column> is null) as null_keys
  from <raw_table> where ds between date '<D>' - 7 and date '<D>' group by ds order by ds
```
Add `count(distinct <entity_column>)` or `count(distinct date_trunc('hour', <time_column>))` if the table has such
columns and you need to check coverage. Compare day D with the previous days: any column that departs from its own
baseline deserves a look. The same query works on a staging/core table without `_source_file`.

**R4b share of rows changed since the previous partition, day D and the 7 before, in one query (any table):**
```
warehouse_execute_sql  sql:
with h as (select ds, md5((to_jsonb(t) - 'ds' - '_loaded_at' - '_source_file')::text) as hh
  from <schema.table> t where ds between date '<D>' - 8 and date '<D>'),
d as (select ds, lag(ds) over (order by ds) as prev from (select distinct ds from h) x)
select h.ds, round(1 - count(p.hh)::numeric / count(*), 2) as changed_share
from h join d on d.ds = h.ds left join (select distinct ds, hh from h) p on p.ds = d.prev and p.hh = h.hh
where d.prev is not null group by h.ds order by h.ds
```
Stale when changed_share of D is below half of its median over the previous days. A table whose median
changed_share is under 0.05 barely changes: do not judge it stale. More changes than usual is not stale.

**R4 value checks (neutral checklist: one number each; run the ones relevant to the alert).**
```
duplicates on the key:
  select count(*) - count(distinct <key_column>) as dup_keys from <schema.table> where ds = date '<D>'
null keys:
  select count(*) filter (where <key_column> is null) as null_keys from <schema.table> where ds = date '<D>'
orphans between related tables (child -> parent through a foreign key; normal = 0):
  select count(*) as n, count(*) filter (where p.<key_column> is null) as orphans
    from <child_table> c left join <parent_table> p on p.<key_column> = c.<fk_column> and p.ds = c.ds
    where c.ds = date '<D>'
measure of the table vs the same measure one hop upstream (should reconcile):
  compare sum(<measure>) of day D in both tables with R2.
```

**R5 dag run id of day D** (ids differ: `backfill__...`, `manual__...`, `scheduled__...`; never guess):
`airflow_get_dag_runs  dag_id: <dag>, execution_date_gte: "<D>T00:00:00Z", execution_date_lte: "<D>T00:00:00Z"`
-> use `dag_run_id` and `state`.

**R6 one task instance (state, try_number, max_tries):**
`airflow_get_task_instance  dag_id: <dag>, task_id: <task_id>, dag_run_id: <from R5>`
(`<task_id>` = `dbt.<model>.test`, `dbt.<model>.run` or `ingest_raw_<source>`.)
States: `success`, `failed`, `upstream_failed` (not run because an upstream task failed: look upstream, not here),
`up_for_retry`, `running`/`queued`/`scheduled`/null (not finished). `try_number` 2 with `success` = retried and
recovered. Attempts of one task: `airflow_list_task_instance_tries` with the same three arguments.

**R7 only the failed tasks of a run (small; never without the state filter):**
`airflow_list_task_instances  dag_id: <dag>, dag_run_id: <from R5>, state: ["failed"]`
The earliest failed task in the chain ingest -> staging -> core -> mart points at the root branch.

**R8 direct inputs of a dataset (lineage, 1 hop):**
`datahub_get_lineage  urn: urn:li:dataset:(urn:li:dataPlatform:dbt,warehouse.<schema>.<table>,PROD), upstream: true, max_hops: 1`
Results are the input tables (postgres or dbt URN: read `warehouse.<schema>.<table>`, the platform does not matter).
A result with the same schema.table as the queried dataset is its sibling: ignore it. Do not add a filter (a
`platform = dbt` filter returns nothing here).

**R9 the log of the root's own task (only if still needed; one log at most):**
`airflow_get_log  dag_id: <dag>, task_id: <task_id>, dag_run_id: <R5>, task_try_number: <try_number from R6>`
For a retried task read the try that failed (try 1). Ingestion logs are very long, dbt logs shorter: this is
the most expensive call of the triage. Useful lines only:
- ingestion: `{ingest.py:..}` lines: `found N objects under ...`, `read N rows from ...`,
  `deleted N existing rows`, `wrote N rows to raw.<source>`; and the final exception if the task failed.
- dbt: `Failure in test ...`, `Database Error`, `Got N results, configured to fail if != 0`, `Done. PASS=.. ERROR=..`.

**R10 impact: every HIGH-criticality dataset downstream of the root (whole depth, both DAGs) in one call:**
`datahub_get_lineage  urn: urn:li:dataset:(urn:li:dataPlatform:dbt,warehouse.<root_schema>.<root_table>,PROD), upstream: false, max_hops: 3, filter: "platform = dbt AND tag = urn:li:tag:criticality:high", max_results: 50`
(`max_hops: 3` = unlimited.) Owners are in each result's `ownership`. Do not page through unfiltered lineage.

## 3. Judging: anomalous or normal?

- Row count (or measure) of day D vs the median of the previous partitions: deviation **> 20%** is anomalous,
  otherwise normal.
- 0 rows, or task not `success` after its retries, or `upstream_failed` -> anomalous (missing).
- A task `success` proves nothing about the data: confirm with R1-R4.
- Duplicate keys, null keys, orphans, a changed_share of D below half its median (R4b) -> anomalous even when row
  counts are normal.
- A test task `failed` is evidence, not proof: confirm with the data (R1-R4) before calling it an incident.

## 4. STOP and false-alarm rules

- **Alerted partition and its whole upstream normal (R1/R2, R4b), tasks success, no value problem ->
  no_incident**, root_cause null, impacted []. Once the upstream is checked, do not look further "to be sure".
- **Retried and recovered**: a task with try_number > 1 that ended `success` and a normal partition is not an
  incident.
- **Business change, not an incident**: a change in volumes or values that is consistent with its upstream source,
  with complete and valid data, is not an incident. An incident needs data missing, duplicated, stale or wrong
  vs its source.
- **Routine log lines, never findings**: `DeprecationWarning`, `Data lineage tracking is disabled`,
  `Exception rendering Jinja template` / `sqlalchemy ... merge() with load=False` tracebacks printed AFTER
  `Marking task as SUCCESS`, dbt/cosmos banners. They appear in every healthy run.
- **One root cause**: stop at the first anomalous dataset with healthy inputs. Do not look for a second one unless
  it fails to explain an anomaly you already saw. Tests failing downstream because an upstream table is damaged are
  consequences.
- Do not re-check a fact you already have. Never read a log before the lineage pointed to the root.

## 5. Never

- Never `airflow_get_dag_tasks`, `airflow_get_tasks`, `airflow_fetch_dags`, `airflow_get_dag_source`: the task
  names follow section 0.
- Never `airflow_list_task_instances` without a `state` filter (the DAGs have many tasks).
- Never `datahub_search` the whole catalog or list datasets; build URNs (section 0). Never unfiltered downstream
  lineage for impact; always R10.
- Never `select *`; never a query without `where ds = ...` (or a `ds between` window) and an aggregate or `limit`;
  never read rows to eyeball them (aggregate instead). Never `warehouse_list_objects`/`list_schemas`/`get_object_details`
  (use R2b for columns).
- Never DataHub assertion/health status as evidence for day D: it reflects the latest published run, not D.
- Never more than one log; never logs of tasks that are not the root's.
- Never act (rerun, backfill, notify): propose it in the explanation.

## 6. Conclude

End with the JSON block the prompt asks for: `verdict`, `root_cause` (`schema.table` from step 3, or null for
no_incident), `impacted` (R10 results as `schema.table`, high criticality only, excluding the root; [] for
no_incident), and a one-two sentence `explanation` with the decisive fact (the measured number that departs from
its baseline, and where).
