# platform

Local data platform observed by the live adapter: partners drop parquet files in **MinIO**, **Airflow** ingests them
into a **Postgres** warehouse, **dbt** (through astronomer-cosmos) builds the `staging`, `core` and `mart` layers, and
every run publishes its metadata to **DataHub** (`../datahub/`). Two DAGs of the same shape cover 69 datasets.

## Services

| Service | Host port | Container | Local demo credentials (override) |
|---|---|---|---|
| Warehouse Postgres | `5433` | `platform-postgres` | `platform` / `whpass2026` (`WAREHOUSE_USER`, `WAREHOUSE_PASSWORD`); databases `warehouse`, `airflow` |
| MinIO API / console | `9000` / `9001` | `platform-minio` | `minioadmin` / `minioadmin` (`MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`) |
| Airflow UI and REST API | `8081` | `platform-airflow-webserver` | `admin` / `admin` (`AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD`) |
| Airflow scheduler | | `platform-airflow-scheduler` | |

Credentials are local demo defaults, read from the environment or from an `.env` file next to `docker-compose.yml`;
Postgres and the Airflow admin keep the values of the first start, so changing them later requires `down -v`. Ports
are published on all interfaces: the stack is meant for a single-user machine. Every service also joins the external
docker network `satisfice`, shared with DataHub. Memory limits: `2g` per Airflow service, `3g` for the webserver (four
gunicorn workers under concurrent agent load), `768m` for Postgres, `512m` for MinIO.

## Usage

Commands run in this directory; `docker network create satisfice` is a one-time prerequisite.

    docker compose up -d --build     # build the image and start (first build takes a few minutes)
    docker compose down              # stop, keep data; `down -v` also wipes warehouse, object store and Airflow state

Both DAGs have `schedule=None`: Airflow refuses future logical dates for scheduled DAGs, even with
`AIRFLOW__SCHEDULER__ALLOW_TRIGGER_IN_FUTURE`, so every day is triggered explicitly with its logical date, in order
(each day is the history of the next for the row count tests). A run reads the files already dropped for its day.

    docker compose exec airflow-scheduler airflow dags unpause platform_daily
    docker compose exec airflow-scheduler airflow dags trigger platform_daily -e 2026-12-09T00:00:00+00:00 -r manual__2026-12-09
    docker compose exec airflow-scheduler airflow dags trigger domains_daily -e 2026-12-09T00:00:00+00:00 -r manual__2026-12-09
    docker compose exec airflow-scheduler airflow tasks clear platform_daily -s 2026-12-01 -e 2026-12-01 -y   # rerun a day
    PGPASSWORD=whpass2026 psql -h localhost -p 5433 -U platform warehouse

Nothing inside the platform drops partner files or alters a run. Partner drops, incidents and the replay of the
benchmark days are driven from the host by `bench/chaos/`: see `bench/README.md`.

## Pipelines

| DAG | dbt project (profile) | Partner sources | Models |
|---|---|---|---|
| `platform_daily` | `dbt/` (`platform`) | `click_events`, `impression_events`, `campaign_snapshots` | 10, advertising |
| `domains_daily` | `dbt_domains/` (`domains`) | `billing_invoices`, `crm_opportunities`, `stock_levels`, `purchase_orders`, `email_events` | 51, prefixed by domain: `fin_`, `crm_`, `inv_`, `mkt_` |

Both DAGs share one shape: `ingest_raw_<source>` (one task per partner source) feeds the staging models that read it;
the dbt project runs as the Cosmos task group `dbt`, one `dbt.<model>.run` task followed by one `dbt.<model>.test`
task per model (`TestBehavior.AFTER_EACH`); `publish_metadata` closes the run.

- **Ingestion** (`dags/ingest.py`) lists `s3://partner-drops/<source>/<ds>/*.parquet`, then deletes and rewrites the
  `ds` partition of `raw.<source>` in one transaction. A missing drop logs a warning and leaves an empty partition.
  Ingest tasks retry once after 15 s: they are the only tasks that reach a network service outside the warehouse,
  and the short delay keeps the run on time; dbt failures are deterministic, so dbt tasks do not retry.
- **Transformation**: every model is incremental on `ds`; the `delete_ds_partition` pre-hook drops the partition being
  rebuilt, so a rerun overwrites a day, even with an empty result. Models land in the schema named by their folder.
- **Quality**: `not_null` and `unique` on the key of the day's partition, `not_null` on `ds`, and the generic test
  `row_count_within_median` (row count within 30% of the median of the previous 7 partitions).
- **Ownership**: each source and model carries `meta` `owner`, `criticality` (`high`, `medium`, `low`) and
  `deadline_utc`; the dbt recipes map them to DataHub owners, `criticality:<level>` tags and custom properties.
- **Metadata** (`datahub/publish_metadata.sh <ds> [project dir [recipe]]`, the platform project by default):
  `dbt docs generate` and `dbt test` for the day, then the postgres recipe (tables and row counts) and the project's
  dbt recipe (models, lineage, test results).
  Failing dbt tests do not fail the task: their results are what gets published.

`domains_daily` also reads tables of the platform project as dbt sources (`core.dim_campaigns`, `core.fact_clicks`,
`core.fact_impressions`, `mart.advertiser_daily_kpis`). `datahub/domains_dbt_recipe.yml` does not emit those source
nodes; they resolve to the same dataset URNs (`warehouse.<schema>.<table>`) as the platform models, so lineage crosses
the two projects. A day on which such a table is incomplete fails the row count test of the dependent domain models,
and their downstream tasks end `upstream_failed`.

Cosmos builds the task groups from `target/manifest.json` of each project, generated by `airflow-init` on every
`up`; after changing a dbt project, `docker compose up -d airflow-init` regenerates it. A day takes about 5 minutes
for `domains_daily`.

## Layout

| Path | Content |
|---|---|
| `dags/` | `platform_daily.py`, `domains_daily.py`, shared `ingest.py` |
| `dbt/`, `dbt_domains/` | dbt projects: `models/{staging,core,mart}`, `macros/schema.sql`, `tests/generic/row_count_within_median.sql` |
| `datahub/` | `publish_metadata.sh` and its recipes `postgres_recipe.yml`, `dbt_recipe.yml`, `domains_dbt_recipe.yml` |
| `initdb/` | creates the `airflow` database and the `raw`, `staging`, `core`, `mart` schemas on the first start |
| `build-certs/` | optional CA bundle for `pip` during the image build (`build-certs/README.md`) |
| `Dockerfile` | Airflow 2.10.5 image with dbt and the DataHub CLI in their own virtual environments |
