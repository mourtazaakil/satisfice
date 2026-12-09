#!/usr/bin/env bash
# Usage: publish_metadata.sh <ds> [dbt project dir [dbt recipe]]   (default: the platform project and its recipe)
# docs generate + dbt test for the day, then DataHub postgres + dbt ingestion. Failing dbt tests do not fail
# this script (their results are the point); a failing ingestion does.
set -uo pipefail
DS="$1"
DBT_PROJECT_DIR="${2:-$DBT_PROJECT_DIR}"
DBT_RECIPE="${3:-/opt/airflow/datahub/dbt_recipe.yml}"
DBT=/home/airflow/dbt-venv/bin/dbt
DH=/home/airflow/datahub-venv/bin/datahub
export DBT_PUBLISH_TARGET="/tmp/dbt_publish/$(basename "$DBT_PROJECT_DIR")/${DS}"
rm -rf "$DBT_PUBLISH_TARGET"; mkdir -p "$DBT_PUBLISH_TARGET"
COMMON=(--project-dir "$DBT_PROJECT_DIR" --profiles-dir "$DBT_PROJECT_DIR" --target-path "$DBT_PUBLISH_TARGET" --log-path "$DBT_PUBLISH_TARGET/logs")
VARS="{\"ds\": \"${DS}\"}"

$DBT docs generate "${COMMON[@]}" --vars "$VARS" || exit 1
$DBT test "${COMMON[@]}" --vars "$VARS"; echo "dbt test exit code: $? (non-zero = failing tests, ingested anyway)"
$DH ingest -c /opt/airflow/datahub/postgres_recipe.yml || exit 1
$DH ingest -c "$DBT_RECIPE" || exit 1
