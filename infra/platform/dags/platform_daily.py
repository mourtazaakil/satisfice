import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import LoadMode, TestBehavior

from ingest import ingest

try:  # DataHub Airflow plugin entities (task -> dataset lineage); optional
    from datahub_airflow_plugin.entities import Dataset
except Exception:  # pragma: no cover
    Dataset = None

DBT_DIR = os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt")
SOURCES = {  # raw source -> dbt staging model that reads it
    "click_events": "clicks",
    "impression_events": "impressions",
    "campaign_snapshots": "campaign_history",
}

with DAG(
    "platform_daily",
    # Manual runs only (airflow dags trigger / REST): Airflow refuses future logical dates for scheduled DAGs
    # even with allow_trigger_in_future.
    schedule=None,
    start_date=datetime(2026, 11, 30),
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 0},
    tags=["platform"],
) as dag:
    dbt = DbtTaskGroup(
        group_id="dbt",
        project_config=ProjectConfig(
            dbt_project_path=DBT_DIR, manifest_path=f"{DBT_DIR}/target/manifest.json"),
        profile_config=ProfileConfig(
            profile_name="platform", target_name="prod",
            profiles_yml_filepath=f"{DBT_DIR}/profiles.yml"),
        execution_config=ExecutionConfig(dbt_executable_path=os.environ["DBT_EXECUTABLE"]),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_MANIFEST, test_behavior=TestBehavior.AFTER_EACH),
        operator_args={"vars": '{"ds": "{{ ds }}"}', "install_deps": False},
    )

    for source, model in SOURCES.items():
        t = PythonOperator(
            task_id=f"ingest_raw_{source}", python_callable=ingest,
            op_kwargs={"source": source, "ds": "{{ ds }}"},
            retries=1, retry_delay=timedelta(seconds=15),
            outlets=[Dataset("postgres", f"warehouse.raw.{source}")] if Dataset else [])
        t >> dbt.children[f"dbt.{model}"]

    publish_metadata = BashOperator(
        task_id="publish_metadata",
        bash_command="bash /opt/airflow/datahub/publish_metadata.sh {{ ds }}",
    )
    dbt >> publish_metadata
