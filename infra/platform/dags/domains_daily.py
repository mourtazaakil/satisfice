"""Second DAG of the platform: the business domains (finance, CRM, inventory, marketing) with their own dbt project.

Its models also read a few tables of the platform project (core.dim_campaigns, core.fact_clicks, ...) as dbt sources,
so lineage crosses the two projects.
"""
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

DBT_DIR = os.environ.get("DBT_DOMAINS_PROJECT_DIR", "/opt/airflow/dbt_domains")
SOURCES = {  # raw source -> dbt staging models that read it
    "billing_invoices": ["fin_invoices", "fin_credit_notes", "fin_payments"],
    "crm_opportunities": ["crm_opportunities", "crm_stage_changes"],
    "stock_levels": ["inv_stock_levels"],
    "purchase_orders": ["inv_purchase_orders"],
    "email_events": ["mkt_email_events"],
}

with DAG(
    "domains_daily",
    schedule=None,  # manual runs only, like platform_daily
    start_date=datetime(2026, 11, 30),
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 0},
    tags=["domains"],
) as dag:
    dbt = DbtTaskGroup(
        group_id="dbt",
        project_config=ProjectConfig(
            dbt_project_path=DBT_DIR, manifest_path=f"{DBT_DIR}/target/manifest.json"),
        profile_config=ProfileConfig(
            profile_name="domains", target_name="prod",
            profiles_yml_filepath=f"{DBT_DIR}/profiles.yml"),
        execution_config=ExecutionConfig(dbt_executable_path=os.environ["DBT_EXECUTABLE"]),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_MANIFEST, test_behavior=TestBehavior.AFTER_EACH),
        operator_args={"vars": '{"ds": "{{ ds }}"}', "install_deps": False},
    )

    for source, models in SOURCES.items():
        t = PythonOperator(
            task_id=f"ingest_raw_{source}", python_callable=ingest,
            op_kwargs={"source": source, "ds": "{{ ds }}"},
            retries=1, retry_delay=timedelta(seconds=15),
            outlets=[Dataset("postgres", f"warehouse.raw.{source}")] if Dataset else [])
        for model in models:
            t >> dbt.children[f"dbt.{model}"]

    publish_metadata = BashOperator(
        task_id="publish_metadata",
        bash_command=(f"bash /opt/airflow/datahub/publish_metadata.sh {{{{ ds }}}} {DBT_DIR} "
                      "/opt/airflow/datahub/domains_dbt_recipe.yml"),
    )
    dbt >> publish_metadata
