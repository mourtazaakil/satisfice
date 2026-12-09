"""Ingestion: load one day of a partner source from MinIO into the raw schema."""
import io
import logging
import os

import boto3
import pandas as pd
import psycopg2
from botocore.client import Config

log = logging.getLogger(__name__)
BUCKET = os.environ.get("PARTNER_BUCKET", "partner-drops")

DDL = {
    "click_events": """click_id text, impression_id text, campaign_id text, advertiser_id text,
        event_time timestamp, cost_eur numeric(12,6), country text""",
    "impression_events": """impression_id text, campaign_id text, advertiser_id text,
        event_time timestamp, cost_eur numeric(12,6), country text, device text""",
    "campaign_snapshots": """campaign_id text, advertiser_id text, campaign_name text, country text,
        daily_budget_eur numeric(12,2), start_date date, status text, snapshot_time timestamp""",
    # sources of the domains_daily DAG
    "billing_invoices": """doc_id text, doc_type text, advertiser_id text, issue_date date, due_date date,
        net_amount_eur numeric(14,2), vat_rate numeric(5,4), vat_eur numeric(14,2), currency text,
        payment_status text, paid_date date, payment_method text, sales_region text""",
    "crm_opportunities": """opp_id text, advertiser_id text, owner_rep text, stage text, prev_stage text,
        amount_eur numeric(14,2), created_date date, expected_close_date date, lead_source text, updated_at timestamp""",
    "stock_levels": """sku text, warehouse_id text, category text, qty_on_hand integer, qty_reserved integer,
        reorder_point integer, unit_cost_eur numeric(12,4), snapshot_time timestamp""",
    "purchase_orders": """po_line_id text, po_id text, supplier_id text, sku text, warehouse_id text,
        qty_ordered integer, qty_received integer, unit_cost_eur numeric(12,4), order_date date, expected_date date,
        status text, buyer text""",
    "email_events": """event_id text, email_campaign_id text, contact_id text, advertiser_id text, ad_campaign_id text,
        event_type text, event_time timestamp, segment text, country text, device text""",
}


def _s3():
    return boto3.client(
        "s3", endpoint_url=os.environ["MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["MINIO_ACCESS_KEY"],
        aws_secret_access_key=os.environ["MINIO_SECRET_KEY"],
        config=Config(signature_version="s3v4"), region_name="us-east-1")


def _pg():
    return psycopg2.connect(
        host=os.environ["WAREHOUSE_HOST"], port=os.environ["WAREHOUSE_PORT"],
        user=os.environ["WAREHOUSE_USER"], password=os.environ["WAREHOUSE_PASSWORD"],
        dbname=os.environ["WAREHOUSE_DB"])


def ingest(source: str, ds: str, **_):
    table = f"raw.{source}"
    prefix = f"{source}/{ds}/"
    s3 = _s3()
    log.info("listing s3://%s/%s", BUCKET, prefix)
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix)
    keys = sorted(o["Key"] for o in resp.get("Contents", []) if o["Key"].endswith(".parquet"))
    if keys:
        log.info("found %d objects under s3://%s/%s", len(keys), BUCKET, prefix)
    else:
        log.warning("no object matches s3://%s/%s/%s/*.parquet", BUCKET, source, ds)

    frames = []
    for key in keys:
        body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        df = pd.read_parquet(io.BytesIO(body))
        log.info("read %d rows from s3://%s/%s", len(df), BUCKET, key)
        df["_source_file"] = f"s3://{BUCKET}/{key}"
        frames.append(df)
    data = pd.concat(frames, ignore_index=True) if frames else None

    conn = _pg()
    try:
        with conn, conn.cursor() as cur:
            cur.execute("select pg_advisory_xact_lock(4242)")  # concurrent ingest tasks create tables
            cur.execute("create schema if not exists raw")
            cur.execute(f"""create table if not exists {table} ({DDL[source]},
                _source_file text, _loaded_at timestamptz default now(), ds date not null)""")
            cur.execute(f"delete from {table} where ds = %s", (ds,))
            log.info("deleted %d existing rows of ds=%s from %s", cur.rowcount, ds, table)
            n = 0
            if data is not None and len(data):
                data["ds"] = ds
                buf = io.StringIO()
                data.to_csv(buf, index=False, header=False)
                buf.seek(0)
                cols = ",".join(data.columns)
                cur.copy_expert(f"copy {table} ({cols}) from stdin with csv", buf)
                n = len(data)
        log.info("wrote %d rows to %s (ds=%s)", n, table, ds)
    finally:
        conn.close()
    return n
