#!/usr/bin/env python3
"""Partner simulator: writes one day of parquet drops per source into MinIO, with the faults of a scenario.

Runs in a throwaway container of the platform image, started by ``chaos.py``. Objects go to
``s3://partner-drops/<source>/<ds>/part-NNNN.parquet``; their data depends only on ``(source, ds, --seed)``.

    partner_drop.py --ds 2026-12-07 --fault impression_events=duplicate [--skip click_events] [--group domains]
    partner_drop.py --ds 2026-12-12 --deliver-late click_events   # the parts withheld by --fault click_events=late

MinIO is reached at ``MINIO_ENDPOINT`` with ``MINIO_ACCESS_KEY`` / ``MINIO_SECRET_KEY`` (defaults: the local stack).
"""

from __future__ import annotations

import argparse
import hashlib
import io
import itertools
import logging
import os
from collections.abc import Callable, Iterable

# Libraries of the platform image, not dependencies of the satisfice package.
import boto3  # type: ignore[import-not-found]
import numpy as np  # type: ignore[import-not-found]
import pandas as pd  # type: ignore[import-untyped]
from botocore.client import BaseClient, Config  # type: ignore[import-not-found]

log = logging.getLogger("partner_drop")

BUCKET = os.environ.get("PARTNER_BUCKET", "partner-drops")
# Partner sources by group: each Airflow DAG ingests the sources of its own group (--group).
GROUPS = {
    "platform": ["click_events", "impression_events", "campaign_snapshots"],
    "domains": ["billing_invoices", "crm_opportunities", "stock_levels", "purchase_orders", "email_events"],
}
SOURCES = [source for group in GROUPS.values() for source in group]
# source -> (base rows per day, parts per drop)
VOLUME = {
    "click_events": (12_000, 2),
    "impression_events": (40_000, 3),
    "campaign_snapshots": (150, 1),
    "billing_invoices": (400, 1),
    "crm_opportunities": (300, 1),
    "stock_levels": (640, 1),
    "purchase_orders": (250, 1),
    "email_events": (6_000, 2),
}
VOLUME_NOISE = 0.08  # daily row counts vary uniformly within +/-8% of the base: normal variation, under any alert
NOISELESS = {"stock_levels"}  # snapshots: one row per sku and warehouse every day
N_CAMPAIGNS, N_ADVERTISERS = 150, 12
COUNTRIES = ["DE", "FR", "NL", "ES", "IT", "PL", "SE"]
DEVICES = ["mobile", "desktop", "tablet"]
CORRUPT_SHARE = 0.1  # share of "N/A" budgets in a corrupt snapshot
RESEND_HOUR = 18  # the email tool sends its "resend to non-openers" batch in the evening, after the day's opens
RESEND_SPREAD_SECONDS = 3600  # the batch goes out over one hour
# Fault kinds that rewrite columns only some sources have -> the sources they apply to (the others apply to any source).
FAULT_SOURCES = {
    "corrupt": {"campaign_snapshots"},  # daily_budget_eur
    "paused": {"campaign_snapshots"},  # status
    "vat_included": {"billing_invoices"},  # net_amount_eur, vat_eur
    "resend": {"email_events"},  # email_campaign_id, event_type
    "upper_ids": {"click_events", "impression_events", "campaign_snapshots"},  # campaign_id
}
FILE_FAULTS = {"duplicate", "late"}  # applied by drop() to the delivered files, not to the rows
FIXED_FAULTS = FILE_FAULTS | {"corrupt", "vat_included", "upper_ids"}  # kinds without a fraction
FRACTION_FAULTS = {"partial", "paused", "resend"}  # kinds written KIND:F, with 0 < F <= 1


def rng_for(*parts: object, seed: int = 0) -> np.random.Generator:
    """Returns a random generator determined by ``parts`` and ``seed`` only."""
    digest = hashlib.sha256(("|".join(map(str, parts)) + f"|{seed}").encode()).digest()
    return np.random.default_rng(int.from_bytes(digest[:8], "big"))


def n_rows(source: str, ds: str, seed: int) -> int:
    """Returns the number of rows the partner delivers for ``source`` on ``ds``."""
    if source in NOISELESS:
        return VOLUME[source][0]
    noise = rng_for("noise", source, ds, seed=seed).uniform(-VOLUME_NOISE, VOLUME_NOISE)
    return int(round(VOLUME[source][0] * (1 + noise)))  # noqa: RUF046 (numpy floats may round to floats)


def campaigns_master(seed: int) -> pd.DataFrame:
    """Returns the campaigns, the same every day."""
    r = rng_for("campaigns", seed=seed)
    return pd.DataFrame(
        {
            "campaign_id": [f"cmp-{i:04d}" for i in range(N_CAMPAIGNS)],
            "advertiser_id": [f"adv-{a:03d}" for a in r.integers(0, N_ADVERTISERS, N_CAMPAIGNS)],
            "campaign_name": [f"Campaign {i}" for i in range(N_CAMPAIGNS)],
            "country": r.choice(COUNTRIES, N_CAMPAIGNS),
            "daily_budget_eur": r.integers(5, 40, N_CAMPAIGNS).astype(float),
            "start_date": pd.to_datetime("2026-01-01").date(),
        }
    )


def impression_campaigns(ds: str, seed: int) -> np.ndarray:
    """Returns the campaign index of every impression of the day (shared by impressions and clicks)."""
    n = n_rows("impression_events", ds, seed)
    r = rng_for("imp-campaign", ds, seed=seed)
    w = 1.0 / np.arange(1, N_CAMPAIGNS + 1) ** 0.5
    return r.choice(N_CAMPAIGNS, n, p=w / w.sum())


def event_times(r: np.random.Generator, ds: str, n: int) -> pd.Series:
    """Returns ``n`` random timestamps within day ``ds``."""
    secs = r.integers(0, 86400, n)
    return pd.to_datetime(ds) + pd.to_timedelta(secs, unit="s")


def gen_impressions(ds: str, seed: int) -> pd.DataFrame:
    """Returns the impression events of day ``ds``."""
    cm = campaigns_master(seed)
    idx = impression_campaigns(ds, seed)
    r = rng_for("impressions", ds, seed=seed)
    n = len(idx)
    return pd.DataFrame(
        {
            "impression_id": [f"imp-{ds}-{i:06d}" for i in range(n)],
            "campaign_id": cm.campaign_id.values[idx],
            "advertiser_id": cm.advertiser_id.values[idx],
            "event_time": event_times(r, ds, n),
            "cost_eur": np.round(r.uniform(0.01, 0.05, n), 6),
            "country": cm.country.values[idx],
            "device": r.choice(DEVICES, n),
        }
    )


def gen_clicks(ds: str, seed: int) -> pd.DataFrame:
    """Returns the click events of day ``ds``, each on an impression of the day."""
    cm = campaigns_master(seed)
    imp_idx = impression_campaigns(ds, seed)
    r = rng_for("clicks", ds, seed=seed)
    n = n_rows("click_events", ds, seed)
    src = r.integers(0, len(imp_idx), n)
    cidx = imp_idx[src]
    return pd.DataFrame(
        {
            "click_id": [f"clk-{ds}-{i:06d}" for i in range(n)],
            "impression_id": [f"imp-{ds}-{i:06d}" for i in src],
            "campaign_id": cm.campaign_id.values[cidx],
            "advertiser_id": cm.advertiser_id.values[cidx],
            "event_time": event_times(r, ds, n),
            "cost_eur": np.round(r.uniform(0.05, 0.6, n), 6),
            "country": cm.country.values[cidx],
        }
    )


def gen_campaign_snapshots(ds: str, seed: int) -> pd.DataFrame:
    """Returns the campaign snapshot of day ``ds`` (status and budget of every campaign)."""
    cm = campaigns_master(seed)
    r = rng_for("snapshots", ds, seed=seed)
    cm["status"] = r.choice(["active", "paused"], len(cm), p=[0.9, 0.1])
    cm["daily_budget_eur"] = np.round(cm.daily_budget_eur * r.uniform(0.95, 1.05, len(cm)), 2)
    cm["snapshot_time"] = pd.to_datetime(ds) + pd.Timedelta(hours=1)
    return cm


# --- domains_daily sources (business systems of a larger company; every day is healthy) -------------------------------
N_SKUS, N_WAREHOUSES, N_SUPPLIERS, N_REPS, N_EMAIL_CAMPAIGNS, N_CONTACTS, N_OPPS = 80, 8, 15, 8, 24, 5000, 3000
SKU_CATEGORIES = ["electronics", "apparel", "home", "toys", "beauty", "grocery"]
STAGES = ["lead", "qualified", "proposal", "negotiation", "closed_won", "closed_lost"]
# (prev_stage, stage, share): 60% of the touched opportunities change stage, the rest is only updated
STAGE_MOVES = [
    ("lead", "qualified", 0.12),
    ("lead", "closed_lost", 0.04),
    ("qualified", "proposal", 0.10),
    ("qualified", "closed_lost", 0.05),
    ("proposal", "negotiation", 0.09),
    ("proposal", "closed_lost", 0.05),
    ("negotiation", "closed_won", 0.10),
    ("negotiation", "closed_lost", 0.05),
]
LOW_STOCK_SHARE = 0.12  # positions at or below their reorder point, every day


def labels(r: np.random.Generator, n: int, shares: dict[str, float]) -> np.ndarray:
    """``n`` shuffled labels in exact proportions (remainder to the first), so counts move only with volume."""
    names = list(shares)
    counts = [int(n * shares[k]) for k in names]
    counts[0] += n - sum(counts)
    return r.permutation(np.repeat(names, counts))


def gen_billing_invoices(ds: str, seed: int) -> pd.DataFrame:
    """Returns the invoices and credit notes issued on day ``ds``."""
    r = rng_for("billing", ds, seed=seed)
    n = n_rows("billing_invoices", ds, seed)
    day = pd.to_datetime(ds)
    doc_type = labels(r, n, {"invoice": 0.92, "credit_note": 0.08})
    status = labels(r, n, {"open": 0.75, "paid": 0.25})
    is_cn = doc_type == "credit_note"
    paid = (~is_cn) & (status == "paid")
    net = np.round(r.lognormal(6.5, 0.8, n), 2)
    rate = labels(r, n, {"0.1900": 0.7, "0.0700": 0.2, "0.0000": 0.1}).astype(float)
    vat = np.round(net * rate, 2)
    paid_date = [
        (day + pd.Timedelta(days=int(d))).strftime("%Y-%m-%d") if p else None
        for p, d in zip(paid, r.integers(0, 6, n), strict=True)
    ]
    return pd.DataFrame(
        {
            "doc_id": [f"{'cn' if c else 'inv'}-{ds}-{i:05d}" for i, c in enumerate(is_cn)],
            "doc_type": doc_type,
            "advertiser_id": [f"adv-{a:03d}" for a in r.integers(0, N_ADVERTISERS, n)],
            "issue_date": ds,
            "due_date": (day + pd.Timedelta(days=30)).strftime("%Y-%m-%d"),
            "net_amount_eur": np.where(is_cn, -net, net),
            "vat_rate": rate,
            "vat_eur": np.where(is_cn, -vat, vat),
            "currency": "EUR",
            "payment_status": np.where(is_cn, "applied", status),
            "paid_date": paid_date,
            "payment_method": r.choice(["sepa", "card", "wire"], n, p=[0.5, 0.3, 0.2]),
            "sales_region": r.choice(["DACH", "FR", "BENELUX", "IBERIA", "NORDICS"], n),
        }
    )


def gen_crm_opportunities(ds: str, seed: int) -> pd.DataFrame:
    """Returns the CRM opportunities updated on day ``ds``."""
    r = rng_for("crm", ds, seed=seed)
    n = n_rows("crm_opportunities", ds, seed)
    day = pd.to_datetime(ds)
    moves = [(p, s) for p, s, share in STAGE_MOVES for _ in range(int(n * share))]
    still = n - len(moves)  # updated without a stage change
    same = r.choice(STAGES, still)
    pairs = moves + list(zip(same, same, strict=True))
    pairs = [pairs[i] for i in r.permutation(len(pairs))]
    amounts = np.round(r.lognormal(8.5, 0.9, n), 2)
    return pd.DataFrame(
        {
            "opp_id": [f"opp-{k:05d}" for k in r.choice(N_OPPS, n, replace=False)],
            "advertiser_id": [f"adv-{a:03d}" for a in r.integers(0, N_ADVERTISERS, n)],
            "owner_rep": [f"rep-{k:02d}" for k in r.integers(1, N_REPS + 1, n)],
            "stage": [p[1] for p in pairs],
            "prev_stage": [p[0] for p in pairs],
            "amount_eur": amounts,
            "created_date": (day - pd.to_timedelta(r.integers(1, 90, n), unit="D")).strftime("%Y-%m-%d"),
            "expected_close_date": (day + pd.to_timedelta(r.integers(7, 120, n), unit="D")).strftime("%Y-%m-%d"),
            "lead_source": r.choice(["inbound", "outbound", "partner", "event"], n, p=[0.4, 0.3, 0.2, 0.1]),
            "updated_at": event_times(r, ds, n),
        }
    )


def gen_stock_levels(ds: str, seed: int) -> pd.DataFrame:
    """Returns the stock snapshot of day ``ds``: one row per sku and warehouse."""
    base = rng_for("stock-base", seed=seed)
    skus = [f"sku-{i:04d}" for i in range(N_SKUS)]
    category = [SKU_CATEGORIES[i % len(SKU_CATEGORIES)] for i in range(N_SKUS)]
    cost = np.round(base.uniform(0.8, 120, N_SKUS), 4)
    reorder = base.integers(20, 200, (N_SKUS, N_WAREHOUSES))
    r = rng_for("stock", ds, seed=seed)
    n = N_SKUS * N_WAREHOUSES
    low = np.zeros(n, dtype=bool)
    low[r.permutation(n)[: int(n * LOW_STOCK_SHARE)]] = True
    reserved = r.integers(0, 15, n)
    reorder_flat = reorder.reshape(-1)
    on_hand = np.where(
        low,
        np.maximum(reserved, 0) + (reorder_flat * r.uniform(0, 0.9, n)).astype(int),
        reserved + reorder_flat + 1 + r.integers(1, 400, n),
    )
    return pd.DataFrame(
        {
            "sku": np.repeat(skus, N_WAREHOUSES),
            "warehouse_id": [f"wh-{w:02d}" for w in np.tile(np.arange(N_WAREHOUSES), N_SKUS)],
            "category": np.repeat(category, N_WAREHOUSES),
            "qty_on_hand": on_hand,
            "qty_reserved": reserved,
            "reorder_point": reorder_flat,
            "unit_cost_eur": np.repeat(cost, N_WAREHOUSES),
            "snapshot_time": pd.to_datetime(ds) + pd.Timedelta(hours=2),
        }
    )


def gen_purchase_orders(ds: str, seed: int) -> pd.DataFrame:
    """Returns the purchase order lines of day ``ds``."""
    r = rng_for("po", ds, seed=seed)
    n = n_rows("purchase_orders", ds, seed)
    day = pd.to_datetime(ds)
    status = labels(r, n, {"open": 0.5, "partial": 0.2, "received": 0.3})
    ordered = r.integers(10, 500, n)
    received = np.where(
        status == "received",
        ordered,
        np.where(status == "partial", (ordered * r.uniform(0.2, 0.8, n)).astype(int), 0),
    )
    po = r.integers(0, max(n // 4, 1), n)
    return pd.DataFrame(
        {
            "po_line_id": [f"pol-{ds}-{i:05d}" for i in range(n)],
            "po_id": [f"po-{ds}-{k:04d}" for k in po],
            "supplier_id": [f"sup-{k:03d}" for k in r.integers(0, N_SUPPLIERS, n)],
            "sku": [f"sku-{k:04d}" for k in r.integers(0, N_SKUS, n)],
            "warehouse_id": [f"wh-{k:02d}" for k in r.integers(0, N_WAREHOUSES, n)],
            "qty_ordered": ordered,
            "qty_received": received,
            "unit_cost_eur": np.round(r.uniform(0.5, 100, n), 4),
            "order_date": ds,
            "expected_date": (day + pd.to_timedelta(r.integers(5, 30, n), unit="D")).strftime("%Y-%m-%d"),
            "status": status,
            "buyer": [f"buyer-{k:02d}" for k in r.integers(1, 7, n)],
        }
    )


def gen_email_events(ds: str, seed: int) -> pd.DataFrame:
    """Returns the marketing email events of day ``ds``."""
    master = rng_for("email-master", seed=seed)
    em_adv = master.integers(0, N_ADVERTISERS, N_EMAIL_CAMPAIGNS)
    em_cmp = master.integers(0, N_CAMPAIGNS, N_EMAIL_CAMPAIGNS)
    r = rng_for("email", ds, seed=seed)
    n = n_rows("email_events", ds, seed)
    em = r.integers(0, N_EMAIL_CAMPAIGNS, n)
    return pd.DataFrame(
        {
            "event_id": [f"evt-{ds}-{i:06d}" for i in range(n)],
            "email_campaign_id": [f"em-{k:03d}" for k in em],
            "contact_id": [f"ct-{k:05d}" for k in r.integers(0, N_CONTACTS, n)],
            "advertiser_id": [f"adv-{a:03d}" for a in em_adv[em]],
            "ad_campaign_id": [f"cmp-{c:04d}" for c in em_cmp[em]],
            "event_type": labels(
                r, n, {"sent": 0.55, "open": 0.28, "click": 0.10, "bounce": 0.04, "unsubscribe": 0.03}
            ),
            "event_time": event_times(r, ds, n),
            "segment": r.choice(["smb", "mid_market", "enterprise"], n, p=[0.5, 0.35, 0.15]),
            "country": r.choice(COUNTRIES, n),
            "device": r.choice(DEVICES, n),
        }
    )


GENERATORS: dict[str, Callable[[str, int], pd.DataFrame]] = {
    "click_events": gen_clicks,
    "impression_events": gen_impressions,
    "campaign_snapshots": gen_campaign_snapshots,
    "billing_invoices": gen_billing_invoices,
    "crm_opportunities": gen_crm_opportunities,
    "stock_levels": gen_stock_levels,
    "purchase_orders": gen_purchase_orders,
    "email_events": gen_email_events,
}


def s3_client() -> BaseClient:
    """Returns an S3 client of MinIO."""
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.environ.get("MINIO_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key=os.environ.get("MINIO_SECRET_KEY", "minioadmin"),
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def corrupt(df: pd.DataFrame, ds: str, seed: int) -> pd.DataFrame:
    """Returns ``df`` with ``daily_budget_eur`` as strings, some of them "N/A" (not loadable as numbers)."""
    df = df.copy()
    na = rng_for("corrupt", ds, seed=seed).random(len(df)) < CORRUPT_SHARE
    na[0] = True
    df["daily_budget_eur"] = [("N/A" if x else f"{v:.2f}") for x, v in zip(na, df["daily_budget_eur"], strict=True)]
    return df


def vat_included(df: pd.DataFrame) -> pd.DataFrame:
    """Returns ``df`` with ``net_amount_eur`` holding the gross amount (net + VAT); ``vat_eur`` stays right."""
    df = df.copy()
    df["net_amount_eur"] = (df["net_amount_eur"] + df["vat_eur"]).round(2)
    return df


def resend(df: pd.DataFrame, ds: str, fraction: float, seed: int) -> pd.DataFrame:
    """Returns ``df`` plus the evening resend of one email campaign to ``fraction`` of the recipients who did not open.

    The resends are new ``sent`` events (new ids, sent at ``RESEND_HOUR``) for recipients first sent to before then.
    """
    r = rng_for("resend", ds, seed=seed)
    campaign = r.choice(sorted(df["email_campaign_id"].unique()))
    events = df[df["email_campaign_id"] == campaign]
    batch_time = pd.to_datetime(ds) + pd.Timedelta(hours=RESEND_HOUR)
    openers = set(events.loc[events["event_type"].isin(["open", "click"]), "contact_id"])
    first = events[(events["event_type"] == "sent") & (events["event_time"] < batch_time)]
    first = first[~first["contact_id"].isin(openers)].drop_duplicates("contact_id")
    again = first[r.random(len(first)) < fraction].copy()
    again["event_id"] = [f"evt-{ds}-{i:06d}" for i in range(len(df), len(df) + len(again))]
    again["event_time"] = batch_time + pd.to_timedelta(r.integers(0, RESEND_SPREAD_SECONDS, len(again)), unit="s")
    log.info("resend: %s sent again to %d recipients", campaign, len(again))
    return pd.concat([df, again], ignore_index=True)


def parts(df: pd.DataFrame, source: str) -> Iterable[tuple[int, pd.DataFrame]]:
    """Splits ``df`` into the numbered parts the partner delivers for ``source``."""
    bounds = np.linspace(0, len(df), VOLUME[source][1] + 1).astype(int)
    for number, (start, end) in enumerate(itertools.pairwise(bounds)):
        yield number, df.iloc[start:end]


def put_parquet(s3: BaseClient, key: str, part: pd.DataFrame, *, copies: tuple[str, ...] = ("",)) -> None:
    """Writes ``part`` as parquet at ``key`` (and at ``key`` + suffix for every other suffix in ``copies``)."""
    buffer = io.BytesIO()
    part.to_parquet(buffer, index=False)
    for suffix in copies:
        target = key.removesuffix(".parquet") + suffix + ".parquet"
        s3.put_object(Bucket=BUCKET, Key=target, Body=buffer.getvalue())
        log.info("wrote s3://%s/%s (%d rows)", BUCKET, target, len(part))


def deliver_late(ds: str, sources: list[str], seed: int = 0) -> None:
    """Writes the parts withheld by fault ``late`` (the partner's delayed upload), without touching the others."""
    s3 = s3_client()
    for source in sources:
        for number, part in parts(GENERATORS[source](ds, seed), source):
            if number > 0:
                put_parquet(s3, f"{source}/{ds}/part-{number:04d}.parquet", part)


def apply_fault(df: pd.DataFrame, source: str, ds: str, fault: str | None, seed: int) -> pd.DataFrame:
    """Returns the rows the partner delivers for ``source`` under ``fault`` (row-level faults only)."""
    if fault is None:
        return df
    kind, _, fraction = fault.partition(":")
    match kind:
        case "partial":  # looks like a normal drop
            df = df[rng_for("partial", source, ds, seed=seed).random(len(df)) < float(fraction)]
            log.info("partner fault partial: %s keeps %d rows", source, len(df))
        case "paused":  # a legitimate business change: the partner pauses a share of the campaigns
            pause = rng_for("paused", source, ds, seed=seed).random(len(df)) < float(fraction)
            df = df.copy()
            df.loc[pause, "status"] = "paused"
        case "corrupt":
            df = corrupt(df, ds, seed)
            log.warning("partner fault corrupt: %s has unparseable values", source)
        case "vat_included":  # a release of the billing export writes gross amounts in the net column
            df = vat_included(df)
        case "resend":  # a legitimate second send, not a duplicate: new event ids, a later time
            df = resend(df, ds, float(fraction), seed)
        case "upper_ids":  # a new export format: same campaigns, identifiers in upper case
            df = df.assign(campaign_id=df["campaign_id"].str.upper())
        case "duplicate" | "late":  # file-level faults, applied by drop()
            pass
        case _:
            raise ValueError(f"unknown fault {fault!r}")
    return df


def drop(
    ds: str, *, skip: Iterable[str] = (), seed: int = 0, faults: dict[str, str] | None = None, group: str = "platform"
) -> None:
    """Writes the drops of ``group`` for ``ds``, replacing earlier drops of the day, with the given faults."""
    faults = faults or {}
    s3 = s3_client()
    if BUCKET not in [bucket["Name"] for bucket in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(Bucket=BUCKET)
    for source in GROUPS[group]:
        prefix = f"{source}/{ds}/"
        for obj in s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix).get("Contents", []):
            s3.delete_object(Bucket=BUCKET, Key=obj["Key"])  # idempotent re-drop, a skipped source included
        if source in skip:
            log.warning("partner skips %s for %s: nothing delivered", source, ds)
            continue
        fault = faults.get(source)
        df = apply_fault(GENERATORS[source](ds, seed), source, ds, fault, seed)
        for number, part in parts(df, source):
            if fault == "late" and number > 0:  # delayed upload: delivered later by deliver_late()
                continue
            # duplicate: the partner re-delivers the same file under another name
            copies = ("", "-resend") if fault == "duplicate" else ("",)
            put_parquet(s3, f"{prefix}part-{number:04d}.parquet", part, copies=copies)


def parse_fault(value: str) -> tuple[str, str]:
    """Parses ``SOURCE=KIND``; KIND is one of ``FIXED_FAULTS`` or ``FRACTION_FAULTS``:F with 0 < F <= 1."""
    source, _, kind = value.partition("=")
    name, _, fraction = kind.partition(":")
    try:
        valid = source in SOURCES and (kind in FIXED_FAULTS or (name in FRACTION_FAULTS and 0 < float(fraction) <= 1))
    except ValueError:
        valid = False
    if not valid:
        kinds = "|".join([*sorted(FIXED_FAULTS), *(f"{k}:F" for k in sorted(FRACTION_FAULTS))])
        raise argparse.ArgumentTypeError(f"expected SOURCE={kinds} with a known source, got {value!r}")
    if source not in FAULT_SOURCES.get(name, {source}):
        raise argparse.ArgumentTypeError(
            f"fault {name} applies to {', '.join(sorted(FAULT_SOURCES[name]))}, not to {source} (got {value!r})"
        )
    return source, kind


def main() -> None:
    """Parses the command line and writes the drops (or the late parts)."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--ds", required=True, help="day of the drop, YYYY-MM-DD")
    parser.add_argument("--skip", action="append", default=[], choices=SOURCES, help="a source not delivered")
    parser.add_argument(
        "--fault",
        action="append",
        default=[],
        type=parse_fault,
        metavar="SOURCE=KIND",
        help=f"KIND: {'|'.join(sorted(FIXED_FAULTS))} or {'|'.join(sorted(FRACTION_FAULTS))}:F",
    )
    parser.add_argument("--deliver-late", action="append", default=[], choices=SOURCES, help="upload withheld parts")
    parser.add_argument("--group", choices=list(GROUPS), default="platform", help="sources to drop (one group per DAG)")
    parser.add_argument("--seed", type=int, default=0)
    args = parser.parse_args()
    if outside := {source for source, _ in args.fault} - set(GROUPS[args.group]):
        parser.error(f"--fault on {', '.join(sorted(outside))}, not in group {args.group}")
    if args.deliver_late:
        deliver_late(args.ds, args.deliver_late, args.seed)
    else:
        faults = dict(args.fault)
        drop(args.ds, skip=args.skip, seed=args.seed, faults=faults, group=args.group)


if __name__ == "__main__":
    main()
