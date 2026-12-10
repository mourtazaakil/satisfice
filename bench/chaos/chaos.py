#!/usr/bin/env python3
"""Plays benchmark days on the docker stack of infra/platform, injecting the faults of ``bench/scenarios.json``.

Runs on the host only, so no fault is visible from Airflow, DataHub or the DAG code. Each day: the partners drop their
files (``partner_drop.py``, in a throwaway container), environment faults are applied (object store outage, bad SQL
deploy), ``platform_daily`` runs, post-run actions happen (late upload, rollback), then ``domains_daily`` runs.

    python3 bench/chaos/chaos.py --list
    python3 bench/chaos/chaos.py --from 2026-11-30 --to 2026-12-17 [--dry-run]

Days without a scenario are healthy. Days are played in order: each is the history of the next for the row-count
tests. Needs the docker CLI; Airflow is reached at ``SATISFICE_AIRFLOW_URL`` (user ``SATISFICE_AIRFLOW_USER``,
password ``SATISFICE_AIRFLOW_PASSWORD``) and MinIO with ``MINIO_ROOT_USER`` and ``MINIO_ROOT_PASSWORD``, as in the
compose file of the stack; the defaults are those of the local stack.
"""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import json
import logging
import os
import subprocess
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from http import HTTPStatus
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
DIM_CAMPAIGNS = HERE.parent.parent / "infra" / "platform" / "dbt" / "models" / "core" / "dim_campaigns.sql"
STALE_DEPLOY = HERE / "dim_campaigns.stale_deploy.sql"
# ds -> {"name", "skip", "faults", "outage", "late_upload", "bad_deploy"}; see bench/README.md.
SCENARIOS: dict[str, dict[str, Any]] = {
    s["ds"]: {"name": name, **s["chaos"]}
    for name, s in json.loads((HERE.parent / "scenarios.json").read_text()).items()
}

AIRFLOW_URL = os.environ.get("SATISFICE_AIRFLOW_URL", "http://localhost:8081")
AIRFLOW_CREDENTIALS = (
    f"{os.environ.get('SATISFICE_AIRFLOW_USER', 'admin')}:{os.environ.get('SATISFICE_AIRFLOW_PASSWORD', 'admin')}"
)
IMAGE = "platform-airflow:local"  # built by infra/platform/docker-compose.yml; has the partner simulator's libraries
MINIO_CONTAINER = "platform-minio"
MINIO_ENDPOINT = f"http://{MINIO_CONTAINER}:9000"  # on the satisfice docker network, shared with the stack
NETWORK = "satisfice"
MINIO_HEALTH_URL = "http://localhost:9000/minio/health/live"
DAGS = ("platform_daily", "domains_daily")
GROUPS = ("platform", "domains")  # partner_drop.py --group: the sources of one DAG each, dropped in this order
# Sources of the domains group, as in partner_drop.GROUPS (which needs pandas, absent on the host); the others are
# of the platform group.
DOMAIN_SOURCES = frozenset({"billing_invoices", "crm_opportunities", "stock_levels", "purchase_orders", "email_events"})
FIRST_DAY = dt.date(2026, 11, 30)  # first day of the backfilled history: it has no previous day
LATE_DELAY_SECONDS = 90  # between the end of the platform run and the late upload: the data lands after the run
POLL_SECONDS = 5
HTTP_TIMEOUT_SECONDS = 60
RUN_TIMEOUT_SECONDS = 3600
OUTAGE_TIMEOUT_SECONDS = 180  # ingest tasks fail their first try within seconds of the trigger
MINIO_TIMEOUT_SECONDS = 60
PAGE_SIZE = 100  # task instances per Airflow REST page

log = logging.getLogger("chaos")
_opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))  # localhost: never through an HTTP proxy


def sh(*command: str, check: bool = True, env: dict[str, str] | None = None) -> None:
    """Runs a host command, logged (without ``env``, which may hold secrets), stdout discarded."""
    log.info("$ %s", " ".join(command))
    subprocess.run(command, check=check, stdout=subprocess.DEVNULL, env=None if env is None else os.environ | env)


def api(method: str, path: str, body: dict[str, Any] | None = None) -> Any:  # noqa: ANN401 (JSON of the API)
    """Calls the Airflow REST API; returns the decoded JSON, or None on 404."""
    request = urllib.request.Request(
        f"{AIRFLOW_URL}/api/v1{path}",
        method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={
            "Authorization": "Basic " + base64.b64encode(AIRFLOW_CREDENTIALS.encode()).decode(),
            "Content-Type": "application/json",
        },
    )
    try:
        with _opener.open(request, timeout=HTTP_TIMEOUT_SECONDS) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        if error.code == HTTPStatus.NOT_FOUND:
            return None
        raise RuntimeError(f"{method} {path}: {error.code} {error.read()[:300]!r}") from error


def run_id(ds: str) -> str:
    """Id of the run this script triggers for ``ds``."""
    return f"manual__{ds}"


def has_run(dag: str, ds: str) -> bool:
    """Whether ``dag`` has a run of logical day ``ds``, whatever its id (the backfill used other ids)."""
    midnight = f"{ds}T00:00:00%2B00:00"
    runs = api("GET", f"/dags/{dag}/dagRuns?execution_date_gte={midnight}&execution_date_lte={midnight}")
    return bool(runs["dag_runs"])


def trigger(dag: str, ds: str) -> None:
    """Unpauses ``dag`` and triggers its run of ``ds``."""
    api("PATCH", f"/dags/{dag}", {"is_paused": False})
    log.info("trigger %s for %s", dag, ds)
    api("POST", f"/dags/{dag}/dagRuns", {"dag_run_id": run_id(ds), "logical_date": f"{ds}T00:00:00+00:00"})


def wait_run(dag: str, ds: str) -> str:
    """Waits for the run of ``dag`` for ``ds``; returns its final state."""
    deadline = time.monotonic() + RUN_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        run = api("GET", f"/dags/{dag}/dagRuns/{run_id(ds)}")
        if run and run["state"] in ("success", "failed"):
            log.info("%s %s: %s", dag, ds, run["state"])
            return str(run["state"])
        time.sleep(POLL_SECONDS)
    raise TimeoutError(f"{dag} {ds} did not finish in {RUN_TIMEOUT_SECONDS} s")


def task_instances(dag: str, ds: str) -> list[dict[str, Any]]:
    """Every task instance of the run of ``dag`` for ``ds``."""
    instances: list[dict[str, Any]] = []
    while True:
        page = api("GET", f"/dags/{dag}/dagRuns/{run_id(ds)}/taskInstances?limit={PAGE_SIZE}&offset={len(instances)}")
        instances += page["task_instances"]
        if not page["task_instances"] or len(instances) >= page["total_entries"]:
            return instances


def partner(*args: str) -> None:
    """Runs ``partner_drop.py`` in a throwaway container on the network of the stack, with the MinIO credentials."""
    credentials = {
        "MINIO_ACCESS_KEY": os.environ.get("MINIO_ROOT_USER", "minioadmin"),
        "MINIO_SECRET_KEY": os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin"),
    }
    sh(
        *("docker", "run", "--rm", "--network", NETWORK, "-e", f"MINIO_ENDPOINT={MINIO_ENDPOINT}"),
        *("-e", "MINIO_ACCESS_KEY", "-e", "MINIO_SECRET_KEY"),  # values from the environment, never logged
        *("-v", f"{HERE}:/chaos:ro", "--entrypoint", "python", IMAGE, "/chaos/partner_drop.py", *args),
        env=credentials,
    )


def drop_args(ds: str, day: dict[str, Any], group: str) -> list[str]:
    """``partner_drop.py`` arguments of the ``group`` drop of ``ds``, with the skips and faults on its sources."""

    def in_group(source: str) -> bool:
        return (source in DOMAIN_SOURCES) == (group == "domains")

    args = ["--ds", ds, "--group", group]
    for source in filter(in_group, day.get("skip", [])):
        args += ["--skip", source]
    for source, fault in day.get("faults", {}).items():
        if in_group(source):
            args += ["--fault", f"{source}={fault}"]
    return args


def drop_partners(ds: str, day: dict[str, Any]) -> None:
    """Has the partners of every group drop their files of ``ds``, with the skips and faults of ``day``."""
    for group in GROUPS:
        partner(*drop_args(ds, day, group))


def wait_until(condition: Callable[[], bool], timeout: float, interval: float, what: str) -> None:
    """Polls ``condition`` every ``interval`` s; raises TimeoutError after ``timeout`` s."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(interval)
    raise TimeoutError(f"{what} (waited {timeout} s)")


def minio_live() -> bool:
    """Whether MinIO answers its liveness probe."""
    try:
        with _opener.open(MINIO_HEALTH_URL, timeout=3) as response:
            return bool(response.status == HTTPStatus.OK)
    except OSError:
        return False


def end_outage_when_retrying(ds: str) -> bool:
    """Restarts MinIO once every ingest task awaits its retry; returns whether it did."""
    ingests = [t for t in task_instances("platform_daily", ds) if t["task_id"].startswith("ingest_raw_")]
    if not ingests or any(t["state"] != "up_for_retry" for t in ingests):
        return False
    sh("docker", "start", MINIO_CONTAINER)
    wait_until(minio_live, MINIO_TIMEOUT_SECONDS, 1, "MinIO did not come back")
    return True


def previous_day_played(ds: str) -> bool:
    """Whether both DAGs have a run of the day before ``ds`` (always true for the first day)."""
    previous = dt.date.fromisoformat(ds) - dt.timedelta(days=1)
    return previous < FIRST_DAY or all(has_run(dag, previous.isoformat()) for dag in DAGS)


def play(ds: str, late_delay: float, *, dry_run: bool) -> None:
    """Plays day ``ds``: partner drops, faults, both DAG runs; with ``dry_run``, only logs the plan."""
    day = SCENARIOS.get(ds, {})
    log.info("=== %s %s %s", ds, day.get("name", "healthy"), json.dumps({k: v for k, v in day.items() if k != "name"}))
    if dry_run:
        log.info("plan: partner_drop.py %s", ", then ".join(" ".join(drop_args(ds, day, group)) for group in GROUPS))
        return
    if not previous_day_played(ds):
        raise SystemExit(f"{ds}: the previous day has no run in both DAGs; days are played in order")
    for dag in DAGS:
        if has_run(dag, ds):
            raise SystemExit(f"{ds}: {dag} already has a run for this day; purge it first")
    drop_partners(ds, day)

    original_sql = DIM_CAMPAIGNS.read_text()
    outage = False
    try:
        if day.get("bad_deploy"):
            log.info("deploy dim_campaigns.sql (bad version)")
            DIM_CAMPAIGNS.write_text(STALE_DEPLOY.read_text())
        if day.get("outage"):
            sh("docker", "stop", "-t", "2", MINIO_CONTAINER)
            outage = True
        trigger("platform_daily", ds)
        if outage:
            wait_until(
                lambda: end_outage_when_retrying(ds),
                OUTAGE_TIMEOUT_SECONDS,
                2,
                "ingest tasks never reached up_for_retry during the outage",
            )
            outage = False
        wait_run("platform_daily", ds)
    finally:
        if outage:
            sh("docker", "start", MINIO_CONTAINER, check=False)
        if DIM_CAMPAIGNS.read_text() != original_sql:
            log.info("roll back dim_campaigns.sql")
            DIM_CAMPAIGNS.write_text(original_sql)

    if sources := day.get("late_upload"):
        log.info("the partner uploads the late parts in %s s", late_delay)
        time.sleep(late_delay)
        for source in sources:
            partner("--ds", ds, "--deliver-late", source)
    trigger("domains_daily", ds)
    wait_run("domains_daily", ds)


def main() -> None:
    """Plays the days given on the command line, or lists the scenarios."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    date = dt.date.fromisoformat
    parser.add_argument("--ds", action="append", default=[], type=date, help="a day to play, YYYY-MM-DD (repeatable)")
    parser.add_argument("--from", dest="start", type=date, help="first day of a range, YYYY-MM-DD")
    parser.add_argument("--to", dest="end", type=date, help="last day of a range (default: --from)")
    parser.add_argument("--late-delay", type=float, default=LATE_DELAY_SECONDS, help="seconds before a late upload")
    parser.add_argument("--dry-run", action="store_true", help="print the plan, change nothing")
    parser.add_argument("--list", action="store_true", help="print the scenario table and exit")
    args = parser.parse_args()
    if args.list:
        for ds, day in SCENARIOS.items():
            print(ds, json.dumps(day))
        return
    if args.end and not args.start:
        parser.error("--to needs --from")
    days = [ds.isoformat() for ds in args.ds]
    if args.start:
        first, last = args.start, args.end or args.start
        days += [(first + dt.timedelta(days=n)).isoformat() for n in range((last - first).days + 1)]
    if not days:
        parser.error("give --ds or --from/--to")
    for ds in days:
        play(ds, args.late_delay, dry_run=args.dry_run)


if __name__ == "__main__":
    main()
