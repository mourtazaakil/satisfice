"""Read-only clients of the three services a live platform is read from: DataHub, Airflow and the warehouse."""

from __future__ import annotations

import base64
import json
import logging
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from http import HTTPStatus
from importlib.resources import files
from typing import Any, Final

import psycopg
from psycopg import sql

from satisfice.model import Criticality, Dataset

HTTP_TIMEOUT_SECONDS: Final = 30
HTTP_ATTEMPTS: Final = 4
"""A platform under the load of concurrent agents drops connections now and then: retry before failing."""
HTTP_RETRY_SECONDS: Final = 2
"""Pause before the second attempt; it grows linearly with each further attempt."""
TRANSIENT_HTTP_STATUSES: Final = frozenset({408, 429})
"""Client errors worth retrying: the request timed out, or the server asks to slow down. Other 4xx are final."""

DATASET_URN: Final = re.compile(r"^urn:li:dataset:\(urn:li:dataPlatform:\w+,(?:\w+\.)?(\w+\.\w+),\w+\)$")
"""URN of a dataset; captures its name, ``<schema>.<table>``, without the database."""
DATA_JOB_URN: Final = re.compile(r"^urn:li:dataJob:\(urn:li:dataFlow:\(airflow,([^,]+),[^)]+\),(.+)\)$")
"""URN of an Airflow task; captures its DAG and its task identifier."""
CRITICALITY_TAG: Final = "urn:li:tag:criticality:"
DOWNSTREAM_OF: Final = "DownstreamOf"
MAX_DATASETS: Final = 1000
"""Largest catalog read, in one search: an order of magnitude above the datasets of the demo platform."""
CATALOG_QUERY: Final = files(__name__).joinpath("catalog.graphql").read_text(encoding="utf-8")

LOGGER: Final = logging.getLogger(__name__)

SUCCESS: Final = "success"
FAILED: Final = "failed"
NOT_RUN_STATES: Final = frozenset({"upstream_failed", "skipped", "removed"})
"""States of a task that Airflow did not start."""
PAGE_SIZE: Final = 100
"""Items per page of a list: the default maximum page size of the Airflow API."""
LOAD_COLUMNS: Final = ("ds", "_loaded_at", "_source_file")
"""Columns the platform writes on every load, whatever the data: left out when rows are compared across days."""
UNCHANGED_SHARES_QUERY: Final = """\
WITH hashed AS (
    SELECT ds, md5((to_jsonb(t) - {load_columns}::text[])::text) AS row_hash
    FROM {table} AS t WHERE ds BETWEEN %(first)s AND %(last)s
), days AS (
    SELECT ds, lag(ds) OVER (ORDER BY ds) AS previous FROM (SELECT DISTINCT ds FROM hashed) AS d
)
SELECT h.ds, count(p.row_hash)::float / count(*)
FROM hashed AS h
JOIN days AS d ON d.ds = h.ds
LEFT JOIN (SELECT DISTINCT ds, row_hash FROM hashed) AS p ON p.ds = d.previous AND p.row_hash = h.row_hash
WHERE d.previous IS NOT NULL
GROUP BY h.ds"""
"""Share of the rows of each partition with a twin in the previous one: a hash join, linear in the rows read."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Catalog:
    """The datasets of a platform and their lineage.

    Attributes:
        datasets: Datasets by name. The job of a dataset is the Airflow task that produces it, or an empty string if
            no configured DAG does.
        upstream: Names of the catalogued datasets each dataset is computed from, directly, sorted.
        dags: DAG that produces each dataset, for the datasets a configured DAG produces.
    """

    datasets: Mapping[str, Dataset]
    upstream: Mapping[str, tuple[str, ...]]
    dags: Mapping[str, str]


@dataclass(frozen=True, slots=True, kw_only=True)
class TaskInstance:
    """The latest attempt of one task of one DAG run; Airflow keeps the state and times of the latest attempt only."""

    task_id: str
    state: str | None
    tries: int
    started_at: datetime | None
    ended_at: datetime | None


class DataHub:
    """A client of the DataHub GraphQL API."""

    def __init__(self, url: str) -> None:
        self._url = url.rstrip("/")

    def catalog(self, platform: str, dags: Sequence[str]) -> Catalog:
        """Returns the datasets of a DataHub platform, such as ``urn:li:dataPlatform:dbt``.

        Args:
            platform: URN of the DataHub platform whose datasets form the catalog.
            dags: DAGs that run the platform, in order of preference when several of them produce the same dataset.
        """
        answer = self._graphql(CATALOG_QUERY, {"platform": platform, "count": MAX_DATASETS})
        datasets: dict[str, Dataset] = {}
        upstream: dict[str, tuple[str, ...]] = {}
        producers: dict[str, str] = {}
        for result in answer["searchAcrossEntities"]["searchResults"]:
            entity = result["entity"]
            name = _dataset_name(entity["urn"])
            if name is None:
                continue
            relationships = entity["upstream"]["relationships"]
            tasks = sorted(
                (dags.index(match.group(1)), match.group(1), match.group(2))
                for relationship in relationships
                if (match := DATA_JOB_URN.match(relationship["entity"]["urn"])) and match.group(1) in dags
            )
            if tasks:
                producers[name] = tasks[0][1]
            datasets[name] = _dataset(name, entity, job=tasks[0][2] if tasks else "")
            upstream[name] = tuple(
                sorted(
                    {
                        parent
                        for relationship in relationships
                        if relationship["type"] == DOWNSTREAM_OF
                        and (parent := _dataset_name(relationship["entity"]["urn"]))
                    }
                )
            )
        return Catalog(
            datasets=datasets,
            upstream={name: tuple(p for p in parents if p in datasets) for name, parents in upstream.items()},
            dags=producers,
        )

    def _graphql(self, query: str, variables: Mapping[str, Any]) -> dict[str, Any]:
        request = urllib.request.Request(
            f"{self._url}/api/graphql",
            data=json.dumps({"query": query, "variables": variables}).encode(),
            headers={"Content-Type": "application/json"},
        )
        answer: dict[str, Any] = json.loads(_read(request))
        if answer.get("errors"):
            raise RuntimeError(f"DataHub GraphQL error: {answer['errors']}")
        data: dict[str, Any] = answer["data"]
        return data


class Airflow:
    """A client of the Airflow REST API (v1, Airflow 2), with basic authentication."""

    def __init__(self, url: str, *, user: str, password: str) -> None:
        self._url = url.rstrip("/")
        self._authorization = "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()

    def dag_runs(self, dag: str) -> dict[date, str]:
        """Returns the identifiers of the finished runs of a DAG, by logical day."""
        runs = self._pages(f"/api/v1/dags/{dag}/dagRuns", "dag_runs")
        return {
            _instant(run["logical_date"]).date(): run["dag_run_id"] for run in runs if run["state"] in {SUCCESS, FAILED}
        }

    def task_instances(self, dag: str, dag_run: str) -> dict[str, TaskInstance]:
        """Returns the task instances of a DAG run, by task identifier."""
        path = f"/api/v1/dags/{dag}/dagRuns/{_quote(dag_run)}/taskInstances"
        return {
            task["task_id"]: TaskInstance(
                task_id=task["task_id"],
                state=task["state"],
                tries=int(task["try_number"]) or 1,
                started_at=_instant(task["start_date"]) if task["start_date"] else None,
                ended_at=_instant(task["end_date"]) if task["end_date"] else None,
            )
            for task in self._pages(path, "task_instances")
        }

    def log(self, dag: str, dag_run: str, task_id: str, attempt: int) -> str:
        """Returns the full log of one attempt of a task."""
        path = f"/api/v1/dags/{dag}/dagRuns/{_quote(dag_run)}/taskInstances/{_quote(task_id)}/logs/{attempt}"
        return self._get(f"{path}?full_content=true", accept="text/plain")

    def _pages(self, path: str, key: str) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        while True:
            answer = json.loads(self._get(f"{path}?limit={PAGE_SIZE}&offset={len(items)}"))
            items.extend(answer[key])
            if not answer[key] or len(items) >= answer["total_entries"]:
                return items

    def _get(self, path: str, *, accept: str = "application/json") -> str:
        return _read(
            urllib.request.Request(self._url + path, headers={"Authorization": self._authorization, "Accept": accept})
        )


def row_counts(dsn: str, names: Iterable[str]) -> dict[str, dict[date, int]]:
    """Returns the number of rows per ``ds`` of each warehouse table, ``<schema>.<table>``, in one connection.

    Raises:
        psycopg.Error: If the warehouse cannot be reached, or a table or its ``ds`` column does not exist.
    """
    counts: dict[str, dict[date, int]] = {}
    with psycopg.connect(dsn) as connection:
        for name in names:
            schema, table = name.split(".")
            query = sql.SQL("SELECT ds, count(*) FROM {}.{} GROUP BY ds").format(
                sql.Identifier(schema), sql.Identifier(table)
            )
            counts[name] = dict(connection.execute(query).fetchall())
    return counts


def unchanged_shares(dsn: str, name: str, first: date, last: date) -> dict[date, float]:
    """Returns the share of the rows of each partition of a table identical to a row of the previous partition.

    Partitions are those from ``first`` to ``last``; the previous partition is the latest earlier one in that range.
    The columns of :data:`LOAD_COLUMNS` are left out of the comparison.

    Raises:
        psycopg.Error: If the warehouse cannot be reached, or the table or its ``ds`` column does not exist.
    """
    schema, table = name.split(".")
    query = sql.SQL(UNCHANGED_SHARES_QUERY).format(
        table=sql.Identifier(schema, table), load_columns=sql.Literal(list(LOAD_COLUMNS))
    )
    with psycopg.connect(dsn) as connection:
        return dict(connection.execute(query, {"first": first, "last": last}).fetchall())


def _read(request: urllib.request.Request) -> str:
    """Returns the decoded body of the answer to a request, retrying when the connection or the server fails.

    Raises:
        urllib.error.HTTPError: At once for a final client error, such as 401 or 404.
        urllib.error.URLError: If the last attempt fails.
    """
    for attempt in range(1, HTTP_ATTEMPTS):
        try:
            return _read_once(request)
        except urllib.error.HTTPError as error:
            error.close()  # the error is also the answer: nobody reads its body, which holds the connection
            if error.code < HTTPStatus.INTERNAL_SERVER_ERROR and error.code not in TRANSIENT_HTTP_STATUSES:
                raise
            failure: Exception = error
        except (ConnectionError, urllib.error.URLError) as error:
            failure = error
        delay = HTTP_RETRY_SECONDS * attempt
        LOGGER.warning(
            "%s failed (%s), attempt %d of %d; retrying in %d s",
            request.full_url,
            failure,
            attempt,
            HTTP_ATTEMPTS,
            delay,
        )
        time.sleep(delay)
    return _read_once(request)


def _read_once(request: urllib.request.Request) -> str:
    with urllib.request.urlopen(request, timeout=HTTP_TIMEOUT_SECONDS) as response:
        body: str = response.read().decode()
    return body


def _dataset(name: str, entity: Mapping[str, Any], *, job: str) -> Dataset:
    tags = [t["tag"]["urn"] for t in (entity.get("tags") or {}).get("tags", [])]
    owners = [o["owner"] for o in (entity.get("ownership") or {}).get("owners", [])]
    return Dataset(
        name=name,
        owner=next((o.get("name") or o.get("username") or "" for o in owners), ""),
        criticality=next(
            (Criticality(tag.removeprefix(CRITICALITY_TAG)) for tag in tags if tag.startswith(CRITICALITY_TAG)),
            Criticality.MEDIUM,
        ),
        job=job,
    )


def _dataset_name(urn: str) -> str | None:
    match = DATASET_URN.match(urn)
    return match.group(1) if match else None


def _quote(segment: str) -> str:
    return urllib.parse.quote(segment, safe="")


def _instant(value: str) -> datetime:
    return datetime.fromisoformat(value).astimezone(UTC)
