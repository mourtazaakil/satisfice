"""The live adapter on fake DataHub, Airflow and warehouse answers: lineage across DAGs, paging, as_of, retries."""

from __future__ import annotations

import io
import json
import urllib.error
import urllib.request
from datetime import date, timedelta
from typing import Any

import psycopg
import pytest

from satisfice.live import LiveBackend, LiveConfig, _backend, _sources
from satisfice.model import RunStatus

DAY_1, DAY_2 = date(2026, 12, 1), date(2026, 12, 2)


def _urn(table: str, platform: str = "dbt") -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:{platform},warehouse.{table},PROD)"


def _job(dag: str, task: str) -> str:
    return f"urn:li:dataJob:(urn:li:dataFlow:(airflow,{dag},prod),{task})"


def _entity(table: str, *, job: str, parents: tuple[str, ...] = ()) -> dict[str, Any]:
    relationships = [{"type": "Produces", "entity": {"urn": job}}]
    relationships += [{"type": "DownstreamOf", "entity": {"urn": _urn(parent)}} for parent in parents]
    return {
        "entity": {
            "urn": _urn(table),
            "tags": {"tags": []},
            "ownership": {"owners": []},
            "upstream": {"relationships": relationships},
        }
    }


CATALOG = {
    "searchAcrossEntities": {
        "searchResults": [
            _entity("core.fact_clicks", job=_job("platform_daily", "dbt.fact_clicks.run")),
            _entity(
                "staging.mkt_click_activity",
                job=_job("domains_daily", "dbt.mkt_click_activity.run"),
                parents=("core.fact_clicks",),
            ),
            _entity("raw.unknown", job=_job("other_dag", "task")),
        ]
    }
}


def _task(task_id: str, state: str) -> dict[str, Any]:
    return {
        "task_id": task_id,
        "state": state,
        "try_number": 1,
        "start_date": "2026-12-09T01:00:00+00:00",
        "end_date": "2026-12-09T01:05:00+00:00",
    }


def _run(day: date, dag_run: str) -> dict[str, Any]:
    return {"logical_date": f"{day}T00:00:00+00:00", "dag_run_id": dag_run, "state": "success"}


def _fake_airflow(path: str) -> str:
    """A fake Airflow: platform_daily ran on both days, domains_daily on the first, with 121 tasks over three pages."""
    route, _, query = path.partition("?")
    offset = int(dict(part.split("=") for part in query.split("&")).get("offset", 0)) if query else 0
    if route == "/api/v1/dags/platform_daily/dagRuns":
        runs = [_run(DAY_1, "manual__1"), _run(DAY_2, "manual__2")]
    elif route == "/api/v1/dags/domains_daily/dagRuns":
        runs = [_run(DAY_1, "manual__1")]  # same run id as in platform_daily
    elif route.endswith("/taskInstances"):
        dag = route.split("/")[4]
        padding = [_task(f"pad{i}", "success") for i in range(120)]
        if dag == "domains_daily":  # the task of the dataset is on the third page
            tasks = [*padding, _task("dbt.mkt_click_activity.run", "failed")]
        else:
            tasks = [_task("dbt.fact_clicks.run", "success"), _task("dbt.fact_clicks.test", "failed"), *padding]
        page = tasks[offset : offset + _sources.PAGE_SIZE]
        return json.dumps({"task_instances": page, "total_entries": len(tasks)})
    else:
        return f"log of {path}"
    return json.dumps({"dag_runs": runs, "total_entries": len(runs)})


class _Connection:
    params: list[dict[str, object]] = []  # noqa: RUF012 (shared on purpose: one connection per query)

    def __enter__(self) -> _Connection:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def execute(self, query: object, params: dict[str, object] | None = None) -> _Connection:
        self._table = repr(query)
        _Connection.params.append(params or {})
        return self

    def fetchall(self) -> list[tuple[date, int]]:
        return [(DAY_2, 5)] if "'unknown'" in self._table else [(DAY_1, 10), (DAY_2, 20)]


class _Response(io.BytesIO):
    def __enter__(self) -> _Response:
        return self


def _urlopen(request: urllib.request.Request, **_: object) -> _Response:
    """Routes a request to the fake DataHub or the fake Airflow."""
    if request.full_url.endswith("/api/graphql"):
        return _Response(json.dumps({"data": CATALOG}).encode())
    assert request.get_header("Authorization", "").startswith("Basic ")
    return _Response(_fake_airflow(request.full_url.removeprefix(LiveConfig().airflow_url)).encode())


@pytest.fixture
def platform(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(urllib.request, "urlopen", _urlopen)
    monkeypatch.setattr(psycopg, "connect", lambda *_, **__: _Connection())


@pytest.fixture
def backend(platform: None) -> LiveBackend:
    return LiveBackend(LiveConfig(as_of=DAY_1))


def test_datasets_of_every_dag_are_in_the_catalog(backend: LiveBackend) -> None:
    assert set(backend.datasets) == {"core.fact_clicks", "staging.mkt_click_activity", "raw.unknown"}
    assert backend.dataset("staging.mkt_click_activity").job == "dbt.mkt_click_activity.run"
    assert backend.dataset("raw.unknown").job == ""  # produced by a DAG that is not configured
    assert backend.upstream("staging.mkt_click_activity") == ("core.fact_clicks",)  # lineage crosses the DAGs
    assert backend.downstream("core.fact_clicks") == ("staging.mkt_click_activity",)


def test_runs_are_looked_up_in_the_dag_that_produces_the_dataset(backend: LiveBackend) -> None:
    (platform_run,) = backend.runs_for("core.fact_clicks", DAY_1)
    (domains_run,) = backend.runs_for("staging.mkt_click_activity", DAY_1)
    assert platform_run.id != domains_run.id  # both DAGs have a run called manual__1
    assert platform_run.status is RunStatus.SUCCEEDED
    assert domains_run.status is RunStatus.FAILED
    assert backend.output(platform_run.id) == "core.fact_clicks"
    assert backend.output(domains_run.id) == "staging.mkt_click_activity"
    assert backend.log(domains_run.id).startswith("log of /api/v1/dags/domains_daily/dagRuns/manual__1/")
    assert backend.runs_for("raw.unknown", DAY_1) == ()


def test_as_of_hides_later_days_in_every_dag(backend: LiveBackend) -> None:
    assert backend.latest_ds == DAY_1
    assert [p.ds for p in backend.partitions("core.fact_clicks")] == [DAY_1]
    assert backend.runs_for("core.fact_clicks", DAY_2) == ()
    assert [r.status.value for r in backend.assertion_results("core.fact_clicks")] == ["failed"]


def test_tasks_beyond_the_first_page_are_read(backend: LiveBackend) -> None:
    assert backend.runs_for("core.fact_clicks", DAY_1)[0].rows_written == 10
    (run,) = backend.runs_for("staging.mkt_click_activity", DAY_1)
    assert run.status is RunStatus.FAILED


def test_partitions_of_a_dataset_without_a_known_task_come_from_the_warehouse(backend: LiveBackend) -> None:
    (missing,) = (p for p in backend.partitions("raw.unknown") if p.ds == DAY_1)
    assert missing.row_count == 0  # no row for the day: a missing partition, not an unknown one


def test_rows_are_compared_on_demand_and_never_past_as_of(backend: LiveBackend) -> None:
    _Connection.params.clear()

    shares = backend.unchanged_shares("core.fact_clicks")
    backend.unchanged_shares("core.fact_clicks")

    (params,) = _Connection.params
    assert (params["first"], params["last"]) == (DAY_1 - timedelta(days=_backend.CONTENT_HISTORY_DAYS), DAY_1)
    assert shares[DAY_1] == 10


@pytest.mark.usefixtures("platform")
def test_as_of_without_a_run_in_any_dag_is_refused() -> None:
    with pytest.raises(ValueError, match="as_of"):
        LiveBackend(LiveConfig(as_of=date(2026, 12, 20)))


def test_config_from_env_overrides_the_defaults() -> None:
    config = LiveConfig.from_env(
        {"SATISFICE_DATAHUB_URL": "https://datahub.example.com", "SATISFICE_DAGS": "a, b"}, as_of=DAY_1
    )
    assert config.datahub_url == "https://datahub.example.com"
    assert config.dags == ("a", "b")
    assert config.as_of == DAY_1
    assert config.airflow_url == LiveConfig().airflow_url


@pytest.mark.parametrize(
    ("variable", "value"),
    [("SATISFICE_DATAHUB_URL", "datahub:8080"), ("SATISFICE_WAREHOUSE_DSN", " "), ("SATISFICE_DAGS", "a,,b")],
)
def test_config_from_env_rejects_invalid_values(variable: str, value: str) -> None:
    with pytest.raises(ValueError, match=variable):
        LiveConfig.from_env({variable: value})


def test_airflow_requests_are_retried_when_the_connection_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    answers: list[Exception | str] = [ConnectionResetError(), urllib.error.URLError("refused"), "{}"]

    def urlopen(*_: object, **__: object) -> _Response:
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return _Response(answer.encode())

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(_sources, "HTTP_RETRY_SECONDS", 0)
    assert _sources.Airflow("http://airflow", user="u", password="p").log("dag", "run", "task", 1) == "{}"
    assert answers == []


def test_client_errors_are_not_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = []

    def urlopen(request: urllib.request.Request, **__: object) -> None:
        calls.append(request.full_url)
        raise urllib.error.HTTPError(request.full_url, 401, "Unauthorized", None, None)  # type: ignore[arg-type]

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    with pytest.raises(urllib.error.HTTPError):
        _sources.Airflow("http://airflow", user="u", password="wrong").log("dag", "run", "task", 1)
    assert len(calls) == 1


def test_config_repr_hides_passwords() -> None:
    shown = repr(LiveConfig(airflow_password="secret-password"))
    assert "secret-password" not in shown
    assert "whpass2026" not in shown
