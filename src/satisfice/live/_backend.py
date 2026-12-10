"""The live backend: a snapshot of a real platform, assembled from DataHub, Airflow and the warehouse."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, date, datetime, time, timedelta
from types import MappingProxyType
from typing import Final

from satisfice.live._config import LiveConfig
from satisfice.live._sources import (
    FAILED,
    NOT_RUN_STATES,
    SUCCESS,
    Airflow,
    DataHub,
    TaskInstance,
    row_counts,
    unchanged_shares,
)
from satisfice.model import AssertionResult, AssertionStatus, Dataset, Partition, Run, RunStatus

RUN_TASK_SUFFIX: Final = ".run"
TEST_TASK_SUFFIX: Final = ".test"
"""Suffixes of the tasks that build a dbt model and test it, as astronomer-cosmos names them."""
TESTS_ASSERTION: Final = "dbt_tests"
CONTENT_HISTORY_DAYS: Final = 8
"""Days compared row by row before the latest one: a week of history, and the day before it as its baseline."""


class LiveBackend:
    """A snapshot of a real platform, read from DataHub, the warehouse and Airflow when created.

    Everything but logs and row comparisons is read once, by the constructor; logs are read from Airflow, and rows
    compared in the warehouse, on demand. Runs and comparisons are cached, so an instance is not thread-safe.

    Timeliness cannot be judged on a platform whose history was replayed in a backfill: :meth:`deadline` returns
    ``None``, and the expert server judges the other dimensions only. A dataset that no configured DAG is known
    to produce has no runs: its partitions are what the warehouse holds, so its completeness is still judged.
    """

    def __init__(self, config: LiveConfig | None = None) -> None:
        """Reads the catalog, the partitions and the runs of the platform.

        Args:
            config: Where the services are; the local docker stack of ``infra/`` if omitted.

        Raises:
            ValueError: If ``config.as_of`` is set and no DAG has a finished run for that day.
            urllib.error.URLError: If DataHub or Airflow cannot be reached.
            RuntimeError: If DataHub answers the catalog query with errors.
            psycopg.Error: If the warehouse cannot be reached or lacks a catalogued table.
        """
        self._config = config or LiveConfig()
        self._airflow = Airflow(
            self._config.airflow_url, user=self._config.airflow_user, password=self._config.airflow_password
        )
        self._now = datetime.now(UTC)
        as_of = self._config.as_of
        if as_of is not None:
            self._now = min(self._now, datetime.combine(as_of, time.max, tzinfo=UTC))
        catalog = DataHub(self._config.datahub_url).catalog(self._config.catalog_platform, self._config.dags)
        self._datasets = dict(catalog.datasets)
        self._upstream = catalog.upstream
        self._dags = catalog.dags
        downstream: dict[str, list[str]] = {name: [] for name in self._datasets}
        for name, inputs in self._upstream.items():
            for upstream in inputs:
                downstream.setdefault(upstream, []).append(name)
        self._downstream = {name: tuple(sorted(outputs)) for name, outputs in downstream.items()}
        self._dag_runs = {
            dag: {ds: run for ds, run in self._airflow.dag_runs(dag).items() if as_of is None or ds <= as_of}
            for dag in self._config.dags
        }
        if as_of is not None and not any(as_of in runs for runs in self._dag_runs.values()):
            raise ValueError(f"no DAG has a finished run for as_of={as_of}")
        self._latest_ds = max(day for runs in self._dag_runs.values() for day in runs)
        self._tasks = {
            (dag, ds): self._airflow.task_instances(dag, run_id)
            for dag, runs in self._dag_runs.items()
            for ds, run_id in runs.items()
        }
        self._partitions = self._read_partitions()
        self._runs: dict[str, Run] = {}
        self._outputs: dict[str, str] = {}
        self._unchanged: dict[str, Mapping[date, float]] = {}

    @property
    def now(self) -> datetime:
        """Instant at which the snapshot was taken."""
        return self._now

    @property
    def latest_ds(self) -> date:
        """Latest day a DAG ran for."""
        return self._latest_ds

    @property
    def datasets(self) -> Mapping[str, Dataset]:
        """Datasets of the catalog by name, ``<schema>.<table>``."""
        return MappingProxyType(self._datasets)

    def dataset(self, name: str) -> Dataset:
        """Returns the dataset with this name."""
        return self._datasets[name]

    def upstream(self, name: str) -> tuple[str, ...]:
        """Returns the datasets a dataset is computed from, according to DataHub lineage."""
        self.dataset(name)
        return self._upstream.get(name, ())

    def downstream(self, name: str) -> tuple[str, ...]:
        """Returns the datasets computed from a dataset, according to DataHub lineage."""
        self.dataset(name)
        return self._downstream.get(name, ())

    def deadline(self, name: str, ds: date) -> datetime | None:
        """Returns ``None``: landing times of a backfilled history say nothing about deadlines."""
        return None

    def partitions(self, name: str) -> tuple[Partition, ...]:
        """Returns the partitions of every day the DAG that writes the dataset ran for, oldest first."""
        self.dataset(name)
        return self._partitions[name]

    def unchanged_shares(self, name: str) -> Mapping[date, float]:
        """Returns the shares of unchanged rows of the latest partitions, read from the warehouse once, on demand."""
        self.dataset(name)
        if name not in self._unchanged:
            first = self._latest_ds - timedelta(days=CONTENT_HISTORY_DAYS)
            shares = unchanged_shares(self._config.warehouse_dsn, name, first, self._latest_ds)
            self._unchanged[name] = MappingProxyType(shares)
        return self._unchanged[name]

    def runs_for(self, name: str, ds: date) -> tuple[Run, ...]:
        """Returns the attempts of the task that writes a dataset, for one day."""
        dag = self._dags.get(name)
        task = self._tasks.get((dag, ds), {}).get(self.dataset(name).job) if dag else None
        if dag is None or task is None:
            return ()
        runs = []
        for attempt in range(1, task.tries + 1):
            run_id = self._run_id(dag, ds, task.task_id, attempt)
            if run_id not in self._runs:
                self._runs[run_id] = self._run(name, ds, task, attempt)
                self._outputs[run_id] = name
            runs.append(self._runs[run_id])
        return tuple(runs)

    def run(self, run_id: str) -> Run:
        """Returns a run that :meth:`runs_for` returned."""
        if run_id not in self._runs:
            for name in self._datasets:
                for ds in self._days(name):
                    self.runs_for(name, ds)
        return self._runs[run_id]

    def output(self, run_id: str) -> str:
        """Returns the dataset a run writes."""
        self.run(run_id)
        return self._outputs[run_id]

    def log(self, run_id: str) -> str:
        """Returns the full log of a run, from Airflow."""
        run = self.run(run_id)
        dag = self._dags[self._outputs[run_id]]
        return self._airflow.log(dag, self._dag_runs[dag][run.ds], run.job, run.attempt)

    def assertion_results(self, name: str) -> tuple[AssertionResult, ...]:
        """Returns the outcome of the dbt tests of a dataset, one per day, from the test task that follows its run."""
        job = self.dataset(name).job
        dag = self._dags.get(name)
        if dag is None or not job.endswith(RUN_TASK_SUFFIX):
            return ()
        test_task = job.removesuffix(RUN_TASK_SUFFIX) + TEST_TASK_SUFFIX
        results = []
        for ds in sorted(self._dag_runs[dag]):
            task = self._tasks[dag, ds].get(test_task)
            if task is None or task.ended_at is None or task.state not in {SUCCESS, FAILED}:
                continue
            passed = task.state == SUCCESS
            results.append(
                AssertionResult(
                    dataset=name,
                    ds=ds,
                    assertion=TESTS_ASSERTION,
                    status=AssertionStatus.PASSED if passed else AssertionStatus.FAILED,
                    evaluated_at=task.ended_at,
                )
            )
        return tuple(results)

    def _run(self, name: str, ds: date, task: TaskInstance, attempt: int) -> Run:
        """Returns one attempt of a task; Airflow keeps the state and times of the latest attempt only."""
        latest = attempt == task.tries
        succeeded = latest and task.state == SUCCESS
        if latest and task.state in NOT_RUN_STATES:
            status = RunStatus.NOT_RUN
        else:
            status = RunStatus.SUCCEEDED if succeeded else RunStatus.FAILED
        partition = next((p for p in self._partitions[name] if p.ds == ds), None)
        return Run(
            id=self._run_id(self._dags[name], ds, task.task_id, attempt),
            job=task.task_id,
            ds=ds,
            attempt=attempt,
            status=status,
            started_at=task.started_at if latest and task.started_at else self._now,
            ended_at=task.ended_at if latest and task.ended_at else self._now,
            rows_written=(partition.row_count or 0) if succeeded and partition else 0,
        )

    def _run_id(self, dag: str, ds: date, task_id: str, attempt: int) -> str:
        return f"{dag}/{self._dag_runs[dag][ds]}/{task_id}/{attempt}"

    def _days(self, name: str) -> tuple[date, ...]:
        """Days of the DAG that writes a dataset; of every DAG for a dataset no DAG is known to write."""
        dag = self._dags.get(name)
        runs = self._dag_runs[dag] if dag else {day: None for runs in self._dag_runs.values() for day in runs}
        return tuple(sorted(runs))

    def _read_partitions(self) -> dict[str, tuple[Partition, ...]]:
        counts = row_counts(self._config.warehouse_dsn, self._datasets)
        partitions: dict[str, tuple[Partition, ...]] = {}
        for name, dataset in self._datasets.items():
            dag = self._dags.get(name)
            found = []
            for ds in self._days(name):
                if dag is None:  # no task to tell whether the day ran: the warehouse is the only witness
                    found.append(Partition(dataset=name, ds=ds, landed_at=None, row_count=counts[name].get(ds, 0)))
                    continue
                task = self._tasks.get((dag, ds), {}).get(dataset.job)
                if task is None or task.state != SUCCESS:
                    found.append(Partition(dataset=name, ds=ds, landed_at=None, row_count=None))
                else:
                    found.append(
                        Partition(dataset=name, ds=ds, landed_at=task.ended_at, row_count=counts[name].get(ds, 0))
                    )
            partitions[name] = tuple(found)
        return partitions
