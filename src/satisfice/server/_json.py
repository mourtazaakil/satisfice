"""Turns the values of a backend into the JSON objects tools return."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING

from satisfice.model import Run
from satisfice.server._answers import AnomalyAnswer, DatasetHealth, Impact, RunAnswer

if TYPE_CHECKING:
    from satisfice.backend import Backend
    from satisfice.server._health import Anomaly, Health, Trail


def instant(value: datetime | None) -> str | None:
    """Returns an instant in ISO 8601, to the second, in UTC."""
    return None if value is None else value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def day(value: date) -> str:
    """Returns a day in ISO 8601."""
    return value.isoformat()


def share(value: float | None) -> float | None:
    """Returns a share rounded to the percent, as the agent reads it."""
    return None if value is None else round(value, 2)


def run(value: Run) -> RunAnswer:
    """Returns a run, without its log."""
    return {
        "id": value.id,
        "job": value.job,
        "ds": day(value.ds),
        "attempt": value.attempt,
        "status": value.status.value,
        "started_at": instant(value.started_at),
        "ended_at": instant(value.ended_at),
        "rows_written": value.rows_written,
    }


def anomalies(values: Iterable[Anomaly]) -> list[AnomalyAnswer]:
    """Returns the anomalies of a partition, dimension and finding."""
    return [{"dimension": anomaly.dimension.value, "finding": anomaly.finding} for anomaly in values]


def dataset_health(backend: Backend, health: Health) -> DatasetHealth:
    """Returns the health of a dataset with the facts behind it."""
    dataset = backend.dataset(health.dataset)
    partition = health.partition
    latest_run = health.latest_run
    return {
        "dataset": health.dataset,
        "criticality": dataset.criticality.value,
        "owner": dataset.owner,
        "deadline": instant(backend.deadline(health.dataset, health.ds)),
        "landed_at": None if partition is None else instant(partition.landed_at),
        "row_count": None if partition is None else partition.row_count,
        "median_row_count": None if health.median_rows is None else round(health.median_rows),
        "changed_share": share(health.changed_share),
        "median_changed_share": share(health.median_changed_share),
        "latest_run": None if latest_run is None else run(latest_run),
        "anomalies": anomalies(health.anomalies),
    }


def impact(backend: Backend, trail: Trail, *, noticed: bool) -> Impact:
    """Returns a dataset an incident reaches, and whether its own checks noticed it."""
    dataset = backend.dataset(trail.dataset)
    return {
        "dataset": trail.dataset,
        "distance": trail.distance,
        "criticality": dataset.criticality.value,
        "owner": dataset.owner,
        "own_checks_noticed": noticed,
    }
