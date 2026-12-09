"""Turns the values of a backend into the JSON objects tools return."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING, Any

from satisfice.model import Run

if TYPE_CHECKING:
    from satisfice.server._health import Anomaly


def instant(value: datetime | None) -> str | None:
    """Returns an instant in ISO 8601, to the second, in UTC."""
    return None if value is None else value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def day(value: date) -> str:
    """Returns a day in ISO 8601."""
    return value.isoformat()


def run(value: Run) -> dict[str, Any]:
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


def anomalies(values: Iterable[Anomaly]) -> list[dict[str, str]]:
    """Returns the anomalies of a partition, dimension and finding."""
    return [{"dimension": anomaly.dimension.value, "finding": anomaly.finding} for anomaly in values]
