"""The judgment of a data engineer, made deterministic: what is wrong with a dataset, and where it comes from.

Health is computed from facts (landing times, row counts, rows changed since the previous day, run statuses) against
the catalog (deadlines), never read from assertion results: assertions are evidence that can be wrong, as a check
scheduled before its deadline is.
"""

from __future__ import annotations

import statistics
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from enum import StrEnum
from typing import Final

from satisfice.backend import Backend
from satisfice.model import AssertionStatus, Partition, Run, RunStatus
from satisfice.server._texts import text

SECONDS_PER_MINUTE: Final = 60
MIN_CHANGING_SHARE: Final = 0.05
"""Median share of changed rows under which a table barely changes: one quiet day says nothing, so it is not judged."""
NOT_LANDED: Final = text("anomalies", "not_landed")
LANDED_LATE: Final = text("anomalies", "landed_late")
ROW_COUNT: Final = text("anomalies", "row_count")
STALE: Final = text("anomalies", "stale")
NOT_RUN: Final = text("anomalies", "not_run")
FAILED_RUN: Final = text("anomalies", "failed_run")
COMPLETED_SINCE: Final = text("false_alarms", "completed_since")
BEFORE_DEADLINE: Final = text("false_alarms", "before_deadline")
ON_TIME: Final = text("false_alarms", "on_time")


class Dimension(StrEnum):
    """An aspect of the health of a partition."""

    TIMELINESS = "timeliness"
    COMPLETENESS = "completeness"
    CONTENT = "content"
    EXECUTION = "execution"


@dataclass(frozen=True, slots=True, kw_only=True)
class Anomaly:
    """Something wrong with a partition, along one dimension."""

    dimension: Dimension
    finding: str


@dataclass(frozen=True, slots=True, kw_only=True)
class Health:
    """The health of the partition of one dataset for one day."""

    dataset: str
    ds: date
    partition: Partition | None
    median_rows: float | None
    changed_share: float | None
    median_changed_share: float | None
    latest_run: Run | None
    anomalies: tuple[Anomaly, ...]

    @property
    def healthy(self) -> bool:
        """Whether the partition has no anomaly."""
        return not self.anomalies


@dataclass(frozen=True, slots=True, kw_only=True)
class Contradiction:
    """A failed assertion that the facts contradict: the alert it raised is a false alarm."""

    dataset: str
    assertion: str
    evaluated_at: datetime
    explanation: str


@dataclass(frozen=True, slots=True, kw_only=True)
class Trail:
    """A dataset reached by walking the lineage from another one."""

    dataset: str
    distance: int
    path: tuple[str, ...]


class Physician:
    """Diagnoses the partitions of a platform, and caches what it computed: the platform does not change under it.

    Args:
        backend: The platform to diagnose.
        completeness_tolerance: Largest deviation of the row count, above or below the median of the previous
            partitions and relative to it, that is not an anomaly; in ``[0, 1)``.
        content_tolerance: Largest drop of the share of rows changed since the previous partition, below the median
            of that share in the previous partitions and relative to it, that is not an anomaly; in ``[0, 1)``.
    """

    def __init__(self, backend: Backend, *, completeness_tolerance: float, content_tolerance: float) -> None:
        self._backend = backend
        self._tolerance = completeness_tolerance
        self._content_tolerance = content_tolerance
        self._cache: dict[str, Health] = {}

    def health(self, name: str) -> Health:
        """Returns the health of the latest due partition of a dataset."""
        if name not in self._cache:
            self._cache[name] = self._diagnose(name)
        return self._cache[name]

    def contradictions(self, name: str) -> list[Contradiction]:
        """Returns the failed assertions of the latest partition of a healthy dataset, explained by the facts."""
        health = self.health(name)
        if not health.healthy or health.partition is None or health.partition.landed_at is None:
            return []
        deadline = self._backend.deadline(name, health.ds)
        landed_at = health.partition.landed_at

        def explanation(evaluated_at: datetime) -> str:
            if deadline is None:
                return COMPLETED_SINCE.format(evaluated_at=evaluated_at)
            return (BEFORE_DEADLINE if evaluated_at < deadline else ON_TIME).format(
                evaluated_at=evaluated_at, deadline=deadline, landed_at=landed_at
            )

        return [
            Contradiction(
                dataset=name,
                assertion=result.assertion,
                evaluated_at=result.evaluated_at,
                explanation=explanation(result.evaluated_at),
            )
            for result in self._backend.assertion_results(name)
            if result.ds == health.ds and result.status is AssertionStatus.FAILED
        ]

    def upstream_roots(self, name: str) -> tuple[list[Trail], int]:
        """Walks the lineage upstream through anomalous datasets only, and returns where the anomalies start.

        Returns:
            The anomalous datasets none of whose inputs is anomalous, nearest first, and the number of healthy
            datasets the walk pruned.
        """
        roots: list[Trail] = []
        pruned = 0
        seen = {name}
        queue = deque([Trail(dataset=name, distance=0, path=(name,))])
        while queue:
            trail = queue.popleft()
            anomalous_inputs = []
            for upstream in self._backend.upstream(trail.dataset):
                if self.health(upstream).healthy:
                    pruned += 1
                else:
                    anomalous_inputs.append(upstream)
            if not anomalous_inputs:
                roots.append(trail)
            for upstream in anomalous_inputs:
                if upstream not in seen:
                    seen.add(upstream)
                    queue.append(Trail(dataset=upstream, distance=trail.distance + 1, path=(*trail.path, upstream)))
        return roots, pruned

    def upstream_anomalies(self, name: str) -> list[Trail]:
        """Walks the whole upstream lineage of a dataset, healthy or not, and returns its anomalous datasets.

        Unlike :meth:`upstream_roots`, the walk does not stop at healthy datasets: an input that is damaged can feed a
        dataset whose own shape looks fine, through healthy intermediates.

        Returns:
            Every anomalous dataset in the upstream closure of the dataset, nearest first.
        """
        return [trail for trail in _walk(name, self._backend.upstream) if not self.health(trail.dataset).healthy]

    def downstream(self, name: str) -> list[Trail]:
        """Returns every dataset computed, directly or not, from a dataset, nearest first."""
        return list(_walk(name, self._backend.downstream))

    def _diagnose(self, name: str) -> Health:
        backend = self._backend
        ds = backend.latest_ds
        partitions = backend.partitions(name)
        partition = next((p for p in partitions if p.ds == ds), None)
        history = [p.row_count for p in partitions if p.ds < ds and p.row_count is not None and p.landed_at]
        median = statistics.median(history) if history else None
        runs = backend.runs_for(name, ds)
        latest_run = runs[-1] if runs else None
        anomalies = [
            *self._timeliness(backend.deadline(name, ds), partition),
            *self._completeness(partition, median),
            *self._execution(latest_run),
        ]
        share = median_share = None
        if not anomalies and partition is not None and partition.row_count:
            # Satisficing: rows are compared, the costliest check, only when nothing cheaper explains an alert.
            changed = {day: 1 - unchanged for day, unchanged in backend.unchanged_shares(name).items()}
            share = changed.get(ds)
            earlier = [value for day, value in changed.items() if day < ds]
            median_share = statistics.median(earlier) if earlier else None
            anomalies += self._content(share, median_share)
        return Health(
            dataset=name,
            ds=ds,
            partition=partition,
            median_rows=median,
            changed_share=share,
            median_changed_share=median_share,
            latest_run=latest_run,
            anomalies=tuple(anomalies),
        )

    def _timeliness(self, deadline: datetime | None, partition: Partition | None) -> list[Anomaly]:
        if deadline is None:
            return []
        landed_at = partition.landed_at if partition else None
        if landed_at is None:
            if self._backend.now <= deadline:
                return []
            finding = NOT_LANDED.format(late=_minutes(self._backend.now - deadline), deadline=deadline)
            return [Anomaly(dimension=Dimension.TIMELINESS, finding=finding)]
        if landed_at > deadline:
            finding = LANDED_LATE.format(landed_at=landed_at, late=_minutes(landed_at - deadline), deadline=deadline)
            return [Anomaly(dimension=Dimension.TIMELINESS, finding=finding)]
        return []

    def _completeness(self, partition: Partition | None, median: float | None) -> list[Anomaly]:
        if partition is None or partition.row_count is None or not median:
            return []
        deviation = (partition.row_count - median) / median
        if abs(deviation) <= self._tolerance:
            return []
        finding = ROW_COUNT.format(
            rows=partition.row_count,
            deviation=abs(deviation),
            direction="below" if deviation < 0 else "above",
            median=median,
        )
        return [Anomaly(dimension=Dimension.COMPLETENESS, finding=finding)]

    def _content(self, share: float | None, median: float | None) -> list[Anomaly]:
        if share is None or median is None or median < MIN_CHANGING_SHARE:
            return []
        if share >= (1 - self._content_tolerance) * median:
            return []
        return [Anomaly(dimension=Dimension.CONTENT, finding=STALE.format(share=share, median=median))]

    @staticmethod
    def _execution(run: Run | None) -> list[Anomaly]:
        if run is None or run.status is RunStatus.SUCCEEDED:
            return []
        if run.status is RunStatus.NOT_RUN:
            return [Anomaly(dimension=Dimension.EXECUTION, finding=NOT_RUN)]
        return [Anomaly(dimension=Dimension.EXECUTION, finding=FAILED_RUN.format(attempt=run.attempt))]


def _walk(name: str, neighbors: Callable[[str], Iterable[str]]) -> Iterator[Trail]:
    """Yields every dataset reached from a dataset through ``neighbors``, breadth first, each once."""
    seen = {name}
    queue = deque([Trail(dataset=name, distance=0, path=(name,))])
    while queue:
        trail = queue.popleft()
        for neighbor in neighbors(trail.dataset):
            if neighbor not in seen:
                seen.add(neighbor)
                reached = Trail(dataset=neighbor, distance=trail.distance + 1, path=(*trail.path, neighbor))
                queue.append(reached)
                yield reached


def _minutes(delta: timedelta) -> int:
    return round(delta.total_seconds() / SECONDS_PER_MINUTE)
