"""What the expert server needs to know about a data platform, whichever platform it is.

A backend answers questions about datasets, their lineage, their daily partitions, the runs that wrote them and their
logs. :class:`~satisfice.live.LiveBackend` implements it for a real platform; tests implement it with small fakes.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date, datetime
from typing import Protocol

from satisfice.model import AssertionResult, Dataset, Partition, Run

__all__ = ["Backend"]


class Backend(Protocol):
    """A data platform observed at one instant. Implementations are read-only."""

    @property
    def now(self) -> datetime:
        """Instant at which the platform is observed, in UTC."""
        ...

    @property
    def latest_ds(self) -> date:
        """Latest day whose partitions are due."""
        ...

    @property
    def datasets(self) -> Mapping[str, Dataset]:
        """Datasets by name."""
        ...

    def dataset(self, name: str) -> Dataset:
        """Returns the dataset with this name; raises :class:`KeyError` if there is none."""
        ...

    def upstream(self, name: str) -> tuple[str, ...]:
        """Returns the names of the datasets a dataset is computed from, directly."""
        ...

    def downstream(self, name: str) -> tuple[str, ...]:
        """Returns the names of the datasets computed from a dataset, directly."""
        ...

    def deadline(self, name: str, ds: date) -> datetime | None:
        """Returns the instant by which a partition must land, or ``None`` if timeliness cannot be judged."""
        ...

    def partitions(self, name: str) -> tuple[Partition, ...]:
        """Returns the partitions of a dataset, oldest first."""
        ...

    def unchanged_shares(self, name: str) -> Mapping[date, float]:
        """Returns how much of each recent partition of a dataset is a copy of the previous partition.

        The share is that of the rows identical to a row of the previous partition, load metadata aside. A partition
        with no rows, or without a previous partition, has no share.
        """
        ...

    def runs_for(self, name: str, ds: date) -> tuple[Run, ...]:
        """Returns the attempts to write the partition of a dataset for a day, oldest first."""
        ...

    def run(self, run_id: str) -> Run:
        """Returns the run with this identifier; raises :class:`KeyError` if there is none."""
        ...

    def output(self, run_id: str) -> str:
        """Returns the name of the dataset a run writes; raises :class:`KeyError` for an unknown run."""
        ...

    def log(self, run_id: str) -> str:
        """Returns the full log of a run; raises :class:`KeyError` for an unknown run."""
        ...

    def assertion_results(self, name: str) -> tuple[AssertionResult, ...]:
        """Returns the assertion results of a dataset, oldest evaluation first."""
        ...
