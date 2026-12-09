"""The values every data platform is made of: datasets, partitions, runs and assertion results.

The vocabulary follows OpenLineage and DataHub: a *dataset* is produced by a *job*; each *run* of the job writes one
daily *partition* of the dataset, identified by its date (``ds``); *assertions* check every partition once it is due.
"""

from dataclasses import dataclass
from datetime import date, datetime
from enum import StrEnum

__all__ = [
    "AssertionResult",
    "AssertionStatus",
    "Criticality",
    "Dataset",
    "Partition",
    "Run",
    "RunStatus",
]


class Criticality(StrEnum):
    """How much the business depends on a dataset being on time and complete."""

    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"


class RunStatus(StrEnum):
    """The outcome of one attempt of a job."""

    SUCCEEDED = "succeeded"
    FAILED = "failed"
    NOT_RUN = "not_run"
    """The orchestrator did not start the job, because a task it depends on failed."""


class AssertionStatus(StrEnum):
    """The outcome of one evaluation of an assertion."""

    PASSED = "passed"
    FAILED = "failed"


@dataclass(frozen=True, slots=True, kw_only=True)
class Dataset:
    """A table of the platform, partitioned by day.

    Attributes:
        name: Unique name, ``<layer>.<table>``.
        owner: Team that owns the dataset.
        criticality: How much the business depends on it.
        job: Name of the job that writes the dataset.
    """

    name: str
    owner: str
    criticality: Criticality
    job: str


@dataclass(frozen=True, slots=True, kw_only=True)
class Partition:
    """The data of one dataset for one day.

    Attributes:
        dataset: Name of the dataset.
        ds: Day of the data.
        landed_at: When the partition became available, or ``None`` if it has not landed.
        row_count: Number of rows, or ``None`` if the partition has not landed.
    """

    dataset: str
    ds: date
    landed_at: datetime | None
    row_count: int | None


@dataclass(frozen=True, slots=True, kw_only=True)
class Run:
    """One attempt of a job to write the partition of one day.

    Attributes:
        id: Unique identifier.
        job: Name of the job.
        ds: Day of the partition the run writes.
        attempt: Attempt number, from 1.
        status: Outcome of the attempt.
        started_at: When the attempt started.
        ended_at: When the attempt ended.
        rows_written: Rows written by the attempt; 0 when it failed.
    """

    id: str
    job: str
    ds: date
    attempt: int
    status: RunStatus
    started_at: datetime
    ended_at: datetime
    rows_written: int


@dataclass(frozen=True, slots=True, kw_only=True)
class AssertionResult:
    """One evaluation of a data quality assertion on one partition.

    Attributes:
        dataset: Name of the dataset.
        ds: Day of the partition.
        assertion: Name of the assertion, such as ``freshness`` or ``row_count``.
        status: Outcome of the evaluation.
        evaluated_at: When the assertion was evaluated.
    """

    dataset: str
    ds: date
    assertion: str
    status: AssertionStatus
    evaluated_at: datetime
