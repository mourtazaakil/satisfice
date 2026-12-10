"""The shapes of the answers of the tools, published to the agent as their output schemas."""

from __future__ import annotations

from typing import NotRequired, TypedDict


class AnomalyAnswer(TypedDict):
    """Something wrong with a partition."""

    dimension: str
    finding: str


class RunRef(TypedDict):
    """A run, by identifier."""

    id: str
    status: str


class RunAnswer(TypedDict):
    """A run, without its log."""

    id: str
    job: str
    ds: str
    attempt: int
    status: str
    started_at: str | None
    ended_at: str | None
    rows_written: int


class DatasetSummary(TypedDict):
    """What is wrong with a dataset."""

    dataset: str
    criticality: str
    anomalies: list[AnomalyAnswer]
    latest_run: RunRef | None


class UpstreamAnomaly(DatasetSummary):
    """An anomalous dataset upstream, at a distance in lineage hops."""

    distance: int


class RootCause(UpstreamAnomaly):
    """Where anomalies start, and the lineage path to it."""

    path: list[str]


class FalseAlarm(TypedDict):
    """A failed assertion that the facts contradict."""

    dataset: str
    assertion: str
    explanation: str


class OverviewFacts(TypedDict):
    """What an overview found in some datasets and their upstream."""

    ds: str
    checked: int
    problematic: list[DatasetSummary]
    unresolved: NotRequired[list[str]]
    false_alarms: NotRequired[list[FalseAlarm]]
    upstream_anomalies: NotRequired[list[UpstreamAnomaly]]


class Overview(OverviewFacts):
    """Whether anything is wrong with some datasets or their upstream, and what to do next."""

    next_step: str


class DatasetHealth(TypedDict):
    """The health of the latest partition of a dataset, with the facts behind it."""

    dataset: str
    criticality: str
    owner: str
    deadline: str | None
    landed_at: str | None
    row_count: int | None
    median_row_count: int | None
    changed_share: float | None
    median_changed_share: float | None
    latest_run: RunAnswer | None
    anomalies: list[AnomalyAnswer]


class HealthReport(TypedDict):
    """The health of some datasets."""

    ds: str
    datasets: list[DatasetHealth]
    healthy_left_out: NotRequired[int]
    unresolved: NotRequired[list[str]]


class RootCauses(TypedDict):
    """Where the anomalies of a dataset start."""

    entity: str
    root_causes: list[RootCause]
    upstream_anomalies: NotRequired[list[UpstreamAnomaly]]
    healthy_upstream_pruned: NotRequired[int]
    next_step: str


class Impact(TypedDict):
    """A dataset an incident reaches."""

    dataset: str
    distance: int
    criticality: str
    owner: str
    own_checks_noticed: bool


class BlastRadius(TypedDict):
    """The datasets computed from a dataset."""

    entity: str
    downstream_total: int
    impacted: list[Impact]


class MainFinding(TypedDict):
    """The finding that explains a run, with the first log line that shows it."""

    kind: str
    meaning: str
    line: str


class PatternCount(TypedDict):
    """A known kind of log line, and how often the log shows it."""

    kind: str
    meaning: str
    count: int


class LogFacts(TypedDict):
    """What a log says about a run."""

    run: RunAnswer
    lines_read: int
    main_finding: MainFinding | None
    errors: NotRequired[list[str]]


class LogAnalysis(LogFacts):
    """A run explained from its log, routine noise aside."""

    other_findings: list[PatternCount]
    noise_ignored: list[PatternCount]


class Escalation(TypedDict):
    """A human was paged."""

    status: str
    next_step: str
