"""The expert server on a tiny hand-made platform: every tool, its stop rules, unlocking and errors."""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import Any

import anyio
import pytest
from mcp import Client
from mcp.types import CallToolResult

from satisfice.model import AssertionResult, AssertionStatus, Criticality, Dataset, Partition, Run, RunStatus
from satisfice.server import ExpertServerConfig, create_expert_server

DAYS = 6
LATEST = date(2026, 1, 10)
NOW = datetime(2026, 1, 10, 12, tzinfo=UTC)
BASELINE = 100
BASELINE_UNCHANGED = 0.05
SNAPSHOT_UNCHANGED = 0.8
LOG = "[2026-01-10T03:00:00.000+0000] {task.py:1} ERROR - disk full on /data\n"


class FakePlatform:
    """A chain ``a -> b -> c``; by default every partition is on time, of ``BASELINE`` rows, and its run succeeded.

    Args:
        latest_rows: Row count of the latest partition of each dataset; the datasets of the platform.
        low: Datasets of low criticality; the others are high.
        failed: Datasets whose latest run failed, with ``LOG`` as its log.
        deadline: Deadline of every latest partition; timeliness is not judged if omitted.
        landed_at: When the latest partitions landed.
        failed_assertions: Datasets whose latest partition failed an assertion, evaluated at ``NOW``.
        unchanged: Share of the rows of the latest partition of each dataset identical to the previous partition;
            ``baseline_unchanged`` for the others, as for every earlier partition.
        baseline_unchanged: Share of unchanged rows of every partition not set by ``unchanged``.
        no_history: Datasets whose rows can be compared for the latest partition only.
    """

    def __init__(
        self,
        latest_rows: Mapping[str, int],
        *,
        low: frozenset[str] = frozenset(),
        failed: frozenset[str] = frozenset(),
        deadline: datetime | None = None,
        landed_at: datetime = NOW,
        failed_assertions: frozenset[str] = frozenset(),
        unchanged: Mapping[str, float] | None = None,
        baseline_unchanged: float = BASELINE_UNCHANGED,
        no_history: frozenset[str] = frozenset(),
    ) -> None:
        self._rows = dict(latest_rows)
        self._datasets = {
            name: Dataset(
                name=name,
                owner="team",
                criticality=Criticality.LOW if name in low else Criticality.HIGH,
                job=f"job_{name}",
            )
            for name in self._rows
        }
        self._failed = failed
        self._deadline = deadline
        self._landed_at = landed_at
        self._failed_assertions = failed_assertions
        self._unchanged = dict(unchanged or {})
        self._baseline_unchanged = baseline_unchanged
        self._no_history = no_history
        self.compared: list[str] = []

    @property
    def now(self) -> datetime:
        return NOW

    @property
    def latest_ds(self) -> date:
        return LATEST

    @property
    def datasets(self) -> Mapping[str, Dataset]:
        return MappingProxyType(self._datasets)

    def dataset(self, name: str) -> Dataset:
        return self._datasets[name]

    def upstream(self, name: str) -> tuple[str, ...]:
        return {"a": (), "b": ("a",), "c": ("b",)}[name]

    def downstream(self, name: str) -> tuple[str, ...]:
        return {"a": ("b",), "b": ("c",), "c": ()}[name]

    def deadline(self, name: str, ds: date) -> datetime | None:
        return self._deadline

    def partitions(self, name: str) -> tuple[Partition, ...]:
        days = [LATEST - timedelta(days=offset) for offset in range(DAYS, -1, -1)]
        return tuple(
            Partition(
                dataset=name,
                ds=day,
                landed_at=self._landed_at if day == LATEST else NOW - timedelta(days=DAYS),
                row_count=self._rows[name] if day == LATEST else BASELINE,
            )
            for day in days
        )

    def unchanged_shares(self, name: str) -> Mapping[date, float]:
        self.compared.append(name)
        if name in self._no_history:
            return {LATEST: self._unchanged.get(name, self._baseline_unchanged)}
        days = [LATEST - timedelta(days=offset) for offset in range(DAYS - 1, -1, -1)]
        return {
            day: self._unchanged.get(name, self._baseline_unchanged) if day == LATEST else self._baseline_unchanged
            for day in days
        }

    def runs_for(self, name: str, ds: date) -> tuple[Run, ...]:
        failed = name in self._failed
        return (
            Run(
                id=f"run_{name}",
                job=f"job_{name}",
                ds=ds,
                attempt=1,
                status=RunStatus.FAILED if failed else RunStatus.SUCCEEDED,
                started_at=NOW,
                ended_at=NOW,
                rows_written=0 if failed else self._rows[name],
            ),
        )

    def run(self, run_id: str) -> Run:
        return self.runs_for(run_id.removeprefix("run_"), LATEST)[0]

    def output(self, run_id: str) -> str:
        return run_id.removeprefix("run_")

    def log(self, run_id: str) -> str:
        return LOG if self.output(run_id) in self._failed else ""

    def assertion_results(self, name: str) -> tuple[AssertionResult, ...]:
        if name not in self._failed_assertions:
            return ()
        return (
            AssertionResult(
                dataset=name, ds=LATEST, assertion="freshness", status=AssertionStatus.FAILED, evaluated_at=NOW
            ),
        )


def _session(platform: FakePlatform, *calls: tuple[str, dict[str, object]]) -> list[CallToolResult]:
    """Calls tools in order, in one investigation."""

    async def run() -> list[CallToolResult]:
        async with Client(create_expert_server(platform)) as client:
            return [await client.call_tool(tool, arguments) for tool, arguments in calls]

    return anyio.run(run)


def _call(platform: FakePlatform, tool: str, **arguments: object) -> dict[str, Any]:
    (result,) = _session(platform, (tool, arguments))
    assert result.structured_content is not None
    return dict(result.structured_content)


def test_too_many_rows_is_an_anomaly_with_its_direction() -> None:
    answer = _call(FakePlatform({"a": 100, "b": 100, "c": 250}), "get_overview", entities=["c"])

    finding = answer["problematic"][0]["anomalies"][0]["finding"]
    assert "150% above the median" in finding


def test_too_few_rows_is_an_anomaly_with_its_direction() -> None:
    answer = _call(FakePlatform({"a": 100, "b": 100, "c": 50}), "get_overview", entities=["c"])

    assert "50% below the median" in answer["problematic"][0]["anomalies"][0]["finding"]


@pytest.mark.parametrize("rows", [85, 115])
def test_deviation_within_tolerance_is_healthy_on_both_sides(rows: int) -> None:
    answer = _call(FakePlatform({"a": 100, "b": 100, "c": rows}), "get_overview", entities=["c"])

    assert answer["problematic"] == []
    assert answer["next_step"].startswith("Nothing to investigate")


def test_overview_of_a_healthy_dataset_reports_anomalous_upstream_only() -> None:
    answer = _call(FakePlatform({"a": 300, "b": 100, "c": 100}), "get_overview", entities=["c"])

    assert answer["problematic"] == []
    assert [(u["dataset"], u["distance"]) for u in answer["upstream_anomalies"]] == [("a", 2)]
    assert "get_root_cause on a" in answer["next_step"]


def test_overview_stops_when_the_whole_upstream_is_healthy() -> None:
    answer = _call(FakePlatform({"a": 100, "b": 100, "c": 100}), "get_overview", entities=["c"])

    assert "upstream_anomalies" not in answer
    assert answer["next_step"].startswith("Nothing to investigate")


def test_root_cause_of_a_healthy_dataset_checks_its_upstream() -> None:
    answer = _call(FakePlatform({"a": 100, "b": 30, "c": 100}), "get_root_cause", entity="c")

    assert answer["root_causes"] == []
    assert [u["dataset"] for u in answer["upstream_anomalies"]] == ["b"]
    assert "get_root_cause on b" in answer["next_step"]


def test_root_cause_of_a_healthy_dataset_with_healthy_upstream_says_stop() -> None:
    answer = _call(FakePlatform({"a": 100, "b": 100, "c": 100}), "get_root_cause", entity="c")

    assert "Stop here" in answer["next_step"]
    assert "upstream_anomalies" not in answer


TOOL_LISTING = Path(__file__).with_name("expert_tools.json")
UPDATE_SNAPSHOT = "SATISFICE_UPDATE_SNAPSHOT"


def test_tool_listing_matches_the_measured_contract() -> None:
    """What the agent reads before any call is measured behavior: a change must be deliberate.

    Run with ``SATISFICE_UPDATE_SNAPSHOT=1`` to accept a change.
    """

    async def listing() -> dict[str, Any]:
        server = create_expert_server(FakePlatform({}))
        async with Client(server) as client:
            tools = await client.list_tools()
        fields = {"name", "description", "input_schema", "output_schema", "annotations"}
        return {
            "instructions": server.instructions,
            "tools": [tool.model_dump(include=fields, by_alias=True, mode="json") for tool in tools.tools],
        }

    actual = json.dumps(anyio.run(listing), indent=1, sort_keys=True) + "\n"
    if os.environ.get(UPDATE_SNAPSHOT):
        TOOL_LISTING.write_text(actual, encoding="utf-8")
    assert actual == TOOL_LISTING.read_text(encoding="utf-8")


def test_root_cause_walks_anomalous_inputs_and_counts_the_pruned_healthy_ones() -> None:
    answer = _call(FakePlatform({"a": 30, "b": 30, "c": 30}), "get_root_cause", entity="c")

    (root,) = answer["root_causes"]
    assert (root["dataset"], root["distance"], root["path"]) == ("a", 2, ["c", "b", "a"])
    assert answer["healthy_upstream_pruned"] == 0
    assert "get_execution_log_analysis" in answer["next_step"]


def test_a_failed_run_is_an_execution_anomaly() -> None:
    answer = _call(
        FakePlatform({"a": 100, "b": 100, "c": 100}, failed=frozenset({"c"})), "get_overview", entities=["c"]
    )

    (problem,) = answer["problematic"]
    assert [a["dimension"] for a in problem["anomalies"]] == ["execution"]
    assert problem["latest_run"] == {"id": "run_c", "status": "failed"}


def test_a_partition_landed_after_its_deadline_is_late() -> None:
    platform = FakePlatform({"a": 100, "b": 100, "c": 100}, deadline=NOW - timedelta(hours=1))

    (health,) = _call(platform, "get_dataset_health", entities=["c"])["datasets"]

    assert [a["dimension"] for a in health["anomalies"]] == ["timeliness"]
    assert "60 min after" in health["anomalies"][0]["finding"]


def test_a_failed_assertion_on_a_healthy_partition_is_a_false_alarm() -> None:
    platform = FakePlatform({"a": 100, "b": 100, "c": 100}, failed_assertions=frozenset({"c"}))

    answer = _call(platform, "get_overview", entities=["c"])

    assert [(f["dataset"], f["assertion"]) for f in answer["false_alarms"]] == [("c", "freshness")]
    assert answer["next_step"].startswith("Nothing to investigate")


def test_health_leaves_out_healthy_datasets_and_unknown_names() -> None:
    answer = _call(FakePlatform({"a": 100, "b": 100, "c": 30}), "get_dataset_health", entities=["a", "c", "zz"])

    assert [d["dataset"] for d in answer["datasets"]] == ["c"]
    assert answer["healthy_left_out"] == 1
    assert answer["unresolved"] == ["zz"]


def test_blast_radius_keeps_high_criticality_datasets_by_default() -> None:
    platform = FakePlatform({"a": 30, "b": 100, "c": 100}, low=frozenset({"b"}))

    answer = _call(platform, "get_blast_radius", entity="a")

    assert answer["downstream_total"] == 2
    assert [(d["dataset"], d["distance"]) for d in answer["impacted"]] == [("c", 2)]


def test_the_log_of_a_run_is_locked_until_an_answer_flags_its_dataset() -> None:
    platform = FakePlatform({"a": 100, "b": 100, "c": 100}, failed=frozenset({"c"}))
    analysis: tuple[str, dict[str, object]] = ("get_execution_log_analysis", {"run_id": "run_c"})

    locked, _, unlocked = _session(platform, analysis, ("get_overview", {"entities": ["c"]}), analysis)

    assert locked.is_error
    assert not unlocked.is_error
    assert unlocked.structured_content is not None
    assert unlocked.structured_content["errors"] == ["disk full on /data"]


@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        ("get_root_cause", {"entity": "zz"}),
        ("get_blast_radius", {"entity": "zz"}),
        ("get_execution_log_analysis", {"run_id": "run_zz"}),
        ("request_deeper_access", {"justification": " "}),
    ],
)
def test_invalid_arguments_are_tool_errors(tool: str, arguments: dict[str, object]) -> None:
    (result,) = _session(FakePlatform({"a": 100, "b": 100, "c": 100}), (tool, arguments))

    assert result.is_error


def test_deeper_access_pages_a_human_instead_of_opening_the_platform() -> None:
    answer = _call(FakePlatform({"a": 100}), "request_deeper_access", justification="the log is truncated")

    assert answer["status"] == "escalated"


@pytest.mark.parametrize("field", ["completeness_tolerance", "content_tolerance"])
@pytest.mark.parametrize("tolerance", [-0.1, 1.0])
def test_tolerance_outside_its_range_is_refused(field: str, tolerance: float) -> None:
    with pytest.raises(ValueError, match=field):
        ExpertServerConfig(**{field: tolerance})  # type: ignore[arg-type]


def test_a_partition_that_copies_the_previous_one_is_a_content_anomaly() -> None:
    answer = _call(FakePlatform({"a": 100, "b": 100, "c": 100}, unchanged={"c": 1.0}), "get_overview", entities=["c"])

    (problem,) = answer["problematic"]
    assert [a["dimension"] for a in problem["anomalies"]] == ["content"]
    assert "0% of the rows changed since the previous partition" in problem["anomalies"][0]["finding"]


@pytest.mark.parametrize("share", [0.0, 0.5])
def test_content_that_changes_more_than_usual_or_within_tolerance_is_healthy(share: float) -> None:
    answer = _call(FakePlatform({"a": 100, "b": 100, "c": 100}, unchanged={"c": share}), "get_overview", entities=["c"])

    assert answer["problematic"] == []


def test_a_frozen_input_is_the_root_cause_of_a_healthy_looking_dataset() -> None:
    platform = FakePlatform({"a": 100, "b": 100, "c": 100}, unchanged={"b": 1.0})

    overview = _call(platform, "get_overview", entities=["c"])
    root = _call(platform, "get_root_cause", entity="b")

    assert [u["dataset"] for u in overview["upstream_anomalies"]] == ["b"]
    assert [r["dataset"] for r in root["root_causes"]] == ["b"]


@pytest.mark.parametrize(
    ("platform", "dimension"),
    [
        (FakePlatform({"a": 100, "b": 100, "c": 30}, unchanged={"c": 1.0}), "completeness"),
        (FakePlatform({"a": 100, "b": 100, "c": 100}, unchanged={"c": 1.0}, failed=frozenset({"c"})), "execution"),
        (
            FakePlatform({"a": 100, "b": 100, "c": 100}, unchanged={"c": 1.0}, deadline=NOW - timedelta(hours=1)),
            "timeliness",
        ),
    ],
)
def test_rows_are_compared_only_when_no_cheaper_dimension_is_anomalous(platform: FakePlatform, dimension: str) -> None:
    (health,) = _call(platform, "get_dataset_health", entities=["c"])["datasets"]

    assert [a["dimension"] for a in health["anomalies"]] == [dimension]
    assert health["changed_share"] is None
    assert "c" not in platform.compared


def test_a_snapshot_that_usually_changes_little_is_stale_when_it_stops_changing() -> None:
    platform = FakePlatform({"a": 100, "b": 100, "c": 100}, unchanged={"c": 1.0}, baseline_unchanged=SNAPSHOT_UNCHANGED)

    (health,) = _call(platform, "get_dataset_health", entities=["c"])["datasets"]

    assert [a["dimension"] for a in health["anomalies"]] == ["content"]
    assert (health["changed_share"], health["median_changed_share"]) == (0.0, 0.2)


@pytest.mark.parametrize("baseline_unchanged", [1.0, 0.97])
def test_a_table_that_barely_changes_is_not_judged_stale(baseline_unchanged: float) -> None:
    platform = FakePlatform({"a": 100, "b": 100, "c": 100}, unchanged={"c": 1.0}, baseline_unchanged=baseline_unchanged)

    assert _call(platform, "get_overview", entities=["c"])["problematic"] == []


def test_structured_answers_keep_the_layout_of_their_text() -> None:
    platform = FakePlatform({"a": 30, "b": 30, "c": 100}, failed=frozenset({"a"}))
    calls: list[tuple[str, dict[str, object]]] = [
        ("get_overview", {"entities": ["c"]}),
        ("get_root_cause", {"entity": "b"}),
        ("get_dataset_health", {"entities": ["a", "c"], "problematic_only": False}),
        ("get_blast_radius", {"entity": "a"}),
        ("get_execution_log_analysis", {"run_id": "run_a"}),
    ]

    for result in _session(platform, *calls):
        assert result.structured_content is not None
        assert json.dumps(result.structured_content) == json.dumps(json.loads(result.content[0].text))  # type: ignore[union-attr]


def test_content_without_earlier_comparisons_is_not_judged() -> None:
    platform = FakePlatform({"a": 100, "b": 100, "c": 100}, unchanged={"c": 1.0}, no_history=frozenset({"c"}))

    (health,) = _call(platform, "get_dataset_health", entities=["c"], problematic_only=False)["datasets"]

    assert health["anomalies"] == []
    assert (health["changed_share"], health["median_changed_share"]) == (0.0, None)
