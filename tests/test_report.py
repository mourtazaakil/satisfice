"""Grading of benchmark runs: answer parsing, exclusions and their order, percentiles."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from report import Grade, Run, grade, read_run, table, table_name

TRUTH = {"verdict": "incident", "root_cause": "core.dim_campaigns", "impacted": ["mart.a", "mart.b"]}
NO_INCIDENT: dict[str, Any] = {"verdict": "no_incident", "root_cause": None, "impacted": []}
SCENARIOS = {"s": {"truth": TRUTH, "set": "dev"}}


def _answer(**fields: object) -> str:
    return f"Done.\n```json\n{json.dumps(fields)}\n```"


@pytest.mark.parametrize(
    "reference",
    [
        "urn:li:dataset:(urn:li:dataPlatform:dbt,warehouse.core.dim_campaigns,PROD)",
        "warehouse.core.dim_campaigns",
        "`Core.Dim_Campaigns`",
    ],
)
def test_dataset_references_reduce_to_schema_and_table(reference: str) -> None:
    assert table_name(reference) == "core.dim_campaigns"


def test_the_last_answer_counts() -> None:
    text = _answer(verdict="no_incident") + _answer(
        verdict="incident", root_cause="warehouse.core.dim_campaigns", impacted=["mart.a", "mart.b"]
    )
    assert grade(text, TRUTH).exact


def test_a_partial_impacted_set_is_not_exact() -> None:
    result = grade(_answer(verdict="incident", root_cause="core.dim_campaigns", impacted=["mart.a", "mart.c"]), TRUTH)
    assert (result.verdict_ok, result.root_ok, result.exact) == (True, True, False)
    assert (result.precision, result.recall) == (0.5, 0.5)


def test_without_impacted_truth_false_positives_are_counted() -> None:
    result = grade(_answer(verdict="no_incident", root_cause=None, impacted=["mart.a"]), NO_INCIDENT)
    assert (result.verdict_ok, result.root_ok, result.precision, result.false_positives) == (True, True, None, 1)


@pytest.mark.parametrize("text", ["no json here", "```json\n{not json}\n```"])
def test_an_unparsable_answer_grades_nothing(text: str) -> None:
    assert grade(text, TRUTH) == Grade()


def _tool(output: str = "ok", *, status: str = "completed", error: str = "") -> dict[str, Any]:
    return {"type": "tool_use", "part": {"state": {"status": status, "output": output, "error": error}}}


def _step(reason: str = "stop") -> dict[str, Any]:
    return {"type": "step_finish", "part": {"reason": reason, "tokens": {"input": 10, "cache": {"read": 5}}}}


def _text(text: str) -> dict[str, Any]:
    return {"type": "text", "part": {"text": text}}


def _run(tmp_path: Path, *events: dict[str, Any]) -> Run:
    run_dir = tmp_path / "s.expert.m.1"
    run_dir.mkdir()
    meta = {"scenario": "s", "condition": "expert", "model": "p/m"}
    (run_dir / "meta.json").write_text(json.dumps(meta))
    lines = [json.dumps({"timestamp": 1000 * n, **event}) for n, event in enumerate(events)]
    (run_dir / "events.jsonl").write_text("\n".join(lines))
    return read_run(run_dir, SCENARIOS)


EXACT = _answer(verdict="incident", root_cause="core.dim_campaigns", impacted=["mart.a", "mart.b"])


def test_a_complete_run_is_graded_with_its_costs(tmp_path: Path) -> None:
    run = _run(tmp_path, _tool(), _step("tool-calls"), _text(EXACT), _step())

    assert (run.exclusion, run.grade.exact, run.tool_calls) == (None, True, 1)
    assert (run.input_tokens, run.peak_context, run.seconds) == (30, 15, 3)


@pytest.mark.parametrize(
    ("events", "exclusion"),
    [
        ([_tool("partner_faults: {...}"), _tool(status="error", error="Connection refused"), _step()], "LEAK"),
        ([{"type": "error"}, _tool(status="error", error="Connection refused"), _step()], "API-ERROR"),
        ([_tool(status="error", error="HTTPConnectionPool(host='localhost')"), _text(EXACT), _step()], "INFRA"),
        ([_step()], "NO-RUN"),
        ([_tool(), _text(EXACT), _step("tool-calls")], "INCOMPLETE"),
    ],
)
def test_runs_that_measure_the_stack_are_excluded_by_the_first_reason(
    tmp_path: Path, events: list[dict[str, Any]], exclusion: str
) -> None:
    assert _run(tmp_path, *events).exclusion == exclusion


def test_a_cut_event_line_names_the_run(tmp_path: Path) -> None:
    run_dir = tmp_path / "s.expert.m.1"
    run_dir.mkdir()
    (run_dir / "meta.json").write_text(json.dumps({"scenario": "s", "condition": "expert", "model": "p/m"}))
    (run_dir / "events.jsonl").write_text('{"type": "text"')
    with pytest.raises(ValueError, match=r"s\.expert\.m\.1/events\.jsonl:1"):
        read_run(run_dir, SCENARIOS)


def test_the_90th_percentile_is_an_observed_value() -> None:
    runs = [
        Run("r", "s", "dev", "expert", "m", calls, 0, 0, 0, Grade(), None) for calls in (1, 2, 3, 4, 5, 6, 7, 8, 9, 50)
    ]
    row = table(runs, "set").splitlines()[-1]
    assert "| 6 / 9 |" in row  # median of 1..9 and 50 is 5.5, rounded to 6; nearest rank 9 of 10 is 9
