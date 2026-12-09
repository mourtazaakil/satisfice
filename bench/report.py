"""Grades the runs of a runs directory against ``bench/scenarios.json`` and prints markdown tables.

    uv run bench/report.py [RUNS_DIR] [--runs]

A run is graded on the last ```json block of its last text: verdict, root cause and impacted high-criticality datasets
as ``schema.table``; it is **exact** when all three are right. Runs that do not measure the agent are excluded, with
the first matching reason: ``LEAK`` (a tool answer showed fault-injection material), ``API-ERROR`` (provider error),
``INFRA`` (the platform was unreachable), ``NO-RUN`` (no tool call and no answer), ``INCOMPLETE`` (no final step).
Costs are given as median / 90th percentile (nearest rank).
"""

from __future__ import annotations

import argparse
import json
import math
import re
import statistics
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from run import CONDITIONS

BENCH = Path(__file__).resolve().parent
# A failed tool call with such an error could not reach the platform: the run measures the stack, not the agent.
INFRA = re.compile(
    r"HTTPConnectionPool|Max retries exceeded|Connection reset|RemoteDisconnected|Connection refused"
    r"|ConnectionResetError|URLError"
)
# Names of the fault-injection control plane and its parameters: a tool answer with one may give the fault away.
LEAK = re.compile(
    r"--fault|--skip |partner_faults|partner_skips|ingest_flaky|dbt_faults|dim_campaigns_stale|deliver-late"
    r"|paused:0|partial:0|benchmark fault|chaos",
    re.IGNORECASE,
)
# The final answer: the prompt asks for one JSON object in a ```json block; the last one counts.
FINAL_ANSWER = re.compile(r"```json\s*(\{.*?\})\s*```", re.DOTALL | re.IGNORECASE)
# Table name inside a dataset URN: urn:li:dataset:(urn:li:dataPlatform:dbt,warehouse.core.x,PROD).
URN_NAME = re.compile(r",([^,]+),[A-Z]+\)")
FINAL_STEP_REASON = "stop"  # step_finish reason that ends a run; "tool-calls" means more was to come
COSTS = ("tool_calls", "input_tokens", "peak_context", "seconds")


@dataclass(frozen=True)
class Grade:
    """Final answer vs. truth; precision and recall are None when the truth has no impacted dataset."""

    parsed: bool = False
    verdict_ok: bool = False
    root_ok: bool = False
    impacted_ok: bool = False
    precision: float | None = 0.0
    recall: float | None = 0.0
    false_positives: int | None = None

    @property
    def exact(self) -> bool:
        """Verdict, root cause and impacted set all right."""
        return self.verdict_ok and self.root_ok and self.impacted_ok

    def __str__(self) -> str:
        ok = {True: "ok", False: "WRONG"}
        impacted = (
            f"fp={self.false_positives}" if self.precision is None else f"P={self.precision:.2f} R={self.recall:.2f}"
        )
        text = f"verdict {ok[self.verdict_ok]}, root {ok[self.root_ok]}, impacted {impacted}"
        return text if self.parsed else f"{text} (no parsable JSON)"


@dataclass(frozen=True)
class Run:
    """One graded run with its costs."""

    label: str
    scenario: str
    set: str
    condition: str
    model: str
    tool_calls: int
    input_tokens: int
    peak_context: int
    seconds: int
    grade: Grade
    exclusion: str | None


def table_name(value: object) -> str:
    """Reduces a dataset reference (URN, ``db.schema.table``, quoted) to lowercase ``schema.table``."""
    text = str(value)
    if match := URN_NAME.search(text):
        text = match.group(1)
    return ".".join(text.strip().strip("'\"` ").lower().split(".")[-2:])


def grade(text: str, truth: dict[str, Any]) -> Grade:
    """Grades the final answer in ``text`` against the ``truth`` of a scenario."""
    try:
        answer = json.loads(FINAL_ANSWER.findall(text)[-1])
    except (IndexError, json.JSONDecodeError):
        answer = None
    if not answer:
        return Grade()
    expected = set(truth["impacted"])
    impacted = {table_name(name) for name in answer.get("impacted") or []}
    root = table_name(answer["root_cause"]) if answer.get("root_cause") else ""
    hits = len(impacted & expected)
    return Grade(
        parsed=True,
        verdict_ok=str(answer.get("verdict", "")).strip().lower() == truth["verdict"],
        root_ok=root == (truth["root_cause"] or ""),
        impacted_ok=impacted == expected,
        precision=(hits / len(impacted) if impacted else 0.0) if expected else None,
        recall=hits / len(expected) if expected else None,
        false_positives=None if expected else len(impacted),
    )


def read_run(run_dir: Path, scenarios: dict[str, Any]) -> Run:
    """Reads ``meta.json`` and ``events.jsonl`` of a run and grades it."""
    meta = json.loads((run_dir / "meta.json").read_text())
    if meta["scenario"] not in scenarios:
        raise ValueError(f"{run_dir}: unknown scenario {meta['scenario']!r}, expected one of {sorted(scenarios)}")
    tool_calls = leaks = infra = input_tokens = peak_context = 0
    text, api_error, last_reason, timestamps = "", False, None, []
    for number, line in enumerate((run_dir / "events.jsonl").read_text().splitlines(), 1):
        try:
            event = json.loads(line)
        except json.JSONDecodeError as error:  # a line cut by the kill of a timed-out agent, typically
            raise ValueError(f"{run_dir}/events.jsonl:{number}: not JSON ({error})") from None
        part = event.get("part", {})
        timestamps.append(event.get("timestamp", 0))
        match event["type"]:
            case "tool_use":
                state, tool_calls = part["state"], tool_calls + 1
                output = str(state.get("output", ""))
                leaks += bool(LEAK.search(output))
                infra += state["status"] != "completed" and bool(INFRA.search(str(state.get("error", "")) + output))
            case "step_finish":
                step_input = part["tokens"]["input"] + part["tokens"]["cache"]["read"]
                input_tokens, peak_context = input_tokens + step_input, max(peak_context, step_input)
                last_reason = part.get("reason")
            case "text":
                text = part["text"]
            case "error":
                api_error = True
    scenario = scenarios[meta["scenario"]]
    run_grade = grade(text, scenario["truth"])
    exclusions = {
        "LEAK": leaks > 0,
        "API-ERROR": api_error,
        "INFRA": infra > 0,
        "NO-RUN": tool_calls == 0 and not run_grade.parsed,
        "INCOMPLETE": last_reason != FINAL_STEP_REASON,
    }
    return Run(
        label=run_dir.name,
        scenario=meta["scenario"],
        set=scenario["set"],
        condition=meta["condition"],
        model=meta["model"].rsplit("/", 1)[-1],
        tool_calls=tool_calls,
        input_tokens=input_tokens,
        peak_context=peak_context,
        seconds=round((max(timestamps) - min(timestamps)) / 1000) if timestamps else 0,
        grade=run_grade,
        exclusion=next((reason for reason, hit in exclusions.items() if hit), None),
    )


def table(runs: list[Run], first: str) -> str:
    """Markdown table of ``runs`` grouped by the field ``first``, condition (in definition order) and model."""
    groups: defaultdict[tuple[str, str, str], list[Run]] = defaultdict(list)
    for run in runs:
        groups[getattr(run, first), run.condition, run.model].append(run)
    order = list(CONDITIONS)

    def sort_key(key: tuple[str, str, str]) -> tuple[Any, ...]:
        return key[0], order.index(key[1]) if key[1] in order else len(order), key[1], key[2]

    header = [first, "condition", "model", "n", "exact", "verdict ok", "root ok", "impacted P", "impacted R"]
    header += [f"{cost.replace('_', ' ')} p50 / p90" for cost in COSTS]
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    for key in sorted(groups, key=sort_key):
        group, n = groups[key], len(groups[key])
        cells = [*key, str(n)]
        cells += [f"{sum(getattr(r.grade, f) for r in group)}/{n}" for f in ("exact", "verdict_ok", "root_ok")]
        for field in ("precision", "recall"):  # "-" when the truth has no impacted dataset
            defined = [v for r in group if (v := getattr(r.grade, field)) is not None]
            cells.append(f"{statistics.mean(defined):.2f}" if defined else "-")
        for cost in COSTS:
            values = sorted(getattr(r, cost) for r in group)
            p90 = values[max(math.ceil(0.9 * n), 1) - 1]  # nearest rank: an observed value, sound on small samples
            cells.append(f"{round(statistics.median(values))} / {round(p90)}")
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def main() -> None:
    """Grades the runs and prints the tables."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("runs_dir", nargs="?", type=Path, default=BENCH / "runs")
    parser.add_argument("--runs", action="store_true", help="also print the grade of every run")
    args = parser.parse_args()
    if not args.runs_dir.is_dir():
        parser.error(f"runs directory not found: {args.runs_dir}")
    scenarios = json.loads((BENCH / "scenarios.json").read_text())
    runs = [read_run(meta.parent, scenarios) for meta in sorted(args.runs_dir.glob("*/meta.json"))]
    valid = [run for run in runs if run.exclusion is None]
    if args.runs:
        print("| run | scenario | condition | model | tool calls | grade | excluded |\n|---|---|---|---|---|---|---|")
        for r in runs:
            cells = (r.label, r.scenario, r.condition, r.model, r.tool_calls, r.grade, r.exclusion or "")
            print("| " + " | ".join(map(str, cells)) + " |")
        print()
    excluded = [f"{run.label} ({run.exclusion})" for run in runs if run.exclusion]
    print(f"{len(valid)} valid runs, {len(excluded)} excluded" + (f": {', '.join(excluded)}" if excluded else ""))
    print(f"\n{table(valid, 'scenario')}\n\n{table(valid, 'set')}")


if __name__ == "__main__":
    main()
