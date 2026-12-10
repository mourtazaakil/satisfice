"""Replays the trace of a benchmark run in the terminal, offline: tool calls, running costs, final answer and grade.

    uv run bench/replay.py RUN [--speed X] [--max-output-lines N] [--no-color] [--scenario NAME]

``RUN`` is a run directory (``bench/runs/v2/<scenario>.<condition>.<model>.<n>/`` or a copy, as in ``bench/demo/``)
or its ``events.jsonl``, also copied anywhere. Each tool call is shown with its server and tool, a compact input and
the first lines of its output, then the running counters: tool calls, input tokens (input plus cache reads, summed
over steps, as ``bench/report.py`` counts them) and seconds since the first event. The run ends with the final answer
and its grade against ``bench/scenarios.json``, by ``bench/report.py``: the scenario comes from the ``meta.json`` next
to the trace, or from ``--scenario``.

Pauses follow the original timestamps divided by ``--speed``: 1 is real time, 10 ten times faster, 0 no pause.
Nothing is called: no network, platform or model is needed.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sys
import time
from pathlib import Path
from typing import Any

from report import BENCH, FINAL_ANSWER, FINAL_STEP_REASON, Grade, grade, read_run

SERVERS = ("observability", "datahub", "warehouse", "airflow")  # the MCP servers of bench/run.py; else built-in
COLORS = {"dim": "2", "bold": "1", "red": "31", "green": "32", "yellow": "33", "blue": "34", "cyan": "36"}
WHITESPACE = re.compile(r"\s+")


class Painter:
    """ANSI styles, or none."""

    def __init__(self, *, enabled: bool) -> None:
        """Paints only when ``enabled``."""
        self.enabled = enabled

    def __call__(self, text: str, *styles: str) -> str:
        """``text`` in ``styles`` (keys of ``COLORS``)."""
        if not self.enabled or not styles:
            return text
        return f"\033[{';'.join(COLORS[style] for style in styles)}m{text}\033[0m"


def split_tool(name: str) -> tuple[str, str]:
    """Server and tool of an OpenCode tool name such as ``warehouse_execute_sql``; built-in tools have no server."""
    server, _, tool = name.partition("_")
    return (server, tool) if server in SERVERS and tool else ("builtin", name)


def clip(text: str, width: int) -> str:
    """``text`` cut to ``width`` characters, with an ellipsis when cut."""
    return text if len(text) <= width else text[: max(width - 1, 0)] + "…"


def compact(value: object, width: int) -> str:
    """One-line rendering of a tool input, whitespace collapsed (SQL, typically), cut to ``width``."""
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, separators=(", ", ": "))
    return clip(WHITESPACE.sub(" ", text).strip(), width)


def head(text: str, lines: int, width: int) -> list[str]:
    """The first ``lines`` non-blank lines of ``text``, each cut to ``width``, and a count of the rest."""
    rows = [row.rstrip() for row in text.splitlines() if row.strip()]
    shown = [clip(row, width) for row in rows[:lines]]
    if len(rows) > lines:
        shown.append(f"… {len(rows) - lines} more lines")
    return shown


def read_events(path: Path) -> list[dict[str, Any]]:
    """The events of a trace; a last line cut by the kill of a timed-out agent is skipped."""
    events = []
    for number, line in enumerate(path.read_text().splitlines(), 1):
        try:
            events.append(json.loads(line))
        except json.JSONDecodeError:
            print(f"{path}:{number}: not JSON, skipped", file=sys.stderr)
    return events


def exclusion_of(events: list[dict[str, Any]]) -> str | None:
    """The exclusion reasons of report.py that the events alone show: a provider error, or no final step."""
    if any(event["type"] == "error" for event in events):
        return "API-ERROR"
    reasons = [event.get("part", {}).get("reason") for event in events if event["type"] == "step_finish"]
    return None if reasons and reasons[-1] == FINAL_STEP_REASON else "INCOMPLETE"


def final_grade(
    events_path: Path, scenario: str | None, events: list[dict[str, Any]], text: str
) -> tuple[str, Grade, str | None, dict[str, Any]]:
    """Scenario, grade, exclusion and truth of the run.

    A run directory is graded by ``read_run`` of report.py, with every exclusion reason. Another trace (a renamed copy,
    ``--scenario`` given, or a last line cut by the kill of a timed-out agent) is graded by ``grade`` and checked for
    the exclusions its events show: ``API-ERROR`` and ``INCOMPLETE``.
    """
    scenarios: dict[str, Any] = json.loads((BENCH / "scenarios.json").read_text())
    meta_path = events_path.with_name("meta.json")
    if events_path.name == "events.jsonl" and meta_path.is_file() and scenario is None:
        try:
            run = read_run(events_path.parent, scenarios)
        except ValueError:  # a cut last line: graded below on the events that could be read
            pass
        else:
            return run.scenario, run.grade, run.exclusion, scenarios[run.scenario]["truth"]
    if scenario is None and meta_path.is_file():
        scenario = json.loads(meta_path.read_text())["scenario"]
    if scenario not in scenarios:
        found = f"unknown scenario {scenario!r}" if scenario else f"no meta.json next to {events_path}"
        raise SystemExit(f"{found}: give --scenario, one of {', '.join(sorted(scenarios))}")
    truth = scenarios[scenario]["truth"]
    return scenario, grade(text, truth), exclusion_of(events), truth


def print_outcome(
    events_path: Path, scenario: str | None, events: list[dict[str, Any]], text: str, paint: Painter
) -> None:
    """Prints the final answer in ``text``, the truth and the grade."""
    answers = FINAL_ANSWER.findall(text)
    if answers:
        try:
            answer = json.dumps(json.loads(answers[-1]), indent=2, ensure_ascii=False)
        except json.JSONDecodeError:
            answer = answers[-1]
        print(paint("\nFinal answer:", "bold"))
        print("\n".join("  " + row for row in answer.splitlines()))
    name, run_grade, exclusion, truth = final_grade(events_path, scenario, events, text)
    print(
        paint("\nTruth:", "bold") + f" verdict {truth['verdict']}, root {truth['root_cause'] or '-'}, impacted "
        f"{', '.join(truth['impacted']) or '-'}  ({name})"
    )
    status = paint("EXACT", "bold", "green") if run_grade.exact else paint("NOT EXACT", "bold", "red")
    print(f"Grade: {status} ({run_grade})" + (paint(f" excluded: {exclusion}", "red") if exclusion else ""))


def replay(events_path: Path, args: argparse.Namespace, paint: Painter) -> None:
    """Prints the trace at ``events_path`` step by step, then its final answer and grade."""
    width = max(shutil.get_terminal_size((120, 40)).columns - 8, 40)
    events = read_events(events_path)
    meta_path = events_path.with_name("meta.json")
    if meta_path.is_file():
        meta = json.loads(meta_path.read_text())
        title = f"{meta['scenario']} · {meta['condition']} · {meta['model'].rsplit('/', 1)[-1]}"
        print(paint(f"▶ {title}  ({events_path.parent.name})", "bold"))
    stamps = [event.get("timestamp", 0) for event in events if event.get("timestamp")]
    start = previous = min(stamps) if stamps else 0
    calls = input_tokens = 0
    text = ""
    for event in events:
        stamp = event.get("timestamp") or previous
        if args.speed > 0 and stamp > previous:
            time.sleep((stamp - previous) / 1000 / args.speed)
        previous = max(previous, stamp)
        part = event.get("part", {})
        match event.get("type"):
            case "tool_use":
                calls += 1
                state = part.get("state", {})
                server, tool = split_tool(part.get("tool", "?"))
                failed = state.get("status") != "completed"
                label = paint(f"[{calls:3}]", "bold") + " " + paint(server, "cyan") + paint("." + tool, "bold")
                print(f"{label} {paint(compact(state.get('input', {}), width - len(server) - len(tool) - 8), 'dim')}")
                output = str(state.get("error", "") if failed else state.get("output", ""))
                for row in head(output, args.max_output_lines, width):
                    print("      " + paint("│ " + row, "red" if failed else "dim"))
                counters = f"calls {calls} · input tokens {input_tokens:,} · {round((stamp - start) / 1000)} s"
                print("      " + paint(counters, "yellow"))
            case "step_finish":
                tokens = part.get("tokens", {})
                input_tokens += tokens.get("input", 0) + tokens.get("cache", {}).get("read", 0)
            case "text":
                text = part.get("text", "")
                prose = FINAL_ANSWER.sub("", text)
                for row in head(prose, args.max_output_lines, width):
                    print(paint("  » " + row, "blue"))
            case "error":
                print(paint(f"  ! error: {compact(part or event.get('error', event), width)}", "red"))
    seconds = round((previous - start) / 1000)
    print(paint(f"\n■ {calls} tool calls · {input_tokens:,} input tokens · {seconds} s", "bold", "yellow"))
    print_outcome(events_path, args.scenario, events, text, paint)


def main() -> None:
    """Parses the arguments and replays the trace."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run", type=Path, help="run directory, or its events.jsonl")
    parser.add_argument("--speed", type=float, default=1.0, help="time factor: 1 real time, 10 faster, 0 no pause")
    parser.add_argument("--max-output-lines", type=int, default=4, help="lines shown of each tool output and text")
    parser.add_argument("--no-color", action="store_true", help="plain text, also when NO_COLOR is set")
    parser.add_argument("--scenario", help="scenario of a trace without meta.json next to it")
    args = parser.parse_args()
    events_path = args.run / "events.jsonl" if args.run.is_dir() else args.run
    if not events_path.is_file():
        parser.error(f"trace not found: {events_path}")
    if args.speed < 0 or args.max_output_lines < 0:
        parser.error("--speed and --max-output-lines must not be negative")
    color = not args.no_color and "NO_COLOR" not in os.environ and sys.stdout.isatty()
    try:
        replay(events_path, args, Painter(enabled=color))
    except (KeyboardInterrupt, BrokenPipeError):
        sys.exit(130)


if __name__ == "__main__":
    main()
