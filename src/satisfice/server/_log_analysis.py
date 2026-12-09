"""Reads a run log the way a data engineer skims it: known errors first, routine noise ignored.

Patterns are deterministic regular expressions, in the spirit of Grok, listed in ``log_patterns.toml``: the server
extracts the finding, the model never reads the log.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from itertools import islice
from typing import Final

from satisfice.server._texts import load

MAX_ERRORS: Final = 3
MAX_ERROR_LENGTH: Final = 200


@dataclass(frozen=True, slots=True, kw_only=True)
class Pattern:
    """A kind of log line, recognized by a regular expression."""

    name: str
    regex: re.Pattern[str]
    meaning: str


def _patterns(kind: str) -> tuple[Pattern, ...]:
    return tuple(
        Pattern(name=entry["name"], regex=re.compile("|".join(entry["regex"])), meaning=entry["meaning"])
        for entry in _PATTERNS[kind]
    )


_PATTERNS: Final = load("log_patterns.toml")
FINDINGS: Final = _patterns("findings")
"""Findings, most decisive first: the first one that matches is the main finding."""
NOISE: Final = _patterns("noise")
"""Routine lines that every run prints: counted, never reported as findings."""

# A line that starts a log record, in Airflow format ("[2026-12-08T09:00:13.877+0000] {file.py:1} INFO - ...") or in
# the plain "2026-12-08 09:00:13,877 LEVEL message" format; lines that do not match continue the previous record.
RECORD_HEAD: Final = re.compile(
    r"^(?:\[\d{4}-\d\d-\d\dT[^\]]*\] (?:\{[^}]*\} )?|\d{4}-\d\d-\d\d[ T]\d\d:\d\d:\d\d[.,]\d+ )"
)
LEVEL: Final = re.compile(r"^(?:(?P<airflow>[A-Z]+) - |(?P<plain>[A-Z]+)\s+)")
ANSI: Final = re.compile(r"\x1b?\[\d+(?:;\d+)*m")
CLOCK: Final = re.compile(r"^\d\d:\d\d:\d\d\s{1,2}")
ERROR_LEVELS: Final = frozenset({"ERROR", "FATAL", "CRITICAL"})
TRACEBACK: Final = "Traceback (most recent call last):"
# "ValueError: message", "java.lang.OutOfMemoryError: message", "psycopg2.errors.SomeError: message"
EXCEPTION_LINE: Final = re.compile(r"^(?:[A-Za-z_$][\w$]*\.)*[A-Za-z_$][\w$]*(?::\s.*)?$")
NAMED_EXCEPTION: Final = re.compile(r"^(?:[A-Za-z_$][\w$]*\.)*[A-Za-z_$][\w$]*(?:Error|Exception)(?::\s.*)?$")
# What dbt prints for a failed test or model, whatever the platform.
DBT_FAILURE: Final = re.compile(r"^(?:Failure in test|Database Error|Compilation Error|Runtime Error)\b")


@dataclass(frozen=True, slots=True, kw_only=True)
class Finding:
    """Lines of a log that match one pattern."""

    pattern: Pattern
    count: int
    first_line: str


@dataclass(frozen=True, slots=True, kw_only=True)
class LogAnalysis:
    """What a log says, without its routine lines.

    Attributes:
        lines: Number of lines of the log.
        findings: Known patterns found, most decisive first.
        noise: Routine lines ignored, counted by kind.
        errors: The actual errors the log reports, whatever their kind: exceptions first, then error lines;
            deduplicated, short, in order of appearance.
    """

    lines: int
    findings: tuple[Finding, ...]
    noise: Mapping[str, int]
    errors: tuple[str, ...]

    @property
    def main_finding(self) -> Finding | None:
        """The most decisive finding, or ``None`` if the log has none."""
        return self.findings[0] if self.findings else None


def analyze(log: str) -> LogAnalysis:
    """Matches every line of a log against the known findings and noise, and extracts the errors it reports."""
    lines = log.splitlines()
    noise: Counter[str] = Counter()
    matches: dict[str, list[str]] = {pattern.name: [] for pattern in FINDINGS}
    exceptions: list[str] = []
    error_lines: list[str] = []
    in_noise = False
    for index, raw in enumerate(lines):
        line = ANSI.sub("", raw)
        head = RECORD_HEAD.match(line)
        if head:
            routine = next((pattern for pattern in NOISE if pattern.regex.search(line)), None)
            in_noise = routine is not None
            if routine is not None:
                noise[routine.name] += 1
        if in_noise:
            continue
        for pattern in FINDINGS:
            if pattern.regex.search(line):
                matches[pattern.name].append(line)
        message = line[head.end() :] if head else line
        level_match = LEVEL.match(message) if head else None
        level = (level_match["airflow"] or level_match["plain"]) if level_match else None
        if level_match:
            message = message[level_match.end() :]
        message = CLOCK.sub("", message).strip()
        raised = level is None or level in ERROR_LEVELS  # a logged warning with a traceback is not a failure
        if message == TRACEBACK and raised:
            _add(exceptions, _traceback_exception(lines, index + 1))
        elif (NAMED_EXCEPTION.match(message) and raised) or DBT_FAILURE.match(message):
            _add(exceptions, message)
        elif level in ERROR_LEVELS and message and not _introduces_traceback(lines, index):
            _add(error_lines, message)
    findings = tuple(
        Finding(pattern=pattern, count=len(matches[pattern.name]), first_line=matches[pattern.name][0])
        for pattern in FINDINGS
        if matches[pattern.name]
    )
    errors = islice(_distinct([*exceptions, *error_lines]), MAX_ERRORS)
    return LogAnalysis(lines=len(lines), findings=findings, noise=dict(noise), errors=tuple(errors))


def _add(target: list[str], message: str | None) -> None:
    if message:
        target.append(message if len(message) <= MAX_ERROR_LENGTH else message[: MAX_ERROR_LENGTH - 3] + "...")


def _distinct(messages: list[str]) -> Iterator[str]:
    """Drops repeats, and messages that only repeat what a longer one says (an error line wrapping an exception).

    Lazy: the caller keeps the first few, so a log with thousands of errors is not compared pair by pair in full.
    """
    unique = list(dict.fromkeys(messages))
    for message in unique:
        core = message.rstrip(".")
        if not any(message != other and core in other for other in unique):
            yield message


def _introduces_traceback(lines: list[str], index: int) -> bool:
    """Whether the record that starts at ``index`` carries a traceback, which then says better what failed."""
    for line in map(lines.__getitem__, range(index + 1, len(lines))):
        if RECORD_HEAD.match(line):
            return False
        if line.strip() == TRACEBACK:
            return True
    return False


def _traceback_exception(lines: list[str], start: int) -> str | None:
    """Returns the exception line that ends the Python traceback starting at ``start``: the first unindented line."""
    for line in map(lines.__getitem__, range(start, len(lines))):
        if not line.strip() or line[0] in " \t":
            continue
        return line.strip() if EXCEPTION_LINE.match(line.strip()) and not RECORD_HEAD.match(line) else None
    return None
