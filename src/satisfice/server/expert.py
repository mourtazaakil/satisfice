"""The expert server: the habits of a data engineer, built into the tools instead of written in a prompt.

Its tools form a funnel of three levels, and each answer says whether to go one level deeper or to stop:

* **Level 0**, ``get_overview``: is anything wrong at all, in the datasets or in their upstream? If not, the answer
  says to stop.
* **Level 1**, ``get_dataset_health``, ``get_root_cause``, ``get_blast_radius``: what is wrong, where it starts and
  what it reaches. Healthy datasets are left out; the lineage is walked by the server.
* **Level 2**, ``get_execution_log_analysis``: why a run failed, extracted from its log by deterministic patterns.
  With progressive unlocking, only the runs of datasets that an earlier answer flagged as problematic can be
  analyzed.

There is no raw access: no SQL, no full log, no listing of the catalog. ``request_deeper_access`` is the way out when
the funnel is not enough: it pages a human instead of opening the platform to the agent.
"""

from __future__ import annotations

import functools
import threading
from collections.abc import Callable
from dataclasses import dataclass
from typing import Annotated, Any, Final

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import Field

from satisfice import __version__
from satisfice.backend import Backend
from satisfice.model import Criticality
from satisfice.server import _json
from satisfice.server._health import Health, Physician, Trail
from satisfice.server._log_analysis import NOISE, analyze
from satisfice.server._texts import text

__all__ = ["ExpertServerConfig", "create_expert_server"]

NAME: Final = "satisfice-expert"
READ_ONLY: Final = ToolAnnotations(read_only_hint=True, destructive_hint=False, idempotent_hint=True)
ESCALATION: Final = ToolAnnotations(read_only_hint=False, destructive_hint=False, idempotent_hint=False)
INSTRUCTIONS: Final = text("server", "instructions")
STOP: Final = text("next_step", "stop")
HEALTHY_UPSTREAM: Final = text("next_step", "healthy_upstream")
TO_ROOT_CAUSE: Final = text("next_step", "root_cause")
TO_UPSTREAM: Final = text("next_step", "upstream")
TO_LOG_ANALYSIS: Final = text("next_step", "log_analysis")
ESCALATED: Final = text("next_step", "escalated")
UNKNOWN_DATASET: Final = text("errors", "unknown_dataset")
UNKNOWN_RUN: Final = text("errors", "unknown_run")
LOCKED_RUN: Final = text("errors", "locked_run")
EMPTY_JUSTIFICATION: Final = text("errors", "empty_justification")
UNEXPLAINED_ERROR: Final = text("log_analysis", "unexplained_error")
DEFAULT_COMPLETENESS_TOLERANCE: Final = 0.2
"""Day-to-day volumes of the demo platform vary by less than 10%: a deviation of twice that is an anomaly."""


@dataclass(frozen=True, slots=True, kw_only=True)
class ExpertServerConfig:
    """Configuration of the expert server.

    Attributes:
        progressive_unlock: Whether level 2 only analyzes the runs of datasets that an earlier answer flagged as
            problematic.
        completeness_tolerance: Largest deviation of the row count, above or below the median of the previous
            partitions and relative to it, that is not an anomaly; in ``[0, 1)``.
    """

    progressive_unlock: bool = True
    completeness_tolerance: float = DEFAULT_COMPLETENESS_TOLERANCE

    def __post_init__(self) -> None:
        if not 0 <= self.completeness_tolerance < 1:
            raise ValueError(f"completeness_tolerance must be in [0, 1), got {self.completeness_tolerance}")


def create_expert_server(backend: Backend, config: ExpertServerConfig | None = None) -> MCPServer:
    """Creates an expert MCP server over a platform.

    The server keeps the state of one investigation (the datasets flagged so far, the escalations): create one per
    investigation. Its tools run one at a time, even when a client calls several of them concurrently.

    Args:
        backend: The platform to expose; the server reads it and never changes it.
        config: Configuration; the defaults of :class:`ExpertServerConfig` if omitted.

    Returns:
        A server with five tools: ``get_overview``, ``get_dataset_health``, ``get_root_cause``,
        ``get_blast_radius``, ``get_execution_log_analysis``, and the escalation ``request_deeper_access``.
    """
    investigation = _Investigation(backend, config or ExpertServerConfig())
    server = MCPServer(NAME, instructions=INSTRUCTIONS, version=__version__)
    lock = threading.Lock()
    for tool, hints in (
        (investigation.get_overview, READ_ONLY),
        (investigation.get_dataset_health, READ_ONLY),
        (investigation.get_root_cause, READ_ONLY),
        (investigation.get_blast_radius, READ_ONLY),
        (investigation.get_execution_log_analysis, READ_ONLY),
        (investigation.request_deeper_access, ESCALATION),
    ):
        server.tool(description=text("tools", tool.__name__, "description"), annotations=hints)(_serialized(tool, lock))
    return server


def _serialized[**P, R](tool: Callable[P, R], lock: threading.Lock) -> Callable[P, R]:
    """Returns the tool, run under the lock: the SDK runs synchronous tools in worker threads, concurrently."""

    @functools.wraps(tool)
    def serialized(*args: P.args, **kwargs: P.kwargs) -> R:
        with lock:
            return tool(*args, **kwargs)

    return serialized


class _Investigation:
    """The state of one investigation, and the tools of the server as methods, described to the agent in ``texts.toml``.

    Not thread-safe, as the flagged datasets and the caches of the backend change as tools answer: the server runs
    its tools one at a time.
    """

    def __init__(self, backend: Backend, config: ExpertServerConfig) -> None:
        self._backend = backend
        self._config = config
        self._physician = Physician(backend, completeness_tolerance=config.completeness_tolerance)
        self._flagged: set[str] = set()

    def _resolve(self, entities: list[str]) -> tuple[list[str], list[str]]:
        names = list(dict.fromkeys(entities))
        known = self._backend.datasets
        return [name for name in names if name in known], [name for name in names if name not in known]

    def _known(self, name: str) -> str:
        if name not in self._backend.datasets:
            raise ToolError(UNKNOWN_DATASET.format(name=name))
        return name

    def _upstream_alerts(self, names: list[str]) -> list[dict[str, Any]]:
        nearest: dict[str, int] = {}
        for name in names:
            for trail in self._physician.upstream_anomalies(name):
                nearest[trail.dataset] = min(trail.distance, nearest.get(trail.dataset, trail.distance))
        self._flagged.update(nearest)
        return [
            {"distance": distance, **self._summary(self._physician.health(dataset))}
            for dataset, distance in sorted(nearest.items(), key=lambda item: (item[1], item[0]))
        ]

    def _summary(self, health: Health) -> dict[str, Any]:
        run = health.latest_run
        return {
            "dataset": health.dataset,
            "criticality": self._backend.dataset(health.dataset).criticality.value,
            "anomalies": _json.anomalies(health.anomalies),
            "latest_run": None if run is None else {"id": run.id, "status": run.status.value},
        }

    def get_overview(
        self,
        entities: Annotated[
            list[str], Field(description="Names of the datasets to check, such as the dataset of an alert.")
        ],
    ) -> dict[str, Any]:
        """Level 0: whether anything is wrong with some datasets or, if not, with their upstream."""
        resolved, unresolved = self._resolve(entities)
        problematic = [health for health in map(self._physician.health, resolved) if not health.healthy]
        self._flagged.update(health.dataset for health in problematic)
        answer: dict[str, Any] = {
            "ds": _json.day(self._backend.latest_ds),
            "checked": len(resolved),
            "problematic": [self._summary(health) for health in problematic],
        }
        if unresolved:
            answer["unresolved"] = unresolved
        if problematic:
            answer["next_step"] = TO_ROOT_CAUSE
            return answer
        contradictions = [c for name in resolved for c in self._physician.contradictions(name)]
        if contradictions:
            answer["false_alarms"] = [
                {"dataset": c.dataset, "assertion": c.assertion, "explanation": c.explanation} for c in contradictions
            ]
        alerts = self._upstream_alerts(resolved)
        if alerts:
            answer["upstream_anomalies"] = alerts
            answer["next_step"] = _upstream_step(alerts)
            return answer
        answer["next_step"] = STOP
        return answer

    def get_dataset_health(
        self,
        entities: Annotated[list[str], Field(description="Names of the datasets to examine.")],
        problematic_only: Annotated[bool, Field(description="Leave out the healthy datasets.")] = True,  # noqa: FBT002
    ) -> dict[str, Any]:
        """Level 1: the health of the latest partition of some datasets, dimension by dimension."""
        resolved, unresolved = self._resolve(entities)
        healths = [self._physician.health(name) for name in resolved]
        shown = [health for health in healths if not (problematic_only and health.healthy)]
        answer: dict[str, Any] = {
            "ds": _json.day(self._backend.latest_ds),
            "datasets": [_health(self._backend, health) for health in shown],
        }
        if len(shown) < len(healths):
            answer["healthy_left_out"] = len(healths) - len(shown)
        if unresolved:
            answer["unresolved"] = unresolved
        self._flagged.update(health.dataset for health in shown if not health.healthy)
        return answer

    def get_root_cause(
        self,
        entity: Annotated[str, Field(description="Name of a problematic dataset.")],
    ) -> dict[str, Any]:
        """Level 1: where the anomalies of a dataset start, walking its lineage upstream through anomalous datasets."""
        name = self._known(entity)
        if self._physician.health(name).healthy:
            alerts = self._upstream_alerts([name])
            if alerts:
                return {
                    "entity": name,
                    "root_causes": [],
                    "upstream_anomalies": alerts,
                    "next_step": _upstream_step(alerts),
                }
            return {"entity": name, "root_causes": [], "next_step": HEALTHY_UPSTREAM.format(dataset=name, stop=STOP)}
        roots, pruned = self._physician.upstream_roots(name)
        self._flagged.update(dataset for trail in roots for dataset in trail.path)
        return {
            "entity": name,
            "root_causes": [
                {
                    "distance": trail.distance,
                    "path": list(trail.path),
                    **self._summary(self._physician.health(trail.dataset)),
                }
                for trail in roots
            ],
            "healthy_upstream_pruned": pruned,
            "next_step": TO_LOG_ANALYSIS,
        }

    def get_blast_radius(
        self,
        entity: Annotated[str, Field(description="Name of a root cause dataset.")],
        critical_only: Annotated[bool, Field(description="Return only high-criticality datasets.")] = True,  # noqa: FBT002
    ) -> dict[str, Any]:
        """Level 1: the datasets computed, directly or not, from a dataset: those its incident reaches."""
        name = self._known(entity)
        trails = self._physician.downstream(name)
        shown = [
            trail
            for trail in trails
            if not critical_only or self._backend.dataset(trail.dataset).criticality is Criticality.HIGH
        ]
        return {
            "entity": name,
            "downstream_total": len(trails),
            "impacted": [_impact(self._backend, self._physician, trail) for trail in shown],
        }

    def get_execution_log_analysis(
        self,
        run_id: Annotated[str, Field(description="Identifier of a run, as a level 1 answer returns it.")],
    ) -> dict[str, Any]:
        """Level 2: a run explained from its log, which is never returned."""
        try:
            run = self._backend.run(run_id)
        except KeyError:
            raise ToolError(UNKNOWN_RUN.format(run_id=run_id)) from None
        output = self._backend.output(run_id)
        if self._config.progressive_unlock and output not in self._flagged:
            raise ToolError(LOCKED_RUN.format(run_id=run_id, output=output))
        analysis = analyze(self._backend.log(run_id))
        main = analysis.main_finding
        meanings = {pattern.name: pattern.meaning for pattern in NOISE}
        answer: dict[str, Any] = {
            "run": _json.run(run),
            "lines_read": analysis.lines,
            "main_finding": None
            if main is None
            else {"kind": main.pattern.name, "meaning": main.pattern.meaning, "line": main.first_line},
        }
        if main is None and analysis.errors:
            answer["main_finding"] = {"kind": "error", "meaning": UNEXPLAINED_ERROR, "line": analysis.errors[0]}
        if analysis.errors:
            answer["errors"] = list(analysis.errors)
        answer["other_findings"] = [
            {"kind": f.pattern.name, "meaning": f.pattern.meaning, "count": f.count} for f in analysis.findings[1:]
        ]
        answer["noise_ignored"] = [
            {"kind": kind, "meaning": meanings[kind], "count": count} for kind, count in analysis.noise.items()
        ]
        return answer

    def request_deeper_access(
        self,
        justification: Annotated[
            str, Field(description="What you need to see, why the other tools cannot tell you, and what you found.")
        ],
    ) -> dict[str, Any]:
        """Escalation: pages the on-call data engineer instead of opening raw access."""
        if not justification.strip():
            raise ToolError(EMPTY_JUSTIFICATION)
        return {"status": "escalated", "next_step": ESCALATED}


def _upstream_step(alerts: list[dict[str, Any]]) -> str:
    nearest = [alert["dataset"] for alert in alerts if alert["distance"] == alerts[0]["distance"]]
    return TO_UPSTREAM.format(datasets=", ".join(nearest[:3]))


def _health(backend: Backend, health: Health) -> dict[str, Any]:
    dataset = backend.dataset(health.dataset)
    partition = health.partition
    run = health.latest_run
    return {
        "dataset": health.dataset,
        "criticality": dataset.criticality.value,
        "owner": dataset.owner,
        "deadline": _json.instant(backend.deadline(health.dataset, health.ds)),
        "landed_at": None if partition is None else _json.instant(partition.landed_at),
        "row_count": None if partition is None else partition.row_count,
        "median_row_count": None if health.median_rows is None else round(health.median_rows),
        "latest_run": None if run is None else _json.run(run),
        "anomalies": _json.anomalies(health.anomalies),
    }


def _impact(backend: Backend, physician: Physician, trail: Trail) -> dict[str, Any]:
    dataset = backend.dataset(trail.dataset)
    health = physician.health(trail.dataset)
    return {
        "dataset": trail.dataset,
        "distance": trail.distance,
        "criticality": dataset.criticality.value,
        "owner": dataset.owner,
        "own_checks_noticed": not health.healthy,
    }
