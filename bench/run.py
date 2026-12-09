"""Runs one benchmark investigation: one OpenCode agent, one scenario, one condition, one model.

    uv run bench/run.py missing-file expert --model opencode-go/deepseek-v4.1-flash [--dry-run]

The agent works in a fresh git work dir outside the repository whose ``opencode.json`` gives it the MCP servers of the
condition and nothing else. Output: ``<runs-dir>/<label>/`` with ``meta.json``, ``events.jsonl`` and ``stderr.txt``,
graded by ``bench/report.py``. OpenCode reads the provider API key from the environment; this script never sets it.
"""

from __future__ import annotations

import argparse
import itertools
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from satisfice.live import LiveConfig

BENCH = Path(__file__).resolve().parent
# Several times the longest investigation observed: cuts a looping or hung agent, never a slow valid one.
TIMEOUT_SECONDS = 1200
# Server start probe: a first start downloads the server and its environment; later starts take seconds.
SETUP_SECONDS = 600
# condition -> (MCP servers, skill copied into the work dir)
CONDITIONS = {
    "raw": ("raw", None),
    "raw-skill": ("raw", "data-incident-triage"),
    "raw-recipes": ("raw", "data-incident-triage-plus"),
    "expert": ("expert", None),
    "expert-decision": ("expert", "incident-decision"),
}
# Every built-in tool of OpenCode is off and file, shell and web access denied: the agent only has its MCP tools.
BUILTIN_TOOLS = "bash edit write read grep glob list patch webfetch websearch task todowrite todoread codesearch lsp"
DENIED_PERMISSIONS = ("edit", "bash", "webfetch", "read", "external_directory")
# User-level skills and instructions (OpenCode's, Claude Code's) must not leak into any condition.
OPENCODE_ENVIRONMENT = {"OPENCODE_DISABLE_EXTERNAL_SKILLS": "1", "OPENCODE_DISABLE_CLAUDE_CODE": "1"}


def uvx(package: str, version: str, python: str, *args: str) -> list[str]:
    """Command of a community server in its frozen environment (the lock adds undeclared requirements and pins)."""
    lock = str(BENCH / "locks" / f"{package}.txt")
    requirements = ("--with-requirements", lock, "--overrides", lock)
    return ["uvx", "--python", python, *requirements, "--from", f"{package}=={version}", package, *args]


def local(command: list[str], **environment: str) -> dict[str, Any]:
    """OpenCode entry of a local MCP server."""
    return {"type": "local", "command": command} | ({"environment": environment} if environment else {})


def servers(kind: str, as_of: str) -> dict[str, Any]:
    """MCP servers of a condition: the pinned community servers, read-only, or the expert server as of the day."""
    e = LiveConfig.from_env()  # the SATISFICE_* endpoints, shared with the expert server
    if kind == "expert":  # pinned to the scenario day: later days are invisible to it
        command = ["uv", "run", "--project", str(BENCH.parent), "satisfice-mcp", "--as-of", as_of]
        return {"observability": local(command, **{k: v for k, v in os.environ.items() if k.startswith("SATISFICE_")})}
    airflow = ("--read-only", "--apis", "dag", "--apis", "dagrun", "--apis", "taskinstance")
    return {
        # No token: the local quickstart has no metadata service authentication. LOGURU_LEVEL: the default DEBUG logs
        # fill the stderr pipe, which OpenCode does not drain, and the server hangs.
        "datahub": local(
            uvx("mcp-server-datahub", "0.8.0", "3.13"),
            DATAHUB_GMS_URL=e.datahub_url,
            DATAHUB_GMS_TOKEN="",
            LOGURU_LEVEL="ERROR",
        ),
        "warehouse": local(uvx("postgres-mcp", "0.3.0", "3.13", "--access-mode", "restricted", e.warehouse_dsn)),
        "airflow": local(
            uvx("mcp-server-apache-airflow", "0.2.11", "3.12", *airflow),
            AIRFLOW_HOST=e.airflow_url,
            AIRFLOW_USERNAME=e.airflow_user,
            AIRFLOW_PASSWORD=e.airflow_password,
        ),
    }


def prepare_workdir(condition: str, as_of: str) -> Path:
    """Creates the fresh git work dir of a run with its ``opencode.json`` and the skill of the condition, if any."""
    kind, skill = CONDITIONS[condition]
    permission: dict[str, Any] = dict.fromkeys(DENIED_PERMISSIONS, "deny")
    permission["skill"] = {"*": "deny", skill: "allow"} if skill else "deny"  # also hides OpenCode's bundled skills
    config = {
        "$schema": "https://opencode.ai/config.json",
        "mcp": servers(kind, as_of),
        "tools": dict.fromkeys(BUILTIN_TOOLS.split(), False),
        "permission": permission,
    }
    workdir = Path(tempfile.mkdtemp(prefix="satisfice-run-"))
    subprocess.run(["git", "init", "-q"], cwd=workdir, check=True)
    (workdir / "opencode.json").write_text(json.dumps(config, indent=1))
    if skill:
        shutil.copytree(BENCH / "skills" / skill, workdir / ".opencode" / "skills" / skill)
    return workdir


def check_servers(workdir: Path) -> None:
    """Starts every server with ``--help``, so downloads stay out of the measured run and a broken server stops it."""
    for name, server in json.loads((workdir / "opencode.json").read_text())["mcp"].items():
        command, env = [*server["command"], "--help"], {**os.environ, **server.get("environment", {})}
        result = subprocess.run(command, env=env, input=b"", capture_output=True, timeout=SETUP_SECONDS, check=False)
        if result.returncode != 0:  # OpenCode would silently go on without its tools
            sys.exit(f"MCP server {name!r} cannot start:\n{result.stderr[-2000:].decode(errors='replace')}")


def launch(workdir: Path, model: str, prompt: str, out_dir: Path) -> int | None:
    """Runs OpenCode in ``workdir``; returns its exit code, or None on timeout."""
    command = ["opencode", "run", "--dir", str(workdir), "-m", model, "--format", "json", prompt]
    env = {**os.environ, "PWD": str(workdir), **OPENCODE_ENVIRONMENT}
    with (out_dir / "events.jsonl").open("w") as out, (out_dir / "stderr.txt").open("w") as err:
        # Own session: on timeout or interruption the whole process group goes, MCP servers included.
        process = subprocess.Popen(
            command, cwd=workdir, env=env, stdin=subprocess.DEVNULL, stdout=out, stderr=err, start_new_session=True
        )
        try:
            return process.wait(timeout=TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            return None
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()


def revision() -> str:
    """Returns the commit of the repository, suffixed with ``-dirty`` if the measured code has local changes."""
    command = ["git", "-C", str(BENCH.parent), "describe", "--always", "--dirty"]
    return subprocess.run(command, capture_output=True, text=True, check=True).stdout.strip()


def main() -> None:
    """Runs (or, with ``--dry-run``, only prepares) one investigation."""
    scenarios = json.loads((BENCH / "scenarios.json").read_text())
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("scenario", choices=list(scenarios))
    parser.add_argument("condition", choices=list(CONDITIONS))
    parser.add_argument("--model", required=True, help="OpenCode model, e.g. opencode-go/deepseek-v4.1-flash")
    parser.add_argument("--label", help="run directory name (default: <scenario>.<condition>.<model>.<n>)")
    parser.add_argument("--runs-dir", type=Path, default=BENCH / "runs")
    parser.add_argument("--dry-run", action="store_true", help="prepare the work dir, print it and the prompt")
    args = parser.parse_args()
    scenario = scenarios[args.scenario]
    prompt = (BENCH / "prompt.md").read_text().replace("{alert}", scenario["alert"])
    workdir = prepare_workdir(args.condition, scenario["ds"])
    if args.dry_run:
        print(workdir, prompt, sep="\n")
        return
    stem = f"{args.scenario}.{args.condition}.{args.model.rsplit('/', 1)[-1]}"
    label = args.label or next(
        f"{stem}.{n}" for n in itertools.count(1) if not (args.runs_dir / f"{stem}.{n}").exists()
    )
    out_dir = args.runs_dir / label
    try:
        version = subprocess.run(["opencode", "--version"], capture_output=True, text=True, check=True).stdout.strip()
        meta = {
            "scenario": args.scenario,
            "condition": args.condition,
            "model": args.model,
            "opencode": version,
            "revision": revision(),
            "started": datetime.now(UTC).isoformat(timespec="seconds"),
        }
        check_servers(workdir)
        out_dir.mkdir(parents=True, exist_ok=True)  # an explicit label reruns in place
        (out_dir / "meta.json").write_text(json.dumps(meta, indent=1))
        start = time.monotonic()  # wall time of OpenCode, MCP start-up included; report.py times the events instead
        code = launch(workdir, args.model, prompt, out_dir)
        seconds = round(time.monotonic() - start)
    finally:
        shutil.rmtree(workdir)
    (out_dir / "meta.json").write_text(json.dumps({**meta, "exit_code": code, "seconds": seconds}, indent=1))
    print(label, "timed out" if code is None else f"exit {code}", f"{seconds} s", file=sys.stderr)


if __name__ == "__main__":
    main()
