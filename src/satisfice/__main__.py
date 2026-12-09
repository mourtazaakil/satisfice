"""Serves the expert MCP server over stdio, on the platform set by the SATISFICE_* environment variables."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from datetime import date

import psycopg

from satisfice import __version__
from satisfice.live import LiveBackend, LiveConfig
from satisfice.server import create_expert_server

PROGRAM = "satisfice-mcp"


def main(argv: Sequence[str] | None = None) -> None:
    """Serves the expert server until the client disconnects; exits with a message on invalid input."""
    parser = argparse.ArgumentParser(prog=PROGRAM, description=__doc__)
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    parser.add_argument(
        "--as-of",
        type=_day,
        metavar="YYYY-MM-DD",
        help="behave as if this day were the latest: later runs and partitions are invisible",
    )
    arguments = parser.parse_args(argv)
    try:
        config = LiveConfig.from_env(as_of=arguments.as_of)
    except ValueError as error:
        parser.error(str(error))
    try:
        backend = LiveBackend(config)
    except (OSError, ValueError, RuntimeError, psycopg.Error) as error:
        sys.exit(f"{PROGRAM}: cannot read the platform: {error}")
    create_expert_server(backend).run("stdio")


def _day(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected a day as YYYY-MM-DD, got {value!r}") from None


if __name__ == "__main__":
    main()
