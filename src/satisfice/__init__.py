"""An expert MCP server that makes AI agents triage data incidents like an experienced data engineer.

The server (:mod:`satisfice.server`) exposes a funnel of tools whose answers say when to go deeper and when to stop.
It reads a platform through the :class:`~satisfice.backend.Backend` port; :mod:`satisfice.live` implements it over
DataHub, Airflow and a Postgres warehouse.
"""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version(__name__)
except PackageNotFoundError:  # pragma: no cover - running from sources that are not installed
    __version__ = "0+unknown"

__all__ = ["__version__"]
