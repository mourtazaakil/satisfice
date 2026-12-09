"""The live adapter: a real platform read from DataHub (catalog, lineage), Airflow (runs, logs) and the warehouse.

Everything but logs is read once, when :class:`LiveBackend` is created: it is a snapshot of the platform.
"""

from satisfice.live._backend import LiveBackend
from satisfice.live._config import LiveConfig

__all__ = ["LiveBackend", "LiveConfig"]
