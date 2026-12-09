"""Where the services of a live platform are, from code or from ``SATISFICE_*`` environment variables."""

from __future__ import annotations

import os
import urllib.parse
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Final, NoReturn, Self

ENVIRONMENT: Final = {
    "datahub_url": "SATISFICE_DATAHUB_URL",
    "warehouse_dsn": "SATISFICE_WAREHOUSE_DSN",
    "airflow_url": "SATISFICE_AIRFLOW_URL",
    "airflow_user": "SATISFICE_AIRFLOW_USER",
    "airflow_password": "SATISFICE_AIRFLOW_PASSWORD",
    "dags": "SATISFICE_DAGS",
    "catalog_platform": "SATISFICE_CATALOG_PLATFORM",
}
"""Environment variable that sets each field, for :meth:`LiveConfig.from_env`."""


@dataclass(frozen=True, slots=True, kw_only=True)
class LiveConfig:
    """Where the services of the live platform are. The defaults are the local docker stack of ``infra/``.

    Attributes:
        datahub_url: Base URL of DataHub GMS.
        warehouse_dsn: libpq connection string of the warehouse.
        airflow_url: Base URL of the Airflow webserver.
        airflow_user: Airflow user, for basic authentication.
        airflow_password: Airflow password, for basic authentication.
        dags: DAGs that run the platform, one run per day each, in order of preference when DataHub says that
            several of them produce the same dataset.
        catalog_platform: URN of the DataHub platform whose datasets form the catalog.
        as_of: If set, the backend behaves as if this day were the latest: runs, partitions and test results of
            later days are invisible in every DAG, and ``now`` is the end of this day.

    Raises:
        ValueError: If a URL is not an absolute ``http`` or ``https`` URL, the DSN or the Airflow user is empty, or
            ``dags`` is empty or holds an empty name. The message names the field and its environment variable.
    """

    # The defaults are the local docker stack of infra/: its credentials are local demo values, not secrets. The
    # fields that hold a password are left out of repr, so that a traceback or a log never shows them.
    datahub_url: str = "http://localhost:8080"
    warehouse_dsn: str = field(default="postgresql://platform:whpass2026@localhost:5433/warehouse", repr=False)
    airflow_url: str = "http://localhost:8081"
    airflow_user: str = "admin"
    airflow_password: str = field(default="admin", repr=False)
    dags: tuple[str, ...] = ("platform_daily", "domains_daily")
    catalog_platform: str = "urn:li:dataPlatform:dbt"
    as_of: date | None = None

    def __post_init__(self) -> None:
        for name in ("datahub_url", "airflow_url"):
            url = urllib.parse.urlsplit(getattr(self, name))
            if url.scheme not in {"http", "https"} or not url.netloc:
                _invalid(name, getattr(self, name), "an absolute http(s) URL, such as http://localhost:8080")
        for name in ("warehouse_dsn", "airflow_user", "catalog_platform"):
            if not getattr(self, name).strip():
                _invalid(name, getattr(self, name), "a non-empty string")
        if not self.dags or not all(dag.strip() for dag in self.dags):
            _invalid("dags", ",".join(self.dags), "one or more comma-separated DAG ids, such as platform_daily")

    @classmethod
    def from_env(cls, environ: Mapping[str, str] = os.environ, *, as_of: date | None = None) -> Self:
        """Returns the configuration set by environment variables, with defaults for those that are unset.

        ===============================  ======================================================
        Variable                         Default
        ===============================  ======================================================
        ``SATISFICE_DATAHUB_URL``        ``http://localhost:8080``
        ``SATISFICE_WAREHOUSE_DSN``      ``postgresql://platform:...@localhost:5433/warehouse``
        ``SATISFICE_AIRFLOW_URL``        ``http://localhost:8081``
        ``SATISFICE_AIRFLOW_USER``       ``admin``
        ``SATISFICE_AIRFLOW_PASSWORD``   ``admin``
        ``SATISFICE_DAGS``               ``platform_daily,domains_daily`` (comma-separated)
        ``SATISFICE_CATALOG_PLATFORM``   ``urn:li:dataPlatform:dbt``
        ===============================  ======================================================

        Args:
            environ: Environment to read; the process environment if omitted.
            as_of: Day the backend behaves as if it were the latest; see :attr:`as_of`.

        Raises:
            ValueError: If a variable is set to an invalid value.
        """
        values: dict[str, Any] = {
            name: environ[variable] for name, variable in ENVIRONMENT.items() if variable in environ
        }
        if "dags" in values:
            values["dags"] = tuple(dag.strip() for dag in values["dags"].split(","))
        return cls(**values, as_of=as_of)


def _invalid(field: str, value: str, expected: str) -> NoReturn:
    raise ValueError(f"{field} ({ENVIRONMENT[field]}) must be {expected}, got {value!r}")
