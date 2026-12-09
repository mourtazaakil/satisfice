"""The data files of the server, next to this module: ``texts.toml`` (what the agent reads) and the log patterns."""

from __future__ import annotations

import tomllib
from importlib.resources import files
from typing import Any


def load(resource: str) -> dict[str, Any]:
    """Returns the content of a TOML file of this package."""
    return tomllib.loads(files(__name__).joinpath(resource).read_text(encoding="utf-8"))


_TEXTS = load("texts.toml")


def text(*path: str) -> str:
    """Returns the text at ``path`` in ``texts.toml``; raises :class:`KeyError` naming the path if there is none."""
    value: Any = _TEXTS
    for key in path:
        value = value.get(key) if isinstance(value, dict) else None
    if not isinstance(value, str):
        raise KeyError(f"texts.toml has no text {'.'.join(path)}")
    return value
