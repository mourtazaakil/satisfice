"""The satisfice-mcp command: invalid input and an unreadable platform end with a message, not a traceback."""

from __future__ import annotations

import pytest

from satisfice import __main__ as command
from satisfice.__main__ import main


@pytest.mark.parametrize(
    ("argv", "environment", "message"),
    [
        (["--as-of", "2026-13-01"], {}, "expected a day as YYYY-MM-DD, got '2026-13-01'"),
        ([], {"SATISFICE_AIRFLOW_URL": "localhost:8081"}, "SATISFICE_AIRFLOW_URL"),
    ],
)
def test_invalid_input_fails_before_reading_the_platform(
    argv: list[str],
    environment: dict[str, str],
    message: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    for name, value in environment.items():
        monkeypatch.setenv(name, value)
    with pytest.raises(SystemExit) as exit_info:
        main(argv)
    assert exit_info.value.code == 2
    assert message in capsys.readouterr().err


def test_an_unreadable_platform_exits_with_a_message(monkeypatch: pytest.MonkeyPatch) -> None:
    def unreadable(_: object) -> None:
        raise RuntimeError("DataHub GraphQL error")

    monkeypatch.setattr(command, "LiveBackend", unreadable)
    with pytest.raises(SystemExit, match="cannot read the platform: DataHub GraphQL error"):
        main([])


def test_version_names_the_command(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit):
        main(["--version"])
    assert capsys.readouterr().out.startswith("satisfice-mcp ")
