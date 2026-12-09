# Contributing

## Layout

| Path | Content |
|---|---|
| `src/satisfice/server/` | the expert server; agent-facing text in `texts.toml`, log patterns in `log_patterns.toml` |
| `src/satisfice/live/` | the adapter for DataHub, Airflow and a Postgres warehouse |
| `src/satisfice/model.py`, `backend.py` | the values and the `Backend` port the server depends on |
| `tests/` | behavior tests, on small hand-written platforms |
| `infra/` | the local DataHub and data platform |
| `bench/` | the benchmark: scenarios, fault injection, runner, grading |
| `docs/` | design |

## Development

```sh
uv sync
uv run pre-commit install
uv run pre-commit run --all-files && uv run mypy && uv run pytest
```

The same checks run in CI on Python 3.12, 3.13 and 3.14.

## Conventions

* Files stay under about 300 lines, folders hold 3 to 12 files, and a function does one thing.
* The public surface is minimal: only what callers use is public; everything else is private to its module.
* Idiomatic, typed Python (`mypy --strict`); public APIs documented in Google style, private helpers in one line. The
  first sentence of a docstring fits on one line and is in the present tense.
* No magic values: a named constant, with a comment saying why it has that value.
* No prose in code: what the agent reads goes in `texts.toml`, and its wording is part of the measured behavior.
  A change to it, to a tool or to a health judgment must say so and is compared on the benchmark.
* Errors fail early, with a message naming the input, the value and what was expected.
* Tests cover behavior users rely on; every fix comes with the test that would have caught it.
* Changes to `infra/` must keep the platform free of anything that hints at injected faults.
* Code, comments and docs are in American English.

## Commits

[Conventional Commits](https://www.conventionalcommits.org/): `type(scope): description`, with the types `feat`,
`fix`, `refactor`, `perf`, `test`, `docs`, `build`, `ci` and `chore`, the optional scopes `server`, `live`, `bench` and
`infra`, and an imperative, lowercase description. One concern per commit.

## Security

Never commit secrets, local `.env` overrides, benchmark runs (`bench/runs/`), dbt artifacts or CA bundles
(`infra/platform/build-certs/*.crt`). Report vulnerabilities privately, as described in `SECURITY.md`.
