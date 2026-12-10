<a id="readme-top"></a>

[![License][license-shield]][license-url]
[![CI][ci-shield]][ci-url]
[![Python][python-shield]][python-url]

<div align="center">
  <h3 align="center">satisfice</h3>
  <p align="center">
    An MCP server that makes AI agents triage data incidents the way an experienced data engineer does:
    look where it matters, and stop when it is enough.
    <br />
    <a href="https://github.com/mourtazaakil/satisfice/issues/new?labels=bug">Report Bug</a>
    &middot;
    <a href="https://github.com/mourtazaakil/satisfice/issues/new?labels=enhancement">Request Feature</a>
  </p>
</div>

<details>
  <summary>Table of Contents</summary>
  <ol>
    <li><a href="#about-the-project">About The Project</a><ul><li><a href="#built-with">Built With</a></li></ul></li>
    <li><a href="#getting-started">Getting Started</a>
      <ul><li><a href="#prerequisites">Prerequisites</a></li><li><a href="#installation">Installation</a></li></ul>
    </li>
    <li><a href="#usage">Usage</a></li>
    <li><a href="#technical-limitations">Technical limitations</a></li>
    <li><a href="#contributing">Contributing</a></li>
    <li><a href="#license">License</a></li>
    <li><a href="#contact">Contact</a></li>
  </ol>
</details>

## About The Project

An experienced data engineer facing an alert opens two or three tables, understands what happened and stops. An agent
given the raw tools of the same platform (catalog, warehouse, orchestrator) does the opposite: it walks the catalog,
queries tables and reads logs, and reaches the same conclusion, at best, after reading far more than the incident
needed. The expert does not read faster, but knows what to ignore. This is **satisficing**, in the sense of Herbert Simon: stopping
the search once the answer is good enough.

That knowledge can live in the prompt, in a skill, or in the tools themselves. `satisfice` puts it in the tools. Its
expert MCP server exposes a funnel instead of raw access: an overview first, then health, root cause and blast radius,
then the analysis of a run's log. The overview and the root cause say whether to go one level deeper or to stop,
healthy branches of the lineage are pruned by the server, logs unlock only for the datasets the lineage points to, and
the only way past the funnel is to page a human. The design is described in [`docs/design.md`](docs/design.md).

The repository also ships what is needed to measure the three options on a real platform: a local data platform
(`infra/`) and a benchmark (`bench/`) in which the same agent investigates the same incidents with the raw servers,
with the raw servers and a skill, and with the expert server.

On 12 incidents of that platform (December 2026, OpenCode with DeepSeek v4.1 flash, 3 runs per incident; 9 incidents
used while building the server, 2 written after it was frozen), median costs on the first set:

| Condition | Exact, dev (27 runs) | Exact, heldout (6 runs) | Tool calls | Input tokens | Seconds |
| --- | --- | --- | --- | --- | --- |
| Raw servers | 22/27 | 6/6 | 49 | 1,023 k | 189 |
| Raw servers and recipes | 23/27 | 6/6 | 19 | 294 k | 77 |
| Expert server | 24/27 | 0/6 | 4 | 16 k | 21 |

The expert server has the verdict and the root cause of every dev incident right, with GLM 5.3 flash as well, for
about 1/65 of the tokens. The two heldout incidents change values, not volumes, timing or runs, which none of its
checks measures: it answers "no incident" while the raw servers find them. The full tables (both models, every
condition, a third heldout scenario left out of these figures), the caveats and the threshold sensitivity are in
[`bench/README.md`](bench/README.md#results).

### Built With

* [MCP Python SDK][mcp-url], the server and its tools
* [DataHub][datahub-url], [Apache Airflow][airflow-url] and [PostgreSQL][postgres-url], read by the live adapter
* [dbt][dbt-url], [astronomer-cosmos][cosmos-url] and [MinIO][minio-url], in the demo platform
* [OpenCode][opencode-url], the agent of the benchmark

<p align="right">(<a href="#readme-top">↑</a>)</p>

## Getting Started

### Prerequisites

* Python 3.12 or later and [uv][uv-url]
* A platform to observe: DataHub for the catalog and lineage, Airflow 2 for the runs and logs, a Postgres warehouse
  whose tables have a `ds` day column. The stack of `infra/` provides one; it needs Docker and about 10 GB of memory.

### Installation

```sh
uv tool install git+https://github.com/mourtazaakil/satisfice
```

<p align="right">(<a href="#readme-top">↑</a>)</p>

## Usage

`satisfice-mcp` serves the expert server over stdio. The platform is set by environment variables; the defaults are
the local stack of `infra/`.

| Variable | Default |
|---|---|
| `SATISFICE_DATAHUB_URL` | `http://localhost:8080` |
| `SATISFICE_WAREHOUSE_DSN` | `postgresql://platform:whpass2026@localhost:5433/warehouse` |
| `SATISFICE_AIRFLOW_URL` | `http://localhost:8081` |
| `SATISFICE_AIRFLOW_USER` / `SATISFICE_AIRFLOW_PASSWORD` | `admin` / `admin` |
| `SATISFICE_DAGS` | `platform_daily,domains_daily` |
| `SATISFICE_CATALOG_PLATFORM` | `urn:li:dataPlatform:dbt` |

`--as-of YYYY-MM-DD` makes the server behave as if that day were the latest, which replays a past incident;
`--version` prints the version.

To trace the tool calls and the HTTP and SQL calls behind them, install the `otel` extra
(`uv tool install "satisfice[otel] @ git+https://github.com/mourtazaakil/satisfice"`) and start the server with
`opentelemetry-instrument satisfice-mcp`, configured by the standard `OTEL_*` variables (OTLP over HTTP). Never use
the console exporter: stdout carries the MCP protocol.

Declare it in the MCP configuration of the agent, for example in OpenCode's `opencode.json`:

```json
{
  "mcp": {
    "satisfice": { "type": "local", "command": ["satisfice-mcp"] }
  }
}
```

The agent then starts with `get_overview` on the dataset of an alert and follows the `next_step` of its answers.
To run the platform locally and reproduce the benchmark, see [`bench/README.md`](bench/README.md).

<p align="right">(<a href="#readme-top">↑</a>)</p>

## Technical limitations

* One adapter: DataHub, Airflow 2 and a Postgres warehouse partitioned by `ds`. Other stacks need their own
  implementation of the `Backend` port.
* Timeliness is not judged on the live platform: landing times of a backfilled history say nothing about deadlines.
* A dataset that no configured DAG produces has no runs: only its completeness, from the warehouse, is judged.
* Log analysis relies on deterministic patterns (`src/satisfice/server/log_patterns.toml`) tuned on the Airflow and
  dbt logs of the demo platform; unknown errors are still extracted, but without an explanation.
* The completeness tolerance (20% around the median of the previous partitions) and the content tolerance (a share of
  rows changed since the previous partition halved against its median) suit the demo platform, where the first is
  right only between 11% and 24% ([threshold sensitivity](bench/README.md#threshold-sensitivity)); other platforms
  need their own values (`ExpertServerConfig`).
* Rows are compared with the previous partition in the warehouse: on large tables this check is costly, and it
  ignores the load metadata columns of the demo platform (`_loaded_at`, `_source_file`).
* The server judges whether a dataset is on time, complete, run successfully and changed as usual, not what its
  values are: a fault that rewrites values (identifiers, amounts) passes as healthy.
* The blast radius follows the lineage: every high-criticality dataset downstream is listed, including those that read
  an anomalous dataset without depending on the anomalous columns.
* Benchmark results come from one demo platform, 12 scenarios and two small models; the raw servers see the days after
  the scenario day while the expert server is pinned to it (see [`bench/README.md`](bench/README.md#caveats)).

<p align="right">(<a href="#readme-top">↑</a>)</p>

## Contributing

Contributions are welcome; see [`CONTRIBUTING.md`](CONTRIBUTING.md).

<p align="right">(<a href="#readme-top">↑</a>)</p>

## License

Distributed under the Apache License 2.0. See [`LICENSE`](LICENSE).

<p align="right">(<a href="#readme-top">↑</a>)</p>

## Contact

Project link: [https://github.com/mourtazaakil/satisfice](https://github.com/mourtazaakil/satisfice)

<p align="right">(<a href="#readme-top">↑</a>)</p>

[license-shield]: https://img.shields.io/github/license/mourtazaakil/satisfice.svg
[license-url]: https://github.com/mourtazaakil/satisfice/blob/main/LICENSE
[ci-shield]: https://img.shields.io/github/actions/workflow/status/mourtazaakil/satisfice/ci.yml?branch=main
[ci-url]: https://github.com/mourtazaakil/satisfice/actions/workflows/ci.yml
[python-shield]: https://img.shields.io/badge/python-3.12%2B-blue.svg
[python-url]: https://www.python.org/
[mcp-url]: https://github.com/modelcontextprotocol/python-sdk
[datahub-url]: https://datahubproject.io/
[airflow-url]: https://airflow.apache.org/
[postgres-url]: https://www.postgresql.org/
[dbt-url]: https://www.getdbt.com/
[cosmos-url]: https://github.com/astronomer/astronomer-cosmos
[minio-url]: https://min.io/
[opencode-url]: https://opencode.ai/
[uv-url]: https://docs.astral.sh/uv/
