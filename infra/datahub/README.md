# datahub

Trimmed copy of the official **DataHub** v1.9.0 quickstart compose: GMS, frontend, OpenSearch 2.19, Kafka (KRaft),
MySQL 8.2 and the one-shot `system-update` job; `datahub-actions` is left out. It catalogs the platform of
`../platform/` (datasets, lineage, ownership, dbt test results).

## Usage

Commands run in this directory; `docker network create satisfice` is a one-time prerequisite.

    docker compose up -d      # start; the first start pulls about 3 GB of images
    docker compose down       # stop, keep metadata; `down -v` also wipes it

GMS turns healthy about 85 s after `up -d` once images are present, the frontend at about the same time.

## Services

| Service | Host URL | On network `satisfice` | Notes |
|---|---|---|---|
| GMS | `http://localhost:8080` | `datahub-gms:8080` | `/health`, REST, `/api/graphql`; no token (`METADATA_SERVICE_AUTH_ENABLED=false`) |
| Frontend | `http://localhost:9002` | `datahub-frontend-react:9002` | login `datahub` / `datahub` |

Other services are not published to the host. Every credential (UI login, MySQL, client secrets, token salt and
signing key) is a local demo default written as `${VAR:-default}` in `docker-compose.yml`, most of them the upstream
quickstart's own, as is the DataHub version (`DATAHUB_VERSION`); the environment or an `.env` file overrides them.

Approximate memory: GMS 1.5 GiB (heap `1g`, limit `2g`), OpenSearch 1.4 GiB (heap `1g`), frontend 0.45 GiB, MySQL
0.4 GiB, Kafka 0.4 GiB; about 4.2 GiB in total.

## Operations

- Images come from `mirror.gcr.io/<namespace>/<image>` to avoid Docker Hub rate limits. The mirror may answer with a
  transient per-minute quota error: `until docker compose pull; do sleep 60; done`.
- Hard-delete an entity with the CLI: `DATAHUB_GMS_URL=http://localhost:8080 datahub delete --urn <urn> --hard --force`.
  Deleted entities may stay in search results for a few seconds.
