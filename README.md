<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Temporal Workflows, Histories and Schedules in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-temporal/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-temporal/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-temporal/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-temporal?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/temporal/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-temporal</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

[Temporal](https://temporal.io) keeps every workflow execution, its full event history, its
in-flight activities, schedules and task queues behind a gRPC API. The Web UI and `temporal`
CLI show them one at a time. This worker turns them into SQL tables in DuckDB, so you can ask
"which workflow types failed most this week", "which activities needed more than three
attempts", or "which schedules are paused" with a `GROUP BY`.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/temporal/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'temporal' AS temporal (
  TYPE vgi,
  LOCATION 'github-auto://Query-farm/vgi-temporal'
);

-- Failed or timed-out runs per workflow type since January (filters run
-- server-side)
SELECT workflow_type, count(*) AS failures
FROM temporal.main.workflow_executions()
WHERE status IN ('Failed', 'TimedOut')
  AND start_time >= TIMESTAMPTZ '2026-01-01'
GROUP BY workflow_type
ORDER BY failures DESC;

-- The oldest open workflows on one task queue
SELECT workflow_id, start_time
FROM temporal.main.workflow_executions()
WHERE status = 'Running' AND task_queue = 'orders'
ORDER BY start_time
LIMIT 20;

-- How many executions are in each status
SELECT status, count
FROM temporal.main.count_workflow_executions()
ORDER BY count DESC;
```

## Secrets and configuration

All settings live in one DuckDB secret of type `temporal`. Without a secret the worker talks to
a local `temporal server start-dev` at `127.0.0.1:7233`, namespace `default`.

| Field | Meaning |
|---|---|
| `HOST` | Frontend gRPC address `host:port`. Temporal Cloud: `<namespace>.<account>.tmprl.cloud:7233` (mTLS) or `<region>.<cloud>.api.temporal.io:7233` (API key). Default `127.0.0.1:7233`. |
| `NAMESPACE` | Namespace queried by default (most functions also take `namespace :=`). Default `default`. |
| `API_KEY` | Temporal Cloud API key, sent as `Authorization: Bearer`. Redacted. Turns TLS on. |
| `TLS` | `'true'` / `'false'`. Default `false`, or `true` when `API_KEY` or `CLIENT_CERT` is set. |
| `CA_CERT` | PEM CA bundle for the server certificate (default: system roots). |
| `CLIENT_CERT`, `CLIENT_KEY` | PEM client certificate and key for mTLS. The key is redacted. |
| `SERVER_NAME` | TLS server name to verify when it differs from `HOST`. |
| `UI_URL` | Web UI base for the `url` columns, e.g. `https://cloud.temporal.io`. Derived for Temporal Cloud and local dev servers, otherwise NULL. |

```sql
-- Self-hosted with mTLS
CREATE SECRET (TYPE temporal, HOST 'temporal.internal:7233', NAMESPACE 'prod',
    CA_CERT '-----BEGIN CERTIFICATE-----...', CLIENT_CERT '-----BEGIN CERTIFICATE-----...',
    CLIENT_KEY '-----BEGIN PRIVATE KEY-----...', UI_URL 'https://temporal-ui.internal');
```

The secret is read on every call and never stored in scan state, which travels back to DuckDB
in HTTP continuation tokens. Unavailable and rate-limited (`ResourceExhausted`) responses are
retried with exponential backoff; every RPC has a 30-second deadline.

## Documentation

- **[Orchard: Query Temporal Workflows, Histories and Schedules](https://query.farm/products/orchard/connectors/temporal/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/temporal/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
