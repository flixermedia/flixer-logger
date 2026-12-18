<div align="center">

<img src="https://raw.githubusercontent.com/flixermedia/flixer/main/resources/logo/flixer-logo.png" alt="Flixer logo" width="112" />

# Flixer Logger

**Structured service logs and event search for Flixer.**

[Flixer](https://github.com/flixermedia/flixer) · [Documentation](https://docs.flixer.dev) · [Report an issue](https://github.com/flixermedia/flixer-logger/issues)

</div>

---

> [!WARNING]
> **Experimental.** This service is under active development and has not yet completed production scale and acceptance verification.

> [!NOTE]
> **Role in Flixer:** Deployment-scoped log ingestion, Pebble storage, live SSE streaming, and search service for Flixer components. For an end-to-end deployment, start with [Flixer](https://github.com/flixermedia/flixer).

## Features

- **Durable storage:** Deployment-scoped Pebble persistence (`DATA_DIR/logs/logger/pebble`) with event ID deduplication.
- **Query & live tail:** Indexed search (`POST /api/logs/search`), trace correlation (`GET /api/logs/trace/{trace_id}`), analytics, and SSE live streaming.
- **Policies & quotas:** Per-deployment retention, logical byte quotas, and token-bucket ingestion rate limits.
- **Go producer SDK:** Asynchronous, bounded `slog` exporter with best-effort redaction and circuit breaking.

## Getting started

### Run from source

Requires Go. Start with `--data-dir` and either `--credentials-file` or `--bootstrap-owner-file`:

```bash
mkdir -m 700 "$HOME/.flixer-logger"
go run ./cmd/flixer-logger --data-dir "$DATA_DIR" --bootstrap-owner-file "$HOME/.flixer-logger/owner"
```

Run tests with:

```bash
go test -race ./...
```

> [!IMPORTANT]
> `DATA_DIR/logs/logger` must be owned by the logger user with no group/world access, and non-loopback listeners require `--tls-cert` and `--tls-key`. Back up the generated owner credential securely.

## API

The machine-readable OpenAPI 3.1 contract is served at `GET /api/v1/openapi.json` and stored at [`internal/httpapi/openapi.json`](internal/httpapi/openapi.json).

| Route | Function |
| --- | --- |
| `GET /healthz`, `/readyz` | Process liveness and Pebble index readiness. |
| `GET /api/v1/status` | Deployment ingestion/query stats (requires `manage`). |
| `POST /api/v1/logs/search` | Filtered, cursor-paginated historical log search. |
| `GET /api/v1/logs/trace/{trace_id}` | Trace-correlated event lookup. |
| `GET /api/v1/logs/stats`, `/sources`, `/errors` | Level, source, and grouped error analytics. |
| `GET/PUT /api/v1/admin/retention`, `/quota`, `/ingestion-policy` | Deployment retention, quota, and rate-limit policies. |
| `GET/POST/DELETE /api/v1/admin/credentials` | Issue, list, and revoke `ingest`/`query` credentials. |
| `GET/PUT /api/v1/owner/capacity-policy`, `GET /api/v1/owner/capacity` | Global disk usage and ingestion guard (requires `owner`). |

## Backups

Start the logger with `--checkpoint-dir /absolute/path` and send `SIGUSR1` to create a consistent Pebble checkpoint. To restore, stop the logger, place a complete checkpoint at `DATA_DIR/logs/logger/pebble`, and restart. Never copy a live Pebble directory directly.

## Ecosystem

Part of the [Flixer](https://github.com/flixermedia/flixer) platform. See the [ecosystem guide](https://docs.flixer.dev/ecosystem) for all services.

## Contributing

Bug reports, pull requests, and documentation improvements are welcome. Open an [issue](https://github.com/flixermedia/flixer-logger/issues) or submit a pull request.

## Licence

Check the applicable licence for this component before redistributing it.

---

<div align="center">

**Your media. Your server. Your rules.**

</div>
