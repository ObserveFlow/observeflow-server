# observeflow-server

An internal replacement for Bugsnag: applications send log and error events to a central service, which stores them in MongoDB. This repository is the service.

| Part | Repository | Status |
|---|---|---|
| ObserveFlow service | this repository (`cmd/observeflow`, `internal/`) | Ready to deploy |
| Contract (`.proto` and generated Go code) | [observeflow-proto](https://github.com/ObserveFlow/observeflow-proto) | Done |
| Go SDK | [observeflow-go](https://github.com/ObserveFlow/observeflow-go) | Ready to use |
| Web UI | [observeflow-ui](https://github.com/ObserveFlow/observeflow-ui) | Done (mock + http control plane; telemetry views need query API) |

- **Step-by-step setup (install the service with `go install`, add the SDK to your service):** [docs/setup_guide.md](docs/setup_guide.md)
- **Reporting from a Go service:** [observeflow-go](https://github.com/ObserveFlow/observeflow-go#readme)
- **Using the service from another language:** [docs/api.md](docs/api.md)
- **Deploying and running the service:** [docs/service.md](docs/service.md)
- **Design and decisions:** [docs/implementation_plan.md](docs/implementation_plan.md)

## Quick start (local development)

You need Go 1.27, `make` and a local MongoDB.

```sh
make tools   # once
make run     # serves on 127.0.0.1:8080 with deploy/config.dev.json
```

Send an event with the development key `dev-key`:

```sh
curl -sS http://127.0.0.1:8080/observeflow.v1.ObserveFlowService/Notify \
  -H 'Content-Type: application/json' -H 'Authorization: Bearer dev-key' \
  -d '{"source": {"service": "demo"}, "events": [{"eventId": "'"$(uuidgen)"'", "timestamp": "'"$(date -u +%FT%TZ)"'", "severity": "SEVERITY_INFO", "message": "hello"}]}'
```

Then look at it with `mongosh observeflow_dev --eval 'db.events.find()'`.

## Layout

```
cmd/observeflow/               service binary: serve, check-config, keygen, version
internal/app/                  listeners: ingest (gRPC, HTTP JSON, OTLP) + management (Gin) + optional UI
internal/httpapi/              management REST (/api/v1): route table, sessions, OpenAPI
internal/manage/               control-plane rules: auth, orgs, projects, keys, alerts, audit
internal/storage/control/      control-plane store (MongoDB or memory)
internal/config/               JSON configuration: defaults and validation
internal/auth/                 ingestion API keys (Bearer) and rate limits
internal/ingest/               the Notify RPC (gRPC and HTTP JSON): conversion, validation, per-event rejections
internal/otlp/                 OpenTelemetry traces and metrics (OTLP over gRPC and HTTP)
internal/event/                internal event type, validation rules, redaction
internal/storage/mongostore/   telemetry write path: documents, indexes, retention
internal/processor/            in-memory (tests) and log-only (development) storage, shared tests
deploy/                        example configs and a systemd unit
docs/                          setup, API, operations and design documents

Workspace-wide build status: [../docs/build-status.md](../docs/build-status.md)
```
