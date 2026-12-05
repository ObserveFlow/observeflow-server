# ObserveFlow service: operations guide

How to build, configure, deploy and run the observeflow service. For the API that clients call, see [api.md](api.md).

## What it does

The service receives log and error events over one port. It accepts gRPC from the observeflow-go SDK, and plain HTTP POSTs with JSON from services in other languages. For each request it:
1. checks the API key;
2. applies the project's rate limit;
3. validates each event, rejecting invalid ones individually;
4. removes sensitive attribute values;
5. stores the events in MongoDB.

A request succeeds only after MongoDB has written its events. The service keeps no state of its own, so you can run several instances behind a load balancer.

## Build

You need Go 1.27 and `make`.

```sh
make tools   # once: installs buf, protoc-gen-go, protoc-gen-connect-go and staticcheck into ./bin
make build   # produces bin/observeflow, a static binary with no runtime dependencies
```

Without `make`:

```sh
CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=$(git describe --tags --always)" -o bin/observeflow ./cmd/observeflow
```

## Commands

| Command | Purpose |
|---|---|
| `observeflow serve -config <file> [-no-migrate]` | Start the service. It applies control plane schema migrations at startup unless `-no-migrate` is given; it then refuses to start while migrations are pending. |
| `observeflow check-config -config <file>` | Validate a config file and print a summary; exits 1 on errors |
| `observeflow keygen -project <name> [-id <name>]` | Create an API key and print the entry for the config file |
| `observeflow bootstrap-admin -config <file> -email <email> -name <name> -org <organization> [-password-file <file>]` | Create the first administrator, owner of the organization, and mark the installation initialized. Works once. The password is prompted for twice on the terminal, or read from the first line of `-password-file`, which must be mode `0600`. It is never taken from a flag, so it stays out of shell history. |
| `observeflow import-config-keys -config <file> -org <organization>` | Copy the config file's `api_keys` into the control plane with their hashes unchanged, so services keep working; see [Moving keys to the control plane](#moving-keys-to-the-control-plane). Running it again changes nothing. |
| `observeflow migrate -config <file>` | Apply pending control plane schema migrations and print the versions |
| `observeflow version` | Print the build version |

`bootstrap-admin`, `import-config-keys` and `migrate` need a `storage.control` block of type `mongodb`.

## Configuration

All configuration is in one JSON file, passed with `-config`.
- **Defaults:** any field you leave out takes the default below.
- **Unknown fields are an error,** so typos are caught at startup.
- **Durations** are strings such as `"5s"`, `"2m"` or `"24h"`.
- **Environment variables:** `${NAME}` inside a string value is replaced by the variable `NAME`, so secrets such as the MongoDB password can stay out of the file: `"uri": "${OBSERVEFLOW_MONGODB_URI}"`. A variable that isn't set is an error, never an empty string.
- **Examples:**
  - [deploy/config.example.json](../deploy/config.example.json) is a production example with every field.
  - [deploy/config.dev.json](../deploy/config.dev.json) is for local development.

The file can contain the MongoDB password. Make it readable only by the service, for example mode `0640` owned by `root:observeflow`. The service logs a warning at startup if every user on the machine can read it.

| Field | Default | Meaning |
|---|---|---|
| `environment` | `production` | Environment of the observeflow service itself. `production` refuses `server.insecure`, the `memory` and `devlog` telemetry storage and the `memory` control plane. |
| `server.listen_address` | `:8443` | Address and port to listen on |
| `server.tls.cert_file`, `server.tls.key_file` | — | PEM certificate (with its chain) and private key. Required unless `server.insecure` is true. |
| `server.insecure` | `false` | Serve plaintext HTTP/1.1 and HTTP/2 (h2c). Local development only. |
| `server.read_header_timeout` | `5s` | Time allowed to receive request headers |
| `server.read_timeout` | `30s` | Time allowed to read a whole request |
| `server.write_timeout` | `30s` | Time allowed to write a response |
| `server.idle_timeout` | `2m` | How long idle keep-alive connections stay open |
| `server.shutdown_timeout` | `30s` | How long in-flight requests get to finish on shutdown |
| `limits.max_request_bytes` | `1048576` | Largest request accepted (1 MiB, like Bugsnag). Larger ones get 429. |
| `limits.max_events_per_request` | `100` | |
| `limits.max_in_flight_requests` | `256` | Concurrent requests; more are refused immediately with 503 |
| `limits.max_attributes` | `100` | Per event |
| `limits.max_attribute_key_length` | `128` | Bytes |
| `limits.max_causes` | `32` | Per event |
| `limits.max_stack_frames` | `256` | Per stack |
| `limits.max_clock_skew` | `24h` | How far in the future an event's timestamp may be |
| `limits.processing_timeout` | `10s` | Longest a request may wait for MongoDB |
| `limits.max_otlp_items_per_request` | `10000` | Spans or metric points in one OTLP export |
| `rate_limit.events_per_second` | `100` | Per project, on each service instance. `0` turns rate limiting off. |
| `rate_limit.burst` | `1000` | Events a project may send at once. Must be at least `max_events_per_request`. |
| `rate_limit.otlp_items_per_second` / `rate_limit.otlp_burst` | `2000` / `20000` | The same limit for spans and metric points, counted separately from events. The burst must be at least `max_otlp_items_per_request`. |
| `redaction.filters` | password, passwd, secret, token, authorization, cookie, api_key, apikey, credential | An attribute whose key contains any of these (ignoring case) has its value replaced with `[FILTERED]` before it is stored |
| `api_keys[]` | none | `{id, project, sha256}`. Optional: keys live in the control plane. Keys listed here still work as legacy keys (their events name their own service and environment) unless the control plane holds the same key revoked. See [Moving keys to the control plane](#moving-keys-to-the-control-plane). |
| `storage.telemetry.type` | `mongodb` | `mongodb`; for development, `memory` (keeps the latest 100,000 events in process memory, so the dashboard works without MongoDB) or `devlog` (only logs events; the dashboard shows no data) |
| `storage.telemetry.mongodb.uri` | — | MongoDB connection string |
| `storage.telemetry.mongodb.database` | `observeflow` | |
| `storage.telemetry.mongodb.collection` | `events` | Must not be a control plane collection name when both share a database |
| `storage.telemetry.mongodb.spans_collection` / `.metrics_collection` | `spans` / `metrics` | Where OTLP spans and metric points go, in the same database |
| `storage.telemetry.mongodb.write_concern` | `majority` | `majority` or a number of nodes. Writes always wait for the journal. |
| `storage.telemetry.mongodb.connect_timeout` | `10s` | Also bounds how long startup waits for MongoDB |
| `storage.telemetry.mongodb.max_pool_size` | `100` | Connections per service instance |
| `storage.telemetry.retention_days.error` / `.warning` / `.info` | `90` / `90` / `14` | How long events are kept |
| `storage.telemetry.retention_days.spans` / `.metrics` | `7` / `30` | How long spans and metric points are kept |
| `storage.control` | the telemetry MongoDB | The control plane: users, organizations, projects, services and API keys. Always used. Left out, it uses the telemetry MongoDB and database, or `memory` when telemetry is `memory` or `devlog`. |
| `storage.control.type` | `mongodb` | `mongodb`, or `memory` to keep it in process memory (development; lost on restart) |
| `storage.control.mongodb.uri` | the telemetry URI | Must be a **replica set**: the control plane needs transactions. When it equals the telemetry URI, both stores share one connection pool, sized by the telemetry settings. |
| `storage.control.mongodb.database` | the telemetry database | Sharing it with telemetry is fine |
| `storage.control.mongodb.write_concern` | `majority` | |
| `storage.control.mongodb.connect_timeout` / `.max_pool_size` | `10s` / `50` | Used only when the control plane has its own URI |
| `auth.key_cache_ttl` | `30s` | How long a looked-up API key is trusted without reading the control plane again, so how long a revoked key can keep working on each instance. While the control plane is unreachable, keys seen recently keep working for up to 10 more minutes; unseen keys get 503. |
| `auth.session_idle_timeout` / `.session_absolute_timeout` | `12h` / `720h` | Dashboard sign-in sessions. A session ends after this much inactivity, or this long after sign-in, whichever comes first. |
| `management.listen_address` | empty (shares `server.listen_address`) | Serve the management API and the dashboard on their own address, so ingestion can be exposed more widely than management |
| `management.public_url` | empty (the request's own address) | The dashboard's address, such as `https://observeflow.example.com`, used in emailed links. Set it behind a proxy. |
| `management.allowed_origins[]` | none | Extra browser origins allowed to call the API, for a dashboard hosted elsewhere. The server's own origin is always allowed. |
| `management.ui_dir` | empty | A built `observeflow-ui` (`VITE_API_MODE=http npm run build`, its `dist` directory) to serve at `/` |
| `management.trusted_proxies[]` | none | IPs or CIDRs whose `X-Forwarded-For` and `X-Forwarded-Proto` are believed, for rate limits and the audit log |
| `mail.smtp` | none | Outgoing email: `{host, port, username, password, from, insecure_tls}`. Without it, emails (with their links) go to the log, and the dashboard shows invitation links for admins to share. Public sign-up needs it. `insecure_tls` skips STARTTLS and is refused in production. |
| `auth.audit_retention_days` | `365` | How long audit log entries are kept |
| `alerts.evaluate` | `true` | Run the background alert evaluator, which opens and resolves incidents and sends notifications. Needs the control plane. |
| `alerts.interval` | `1m` | Time between evaluation rounds; at least `10s` |
| `log.level` | `info` | `debug`, `info`, `warn` or `error` |

Validate a file before deploying it:

```sh
observeflow check-config -config /etc/observeflow/config.json
```

The service reads its configuration only at startup. Restart it to apply changes.

**Configs written for v1** put the telemetry settings directly under `storage` (`storage.type`, `storage.mongodb`, `storage.retention_days`). They still work and mean the same as the `storage.telemetry` fields, but `serve` logs a deprecation warning and `check-config` prints one. Move them under `storage.telemetry`.

## Management API and dashboard

When a control plane is configured (always, unless you remove it), the service also serves the management API under `/api/v1`. That covers setup, sign-in, organizations, members, invitations, projects, services, environments, API keys, alert rules, destinations, issue state and the audit log.

- **Reference:** [openapi.json](openapi.json), also served at `GET /api/v1/openapi.json`. Each operation lists its minimum role as `x-min-role`. The design is in [management_api.md](management_api.md).
- **First run:** open the dashboard and create the first administrator, or run `observeflow bootstrap-admin`. Until then, sign-up answers `409 not_initialized` and there is no one to sign in as.
- **Dashboard:** set `management.ui_dir` to serve the UI from the same origin, with no proxy needed. Assets under `/assets/` are cached for a year; other paths fall back to `index.html`.
- **Sign-in sessions:** HTTP-only cookies (`__Host-of_session` with TLS). Sign-in is rate limited to 10 attempts a minute per IP and 5 per email.
- **Without SMTP:** verification and reset links are written to the log, and creating an invitation returns its link to the admin.
- **Telemetry views:** logs, errors (grouped into issues by fingerprint), traces, metrics, the overview, usage and alert history are read from telemetry storage. Request rate, error rate and latency come from traces (server and consumer spans, and root spans). See [Traces and metrics](#traces-and-metrics) and [telemetry_query_plan.md](telemetry_query_plan.md).
- **Grouping old events:** at startup the MongoDB store groups error events stored before grouping existed, in the background. It logs how many it grouped.
- **Test notifications:** `POST …/destinations/{id}/test` delivers to webhook, Slack and PagerDuty destinations over HTTPS, and to email destinations when SMTP is configured.
- **Alerting:** see [Alerts](#alerts).
- **Logging:** each request is logged at `debug` with its request ID, user and IP. 5xx responses are logged at `error`, except 501.

## Moving keys to the control plane

The service reads API keys from the control plane. To move the config file's keys there without giving services new ones:

```sh
observeflow import-config-keys -config /etc/observeflow/config.json -org "Acme Corp"
```

- Each config `project` becomes a project in that organization, created if missing.
- Each project gets a service named `unassigned` with an environment `default`, which holds the imported keys.
- The keys are marked **legacy**: their events keep naming their own service and environment, as in v1.

Rotate each legacy key to a key for a real service and environment once the dashboard can do it. Revoking an imported key stops it within `auth.key_cache_ttl`, even while the config file still lists it. After importing, the `api_keys` entries can be removed; until then they act as a fallback for keys that aren't in the control plane.

**Keys that belong to a service** (created in the control plane, not imported) decide the event's `service` and `environment`. Whatever the request's `source` says is ignored, so a misconfigured SDK can't report as another service. Each event also stores `org_id`, `project_id`, `service_id` and `environment_id`. `project` keeps holding the project's slug, so queries written for v1 still work.

**Public keys** (for browser apps) are accepted only when the request's `Origin` header is one of the key's allowed origins. CORS preflight support arrives with the browser SDK.

## API keys

Each project gets its own key. The service stores only the key's SHA-256 hash.

```sh
observeflow keygen -project booking
```

1. Give the printed key to the services that report for the project. For the Go SDK, that's its `APIKey` setting or `OBSERVEFLOW_API_KEY`; see [the SDK guide](https://github.com/ObserveFlow/observeflow-go#readme).
2. Add the printed entry to `api_keys`.
3. Restart the service.

The key is shown only once. If it's lost, create a new one.

- **Rotate** a key:
  1. Add a new entry for the same project.
  2. Restart the service.
  3. Switch the clients to the new key.
  4. Remove the old entry and restart again.
  Both keys work in between.
- **Revoke** a key: remove its entry and restart.

## TLS

Point `server.tls` at a PEM certificate and private key. The certificate must be valid for the hostname clients use, for example `observeflow.internal`.
- **Protocols:** TLS 1.2 and newer, with HTTP/2 negotiated automatically, which gRPC needs.
- **Renewing:** replace the files and restart.
- **Service user:** needs read access to both files.

## Traces and metrics

Traces and metrics arrive in OpenTelemetry's protocol (OTLP), so any OpenTelemetry SDK, instrumentation library or Collector can send them:

- **OTLP/gRPC** on the service's port: `opentelemetry.proto.collector.trace.v1.TraceService` and `…metrics.v1.MetricsService`.
- **OTLP/HTTP** on the same port: `POST /v1/traces` and `POST /v1/metrics`, as `application/x-protobuf` or `application/json`, optionally gzip-compressed.
- **Authentication:** an API key from the control plane, as `Authorization: Bearer <key>` (the `OTEL_EXPORTER_OTLP_HEADERS=authorization=Bearer%20<key>` setting). The key decides the project, service and environment, as for events. Keys from the configuration file are refused (403/PermissionDenied): rotate them into a service first.
- **Exports are partially accepted:** invalid spans or points (bad IDs, timestamps too far in the future) are rejected individually and counted in the response's `partial_success`.
- **Go:** `github.com/ObserveFlow/observeflow-go/observeflowotel` sets the OpenTelemetry SDK up with the same configuration as the ObserveFlow SDK. `observeflow.Error(err, ctx)` links an error to the span in `ctx`.

How the data is used:

- **Requests** are server and consumer spans, plus root spans of any kind. They give request rate, error rate (spans with status ERROR), latency percentiles, service health and the overview's request figures.
- **CPU** comes from `process.cpu.utilization` or `process.cpu.time`. **Memory** comes from `process.memory.usage`, `go.memory.used`, `process.runtime.go.mem.heap_alloc` or `jvm.memory.used`, whichever arrives first. Other metrics, except runtime metrics (`go.*`, `process.*`, `jvm.*`, `system.*`), show as custom metrics: counters as the increase per interval, gauges as the average, histograms as the mean.
- **Cumulative counters and histograms** are turned into increases at ingest, by remembering each series' last value in memory. After a restart, the first point of a long-running series only sets the baseline. With several ObserveFlow instances, keep each exporter on one instance (gRPC connections do this), or have exporters send deltas (`observeflowotel` does).
- **MongoDB 7.0 or newer** is needed for latency percentiles (`$percentile`).

## Alerts

With `alerts.evaluate` on (the default), a background evaluator checks every enabled alert rule once per `alerts.interval`:

- **Firing:** when a rule's condition holds, it opens an **incident** and notifies the rule's destinations ("[FIRING] rule name", with the value, the project and a link to the dashboard's alerts page when `management.public_url` is set).
- **Resolving:** when the condition clears, the incident is resolved and the destinations get "[RESOLVED] rule name". A rule fires again only after resolving, so it never repeats notifications while it stays firing.
- **Conditions:**
  - `error_rate` and `latency` look at request spans in the last window of the rule's length.
  - `availability` fires after `threshold` minutes without events, once the scope has reported before.
  - `critical_error` fires on an unhandled error from an issue first seen in the last 24 hours, and resolves after a quiet window.
- **Delivery:** failed deliveries are retried each round, for up to 10 rounds; each incident keeps its attempts and last error. A destination deleted meanwhile is skipped.
- **Changed rules:** a rule disabled or deleted while firing has its incident closed without a notification.
- **History and state:** alert history and the overview's recent alerts list these incidents, and a rule's `state` is `firing` while it has an open one. With `alerts.evaluate` off, history is computed from telemetry when asked for, and no notifications are sent.
- **Several instances:** only the instance holding the `alert-evaluator` lease (in the control plane's `leases` collection) evaluates. If it stops, another takes over within three intervals.

Incidents are stored in the control plane's `alert_incidents` collection (schema version 3) and deleted with their project.

## MongoDB

### Production

Use a replica set. The default `majority` write concern means a successful response survives the loss of one MongoDB node. Give the service its own user, plus a read-only user for engineers who query events:

```js
use observeflow
db.createUser({user: "observeflow", pwd: passwordPrompt(), roles: [{role: "readWrite", db: "observeflow"}]})
db.createUser({user: "engineer", pwd: passwordPrompt(), roles: [{role: "read", db: "observeflow"}]})
```

Connection string, with the user created in the `observeflow` database:

```
mongodb://observeflow:<password>@mongo1:27017,mongo2:27017,mongo3:27017/?replicaSet=rs0&authSource=observeflow
```

### Local development

The control plane needs transactions, so the service refuses to start on a standalone `mongod`. This includes v1 configs, whose control plane defaults to the telemetry MongoDB. For development, either use `"control": {"type": "memory"}`, as [deploy/config.dev.json](../deploy/config.dev.json) does (keys then come only from `api_keys`), or run MongoDB as a single-node replica set, which also behaves like production:

1. Add this to `/etc/mongod.conf`:
   ```yaml
   replication:
     replSetName: rs0
   ```
2. Restart the server and initialise the replica set once:
   ```sh
   sudo systemctl restart mongod
   mongosh --eval 'rs.initiate({_id: "rs0", members: [{_id: 0, host: "127.0.0.1:27017"}]})'
   ```

Then use `mongodb://127.0.0.1:27017/?replicaSet=rs0`.

### What the service creates

At startup it creates these indexes on the events collection. Creating them again on later startups is harmless.

| Index | Purpose |
|---|---|
| `project_event_id` (unique) | Stores each event once; a resent event is ignored |
| `project_service_environment_severity_timestamp` | Listing a service's recent events |
| `attributes_k_v` | Finding events by attribute |
| `expire_at_ttl` | Deletes events when their retention ends |

**Documents.** Each event is one document:
- **Identity and source:** `event_id`, `project`, `service`, `environment`, `app_version`, `hostname`, `os`, `runtime_version`, `sdk_name`, `sdk_version`.
- **Tenant:** `org_id`, `project_id`, `service_id`, `environment_id`, taken from the API key. They are absent for events sent with a key that is only in the config file.
- **Times:** `timestamp` (client clock), `received_at` (server clock), `expire_at`.
- **Error details:** `severity` (`info`, `warning`, `error`), `unhandled`, `message`, `error_type`, `stack`, `causes`.
- **Attributes:** stored as a list of `{k, v}` pairs.

**Retention.** `expire_at` is `received_at` plus the retention for the event's severity.
- MongoDB deletes expired documents in a background pass that runs about every 60 seconds.
- Changing `retention_days` only affects events stored afterwards.

### Reading events

There is no UI yet. Query with `mongosh` or Compass using a read-only user:

```js
use observeflow

// Latest errors for one service
db.events.find({project: "booking", service: "booking-api", environment: "production", severity: "error"})
  .sort({timestamp: -1}).limit(20)

// Errors per type in the last 24 hours
db.events.aggregate([
  {$match: {project: "booking", severity: "error", timestamp: {$gte: new Date(Date.now() - 24 * 3600 * 1000)}}},
  {$group: {_id: "$error_type", count: {$sum: 1}}},
  {$sort: {count: -1}}
])

// Events with a given attribute
db.events.find({project: "booking", attributes: {$elemMatch: {k: "invoice_id", v: "inv_123"}}})
```

## Running with systemd

```sh
sudo useradd --system --no-create-home --shell /usr/sbin/nologin observeflow
sudo install -m 0755 bin/observeflow /usr/local/bin/observeflow
sudo install -d -m 0750 -o root -g observeflow /etc/observeflow /etc/observeflow/tls
sudo install -m 0640 -o root -g observeflow config.json /etc/observeflow/config.json
sudo install -m 0640 -o root -g observeflow server.crt server.key /etc/observeflow/tls/
observeflow check-config -config /etc/observeflow/config.json
sudo cp deploy/observeflow.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now observeflow
```

The unit runs the service as the `observeflow` user with a read-only view of the system. It also gives the service 45 seconds to stop, longer than the default `shutdown_timeout` of 30 seconds.

Logs are JSON lines on standard output, collected by the journal:

```sh
journalctl -u observeflow -f
```

## Health checks and monitoring

| Path | Meaning |
|---|---|
| `GET /healthz` | 200 while the process runs. Use for liveness. |
| `GET /readyz` | 200 when the service is accepting events and MongoDB is reachable; 503 otherwise, including during shutdown. Use for load balancer checks. |

There are no metrics yet; Prometheus is planned. Until then, watch the logs:

| Log message | Level | Meaning |
|---|---|---|
| `observeflow service started` | info | Startup finished; includes address, TLS, environment and storage |
| `call failed` | warn | A request was refused; `code` says why (`unauthenticated`, `invalid_argument`, `resource_exhausted`, `unavailable`) |
| `events rejected` | warn | Some events in a request were invalid; includes project, service, counts and the first reason |
| `rate limit exceeded` | warn | A project went over `rate_limit` |
| `storing events failed` | error | MongoDB refused or timed out; clients got 503 |
| `readiness check failed` | warn | `/readyz` could not reach MongoDB |
| `panic while handling a call` | error | A bug; includes a stack trace. The service keeps running. |

Set `log.level` to `debug` to log every accepted request.

## Shutdown

On SIGTERM or SIGINT the service:
1. switches `/readyz` to 503;
2. stops accepting new connections;
3. waits up to `server.shutdown_timeout` for in-flight requests to finish;
4. closes the MongoDB connection.

It exits 0 after a clean shutdown, or 1 if requests had to be cut off.

## Behaviour to be aware of

- **Rate limits are per instance.** With two instances, a project can send up to twice `events_per_second` in total.
- **Over-limit requests are refused, not queued.** When `max_in_flight_requests` is reached, new requests get 503 straight away, which bounds memory use.
- **No retries in the v1 SDK.** It doesn't retry, so events that fail during a restart or a MongoDB outage are dropped on the client side, as with Bugsnag. Other clients may resend; duplicates are ignored.
- **Clock skew.** Client clocks are trusted for `timestamp`, up to `max_clock_skew` into the future. `received_at` always comes from the server.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| `invalid JSON: json: unknown field "..."` at startup | A typo in the config file |
| `set server.tls, or server.insecure for local development` | Neither TLS nor insecure mode is configured |
| `mongodb is not reachable` at startup | Wrong URI, credentials or network; the service waits `connect_timeout` before giving up |
| `load TLS certificate` at startup | Wrong path, or the service user cannot read the files |
| Clients get 401 | The key is neither in the control plane nor in `api_keys`, was revoked (allow `auth.key_cache_ttl`), or a config entry's hash doesn't match (config changes need a restart) |
| Clients get 503 "API keys cannot be checked" | The control plane is unreachable and the key wasn't used in the last few minutes; check MongoDB |
| Clients get 403 "not allowed from this origin" | A public key used from an origin it doesn't list |
| Clients get 429 | The project is over its rate limit (see the `rate limit exceeded` log), or requests exceed 1 MiB |
| Clients get 503 `server is busy` | `max_in_flight_requests` reached; MongoDB is probably slow |
| Clients get 503 `events could not be stored` | MongoDB is failing; check `/readyz` and the `storing events failed` log |

## Development

```sh
make run    # builds and serves deploy/config.dev.json on 127.0.0.1:8080, plaintext, local MongoDB
```

The development config accepts the API key `dev-key` for project `local`:

```sh
curl -sS http://127.0.0.1:8080/observeflow.v1.ObserveFlowService/Notify \
  -H 'Content-Type: application/json' -H 'Authorization: Bearer dev-key' \
  -d '{"source": {"service": "demo"}, "events": [{"eventId": "'"$(uuidgen)"'", "timestamp": "'"$(date -u +%FT%TZ)"'", "severity": "SEVERITY_INFO", "message": "hello"}]}'
```

**Tests:**
- `make test` runs the unit tests.
- `make test-integration` runs everything, including the MongoDB tests. It needs `OBSERVEFLOW_TEST_MONGO_URI`, for example `mongodb://127.0.0.1:27017`. Each test uses a throwaway database and drops it afterwards.
- The race detector needs a C compiler. Without one, run `make test TESTFLAGS=`.
- The contract lives in [observeflow-proto](https://github.com/ObserveFlow/observeflow-proto). After changing `observeflow.proto` there, run `make generate`, commit the generated code, tag a release, and update this repository to it; see [setup_guide.md › For maintainers](setup_guide.md#for-maintainers-releasing).
