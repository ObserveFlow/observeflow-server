# Plan: telemetry query API (logs and errors in the UI)

**Status:** Phases 0–4 implemented 2026-12-05. Traces and metrics (Phase 5) implemented 2026-12-05 over OTLP; see §7. The background alert evaluator with automatic notifications was added 2026-12-05 (see service.md, "Alerts").
**Goal:** the dashboard shows real logs, errors and the overview from events ingested by the SDK, in `VITE_API_MODE=http`.

## 1. Where things stand

Compared against `observeflow-ui/docs/api-contract.md` and the mock backend (`observeflow-ui/src/services/mock/server.ts`).

| Area | Server status |
|---|---|
| Auth, sessions, setup, system settings | Done |
| Orgs, members, invitations, audit log | Done |
| Projects, services, environments, API keys | Done |
| Alert rules and destinations (CRUD) | Done |
| Issue triage state (`GET/PUT …/issues`) | Done |
| `GET …/overview` | **501 stub** |
| `GET …/logs`, `…/logs/histogram` | **501 stub** |
| `GET …/errors`, `…/errors/{issue}`, `…/errors/{issue}/events`, `…/events/{event}` | **501 stub** |
| `GET …/traces`, `…/traces/{trace}`, `…/metrics` | **501 stub**, and nothing ingests traces or metrics |
| `GET …/alerts/history` | **501 stub**, and no alert evaluator exists |
| `GET /orgs/{org}/usage` | **501 stub** |
| `POST …/destinations/{id}/test` | **501 stub** |
| `POST …/services/{service}/test-event` | Mock only, not on the server |
| `sample-traffic`, `/dev/mail`, `/dev/reset` | Mock only (demo tools; not needed on the server) |

## 2. Why logs and errors don't show up

Three separate gaps, all of which must close:

1. **The query routes return 501.** `handleTelemetryNotYet` in `internal/httpapi/routes.go` checks access and then refuses.
2. **`config.local.json` doesn't store events.** It sets `storage.telemetry.type: "devlog"`, which only writes events to the log. Even a finished query API would find nothing.
3. **The stored data can't answer the UI's questions yet.**
   - Events have no **fingerprint**, so errors can't be grouped into issues. `IssueState` is already keyed by fingerprint, but nothing computes one.
   - There's no `culprit` (the top in-project frame) on the event.
   - There's no `trace_id` or `span_id` on events. The proto and the SDK don't carry them.
   - There's no query interface. `factory.Telemetry` is write-only (`Process`, `Ready`, `Close`).

## 3. Plan

### Phase 0: run against real storage (config only, about 1 hour)

- Point `config.local.json` at MongoDB for telemetry (`"telemetry": {"type": "mongodb", …}`).
- Run the UI with `VITE_API_MODE=http`.
- Send events with `testservice` and check `db.events`.
- Keep `devlog` for "print only" runs.

### Phase 1: fingerprint and culprit at ingest

- `internal/event`: add `Fingerprint` and `Culprit`, computed in ingest for events that carry an error (`error_type` set, or severity error/fatal).
  - Fingerprint = SHA-256 (truncated to 16 hex characters) of `error_type` plus `function`+`file` for the top 5 in-project frames. Line numbers are left out so edits don't split issues. With no stack, use `error_type` plus the message with numbers and IDs masked.
  - Culprit = the first in-project frame, formatted as `function (file:line)`.
- `mongostore`: store `fingerprint` and `culprit`, and add the index `(project_id, fingerprint, timestamp desc)`.
- Add a `observeflow backfill-fingerprints` admin command for events stored before this change.
- Tests: fingerprint stability (same error, different lines → same; different type → different).

### Phase 2: a storage-independent query interface

- New package `internal/storage/telemetry` (mirroring `storage/control`) with a `Querier` interface:
  - `ListLogs(ctx, LogQuery) (Page[Event], error)`, with filters for severity, service, environment, text `q`, time range, cursor and limit
  - `LogHistogram(ctx, HistogramQuery) (bucketMs, map[severity][]Point, error)`
  - `ListIssues(ctx, IssueQuery) (Page[IssueAgg], error)`, aggregated by fingerprint: count in range, total count, first and last seen, services, environments, 24-bucket trend; sort by `last_seen`, `first_seen` or `count`
  - `GetIssue`, `ListIssueEvents`, `GetEvent`
  - `Counts(ctx, range)` for the overview and usage
- A MongoDB implementation (aggregation pipelines), a memory implementation for tests, and a shared `telemetrytest` contract suite, as for the control plane.
- Cursors are opaque base64 of `(timestamp, event_id)`, so paging stays stable while new events arrive.
- `factory.Stores` gains `Query telemetry.Querier`. `devlog` returns an empty querier, so the UI shows "no data" instead of an error.
- Scoping is always by `project_id` from the URL, after `RequireProject`. Never trust a query parameter for the tenant.

### Phase 3: HTTP handlers (`internal/httpapi` + `internal/manage`)

Replace the stub for these routes, with view types in `views.go` so the OpenAPI document regenerates:

| Route | Notes |
|---|---|
| `/logs`, `/logs/histogram` | Map the event to `LogEntry`. `trace_id` and `span_id` are `null` until Phase 5. |
| `/errors` | Merge `IssueState` (status, assignee) from the control plane. The `status` filter turns into a fingerprint `$in` / `$nin` on the query (untriaged = unresolved). |
| `/errors/{issue}`, `/errors/{issue}/events`, `/events/{event}` | `issue` = fingerprint. 404 when it belongs to another project. |
| `/overview` | Error and log totals, plus `previous` for the window just before, `errors_series`, `recent_critical_errors`. Request, latency and trace figures are `0` and `service_health` is `no_data` until traces exist. |
| `/orgs/{org}/usage` | Daily counts of logs and errors. Spans and metrics are 0. |

- Resolve service names from `service_id` through the control plane, as one lookup per request.
- Then in the UI: `npm run gen:api`, then `npm run typecheck`, then flip `routes.test.ts` expectations.
- Tests: httpapi tests per route (role checks, cross-project 404, paging), plus an end-to-end test in `internal/app` that ingests over gRPC and reads back over REST.

### Phase 4: onboarding

- `POST …/services/{service}/test-event` (admin): builds one synthetic error event for that service and environment and sends it through the same `ingest.Processor`. The onboarding screen then works against the real server.

### Phase 5: later, each needing its own design doc

- **Trace correlation:** `trace_id` and `span_id` on `Event` in the proto and SDK, then filters in `/logs`.
- **Traces and metrics:** new ingest RPCs, storage (ClickHouse is the planned target), `/traces`, `/traces/{trace}`, `/metrics`.
- **Alerting:** an evaluator for alert rules, `alerts/history`, real delivery, and the destination test.

## 4. Decisions needed

1. **Do errors also appear in `/logs`?** Recommended: yes. Every event is a log line, and `/errors` is the grouped view of events that carry an error. This matches the mock.
2. **Fingerprint rule:** the one above, or let the SDK send its own grouping key (as Bugsnag allows) with the server rule as a fallback?
3. **Events from legacy config-file keys** have no `project_id`. Should they be queried by project slug, or only shown after the keys are migrated?

## 5. Order and size

Phase 0, then 1, then 2, then 3 makes logs and errors visible in the UI. That's about 3–5 days of work. Phase 4 is about half a day. Phase 5 is a separate project.

## 6. What was built

Decisions taken, following the recommendations above:

1. Errors also appear in `/logs`. Every event is a log line, and an error's line reads `ErrorType: message`.
2. Fingerprints are computed by the server (`internal/event/group.go`): the error type plus the function and file of the top 5 in-project frames, without line numbers. The masked message is added when there is no stack, or when the error type is one of Go's generic types (`*errors.errorString`, `*fmt.wrapError`, `*fmt.wrapErrors`, `*errors.joinError`). Without that rule, every `errors.New` reported from one function would fall into a single issue. That happened in the end-to-end run, which is how it was found. An SDK-supplied grouping key can be added later.
3. Events from legacy config-file keys have no `project_id`, so the dashboard doesn't show them. Rotate those keys into the control plane to get them on screen.

Changes from the plan:

- The query interface is `telemetry.Reader` (`internal/telemetry`). It has `Events`, `Event`, `Count`, `Histogram`, `Issues`, `IssueTotals` and `LastSeen`. `factory.Telemetry` embeds it, so every store has to answer queries.
- There's a new `memory` telemetry type for development (the latest 100,000 events), so the dashboard works without MongoDB. `devlog` answers every query with an empty result.
- The backfill runs in the background at startup instead of as an admin command, and logs how many events it grouped.
- Alert history is computed on read for `critical_error` (new unhandled issues) and `availability` (silence) rules. Error-rate and latency rules need trace data.
- `POST …/destinations/{id}/test` really delivers, to webhook, Slack, PagerDuty, and email when SMTP is set.
- Services' `last_seen_at` comes from telemetry, so onboarding detects the first event.

Tests:

- `telemetrytest` is one contract suite run against both the memory store and MongoDB (`OBSERVEFLOW_TEST_MONGO_URI`).
- `internal/httpapi/telemetry_test.go` covers every endpoint over HTTP, including access checks.
- The end-to-end run sent events from the Go SDK over gRPC and read every endpoint back over REST, against both storage types.

## 7. Traces and metrics (Phase 5)

Decided 2026-12-05:

- **Ingest:** accept **OTLP** (OpenTelemetry's protocol) for traces and metrics, not a custom contract. Errors and logs keep using `Notify`.
- **Go SDK:** link errors to traces by reading the OpenTelemetry span context, plus a setup helper. Our SDK has no tracing API of its own.

Built:

- **Proto:** `Event.trace_id` and `span_id` (fields 10 and 11; `buf breaking` reports no breaking change). Ingest keeps valid IDs and drops malformed ones without rejecting the event.
- **`internal/otlp`:**
  - The trace and metrics services, over gRPC (registered on the same server, behind the same interceptors) and over HTTP (`/v1/traces`, `/v1/metrics`; protobuf or JSON; gzip). OTLP JSON's hex IDs are recovered from protojson's base64 reading.
  - Only control-plane keys are accepted. Invalid items are rejected through `partial_success`.
  - Exports have their own size and rate limits.
- **Conversion:**
  - Span kinds, status, and attributes (arrays and maps as JSON, redacted).
  - "Entry" spans (server, consumer, root) count as requests.
  - Metrics: gauges, and non-monotonic sums, are values. Monotonic sums are increases, and histograms, exponential histograms and summaries are count plus sum. Cumulative series become deltas in an in-memory per-series cache (`Deltas`).
- **Storage:** `telemetry.SpanReader`/`SpanWriter`/`MetricReader`/`MetricWriter`, implemented by the memory store and MongoDB (`spans` and `metrics` collections, TTL retention of 7 and 30 days, nanosecond times kept next to dates). Both are held to the shared contract suite. Percentiles use `$percentile` (MongoDB 7.0+).
- **Queries:**
  - Traces list and detail, with the trace's error events.
  - Logs filtered by `trace_id`/`span_id`.
  - Metrics: request rate, error rate and latency from entry spans; CPU and memory from conventional metric names; other metrics as custom.
  - Overview request figures and service health following the mock's thresholds.
  - Usage counts of spans and metric points.
  - Error-rate and latency alert rules, evaluated over windows of the rule's length.
- **SDK:**
  - `observeflow.Error(err, ctx)` and `Handler` panics carry the span's trace context.
  - The `observeflowotel` package configures the OpenTelemetry SDK: OTLP/gRPC with the API key, delta temporality, Go runtime metrics, and process CPU time.
  - The SDK's `go.mod` now uses `replace` for `observeflow-proto`, like the server's, until a proto release with the new fields is tagged.
- **UI:** the services' setup instructions gain a "Traces & metrics" tab (standard `OTEL_*` variables) and a Go step.

Known limits:

- Cumulative-to-delta state is per instance and in memory (see service.md).
- Trace lists group spans by trace in one aggregation per page. Very large ranges are heavier than event queries.
- OpenTelemetry exception span events are not turned into ObserveFlow errors. Report errors through the SDK.

