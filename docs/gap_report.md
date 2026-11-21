# Implementation gap report: Architecture & UI blueprint vs. what is built

**Date:** 2026-11-21
**Compares:** the *ObserveFlow – Architecture & UI Design Proposal* (the "blueprint") against `observeflow-server`, `observeflow-go`, `observeflow-proto` and `observeflow-ui` as they stand today.
**Related:** [implementation_plan.md](implementation_plan.md) (v1 decisions), [decision_questions.csv](decision_questions.csv), [answers.csv](answers.csv).

---

## 1. Summary

What exists today is a **well-built v1 ingestion pipeline for errors and log messages**, modelled on Bugsnag: a Go SDK, one protobuf RPC, a server that authenticates, validates, redacts, rate-limits and writes to MongoDB with per-severity retention. All test suites pass (`go test ./...` in server and SDK). The MongoDB-backed tests skip when no MongoDB is running, so they were not exercised for this report.

The blueprint describes a much larger, **multi-tenant platform**: users, organizations, projects, services, environments, managed API keys, query APIs, a UI, tracing and metrics. Measured against it:

| Area | State |
|---|---|
| Error/log ingestion (SDK → server → MongoDB) | **Done** (v1) |
| Go SDK | **Done** (v1). Errors and logs only, no tracing |
| Shared protobuf contract | **Done** for errors/logs. No traces, spans or metrics |
| Storage abstraction | **Partial.** Write-only interface, no control-plane or query side |
| API keys | **Partial.** Hashed and project-scoped, but static in a config file |
| Organizations, users, auth, sessions, roles | **Missing** |
| Projects, services and environments as entities | **Missing.** They are free-text strings today |
| Management REST API | **Missing** |
| Telemetry query API | **Missing.** Data can only be read with raw MongoDB queries (decision C5) |
| Error grouping | **Missing.** Deferred in v1 (C7), but the Errors page needs it |
| Distributed tracing, metrics, alerts | **Missing** |
| UI (`observeflow-ui`) | **Missing.** The repo holds only a LICENSE |
| Docker Compose profiles | **Missing.** v1 ships a binary and a systemd unit (B12) |

Roughly, v1 covers the blueprint's ingestion path for two of its four signal types. Almost all of the control plane and everything user-facing still has to be built.

The most important finding is in **section 3**: several blueprint decisions **reverse decisions already recorded for v1**. They need an explicit yes or no before Phase 1 starts, so the change is deliberate and not silent.

---

## 2. What exists today

### observeflow-proto
- One service, `ObserveFlowService.Notify(NotifyRequest) → NotifyResponse`, served over gRPC and Connect JSON at `/observeflow.v1.ObserveFlowService/Notify`.
- `Source` (once per request): `service`, `environment`, `app_version`, `hostname`, `os`, `runtime_version`, `sdk_name`, `sdk_version`.
- `Event`: `event_id` (UUID, used to drop duplicates), timestamp, severity (INFO / WARNING / ERROR), `unhandled`, message, error type, stack, causes, flat scalar attributes.
- Per-event rejections with reason codes.
- buf lint and breaking-change checks in CI.

### observeflow-server
- `cmd/observeflow`: `serve`, `check-config`, `keygen`, `version`.
- `internal/config`: a single JSON file that rejects unknown fields and validates everything at startup.
- `internal/auth`: API keys as `{id, project, sha256}` entries in the config file, looked up by SHA-256, sent as `Authorization: Bearer`. There is a per-project token-bucket rate limiter, per instance.
- `internal/event`: the domain model, validation, name rules and a redactor.
- `internal/ingest`: the RPC handler. It converts and validates events, and takes `project` **from the key**, never from the payload.
- `internal/storage/mongostore`: one `events` collection, unique index on `(project, event_id)`, a query index on `(project, service, environment, severity, timestamp)`, an attribute index, and a TTL index for retention.
- `internal/processor`: `devlog` and in-memory processors for development and tests.
- `internal/app`: one port serving gRPC and JSON, TLS (h2c only in development), in-flight limit, panic recovery, `/healthz`, `/readyz`, graceful shutdown.
- Deployment: `deploy/observeflow.service` (systemd) and example configs.

### observeflow-go
- Bugsnag-style API: `Configure`, `Notify`, `Error`, `Warn`, `Info`, `AutoNotify`, `Recover`, `Handler`/`HandlerFunc` middleware, `New` for per-scope notifiers, `Stats`.
- Its own crash-monitor process (replaces panicwrap), and it can run alongside bugsnag-go.
- At-most-once delivery: a 100-event queue, one event per request, a 5 s timeout and no retries (A1, B4).
- `OBSERVEFLOW_*` environment variables fill in configuration.

### observeflow-ui
- Empty apart from `LICENSE`.

### Unfinished v1 work
From [implementation_plan.md §9](implementation_plan.md#9-progress):
- Phase 7: load test. Limits are still provisional.
- Phase 8: pilot alongside Bugsnag.
- CI has not run on GitHub yet.

---

## 3. Conflicts with recorded v1 decisions

Each of these needs an explicit decision. A recommendation is given for each.

| # | Topic | v1 decision (built) | Blueprint says | Recommendation |
|---|---|---|---|---|
| C-1 | **Ingestion protocol** | One Connect/gRPC RPC, `Notify` (B10) | REST paths `/api/v1/ingest/{logs,errors,traces,metrics}`, but also "keep Protobuf for SDK/backend communication" | Keep Connect RPCs for ingestion; the blueprint already prefers Protobuf here. Add new RPCs, such as `ExportSpans`, to the proto instead of REST paths. Connect already gives non-Go clients a JSON POST. Fix the REST ingest table in the blueprint so it matches. |
| C-2 | **Logs vs. errors** | One event type; a log is an event with a message and no error | Separate ingest endpoints and pages | Keep one ingest type. Split logs and errors at **query** time (errors = has error type or stack; logs = everything else, or by severity). This avoids changing the contract and the SDK. |
| C-3 | **What a key identifies** | Key → project; the **client** sets service and environment (B2) | Key per service + environment; the server derives both from the key, and payload values must not override them | Adopt the blueprint. It closes a real tenant-isolation gap. `Source.service` and `Source.environment` then become checks: reject a mismatch, or ignore them. SDK `Service` and `Environment` become optional. Decide whether an environment-less key is allowed for the simple setup. |
| C-4 | **Key storage and lifecycle** | Static entries in the config file; restart to add or revoke | Stored in a database, created from the UI, revocable, rotatable | Adopt it. It needs the control-plane store (§4.1). Keep SHA-256 for **API keys**: they are 256-bit random values, so a fast hash is correct. Argon2id belongs to user passwords only, and using it per ingest request would be expensive. Keep `keygen` as a bootstrap or emergency path. |
| C-5 | **Project identity** | A free-text name such as `"booking"` stored on every event | UUID IDs under an organization | Adopt UUIDs. Decide how existing pilot data (`project: "booking"`) migrates. The simplest option is a one-off script that adds `organization_id` and `project_id`. |
| C-6 | **Config format** | JSON, unknown fields rejected, one `storage` block, no env interpolation (decided 2026-11-12) | YAML with `storage.control` and `storage.telemetry`, plus `${ENV}` interpolation | Keep JSON and its strict validation, but take the blueprint's **structure** (`storage.control` / `storage.telemetry`). Add env-var substitution for DSNs so secrets can leave the file; Compose needs that anyway. |
| C-7 | **Deployment** | Plain binary and systemd; no containers (B12) | Docker Compose profiles | Additive, not a conflict. Keep systemd, and add Compose for the basic profile first. |
| C-8 | **Request/trace data** | User and request data excluded (A10); no trace context | Every event carries `trace_id` and `span_id` | Add optional `trace_id` and `span_id` fields to `Event`. This is a non-breaking proto change and worth making early, before more SDKs exist. |
| C-9 | **Error grouping** | Deferred (C7) | Error list with grouping, frequency, first/last seen, status, assignment | Must come back into scope: the Errors page cannot exist without it. Compute a fingerprint at ingest (error type + in-project frames), and keep an `issues` collection with counts and first/last seen. |
| C-10 | **Docs drift** | The plan says the proto lives inside the SDK module (B9, Q2) | Separate `observeflow-proto` repo | Reality already matches the blueprint. Update `implementation_plan.md` so it stops contradicting the code. |

**Terminology:** the existing docs call the server "the observeflow service", and the blueprint's **Service** is a monitored application component. Rename the server to "observeflow server" in the docs before the Service entity lands, or every discussion will be ambiguous.

---

## 4. Gaps by blueprint section

### 4.1 Storage architecture (blueprint §5)

| Item | State | Notes |
|---|---|---|
| Separate control and telemetry stores | Missing | Only telemetry exists |
| Telemetry **write** interface | Partial | `ingest.Processor.Process(ctx, []event.Event)` plus `Ready`/`Close` in `app.backend`. A good seed for `telemetry.Writer` |
| Telemetry **read/query** interface | Missing | Nothing reads events back |
| Control-plane interface and Mongo adapter | Missing | Users, orgs, memberships, projects, services, environments, keys, invitations, audit log |
| `storage/factory` driven by config | Missing | `app.openBackend` switches on `mongodb` or `devlog`. This becomes the factory |
| Tenant columns in telemetry | Missing | Documents have `project` (a name) only. Add `organization_id`, `project_id` and `service_id`, and put `organization_id, project_id` at the front of every index |
| Collections per signal | Missing | Single `events` collection. Spans and metrics need their own collections, indexes and retention |
| PostgreSQL / ClickHouse adapters | Missing | Correctly deferred to blueprint Phase 5 |

### 4.2 Authentication and management (blueprint §4, §7)

All missing: signup, login, logout, sessions and refresh, email verification, password reset, Argon2id hashing, first-admin bootstrap (a CLI command fits beside `keygen`), a public-signup toggle, organizations, invitations, roles and permissions, audit log, the management REST API and an OpenAPI spec.

The server's HTTP stack is ready for it: `internal/app` already mounts plain handlers (`/healthz`) beside Connect. The management API needs a **second authentication path** (sessions) that ingestion keys must never pass.

Also needed but not in the blueprint: an **SMTP/email configuration**, for verification, password reset and invitations. Without one, self-hosted installs need a fallback such as "admin creates users" or printing links to the log.

### 4.3 Ingestion changes (blueprint §4, §8)

| Item | State | Notes |
|---|---|---|
| Hashed keys, shown once | Done | `keygen` prints once; only SHA-256 is stored |
| Context derived from the key | Partial | Project yes; service and environment no (C-3) |
| Revocation and rotation | Missing | Needs keys in the database plus a lookup cache with a short TTL |
| Rate limiting | Partial | Per project, per instance. **Code gap:** `auth.NewRateLimiter` builds limiters for a fixed project list at startup and refuses unknown projects, so it must create limiters lazily once keys are dynamic |
| Ingest rate limit as a defence | Done | Plus request-size and in-flight limits |
| Browser (public) SDK keys | Missing | No CORS handling, no origin allow-list, no key type distinguishing public from secret |
| `language` / `framework` metadata | Missing | `Source` has runtime and SDK fields but no `language` or `framework`. Per the blueprint, these belong on the **Service** entity, with the SDK name reported per event |

### 4.4 Telemetry query API (blueprint §7)

Entirely missing: `/api/v1/errors`, `/logs`, `/traces`, `/metrics`, `/dashboard/overview`, `/dashboard/usage`. These need server-side filtering, sorting, cursor pagination and time ranges, with tenant filters enforced in the storage layer and not only in handlers (blueprint §11).

The existing compound index `(project, service, environment, severity, timestamp)` already suits the logs list once `organization_id` and `project_id` replace `project`.

### 4.5 Tracing and metrics (blueprint §6F, §6G)

Nothing exists in the proto, SDK, server or storage. Before designing a custom span and metric contract, **decide whether to accept OTLP** (OpenTelemetry's protocol) for traces and metrics. That would let every language with an OpenTelemetry SDK send traces on day one, and would sharply cut the per-language SDK work in blueprint §3. The custom proto would stay for errors and logs, where the Bugsnag-style API is the product. This is the largest open design question in the blueprint.

### 4.6 UI (blueprint §6, §9)

Missing entirely. Nothing in it is blocked by today's code, but every page depends on APIs that do not exist yet. The **order** matters:
1. Auth pages and app shell, which need §4.2.
2. Onboarding, projects, services and keys, which need §4.1 control plane and C-4.
3. Logs explorer, which needs §4.4 and tenant columns.
4. Errors, which also needs grouping (C-9).
5. Traces, which needs §4.5.

### 4.7 Security and multi-tenancy (blueprint §11)

| Item | State |
|---|---|
| TLS required outside development | Done |
| Attribute redaction (SDK and server) | Done |
| Request size, in-flight and rate limits | Done |
| Tenant from credentials, not payload | Partial (C-3) |
| Organization relationship on every resource | Missing |
| Non-sequential IDs | Partial: event IDs are UUIDv7; nothing else has IDs yet |
| Argon2id, secure cookies, reset-token expiry, audit log, auth rate limits | Missing |

### 4.8 Delivery and SDK

Not covered by the blueprint, but relevant to it: the SDK is at-most-once with no retries or batching (A1, B4, §8 backlog). For a platform aiming at "high-volume" users, retries and batching move up the backlog. The contract already supports both, so no proto change is needed.

---

## 5. Suggested order of work

This maps onto the blueprint's Phases 1–2, adjusted for what exists.

0. **Decide C-1 to C-10** and update `implementation_plan.md`. Decide the OTLP question (§4.5), even if tracing comes later, because it changes what "add a service" means in onboarding.
1. **Finish or consciously drop v1 Phases 7–8** (load test, pilot). The ingest path is the foundation for everything else; get real numbers before adding load.
2. **Non-breaking proto additions:** `trace_id` and `span_id` on `Event`. Leave `language` for the Service entity.
3. **Control plane:** a `storage/control` interface and Mongo adapter; org, project, service, environment and key models with UUIDs; restructure the config into `storage.control` / `storage.telemetry`; turn `openBackend` into a factory.
4. **Dynamic keys:** keys looked up from the control store with a short cache; a lazy rate limiter; service and environment derived from the key (C-3); tenant IDs on stored events; a migration for pilot data.
5. **Management API and auth:** sessions, Argon2id, bootstrap admin CLI, orgs, members, projects, services, keys; an OpenAPI spec for the UI's generated client.
6. **Query API for logs**, then **grouping and the errors API**.
7. **UI:** shell, auth and onboarding, then logs, then errors.
8. **Docker Compose** basic profile.
9. Tracing, metrics, alerts and further adapters, per blueprint Phases 4–5.

---

## 6. Open questions

| Question | Needed by |
|---|---|
| Accept OTLP for traces and metrics, or a custom contract? | Step 0 |
| Is a key without an environment allowed (one key for every environment of a service)? | Step 4 |
| Should payload `service`/`environment` that disagree with the key be rejected or silently overridden? | Step 4 |
| How do self-hosted installs without SMTP verify email and reset passwords? | Step 5 |
| Session tokens: server-side sessions in the control store, or signed tokens with refresh? | Step 5 |
| Keep pilot data (`project: "booking"`), migrate it, or discard it? | Step 4 |
| Does the Errors page's "status and assignment" need users before grouping ships, or can it come later? | Step 6 |
