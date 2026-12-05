# Design: management API

**Status:** Implemented (all five steps of §12). Where the code departs from this design, see [Implementation notes](#implementation-notes).
**Date:** 2026-11-21
**Builds on:** [control_plane_storage.md](control_plane_storage.md) (steps 1–5, implemented), [gap_report.md](gap_report.md) §4.2
**Consumer:** `observeflow-ui`, whose expected endpoints are in [observeflow-ui/docs/api-contract.md](../../observeflow-ui/docs/api-contract.md)

---

## Implementation notes

The build follows this design, with these deviations. The text below them still describes the original proposal.

| Design | As built | Why |
|---|---|---|
| M8: hand-written `openapi.json`, plus a conformance test | **Generated** by reflection from the route table and the Go view types (`internal/httpapi/openapi.go`). It is also committed as [openapi.json](openapi.json) and checked by a golden test; regenerate it with `go test ./internal/httpapi -run TestOpenAPIDocumentIsCurrent -update`. Every operation carries `x-min-role`. | Reflection needs no framework or annotations (still M1). It can't drift from the handlers, which a hand-written document only approximates. |
| M4, Q1: `server.ui_dir` | `management.ui_dir`, next to the other management settings (`listen_address`, `public_url`, `allowed_origins`, `trusted_proxies`) | Keeps every management setting in one block. |
| M9: admins can copy reset links from the dashboard | **Dropped.** Without SMTP, reset and verification links go to the log, and only invitation links come back to the admin (`CreatedInvitation.link`). | A reset link in an admin's hands lets that admin take over the account. The log is already restricted to operators. |
| M9: public sign-up needs `require_email_verification: false` without SMTP | Turning on public sign-up is refused unless email is delivered | It's a simpler rule, and it closes the gap where strangers sign up with addresses nobody verified. |
| Telemetry queries (overview, logs, errors, events, traces, metrics, alert history) | Implemented over `telemetry.Reader` (MongoDB and memory stores); see [telemetry_query_plan.md](telemetry_query_plan.md). Traces and metrics answer with empty results until they are ingested. Issue state (`PUT /issues/{fingerprint}`) is stored. | First built as `501` stubs while the telemetry store had no query side. |
| UI types generated with `openapi-typescript` | A small generator, `observeflow-ui/scripts/gen-api-types.mjs`, plus a compile-time contract check between the generated and hand-written types | `openapi-typescript` needs the TypeScript 5 compiler API, and the UI uses TypeScript 7. The document uses only a small subset of JSON Schema. |

End-to-end check: an `http`-mode build was served from `management.ui_dir` against a MongoDB replica set control plane. The flow went through setup, onboarding, key creation, an invitation link shown without SMTP, the sessions list, sign-out, invited sign-up as a member (with no admin controls shown), public sign-up disabled, and signing back in. The server returned no 5xx other than the expected telemetry 501s.

---

## 1. Goal

Give the dashboard a REST/JSON API for everything people manage:
- **Accounts:** first-admin setup, sign-up, sign-in, sessions, email verification, password reset, profile.
- **Organizations:** members, roles, invitations, settings, the audit log.
- **Projects:** services, environments, and API keys (create, revoke, rotate).
- **Alerts:** alert rules and notification destinations (configuration only).
- **Errors:** issue triage state (status, assignee).

With this in place, the UI's `http` mode works against the real server, and creating keys in the dashboard replaces `keygen` and the config file.

**Not in this document:**
- **Telemetry queries** (logs, errors, traces, metrics, overview, usage). They depend on how telemetry storage evolves, so they get their own design. This one fixes their URL prefix (§3) so the two fit together.
- **Alert evaluation and delivery.** This API only stores rules and destinations.
- **Single sign-on (OIDC/SAML)** and two-factor authentication. §5 leaves room for both.

### Requirements

| # | Requirement | Source |
|---|---|---|
| R1 | Management credentials are never accepted on ingestion, and ingestion keys never work here | Blueprint §4, §7 |
| R2 | Every request touching organization data is checked against the caller's membership and role, in the backend | Blueprint §11, §14.7 |
| R3 | Another organization's resources look exactly like missing ones (404) | UI contract, control plane D3 |
| R4 | Sessions use secure HTTP-only cookies; passwords use Argon2id; reset tokens expire | Blueprint §11 |
| R5 | Sign-in and other unauthenticated endpoints are rate limited | Blueprint §11 |
| R6 | Every management change is recorded in the audit log, in the same transaction | Blueprint §11 |
| R7 | The API is described by an OpenAPI document, so the UI can generate its client | Blueprint §6 |
| R8 | An installation without email delivery is still fully usable | Gap report open question 4 |

---

## 2. Decisions this design makes

Each decision is **Proposed** until reviewed.

| # | Decision | Why |
|---|---|---|
| M1 | **Plain REST/JSON on the Go standard library's `net/http` mux**: method and path patterns (`"GET /api/v1/orgs/{org}/projects"`), with no framework. | The server already uses that mux for `/healthz` beside Connect. The blueprint asks for REST for the dashboard, and the UI is written against REST. Connect would push RPC conventions onto browser code for no gain. |
| M2 | **Every organization resource is nested under its organization**: `/api/v1/orgs/{org}/projects/{project}/services/{service}`. | Handlers then get the organization from the path, check membership once, and call storage methods that require that ID (control plane D3). Flat URLs such as `/projects/{id}` would need an unscoped "find the owner" lookup before every check, which is exactly the gap D3 closes. This changes the UI's paths (§11). |
| M3 | **The same server and port by default; a separate listener is optional** (`server.management_address`). | Small installs run one process with one certificate. Larger ones can expose ingestion widely while keeping management on an internal address. |
| M4 | **The dashboard should be same-origin with the API.** Either the server serves the built UI (`server.ui_dir`, optional) or a reverse proxy puts both under one host. Cross-origin is possible through an explicit allow-list (`management.allowed_origins`). | Same-origin keeps cookies first-party and makes `SameSite=Lax` sufficient. It's how the UI's dev proxy already works. |
| M5 | **Sessions are server-side** (control plane D8). The cookie holds a random 256-bit token; the store keeps its SHA-256. | Sign-out and "sign out everywhere" take effect immediately. |
| M6 | **CSRF protection has three layers:** `SameSite=Lax` cookies; unsafe methods must send `Content-Type: application/json`, which a cross-site form can't; and their `Origin` must be the server's own or allowed. No CSRF tokens. | Each layer alone blocks the classic attacks; together they cover old browsers and misconfigured proxies. Tokens would add state and UI plumbing for no extra protection here. |
| M7 | **A service layer, `internal/manage`,** holds the rules: authorization, invariants, audit and email. **`internal/httpapi`** only translates HTTP into it. | The CLI (`internal/setup`) and HTTP share the same rules, and the rules are tested without HTTP. |
| M8 | **The OpenAPI 3.1 document is written by hand and embedded in the binary** (`GET /api/v1/openapi.json`). A test fails if a registered route is missing from it or the document lists a route that isn't registered. | Generating it from Go would need a framework or annotations (M1). A hand-written document checked against the routes stays honest at low cost. |
| M9 | **Email is optional.** Without SMTP, links are logged, and admins can copy invitation and reset links from the dashboard. Public sign-up then requires `require_email_verification: false`. | Many self-hosted installs have no SMTP relay (R8). |
| M10 | **Per-request transactions only where a change spans records.** Single-record writes use the store directly. Every write's audit entry joins its transaction. | It keeps transactions short and reasons about them per operation (control plane §10.3). |

---

## 3. URL scheme

```
/api/v1/
  openapi.json
  system/status                         public
  system/settings                       installation owner
  setup                                 public, once
  auth/...                              sign-in, sessions, recovery, profile
  invitations/{token}                   public lookup / accept
  orgs                                  the caller's organizations
  orgs/{org}
    members, members/{user}
    invitations, invitations/{id}
    audit-log
    destinations, destinations/{id}
    projects, projects/{project}
      services, services/{service}
        environments, environments/{env}
        api-keys
      api-keys, api-keys/{key}
      alert-rules, alert-rules/{rule}
      issues/{fingerprint}              triage state
      logs, errors, traces, metrics, overview    ← telemetry design, same prefix
```

- **`{org}` and `{project}` are IDs** (UUIDv7), not slugs. URLs stay valid when names change, and the UI's routes already use IDs.
- **Members are addressed by user ID** (`members/{user}`), not membership ID, because that's the natural key (`Members.Get(org, user)`).
- **Keys live under the service that owns them for creation,** and are listed and acted on under the project (`api-keys/{key}`), matching the dashboard's API Keys page.

---

## 4. Endpoints

Roles: **V** viewer, **M** member, **A** admin, **O** owner (each includes the ones below it). **—** means no session needed.

### System, setup, auth

| Method | Path | Role | Body → Response | Notes |
|---|---|---|---|---|
| GET | `/system/status` | — | → `SystemStatus` | `initialized`, `public_signup`, `email_delivery`, `version` |
| PATCH | `/system/settings` | owner of any org | `{public_signup}` → settings | Refused unless email delivery is configured or verification is off (M9) |
| POST | `/setup` | — | `{name, email, password, organization_name}` → `Session` + cookie | `setup.BootstrapAdmin`; 409 once initialized |
| POST | `/auth/signup` | — | `{name, email, password, invitation_token?}` → `Session` + cookie | 403 unless public sign-up is on or the invitation is valid |
| POST | `/auth/login` | — | `{email, password}` → `Session` + cookie | Rate limited (§6.3); one message for every failure |
| POST | `/auth/logout` | session | → 204 | Deletes the session and clears the cookie |
| GET | `/auth/me` | session | → `Session` | User and memberships |
| PATCH | `/auth/me` | session | `{name}` → `Session` | |
| POST | `/auth/password` | session | `{current_password, new_password}` → 204 | Signs out the user's other sessions |
| POST | `/auth/verify-email` | — | `{token}` → 204 | One-time token, 24 h |
| POST | `/auth/verify-email/resend` | session | → 204 | Rate limited |
| POST | `/auth/password-reset` | — | `{email}` → 204 | Always 204 (no account probing); rate limited |
| POST | `/auth/password-reset/complete` | — | `{token, password}` → 204 | One-time token, 1 h; signs out every session |
| GET | `/auth/sessions` | session | → list | Device list: created, last seen, IP, user agent, current |
| DELETE | `/auth/sessions/{id}` | session | → 204 | `{id}` is an opaque handle, not the token hash |

### Invitations (public side)

| Method | Path | Role | Notes |
|---|---|---|---|
| GET | `/invitations/{token}` | — | Organization name, inviter, role and email. 404 when invalid, expired or used. |
| POST | `/invitations/{token}/accept` | session | The signed-in email must match the invitation. Adds the membership and marks the invitation accepted, in one transaction. Accepting also verifies the email (the link proved it). |

### Organizations

| Method | Path | Role | Notes |
|---|---|---|---|
| GET | `/orgs` | session | The caller's organizations, with their role |
| POST | `/orgs` | session (verified) | Caller becomes owner |
| GET | `/orgs/{org}` | V | |
| PATCH | `/orgs/{org}` | A | Name, settings |
| DELETE | `/orgs/{org}` | O | Body `{confirm: "<org slug>"}` guards against accidents; cascades |
| GET | `/orgs/{org}/members` | V | |
| PATCH | `/orgs/{org}/members/{user}` | A | `{role}`; only an owner grants or removes `owner`; the last owner can't be demoted |
| DELETE | `/orgs/{org}/members/{user}` | A, or the member themselves | Same last-owner rule; leaving is self-removal |
| GET | `/orgs/{org}/invitations` | A | Pending, including expired |
| POST | `/orgs/{org}/invitations` | A | `{email, role}`. Replaces a pending invitation for the same email. Response includes `link` when email delivery is off (M9). |
| DELETE | `/orgs/{org}/invitations/{id}` | A | Revokes |
| GET | `/orgs/{org}/audit-log?before=&limit=` | A | Newest first, cursor = entry ID |
| GET/POST | `/orgs/{org}/destinations` | V / A | Responses mask secrets in `target` (control plane Q2) |
| DELETE | `/orgs/{org}/destinations/{id}` | A | Also removed from rules |
| POST | `/orgs/{org}/destinations/{id}/test` | M | Sends a test notification (webhook, Slack, PagerDuty; email when SMTP is configured). `503 delivery_failed` when it cannot be delivered |

### Projects, services, environments, keys

| Method | Path | Role | Notes |
|---|---|---|---|
| GET/POST | `/orgs/{org}/projects` | V / A | Slug from the name, unique per org |
| GET/PATCH/DELETE | `/orgs/{org}/projects/{project}` | V / A / A | Delete cascades; requires `{confirm: "<project slug>"}` |
| GET/POST | `…/projects/{project}/services` | V / A | Create takes `{name, description?, language, framework?, environments[]}`; name immutable afterwards |
| GET/PATCH/DELETE | `…/services/{service}` | V / A / A | |
| GET/POST | `…/services/{service}/environments` | V / A | |
| DELETE | `…/services/{service}/environments/{env}` | A | 409 while it has active keys |
| POST | `…/services/{service}/api-keys` | A | `{environment_id, name?, kind, allowed_origins?}` → `CreatedApiKey`, the only response that contains the secret |
| GET | `…/projects/{project}/api-keys?service=` | V | Never includes hashes or secrets |
| POST | `…/projects/{project}/api-keys/{key}/revoke` | A | Idempotent |
| POST | `…/projects/{project}/api-keys/{key}/rotate` | A | New key in the same environment + revoke old, one transaction; works for legacy keys too, turning them into regular keys of a chosen service (`{service_id, environment_id}` in the body) |
| GET/POST | `…/projects/{project}/alert-rules` | V / M | |
| PATCH/DELETE | `…/alert-rules/{rule}` | M | |
| PUT | `…/projects/{project}/issues/{fingerprint}` | M | `{status, assignee_id}`; the assignee must be a member |

**Key format:**
- Secret keys are `of_live_` followed by 48 hex characters (24 random bytes); public keys use `of_pub_`. Only the SHA-256 is stored, plus a display prefix (the first 14 characters).
- Ingestion already accepts any bearer string, so the format is for humans and secret scanners. A GitHub secret-scanning pattern can match `of_live_[0-9a-f]{48}`.

---

## 5. Authentication

### 5.1 Sessions

| Property | Value |
|---|---|
| Cookie | `__Host-of_session` over TLS (the `__Host-` prefix pins `Secure`, `Path=/` and no `Domain`); `of_session` in `server.insecure` development mode |
| Attributes | `HttpOnly; Secure; SameSite=Lax; Path=/`. No `Max-Age`, so it's a session cookie: closing the browser drops it, and the server-side expiry still applies. |
| Token | 32 random bytes, base64url. Stored as SHA-256 (`Sessions.Create`). |
| Idle timeout | `auth.session_idle_timeout` (12 h). Activity moves `expires_at`, written at most every 5 minutes per session, so requests don't each write. |
| Absolute timeout | `auth.session_absolute_timeout` (30 days) from sign-in, whatever the activity. |
| Rotation | A new token on sign-in, setup, sign-up and invitation acceptance (no session fixation). |
| Revocation | Sign-out deletes it; a password change or reset deletes the user's other sessions; a disabled user's sessions stop resolving. |

**Organization session timeout (control plane Q1):** dropped. Sessions span organizations, so the timeout is installation-wide only, and the UI's Security tab loses that field (§11).

### 5.2 Request authentication pipeline

```
request ─► body limit ─► request log ─► CSRF check (unsafe methods)
        ─► session lookup (cookie → Sessions.Get; touch if stale) ─► user (not disabled)
        ─► route: org membership + role (from the path) ─► handler ─► manage.*
```

- `Authorization: Bearer` is **refused** on `/api/v1`, with a 401 that says ingestion keys don't work here (R1). Session cookies are ignored on the ingestion endpoint.
- **Verification gate:** an unverified user can use only `/auth/*`, `/orgs` (list) and invitation acceptance, and gets 403 `email_unverified` elsewhere. This applies when the organization's `require_email_verification` is on, which is the default.

### 5.3 Rate limits and Argon2 cost

| Endpoint | Limit (per instance) |
|---|---|
| `POST /auth/login` | 10/min per IP **and** 5/min per email, token buckets. Exceeding gives 429 with `Retry-After`. Per-email limits use backoff, not lockout, so an attacker can't lock someone out. |
| `POST /auth/signup`, `/setup`, `/auth/password-reset*`, `/auth/verify-email*`, `GET /invitations/{token}` | 10/min per IP |
| Password hashing | At most `max(2, GOMAXPROCS/2)` Argon2id computations at once (each takes 64 MiB, see `internal/password`), queued with a 5 s timeout and 503 after it |

The client IP comes from the connection, or from `X-Forwarded-For` only when the peer is in `server.trusted_proxies`.

### 5.4 Room for single sign-on

Users have no "auth method" field yet. SSO later adds an identity table (provider, subject → user) and a login route; sessions and authorization stay as they are.

---

## 6. Authorization

- `manage` methods take an `Actor` (the user, plus the request's IP for audit) and check roles themselves, using the role column in §4. HTTP routes also declare their minimum role, for the OpenAPI document and a defence-in-depth check. A test asserts the two tables agree.
- **Membership is looked up once per request** (`Members.Get(org, user)`) and passed down. Not a member gives 404, not 403 (R3). A member below the needed role gets 403, because they already know the organization exists.
- **Ownership invariants** run inside the transaction that changes membership, as control plane §7 lists: last owner, only owners grant owner, and so on.
- **The installation owner** (for `/system/settings`) is any owner of any organization. It's a single-tenant installation's admin. A dedicated "instance admin" flag can come later if multi-tenant hosting needs it.

---

## 7. Requests and responses

- **JSON only.** Fields are snake_case, as the UI types already are. Unknown request fields are **rejected** with 400, so typos don't silently do nothing; this differs from ingestion, where tolerance matters for old SDKs.
- **Times** are RFC 3339 UTC strings. IDs are strings.
- **Errors** use one envelope, matching what the UI's client already parses:
  ```json
  {"error": {"code": "validation_failed", "message": "Check the highlighted fields", "fields": {"email": "Enter a valid email address"}}}
  ```

  | Status | Codes |
  |---|---|
  | 400 | `invalid_request` (malformed JSON, unknown field), `validation_failed` (with `fields`) |
  | 401 | `unauthenticated`, `invalid_credentials` |
  | 403 | `forbidden`, `email_unverified`, `signup_disabled` |
  | 404 | `not_found` |
  | 409 | `conflict` (with `fields` from `control.ConflictError`), `already_initialized`, `last_owner`, `in_use` |
  | 429 | `rate_limited` (with `Retry-After`) |
  | 503 | `unavailable` (storage down, hashing queue full) |
- **Lists** return `{"items": [...]}`. Only the audit log pages, with `next_cursor`; organizations, projects, services and members are bounded in practice. Paging can be added to them later without breaking clients, by adding `next_cursor`.
- **Request IDs:** every response carries `X-Request-ID`, which is also logged, so a user's error message can be found in the logs.

---

## 8. Email

```go
type Mailer interface {
	Send(ctx context.Context, m Message) error // to, subject, text, html
}
```

- **`mail.smtp`** in the config (host, port, username, password via `${VAR}`, from address, STARTTLS required unless `insecure_tls` in development) selects the SMTP mailer. Without it, a **log mailer** writes the message, including its link, to the service log at info level.
- **Sending happens after the transaction commits**, never inside it (control plane §7: transactions may retry). A failed send is logged, and the operation still succeeds; for invitations the response then includes the link.
- **Templates** are plain text with a minimal HTML version, embedded in the binary: verify email, reset password, invitation, and "your password was changed".
- **`SystemStatus.email_delivery`** tells the UI whether to promise an email or show a copyable link.

---

## 9. Package layout

```
internal/manage/          the rules: one file per area (auth.go, orgs.go, members.go,
                          invitations.go, projects.go, services.go, keys.go, alerts.go, issues.go)
  actor.go                Actor, role checks
  errors.go               domain errors → mapped by httpapi
internal/httpapi/
  server.go               routes (one table: method, pattern, min role, handler), middleware
  session.go              cookie handling, session lookup and touch
  csrf.go, ratelimit.go, json.go (strict decoding, envelope), openapi.json (embedded)
internal/mail/            Mailer, SMTP and log implementations, templates
internal/setup/           unchanged; manage.Setup calls it
```

`internal/app` mounts `httpapi` on the existing mux (or on the management listener, M3), and passes it the control store, mailer and config.

---

## 10. Testing

- **`manage`:** table tests against the memory store, one per rule. Role matrix: every method × every role × member/non-member. Invariants: last owner, owner grants, invitation reuse. Audit: every write appends exactly one entry, in its transaction.
- **`httpapi`:**
  - `httptest` against the memory store: status codes and error envelope per endpoint.
  - The CSRF matrix: method × content type × origin.
  - The cookie attributes, and session expiry and touch throttling with a fake clock.
  - Rate limits.
- **OpenAPI conformance:** the route table and `openapi.json` list the same method and path pairs with the same minimum roles. Response bodies in handler tests are validated against the document's schemas.
- **End to end:** the UI in `http` mode against a real server and a replica set, driven by the Playwright walkthrough already used for the mock: sign-up, verification through the log mailer, onboarding, keys, members, sign-out.
- **Contract suite parity:** the memory and MongoDB control stores both run all `manage` tests (the memory adapter rejects swallowed conflicts, so mistakes fail fast).

---

## 11. Changes to the UI

The UI was built against the mock first, so these are deliberate corrections, not drift:

| Area | Mock today | Real API |
|---|---|---|
| Paths | Flat: `/projects/:id`, `/services/:id`, `organization_id` query | Nested under `/orgs/{org}/…` (M2); `features/*/api.ts` change, components don't |
| Members | Addressed by membership ID | Addressed by user ID |
| Invitation accept | `POST /invitations/accept {token}` | `POST /invitations/{token}/accept` |
| Password endpoints | `/auth/change-password`, `/auth/forgot-password`, `/auth/reset-password` | `/auth/password`, `/auth/password-reset`, `/auth/password-reset/complete` |
| Issue triage | `PATCH /errors/:id?project_id=` | `PUT /orgs/{org}/projects/{project}/issues/{fingerprint}` |
| Org settings | Has a session timeout | Field removed (§5.1) |
| Deletes | One click after a confirm dialog | Org and project deletes send `{confirm: "<slug>"}`; the dialog asks the user to type the slug |
| Invitations without email | Demo mailbox | `link` in the create response, shown with a copy button |
| Telemetry | `/logs?project_id=…` | Prefix `/orgs/{org}/projects/{project}/…`, details in the telemetry design |

`docs/api-contract.md` in the UI repo becomes a pointer to `openapi.json`, and the TypeScript types are generated from it (`src/services/generated/`).

---

## 12. Implementation steps

Each step is one reviewable change with its tests. Steps 1–3 already make the dashboard usable for keys.

1. **`httpapi` foundation:** server, route table, JSON and error envelope, request IDs, CSRF, session cookies, rate limiter, Argon2 queue. `GET /system/status`, setup, sign-in, sign-out, `GET /auth/me`. Log mailer. OpenAPI skeleton and conformance test.
2. **Organizations, members, invitations, audit log.** SMTP mailer, verification and password reset flows.
3. **Projects, services, environments, API keys** (create, revoke, rotate, including legacy-key rotation). From here, `keygen` is for emergencies and `api_keys` in the config can be deprecated.
4. **Alert rules, destinations, issue state,** profile, sessions list, system settings.
5. **UI switch:** nested paths, generated types, the §11 changes, `server.ui_dir`, and the end-to-end suite in `http` mode.

---

## 13. Open questions

| # | Question | Proposal |
|---|---|---|
| Q1 | Serve the built UI from the server binary (`server.ui_dir`), or require a reverse proxy? | Optional `ui_dir`: simplest for small installs, and no proxy needed for same-origin. |
| Q2 | Can an admin create an account directly (no email, no invitation), for installs without SMTP? | No: invitation links already work without email (M9), and they keep "who chose this password" honest. |
| Q3 | Should viewers see API key metadata (names, prefixes, last used)? | Yes, read-only: it's not secret, and it helps debugging. Hashes and secrets are never returned to anyone. |
| Q4 | Owner of any organization as installation admin: acceptable for now? | Yes for single-tenant self-hosting; revisit before any multi-tenant hosting. |
| Q5 | Keep `POST /auth/refresh` from the UI contract? | No: sessions slide on activity (§5.1), so there's nothing to refresh. |
