# Design: control plane storage

**Status:** Draft for review
**Date:** 2026-11-21
**Covers:** step 1 of the [gap report's order of work](gap_report.md#5-suggested-order-of-work) (control plane), plus the parts of step 4 (dynamic keys) that depend on it.
**Related:** [gap_report.md](gap_report.md), [observeflow-ui/docs/api-contract.md](../../observeflow-ui/docs/api-contract.md), [implementation_plan.md](implementation_plan.md)

---

## 1. Goal

Give `observeflow-server` a store for everything that isn't telemetry:
- users, sessions and one-time tokens;
- organizations, memberships and invitations;
- projects, services, environments and API keys;
- alert rules, notification destinations and error-issue triage state;
- the audit log and installation settings.

The store sits behind interfaces with a MongoDB adapter first and a PostgreSQL adapter later. It replaces the `api_keys` list in the config file.

**Not in this document:**
- the HTTP management API and authorization rules (the next design);
- telemetry storage changes, beyond the tenant IDs ingestion must start writing (§8.4);
- the PostgreSQL adapter itself. §12 only shows the interfaces map onto it.

### Requirements

| # | Requirement | Source |
|---|---|---|
| R1 | The application depends on interfaces, never on a database driver | Blueprint §5, §14.2 |
| R2 | A small install runs on one MongoDB deployment | Blueprint §5, §14.3 |
| R3 | Every organization-owned record carries its organization, and every read is scoped by it | Blueprint §11 |
| R4 | API keys stored only as hashes; revocable; each key identifies org, project, service and environment | Blueprint §4, gap report C-3, C-4 |
| R5 | Key lookup on the ingest path adds no database round trip in the common case | Ingest latency, v1 rate limits |
| R6 | Existing installs keep working: config-file keys and the current `storage` block | v1 is deployed |
| R7 | One contract test suite proves every adapter behaves the same | Existing `processortest` pattern |

---

## 2. Decisions this design makes

Each decision is marked **Proposed**. Disagree in review and it changes before any code is written.

| # | Decision | Why |
|---|---|---|
| D1 | **IDs are UUIDv7 strings** (`uuid.NewV7().String()`, Go 1.27 standard library), stored as strings in MongoDB and as `uuid` in PostgreSQL. | Non-sequential externally (blueprint §11) but time-ordered, which keeps index inserts local and gives free creation order. Strings are readable in `mongosh` and identical across adapters. Binary UUIDs would save about 20 bytes per ID, which is irrelevant at control-plane volumes. |
| D2 | **Every document stores `org_id`**, including children such as services, environments and keys, not only top-level records. | One indexed filter enforces tenancy on every query (R3). Cascading deletes become `delete where org_id/project_id = ?`. It also matches PostgreSQL, where each table gets an `org_id` column for row-level security later. |
| D3 | **Repository methods take the owning scope explicitly**: `Projects().Get(ctx, orgID, projectID)`. A record in another organization returns `ErrNotFound`, exactly as if it didn't exist. | Forgetting tenant scoping becomes a compile error, not a code-review catch. The UI contract requires 404, not 403, for other tenants' data. |
| D4 | **Storage scopes; it doesn't authorize.** Role checks (viewer…owner) live in the service layer. | Keeps adapters dumb and identical; authorization is tested once, above them. |
| D5 | **Multi-record writes use transactions**: `Store.WithTx`. MongoDB therefore needs a replica set (a single-node one is fine). | Creating an org with its owner, cascading deletes and rotating a key must be all-or-nothing. v1 already recommends a replica set for `majority` writes (Q6), and the setup guide runs one, so this adds no new requirement in practice. Startup fails with a clear message on a standalone server. |
| D6 | **`Delete` removes everything the record owns**, in one transaction: deleting a project removes its services, environments, keys, alert rules and issue states. | PostgreSQL gets this from `ON DELETE CASCADE`; the MongoDB adapter does it explicitly. The contract suite checks both the same way. Telemetry is not deleted here; retention removes it, and a purge job can come later. |
| D7 | **API keys are revoked, never deleted**, except by a cascade. | Revoked keys stay visible for audit ("which key sent this?"). |
| D8 | **Sessions are stored server-side**, keyed by the SHA-256 of a random token held in an HTTP-only cookie. Signed stateless tokens are rejected. | Sign-out, "sign out everywhere" on password change and session revocation take effect immediately. Volume is tiny. This settles open question 5 from the gap report. |
| D9 | **Secrets are hashed, not encrypted**: password (Argon2id, PHC string), session token, verify/reset token, invitation token and API key (SHA-256 hex, as v1 does). | Only Argon2id is slow; the rest are 256-bit random values where a fast hash is correct (gap report C-4). |
| D10 | **Issue triage state (status, assignee) lives in the control plane**, keyed by project and issue fingerprint. | It's edited by people, small, and changes often. Columnar telemetry stores such as ClickHouse handle point updates badly. |
| D11 | **Last-write-wins** for updates; no optimistic locking in v1. | The fields edited concurrently are few: settings, rules, issue state. Revisit if two-admin conflicts show up. |

---

## 3. Entities

```
Installation (1)
User ──< Membership >── Organization ──< Project ──< Service ──< Environment
  │                         │                          │
  ├──< Session              ├──< Invitation             └──< APIKey (one per environment, many allowed)
  └──< Token (verify/reset) ├──< Destination
                            ├──< AuditEntry
                            └── Project ──< AlertRule
                                         ──< IssueState
```

| Record | Owned by | Key fields | Unique |
|---|---|---|---|
| `User` | installation | email (lower-cased), name, password_hash, email_verified_at, disabled_at | email |
| `Session` | user | token_hash, user_id, created_at, last_seen_at, expires_at, ip, user_agent | token_hash |
| `Token` | user | token_hash, kind (`verify_email`, `reset_password`), expires_at | token_hash |
| `Organization` | installation | name, slug, settings | slug |
| `Membership` | org + user | role | (org_id, user_id) |
| `Invitation` | org | email, role, token_hash, invited_by, status, expires_at | token_hash; one pending per (org_id, email) |
| `Project` | org | name, slug, description | (org_id, slug) |
| `Service` | project | name (slug, immutable), description, integration {language, framework, sdk_name, sdk_version} | (project_id, name) |
| `Environment` | service | name | (service_id, name) |
| `APIKey` | environment | hash, prefix, name, kind (`secret`/`public`), allowed_origins, created_by, last_used_at, revoked_at, legacy | hash |
| `AlertRule` | project | name, type, service_id?, environment?, threshold, window_minutes, severity, destination_ids, enabled | — |
| `Destination` | org | type, name, target | — |
| `IssueState` | project | fingerprint, status, assignee_id, updated_by | (project_id, fingerprint) |
| `AuditEntry` | org | actor_id, actor_name, action, target_type, target_id, target_label, ip | — (time-ordered by ID) |
| `Installation` | — | initialized_at, public_signup, schema_version | singleton |

Every record except `User`, `Session`, `Token`, `Organization` and `Installation` carries `org_id` (D2). Records below a project also carry `project_id`, and those below a service carry `service_id`. All carry `created_at`; editable ones also carry `updated_at`.

These map one-to-one onto the UI's types in `observeflow-ui/src/types/api.ts`. Derived fields such as `Project.service_count`, `Service.last_seen_at` and `ApiKey.environment` (the name) are computed by the API layer, not stored.

---

## 4. Package layout

```
internal/storage/control/
  control.go        Store and repository interfaces
  records.go        record types (plain structs, no driver tags)
  errors.go         ErrNotFound, ErrConflict, ErrInvalid
  memory/           in-memory adapter: tests and `"type": "memory"` for development
  mongodb/          MongoDB adapter, indexes, migrations
  controltest/      contract suite every adapter runs (like processortest)
internal/storage/factory/
  factory.go        NewControlStore / NewTelemetryStore from config
```

Record types live in `control`, not in feature packages (`internal/project`, …). This avoids import cycles: feature services import `control`, and adapters import only `control`. The telemetry package `storage/mongostore` keeps its name for now; moving it to `storage/telemetry/mongodb` belongs in the telemetry design.

---

## 5. Interfaces

Sketch only: method names and signatures, not final docs.

```go
package control

type ID = string

// Store is the control plane. Repositories share the store's connection; inside
// WithTx they share its transaction.
type Store interface {
	Installation() Installation
	Users() Users
	Sessions() Sessions
	Tokens() Tokens
	Organizations() Organizations
	Members() Members
	Invitations() Invitations
	Projects() Projects
	Services() Services
	Environments() Environments
	APIKeys() APIKeys
	AlertRules() AlertRules
	Destinations() Destinations
	IssueStates() IssueStates
	Audit() AuditLog

	// WithTx runs fn in one transaction. fn must use tx, not the outer Store, and
	// may run more than once if the database asks for a retry, so it must not
	// have side effects outside tx.
	WithTx(ctx context.Context, fn func(ctx context.Context, tx Store) error) error

	Ready(ctx context.Context) error
	Close(ctx context.Context) error
}

type Organizations interface {
	Create(ctx context.Context, o Organization) error              // ErrConflict{Field:"slug"}
	Get(ctx context.Context, id ID) (Organization, error)
	GetBySlug(ctx context.Context, slug string) (Organization, error)
	Update(ctx context.Context, id ID, u OrganizationUpdate) (Organization, error)
	Delete(ctx context.Context, id ID) error                        // cascades to everything the org owns
}

type Members interface {
	Add(ctx context.Context, m Membership) error                    // ErrConflict if already a member
	Get(ctx context.Context, orgID, userID ID) (Membership, error)  // the authorization lookup
	ListByOrg(ctx context.Context, orgID ID) ([]MemberWithUser, error)
	ListByUser(ctx context.Context, userID ID) ([]MembershipWithOrg, error)
	SetRole(ctx context.Context, orgID, userID ID, role Role) error
	Remove(ctx context.Context, orgID, userID ID) error
	CountOwners(ctx context.Context, orgID ID) (int, error)         // "last owner" rule, checked inside a tx
}

type Projects interface {
	Create(ctx context.Context, p Project) error                    // ErrConflict{Field:"slug"}
	Get(ctx context.Context, orgID, id ID) (Project, error)
	List(ctx context.Context, orgID ID) ([]Project, error)
	Update(ctx context.Context, orgID, id ID, u ProjectUpdate) (Project, error)
	Delete(ctx context.Context, orgID, id ID) error                 // cascades (D6)
}

type Services interface {
	Create(ctx context.Context, s Service, envs []Environment) error // service and its first environments together
	Get(ctx context.Context, orgID, id ID) (Service, error)
	ListByProject(ctx context.Context, orgID, projectID ID) ([]Service, error)
	Update(ctx context.Context, orgID, id ID, u ServiceUpdate) (Service, error)
	Delete(ctx context.Context, orgID, id ID) error
}

type APIKeys interface {
	Create(ctx context.Context, k APIKey) error                     // Hash already computed by the caller
	// LookupByHash is the ingest path. Unknown and revoked keys both return
	// ErrNotFound. It is the one lookup not scoped by org: the key *is* the scope.
	LookupByHash(ctx context.Context, hash string) (KeyScope, error)
	ListByService(ctx context.Context, orgID, serviceID ID) ([]APIKey, error)
	ListByProject(ctx context.Context, orgID, projectID ID) ([]APIKey, error)
	Revoke(ctx context.Context, orgID, id ID, at time.Time) error   // idempotent
	CountActiveByEnvironment(ctx context.Context, orgID, envID ID) (int, error)
	// TouchLastUsed records many keys' last use in one write; see §8.3.
	TouchLastUsed(ctx context.Context, seen map[ID]time.Time) error
}

// KeyScope is everything ingestion trusts about a request. It replaces auth.Key.
type KeyScope struct {
	KeyID, OrgID, ProjectID, ServiceID, EnvironmentID ID
	Service, Environment string                              // names, for event documents
	Kind                 KeyKind
	AllowedOrigins       []string
	Legacy               bool                                // imported config key: service/env come from the payload (§10.2)
}

type Sessions interface {
	Create(ctx context.Context, s Session) error
	Get(ctx context.Context, tokenHash string) (Session, error)     // expired → ErrNotFound
	Touch(ctx context.Context, tokenHash string, seen, expires time.Time) error
	Delete(ctx context.Context, tokenHash string) error
	DeleteByUser(ctx context.Context, userID ID, except string) error // "sign out other devices"
}
```

`Users`, `Tokens`, `Invitations`, `Environments`, `AlertRules`, `Destinations`, `IssueStates` and `AuditLog` follow the same pattern. Two are worth calling out:
- `Tokens.Consume(ctx, hash, kind)` returns the token and deletes it in one step, so a reset link works once.
- `AuditLog.List(ctx, orgID, before ID, limit)` pages by ID. UUIDv7 makes ID order equal time order.

### Errors

```go
var ErrNotFound = errors.New("not found")
type ConflictError struct{ Field string } // unique constraint; Field names the input, e.g. "slug", "email"
var ErrConflict = &ConflictError{}        // errors.Is matches any ConflictError
```

The API layer maps these to 404 and 409. `Field` feeds the `fields` map in the error envelope the UI already renders under inputs.

---

## 6. MongoDB schema

One collection per record type, named in the plural snake case (`api_keys`). `_id` is the record ID. Index names are part of the schema; as in `mongostore`, changing one creates a second index instead of replacing it.

| Collection | Indexes (besides `_id`) |
|---|---|
| `installation` | — (single document `_id: "installation"`) |
| `users` | `email` unique |
| `sessions` | `user_id`; `expires_at` TTL |
| `tokens` | `user_id`; `expires_at` TTL. `_id` is the token hash. |
| `organizations` | `slug` unique |
| `members` | `(org_id, user_id)` unique; `user_id` |
| `invitations` | `token_hash` unique; `(org_id, email)` unique, partial on `status: "pending"`; `purge_at` TTL (30 days after expiry) |
| `projects` | `(org_id, slug)` unique |
| `services` | `(project_id, name)` unique; `org_id` |
| `environments` | `(service_id, name)` unique; `org_id`; `project_id` |
| `api_keys` | `hash` unique; `(org_id, project_id)`; `(org_id, service_id)` |
| `alert_rules` | `(org_id, project_id)` |
| `destinations` | `org_id` |
| `issue_states` | `(project_id, fingerprint)` unique; `org_id` |
| `audit_log` | `(org_id, _id)` descending; `expire_at` TTL (retention configurable, default 365 days) |

Notes:
- **Case:** emails and slugs are stored lower-cased; the adapter normalizes, and the contract suite checks it.
- **Cascades** delete by `org_id` / `project_id` / `service_id` filters inside the transaction. These are all indexed, so a cascade never scans a collection.
- **Write concern:** `majority` with journal, as telemetry storage already uses. Reads that follow a write in the same request (create, then return) go to the primary.
- **TTL indexes** clean up sessions, tokens, stale invitations and old audit entries. Reads also check `expires_at` themselves, because the TTL monitor runs only once a minute.
- **Parent checks are writes.** "Check the parent, then insert the child" runs in a transaction and increments the parent's `rev` field instead of only reading it. A concurrent delete of the parent then conflicts, and MongoDB retries one side, so no child is left orphaned. `TestNoOrphansWhenParentDeletedConcurrently` covers this: with a plain read instead, every round leaves orphans. Audit appends are the exception (a plain read), because every management action appends one, and an orphaned entry is harmless and expires.
- **Key lookups are one read.** `api_keys` documents carry `service_name` and `environment_name`. Both names are immutable, and deleting either record deletes its keys.
- **Times are stored to the millisecond.** Times that mean "never" when zero (`revoked_at`, `last_used_at`, `email_verified_at`…) are absent fields rather than zero dates.
- **Same database as telemetry is fine:** telemetry uses only the `events` collection. A basic install can point both stores at one database (§9).

---

## 7. Transactions and invariants

| Operation | In one transaction |
|---|---|
| First-admin setup | create user, create org, add owner membership, set `installation.initialized_at`. `initialized_at` is set with a conditional update, so a second concurrent setup fails with ErrConflict. |
| Create organization | org + owner membership |
| Accept invitation | add membership + mark invitation accepted (fails if no longer pending) |
| Change role / remove member | change, then `CountOwners ≥ 1`, else abort with `ErrLastOwner` |
| Create service | service + its environments |
| Rotate key | create new key + revoke old |
| Delete environment | check `CountActiveByEnvironment == 0`, then delete |
| Delete org / project / service | cascade (D6) |
| Reset password | consume token + set password + delete the user's sessions |

`WithTx` uses the driver's `session.WithTransaction`, which retries transient errors. That's why `fn` must not send emails or write logs that assume success; the service layer does those after `WithTx` returns.

---

## 8. The ingest path

### 8.1 Today

`auth.Keys` is an in-memory map from SHA-256 to `{ID, Project}`, built from the config file at startup. `auth.RateLimiter` builds one limiter per configured project and refuses unknown ones.

### 8.2 Proposed

```
request → bearer token → sha256 → KeyCache.Lookup(hash)
                                     ├─ hit (≤ 30 s old)     → KeyScope
                                     ├─ negative hit (≤ 5 s) → 401
                                     └─ miss → singleflight → APIKeys.LookupByHash → cache
```

- **`auth.KeyCache`** wraps `control.APIKeys`: a positive TTL of 30 s, a negative TTL of 5 s, at most 50,000 entries with LRU eviction, and `singleflight` so a burst of requests with one new key makes one query.
- **Revocation** takes effect within 30 s on every instance, with no cross-instance messaging. The UI's revoke dialog should say so. If that's too slow, the TTL is a config value.
- **When the control store is down:** cached keys keep working until their TTL expires, and then for up to 10 more minutes (stale-on-error). Uncached keys get `Unavailable`, not `Unauthenticated`, so SDKs log it as an outage rather than a bad key.
- **`ingest`** stops reading `Source.Service` and `Source.Environment` as truth. It takes them from `KeyScope` (gap report C-3). A payload that disagrees gets the open question 3 treatment from the gap report; this design proposes **override and log at debug**, so old SDK configurations keep working. Legacy keys (§10.2) keep the old behaviour.
- **`auth.RateLimiter`** creates limiters lazily per key scope, keyed by service and environment. Idle limiters are evicted after 10 minutes, so it no longer needs a list of projects at startup.
- **Public keys:** if `Kind == public`, the request's `Origin` must be in `AllowedOrigins`. CORS handling for the Connect endpoint belongs to the ingestion change, not storage.

### 8.3 `last_used_at` without a write per request

The key cache records `keyID → time` in a map. A background loop flushes it every 60 s with one `TouchLastUsed` call: one bulk write of `$max` updates, so out-of-order flushes never move the time backwards. On shutdown it flushes once. The UI shows "last used" to the minute, so this precision is enough.

### 8.4 What telemetry must start storing

Event documents gain `org_id`, `project_id`, `service_id` and `environment_id`, taken from `KeyScope`. They keep `service` and `environment` as names for display, and keep `project` (the name) for one release so that existing queries and indexes still work. The telemetry index prefix becomes `(org_id, project_id, …)`. Those index changes are listed here only because they're blocked on this design; the telemetry design owns them.

---

## 9. Configuration

The config stays JSON, with unknown fields rejected (gap report C-6). It adopts the blueprint's control/telemetry split, and adds `${VAR}` substitution in string values so database credentials can leave the file. An unset variable is a config error, never an empty string.

```json
"storage": {
  "control": {
    "type": "mongodb",
    "mongodb": { "uri": "${OBSERVEFLOW_MONGODB_URI}", "database": "observeflow" }
  },
  "telemetry": {
    "type": "mongodb",
    "mongodb": { "uri": "${OBSERVEFLOW_MONGODB_URI}", "database": "observeflow", "collection": "events" },
    "retention_days": { "error": 90, "warning": 90, "info": 14 }
  }
},
"auth": {
  "key_cache_ttl": "30s",
  "session_idle_timeout": "12h",
  "session_absolute_timeout": "720h",
  "audit_retention_days": 365
}
```

- **Types:** control accepts `mongodb` or `memory`. `memory` is refused in production, as `devlog` already is for telemetry. Telemetry keeps `mongodb` and `devlog`.
- **Shared client:** when both stores use the same URI, the factory opens one `mongo.Client` for both.
- **When the control plane is opened:** until step 5 (the ingest switch) nothing uses the control plane, so the server opens it only when `storage.control` is set. Opening it requires a replica set, and doing that for every config would break standalone installs for no benefit. From step 5 it's required, and an absent `storage.control` defaults to the telemetry MongoDB settings.
- **Old configs (R6):** a config with the v1 shape (`storage.type` / `storage.mongodb`) is still accepted for one release, with a startup warning. It's read as the telemetry store, with the control store defaulting to the same MongoDB settings. Upgrading an existing install needs no config change.
- **`check-config`** reports both stores. `observeflow keygen` stays for emergency keys (§10.2).

---

## 10. Bootstrap and migration from v1

### 10.1 New commands

| Command | Does |
|---|---|
| `observeflow bootstrap-admin -config … -email … -name … -org …` | First-admin setup from a shell. Reads the password from a TTY, or from `-password-file`; never from a flag, so it doesn't end up in shell history. Same transaction as the setup endpoint. |
| `observeflow import-config-keys -config … -org …` | Copies the config file's `api_keys` into the control store as legacy keys (below). Running it twice is a no-op. |
| `observeflow migrate -config …` | Applies pending control-store migrations and exits. `serve` also applies them at startup, unless `-no-migrate` is given. |

### 10.2 Config keys during the transition

Imported config keys keep their SHA-256, so services don't need new keys. Each one becomes:
- a project per config `project` name, if it doesn't exist yet (slug = the name, which is already a valid slug);
- a service named `unassigned` in that project, with environment `default`;
- an API key with `legacy: true`.

For legacy keys, ingestion keeps v1 behaviour: service and environment come from the payload, and telemetry gets `service_id` = the `unassigned` service. The UI flags legacy keys with "rotate to a per-service key". Rotating creates a normal key scoped to a real service and environment.

As long as the config file still lists `api_keys`, those keys are also accepted at startup, merged into the cache as legacy scopes, with a deprecation warning. This lets an operator upgrade first and import later. The fallback is removed one release after this ships.

### 10.3 Transactions and conflicts (learned in step 4)

In MongoDB, a duplicate-key error inside a transaction aborts it. Every later call, and the commit, then fails with an error labelled transient, which makes the driver retry the whole function for up to two minutes. Code must therefore **check before writing** (`Get`, `GetBySlug`, `APIKeys.GetByHash`) rather than attempt a write and catch the conflict.

The contract now says so, and two things enforce it:
- The memory adapter aborts a transaction after a conflict, so the mistake fails fast in unit tests. This is how the first version of `import-config-keys` was caught.
- The MongoDB adapter reports the original conflict instead of retrying when the function swallowed it or failed only with the resulting transient error.

### 10.4 What step 5 changed from this design

- **Rate limits stay per project** (by project ID, or by slug for config keys), not per service and environment as §8.2 proposed. That's what `rate_limit` has always documented. Two organizations with the same project slug get separate limits.
- **No deprecation warning for `api_keys` yet.** Until the dashboard can create keys, the config file (via `keygen`) and `import-config-keys` are the only ways to get one, so a warning would point at a path that doesn't exist yet.
- **`storage.control.mongodb.database` defaults to the telemetry database,** not `observeflow`. The end-to-end upgrade test showed that otherwise a v1 config's keys land in a different database than its events.
- **Key scopes carry the project slug** (schema version 2 backfills it onto existing keys), so events keep v1's `project` value next to the new IDs.
- **CORS preflight for public keys is not done.** Origins are enforced, but browser preflight waits for the browser SDK.

### 10.5 Schema migrations

The `installation` document holds `schema_version`. The MongoDB adapter has an ordered list of `func(ctx, db) error` migrations. Index creation runs on every start (idempotent, as in `mongostore`); migrations run once each. PostgreSQL will use numbered SQL files under `migrations/postgres/`, the directory the blueprint already reserves.

---

## 11. Testing

- **`controltest.Run(t, newStore func(t) control.Store)`**: the contract suite, mirroring `processortest`. Each subtest creates its own organization, so a store can be shared. It covers:
  - tenancy: every `Get`, `List`, `Update` and `Delete` with another org's ID returns `ErrNotFound` and changes nothing;
  - uniqueness: email case-insensitive, slugs per org, service names per project, one pending invitation per email, key hash;
  - cascades: deleting an org, project or service removes exactly its descendants and nothing in a sibling;
  - `WithTx`: an error rolls back every write; first-admin setup succeeds once under concurrency;
  - keys: revoked keys don't resolve; `TouchLastUsed` never moves backwards;
  - sessions and tokens: expired ones don't resolve; `Consume` works once;
  - last owner: removing or demoting the only owner fails.
- **`memory`** runs the suite in every `go test ./...`.
- **`mongodb`** runs it when `OBSERVEFLOW_TEST_MONGO_URI` is set, each run in a fresh database it drops afterwards, as `mongostore` tests do. CI's MongoDB service container must start as a replica set for transactions.
- **`auth.KeyCache`** gets its own tests with a fake `APIKeys`: TTL expiry, negative caching, singleflight, stale-on-error, and flushing of last-used times.

---

## 12. PostgreSQL fit check

This is not built now. It's here to show the interfaces don't leak MongoDB.

| Concern | MongoDB adapter | PostgreSQL adapter |
|---|---|---|
| IDs | string UUIDv7 | `uuid` column |
| Tenancy | `org_id` in every filter | same, plus row-level security as an option later |
| Unique rules | unique (partial) indexes | unique constraints / partial unique indexes |
| Cascades | explicit deletes in a transaction | `ON DELETE CASCADE` |
| `WithTx` | `session.WithTransaction` | `BEGIN … COMMIT` with retry on serialization failure |
| TTL cleanup | TTL indexes | periodic `DELETE … WHERE expires_at < now()` |
| `TouchLastUsed` | bulk `$max` | `UPDATE … SET last_used_at = GREATEST(…)` from `unnest` |
| Errors | duplicate key 11000 → `ConflictError{Field}` from index name | `23505` → `ConflictError{Field}` from constraint name |

---

## 13. Implementation steps

Each step is one reviewable pull request with its tests.

1. **`control` package**: records, interfaces, errors, the `memory` adapter and `controltest`. No wiring yet.
2. **`control/mongodb`**: collections, indexes, transactions, migrations framework, the replica-set check at startup; it runs `controltest`.
3. **Config and factory**: `storage.control` / `storage.telemetry`, `${VAR}` substitution, v1-shape compatibility, `auth` block; `app.openBackend` becomes `factory`. `check-config` updated.
4. **CLI**: `bootstrap-admin`, `import-config-keys`, `migrate`.
5. **Ingest switch**: `auth.KeyCache` with `KeyScope` in the context, last-used flushing, lazy rate limiter, scope-derived service and environment, legacy keys, tenant IDs on event documents.
6. Then the **management API design**, which builds on all of the above.

Steps 1–4 change nothing for running installs. Step 5 is where behaviour changes, and the legacy-key path keeps v1 clients working.

---

## 14. Open questions

| # | Question | Proposal |
|---|---|---|
| Q1 | Is the session timeout per installation or per organization? Sessions aren't tied to one org, yet the UI's Security tab has an org-level timeout. | Installation-level idle and absolute timeouts (§9). Treat the org setting as a stricter limit applied to that org's requests, or drop it from the UI. Step 1 leaves it out of `OrgSettings` until this is decided. |
| Q2 | Encrypt notification destination targets at rest? Slack and webhook URLs embed secrets. | v1: store as-is, never return them in full from the API (mask like the UI does). Encryption needs a key-management story, so it gets its own design. |
| Q3 | When a user account is deleted, are their audit entries anonymized? | Keep `actor_name` and set `actor_id` to null. Revisit for privacy requests. |
| Q4 | Is 30 s revocation latency acceptable? | Yes for v1; the TTL is configurable. |
| Q5 | Should the default install use one MongoDB database or two (control, telemetry)? | One. Simpler backups. The blueprint's example uses two, and both work. |
| Q6 | When is the config-key fallback removed? | One release after step 5 ships. |
