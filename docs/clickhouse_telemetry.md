# ClickHouse telemetry (phase 2 prep)

Control-plane data (users, orgs, sessions, API keys, alerts) stays on **MongoDB**.
ClickHouse is intended only as a future **telemetry** backend for events, spans and metrics.

## Config stub

`storage.telemetry.type` may be set to `clickhouse`. The server currently rejects that value at config validation with a clear error until an adapter ships.

```json
"storage": {
  "telemetry": {
    "type": "clickhouse",
    "clickhouse": {
      "dsn": "clickhouse://default@127.0.0.1:9000/observeflow"
    }
  }
}
```

(The `clickhouse` block is reserved; do not rely on it yet.)

## Mapping from MongoDB

| Mongo collection | ClickHouse direction |
|------------------|----------------------|
| `events` | Append-only MergeTree table partitioned by time, ordered by `(org_id, project_id, timestamp, event_id)` |
| `spans` | Similar MergeTree; trace queries by `trace_id` |
| `metrics` | AggregatingMergeTree or plain MergeTree for points |

Multi-owner isolation: either one CH database per owner (mirroring `{owner_id}_…`) or a single CH database with an `owner_id` column on every row. Prefer the same `{owner_id}` naming as Mongo for operational symmetry.

## What does not move to ClickHouse

- Users, sessions, tokens, invitations
- Organizations, memberships, projects, API keys
- Alert rules/incidents and leases (need conditional updates / light transactions)

Those keep using MongoDB `WithTx` / replica-set transactions.

## Adapter shape

Reuse `factory.Telemetry` (processor + readers/writers). Implement:

1. Writer path for ingest / OTLP (`Process`, `WriteSpans`, `WriteMetrics`)
2. Reader path matching `telemetry.Reader` / span / metric query APIs
3. Dual-run tests against `telemetrytest` / `processortest` contracts

Until that lands, use `storage.telemetry.type: mongodb`.
