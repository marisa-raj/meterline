# Meterline

Self-hostable usage metering with **effectively-once accounting**.

Clients report usage events (API calls, tokens, GB-hours). Meterline stores each event once,
aggregates it per tenant and meter, and serves totals for quotas and invoices. It runs on a
single VM with PostgreSQL, a Kafka-compatible broker, and Redis.

## The problem

Usage totals become money. A retry, a crash between two steps, or a duplicated message must
never double-count or lose usage. Networks cannot deliver exactly once, so Meterline combines
at-least-once delivery with idempotent processing at every stage, and proves it with fault
injection tests instead of claiming it.

Full reasoning, failure modes, and threat model: [docs/design.md](docs/design.md).

## Architecture

Solid boxes exist in this repo. Dashed boxes are planned (see [Roadmap](#roadmap)).

```mermaid
flowchart LR
    C([Client]) -->|"HTTPS + API key"| I[ingest API]

    subgraph PG [PostgreSQL]
        E[(usage_events)]
        O[(outbox)]
        A[(applied_events)]
        R[(usage_rollups)]
    end

    I -->|"one transaction"| E
    I -->|"one transaction"| O
    O -->|"poll, SKIP LOCKED"| RL[relay]
    RL -->|"acks=all"| K{{"Kafka topic<br/>usage.events.v1"}}
    K --> AG[aggregator]:::planned
    AG -->|"one transaction"| A
    AG -->|"one transaction"| R
    I -.->|"rate limit"| RD[(Redis)]:::planned
    Q[query and quota API]:::planned --> R
    Q -.->|"cache totals"| RD

    classDef planned stroke-dasharray: 5 5
```

| Component | Job |
|---|---|
| `ingest` | Authenticates the API key, validates events, writes event and outbox row atomically |
| `relay` | Publishes committed outbox rows to Kafka, safe to run several copies |
| `aggregator` (planned) | Consumes events, dedupes, and updates per-minute rollups in one transaction |
| Redis (planned) | Per-tenant rate limiting and a cache for quota checks. Never the source of truth |

## Write path

How one request becomes a durable, published event.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant I as ingest
    participant P as PostgreSQL
    participant R as relay
    participant K as Kafka

    C->>I: POST /v1/events with Bearer key
    I->>I: authenticate and validate
    I->>P: BEGIN
    I->>P: INSERT usage_events ON CONFLICT DO NOTHING
    alt new event
        I->>P: INSERT outbox row
    else duplicate
        Note over I,P: nothing written
    end
    I->>P: COMMIT
    I-->>C: 200 accepted or duplicate

    loop every 200 ms
        R->>P: SELECT unpublished FOR UPDATE SKIP LOCKED
        R->>K: produce batch with acks=all
        K-->>R: ack
        R->>P: UPDATE published_at and COMMIT
    end
```

## Surviving failure

The relay can crash after Kafka acknowledged a message but before the outbox row is marked as
published. The message is then published twice. The aggregator makes the second copy harmless.

```mermaid
sequenceDiagram
    participant R as relay
    participant K as Kafka
    participant A as aggregator (planned)
    participant P as PostgreSQL

    R->>K: publish event E
    K-->>R: ack
    Note over R: crash before marking E as published
    R->>K: publish event E again after restart
    K->>A: E, first copy
    A->>P: one tx, insert applied_events and upsert rollup
    K->>A: E, second copy
    A->>P: one tx, insert applied_events hits the primary key
    Note over A,P: second copy skipped, totals unchanged
```

| Failure | Result | Why it is safe |
|---|---|---|
| Client retries after a timeout | Reported as `duplicate` | Primary key on `(tenant_id, event_id)` |
| Ingest crashes after commit | Client retries, gets `duplicate` | Event and outbox row commit together |
| Two relays run at once | Batches are disjoint | `FOR UPDATE SKIP LOCKED` |
| Kafka is down | Outbox grows, ingest keeps accepting | Backlog drains on recovery |

## Data model

```mermaid
erDiagram
    usage_events {
        text tenant_id PK
        text event_id PK
        text meter
        numeric quantity
        timestamptz occurred_at
        timestamptz received_at
        jsonb properties
    }
    outbox {
        bigserial id PK
        text tenant_id
        text event_id
        jsonb payload
        timestamptz published_at
    }
    applied_events {
        text tenant_id PK
        text event_id PK
        timestamptz applied_at
    }
    usage_rollups {
        text tenant_id PK
        text meter PK
        timestamptz bucket_start PK
        numeric quantity
        bigint event_count
    }

    usage_events ||--o| outbox : "enqueues"
    usage_events ||--o| applied_events : "applied once"
    usage_events }o--|| usage_rollups : "aggregates into"
```

`usage_events` is immutable and is the source of truth. Rollups are derived from it and are
keyed by event time, so replaying any range produces identical totals.

## Security

- The tenant comes only from the API key. A request body containing `tenant_id` is rejected.
- Keys are compared in constant time, and unknown keys cost the same as known ones.
- Request size, batch size, and field formats are bounded. Database errors never reach clients.
- Quantities are decimal strings and `numeric` columns end to end, so sums never accumulate float error.

The threat model is in [docs/design.md](docs/design.md#threat-model-stride-summary-to-be-expanded-per-milestone).

## Roadmap

- [x] 1. Ingest API, transactional outbox, relay to Kafka
- [ ] 2. Aggregator with idempotent apply and consumer lag metrics
- [ ] 3. Redis token-bucket rate limiting and quota check endpoint
- [ ] 4. Late-event cutoff, adjustment ledger, replay CLI
- [ ] 5. Chaos suite, property-based tests, published benchmarks
- [ ] 6. Helm chart, published container images, OpenTelemetry traces

Benchmarks and the fault-injection result will be published here once milestone 5 lands.

## Quick start

```sh
go mod tidy          # fetches pgx and franz-go on first run
make up              # PostgreSQL (schema auto-applied), Redpanda, Redis
make run-ingest      # terminal 1
make run-relay       # terminal 2

curl -s localhost:8080/v1/events \
  -H 'Authorization: Bearer dev-key-a' \
  -d '{"events":[{"event_id":"evt-1","meter":"api.calls","quantity":3,"occurred_at":"2026-12-17T10:00:00Z"}]}'
# send the same request again and the status becomes "duplicate"
```

The dev keys and the compose password are for local use only. In real deployments set
`METERLINE_API_KEYS` as `key:tenant,key:tenant` with keys of at least 8 characters.

## Test

```sh
make test
go test ./internal/event -fuzz FuzzValidate -fuzztime 30s
```

## Layout

```
cmd/ingest        HTTP API
cmd/relay         outbox to Kafka
internal/event    event type and validation
internal/auth     API key to tenant, constant-time
internal/ingest   handler and PostgreSQL store
internal/relay    outbox poller and Kafka publisher
migrations        SQL schema
docs/design.md    guarantees, decisions, failure modes, threat model, test plan
```
