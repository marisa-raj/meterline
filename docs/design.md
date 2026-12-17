# Meterline design

Meterline is a self-hostable usage metering service. Clients send usage events
(API calls, tokens, GB-hours). Meterline stores each event once, aggregates per
tenant and meter, and exposes totals for quotas and invoices.

The hard problem is **correctness under failure**: a crash, retry, duplicate or
late event must never double-count or lose usage, because the totals become money.

## Goals

- Effectively-once accounting: every accepted event is reflected in totals exactly once.
- Reproducible totals: replaying any time range yields byte-identical rollups.
- Runs on one VM: Postgres, a Kafka-compatible broker, Redis. One Go binary per role.
- Safe multi-tenancy: a tenant can never read or write another tenant's data.

## Non-goals (for now)

- Pricing, invoicing and payment. Meterline exports totals; it does not bill.
- A hosted UI. Metrics and a CLI first.

## Guarantees, stated precisely

"Exactly-once delivery" does not exist across a network. What we build is:

1. **At-least-once delivery** from client to ingest (clients retry with the same `event_id`).
2. **Idempotent ingest**: `(tenant_id, event_id)` is a primary key. A duplicate is acknowledged
   as `duplicate` and changes nothing.
3. **At-least-once publish** from database to Kafka via a transactional outbox.
4. **Idempotent apply**: the consumer records `(tenant_id, event_id)` in `applied_events` and updates
   the rollup in the same Postgres transaction. A redelivered message hits the primary key and is skipped.

Composing 1-4 gives effectively-once accounting. Kafka transactions are deliberately not used:
the final sink is Postgres, which Kafka transactions cannot enlist in, so idempotent apply is the correct tool.

## Architecture

```
client --HTTPS--> ingest --tx--> Postgres: usage_events + outbox
                                      |
                                relay (poll, SKIP LOCKED)
                                      v
                                   Kafka topic usage.events.v1
                                      v
                              aggregator (consumer group)
                                      v
              Postgres tx: applied_events (dedupe) + usage_rollups (upsert)
                                      v
                         query API / quota checks (Redis cache)
```

Redis has two jobs, both added in later milestones: per-tenant rate limiting at ingest
(atomic token bucket in Lua) and a short-TTL cache of current totals for quota checks.
Redis is never the source of truth; losing it loses no data.

## Key decisions and alternatives

| Decision | Chosen | Rejected | Why |
|---|---|---|---|
| Event + publish atomicity | Transactional outbox | Write DB then produce | A crash between the two loses or orphans events. |
| Dedupe store | Postgres primary key | Redis `SETNX` only | Redis can evict or lose keys; dedupe must be durable. |
| Apply semantics | Idempotent upsert in one tx | Kafka transactions | Sink is Postgres, not Kafka. |
| Partition key | `tenant_id` | `event_id` | Keeps a tenant's events ordered per partition. Tradeoff: a very large tenant makes a hot partition. Revisit with key salting once measured. |
| Rollup time basis | Event time (`occurred_at`) | Processing time | Late events land in the correct bucket; replay is deterministic. |
| Quantity type | Decimal string / `numeric` | float64 | Money-adjacent sums must not accumulate float error. |

## Failure modes

| Failure | Behaviour | Why it is safe |
|---|---|---|
| Client retries after timeout | Second request returns `duplicate` | Primary key on `(tenant_id, event_id)` |
| Ingest crashes after commit, before responding | Client retries, gets `duplicate` | Event and outbox row committed atomically |
| Relay crashes after publish, before marking sent | Message republished | Aggregator dedupes via `applied_events` |
| Two relays run at once | Rows are split between them | `FOR UPDATE SKIP LOCKED` |
| Aggregator crashes mid-batch | Offset not committed, batch redelivered | Apply is one tx; replay is a no-op |
| Kafka unavailable | Outbox grows; ingest keeps accepting | Backlog drains on recovery; alert on outbox age |
| Late event (days old) | Updates the old bucket | Event-time upsert. Closed billing periods need a cutoff plus an adjustment entry (milestone 4). |
| Redis down | Rate limiting fails closed or open per config | Documented per-tenant policy; totals unaffected |

## Threat model (STRIDE summary, to be expanded per milestone)

| Threat | Example | Mitigation |
|---|---|---|
| Spoofing | Forged tenant identity | Tenant derived from API key, never from request body; constant-time key compare |
| Tampering | Edit another tenant's usage | Tenant id fixed server-side on every query; isolation tests |
| Repudiation | Disputed usage totals | Immutable `usage_events` plus replayable rollups |
| Information disclosure | Cross-tenant reads | Every query filtered by tenant; planned Postgres row-level security as defence in depth |
| Denial of service | Event flood from one tenant | Body size cap, batch cap, per-tenant token bucket |
| Elevation of privilege | Ingest key used for admin APIs | Separate key scopes (ingest vs read) |

## Test plan

- **Unit**: validation, auth, handler behaviour with a fake store.
- **Integration**: real Postgres and Redpanda via Testcontainers in CI.
- **Property-based**: for any event sequence with arbitrary duplication and reordering, final rollups equal a reference model.
- **Chaos**: kill the relay and aggregator at random during a load run, then compare totals to ground truth.
- **Fuzz**: Go native fuzzing on the event decoder.
- **Load**: k6 against ingest; publish throughput and p99 with the machine spec.

## Milestones

1. Ingest + outbox + relay (this skeleton).
2. Aggregator with idempotent apply and consumer lag metrics.
3. Redis token-bucket rate limiting; quota check endpoint.
4. Late-event cutoff, adjustment ledger, replay CLI.
5. Chaos suite, property tests, published benchmarks.
6. Helm chart, Docker image publishing, OpenTelemetry traces.

## Numbers to publish

Sustained events/sec on a 2-vCPU VM, ingest p99, end-to-end lag p99, and the result of the chaos
run ("N injected faults, 0 divergence from ground truth").
