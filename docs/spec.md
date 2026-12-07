# Spec & implementation plan — CDC vehicle cache

Decisions and their rationale: [ADR-0001](adr/0001-order-independent-cdc-projection.md).
Behaviors and their tests: [test-behaviors.md](test-behaviors.md). Diagrams: [c4.md](c4.md).

## 1. Goal

Serve, for any vehicle and with one Valkey read, **its current state and its latest position**, maintained by a
.NET 10 worker **only from CDC** (Debezium → Kafka), correct under out-of-order delivery, duplicates, worker crashes
and a full replay from offset 0.

## 2. Read model

The view is a **materialized projection** of two independently partitioned CDC streams, joined per vehicle.
Each vehicle has two independent field groups, each a last-writer-wins register with a totally ordered version:

| Field group | Source topic | Version (newer wins, strictly) |
|---|---|---|
| State | `fleet.public.vehicles` | `(phase, lsn)` — phase 0 = snapshot read, 1 = streaming change |
| Position | `fleet.public.positions` | `(recorded_at µs, lsn)` |

Because each register keeps the maximum of a total order, the final view depends only on the set of events —
not on their order, interleaving across topics or number of deliveries.

## 3. Source schema

`db/schema.sql` (PostgreSQL 17, `wal_level=logical`):

| Table | Columns | Notes |
|---|---|---|
| `vehicles` | `id uuid PK`, `plate text`, `state text` (REGISTERED/ACTIVE/IDLE/MAINTENANCE/DECOMMISSIONED), `updated_at timestamptz` | Insert, update, delete. Ids are never reused. `plate` is not projected. |
| `positions` | `id bigint identity PK`, `vehicle_id uuid`, `lat`, `lng double precision`, `recorded_at timestamptz` | Insert only. **No FK** to `vehicles`: a position may precede its vehicle, and a vehicle delete must not cascade. |

## 4. CDC event shapes relied on

Debezium 3.7.1 PostgreSQL connector (`pgoutput`), full envelope, `JsonConverter` with `schemas.enable=false`,
`tombstones.on.delete=false`, `message.key.columns=public.positions:vehicle_id`. Topics: `fleet.public.vehicles`,
`fleet.public.positions` (3 partitions, infinite retention, no compaction).

Real events, captured from the stack (`tests/VehicleCache.Tests/Fixtures/debezium-3.7.1-postgres17.jsonl`),
trimmed to the fields the worker reads:

```jsonc
// vehicles — snapshot read. All snapshot records share one LSN (the consistent point).
{ "op": "r", "before": null,
  "after":  { "id": "aaaaaaaa-…-0001", "plate": "SNP1A23", "state": "ACTIVE", "updated_at": "2026-01-01T10:00:00.123456Z" },
  "source": { "snapshot": "first", "lsn": 26826824, "ts_ms": 1796414044412 } }

// vehicles — streaming update. before is null (REPLICA IDENTITY DEFAULT).
{ "op": "u", "before": null,
  "after":  { "id": "aaaaaaaa-…-0001", "plate": "SNP1A23", "state": "IDLE", "updated_at": "2026-01-01T10:05:00.000000Z" },
  "source": { "snapshot": "false", "lsn": 26826920, "ts_ms": 1796414056267 } }

// vehicles — delete. Only the PK in before is real: NOT NULL columns carry placeholders.
{ "op": "d", "after": null,
  "before": { "id": "bbbbbbbb-…-0002", "plate": "", "state": "", "updated_at": "1970-01-01T00:00:00Z" },
  "source": { "snapshot": "false", "lsn": 26828120 } }

// positions — insert. Key is {"vehicle_id": …} thanks to message.key.columns.
{ "op": "c", "before": null,
  "after":  { "id": 2, "vehicle_id": "bbbbbbbb-…-0002", "lat": -22.9068, "lng": -43.1729, "recorded_at": "2026-01-01T11:00:02.500000Z" },
  "source": { "snapshot": "false", "lsn": 26827648, "ts_ms": 1796414056271 } }
```

| Field | Used for | Type as received |
|---|---|---|
| `op` | `c`/`u`/`r` → upsert; `d` → delete; anything else ignored (`t`, `m`) | string |
| `after.*` / `before.id` | Values; PK only on delete | uuid as string, timestamptz as ISO-8601 string (µs), double as JSON number |
| `source.lsn` | Version (both streams) | int64 |
| `source.ts_ms` | Future-clock guard for positions (commit time) | int64 ms |
| `source.snapshot` | Not used — `op=r` already identifies snapshot reads | string |
| Kafka key | Not used — partitioning is for locality only | JSON |
| Null value (Kafka tombstone) | Ignored (no LSN) | — |

Updates and deletes on `positions` are ignored (append-only table).

## 5. Valkey key/value schema

One hash per vehicle: key `vehicle:{uuid}` (lowercase, hyphenated).

| Field | Example | Written by | Notes |
|---|---|---|---|
| `state` | `IDLE` | state script | |
| `state_updated_at` | `2026-01-01T10:05:00.000000Z` | state script | UTC, µs, from the event |
| `state_ver` | `1:00000000000026826920` | state script | `phase:lsn`, zero-padded |
| `lat`, `lng` | `-23.5505`, `-46.6333` | position script | round-trip formatting of the double |
| `recorded_at` | `2026-01-01T10:00:01.000000Z` | position script | UTC, µs |
| `pos_ver` | `00001767261601000000:00000000000026826824` | position script | `recorded_at_µs:lsn`, zero-padded |
| `deleted` | `1` | delete script | When present, it is the **only** field |

Reader contract (`HGETALL vehicle:{id}`):

| Result | Meaning |
|---|---|
| empty | Unknown vehicle |
| `deleted=1` | Vehicle deleted |
| `lat`/`lng` without `state` | Position known; vehicle row not seen yet (or never registered) |
| otherwise | Current state + latest position |

Readers must ignore `*_ver`. Valkey runs with `maxmemory-policy noeviction` and no persistence.

### Conditional writes (Lua, one key each, atomic)

| Script | Rule |
|---|---|
| `ApplyState` | If `deleted=1` → no-op. If `state_ver` exists and `new ≤ current` → no-op. Else set `state`, `state_updated_at`, `state_ver`. |
| `ApplyPosition` | Same rule on `pos_ver`; sets `lat`, `lng`, `recorded_at`, `pos_ver`. |
| `ApplyDelete` | If `deleted=1` → no-op. Else `DEL` the key and set `deleted=1`. |

Source: `src/VehicleCache.Core/Valkey/LuaScripts.cs`.

## 6. Components and responsibilities

### Worker (`src/VehicleCache.Worker`, `src/VehicleCache.Core`)

| Component | Responsibility |
|---|---|
| `CdcProjectionWorker` (`BackgroundService`) | One consumer subscribed to both topics; sequential per message; stores the offset **after** Valkey acks (at-least-once); closes the consumer on shutdown to commit stored offsets |
| `CdcMessageHandler` | Per-record logic: parse, apply to Valkey, or send malformed records to the dead-letter topic; retries Valkey and DLQ failures with backoff (never skips) |
| `KafkaDeadLetterSink` | Produces the original record + error headers to `fleet.dlq` (acks=all, idempotent) |
| `DebeziumParser` | Pure function: envelope → `VehicleStateChanged` / `VehicleDeleted` / `PositionRecorded` / `IgnoredChange`; computes versions; normalizes timestamps and coordinates; future-clock guard |
| `Versions`, `Timestamps` | Version encoding (fixed-width strings); deterministic formatting from event data only |
| `ValkeyVehicleViewStore` + `LuaScripts` | Executes the conditional write for each change; reports applied / no-op / ignored |
| `ViewSchema` | Key and field names (the reader contract) |
| `ViewDump` | Canonical dump of the whole view + sha256 (used by tests and replay check) |

Worker configuration (environment, `Worker__*`):

| Setting | Default | |
|---|---|---|
| `KafkaBootstrapServers` | `localhost:9092` | `kafka:9092` in the cluster |
| `GroupId` | `vehicle-cache-projector` | Reset to earliest for replay |
| `VehiclesTopic`, `PositionsTopic` | `fleet.public.vehicles`, `fleet.public.positions` | |
| `ValkeyConnection` | `localhost:6379` | `valkey:6379` in the cluster |
| `MaxFutureSkewSeconds` | `300` | Future-clock guard |

The worker has **no** database address or credentials.

### Test tooling

| Component | Responsibility |
|---|---|
| `VehicleCache.Scenario` | Deterministic, seeded scenario (out-of-order and duplicate writes, deletes followed by late positions, positions before the vehicle row, vehicles never registered) and an **independent oracle** of the expected view. Shares no code with the worker. |
| `VehicleCache.MockWriters` | `VehicleWriter` (insert/update/delete) and `PositionWriter` (insert) — PostgreSQL only, one transaction per op, optional rate |
| `VehicleCache.Verifier` | `verify` (view vs oracle, polling until stable), `dump`, `replay-check` (byte-identical after replay). Formats expected values independently of the worker. |
| `scripts/e2e.sh` | Orchestrates write → worker SIGKILL mid-stream → verify → dump → flush + offset reset → replay-check |

### Environment

`devenv` pins the toolchain; `just` drives everything; `kind` runs the cluster; infrastructure manifests are applied
by `just` (`infra`, `cdc`); `devspace` builds the three .NET images, loads them into kind and deploys the app.
Every `kubectl` call targets `--context kind-cdc-vehicle-cache` explicitly.

## 7. Implementation plan (as sequenced)

The order front-loads the correctness argument and the riskiest unknowns, and keeps every step verifiable.

| # | Step | Why at this point | Exit criterion |
|---|---|---|---|
| 1 | Design: ordering keys, version encoding, delete/snapshot semantics | Correctness is the point of the exercise; everything else depends on it | Decision log (`docs/decisions.md`) |
| 2 | Core: versions, parser, Lua scripts, store | Smallest unit that embodies the design | Convergence test: 200 random orders × 2 deliveries on real Valkey; manual mutation to a blind write makes it fail |
| 3 | Worker host | Thin shell around the core | Builds; offset-after-ack semantics in place |
| 4 | Scenario generator + independent oracle + mock writers | Needed to generate realistic disorder **at the source** and to judge the result | Writers vs real PostgreSQL match the oracle |
| 5 | Verifier (`verify`, `dump`, `replay-check`) | The e2e assertions, testable before any infrastructure | Simulated-CDC test passes; negative tests fail as they should |
| 6 | Toolchain (`devenv`) | Reproducibility is graded; pin before building infra | All tools from `devenv.lock`; tests pass natively on Linux |
| 7 | Cluster + PostgreSQL + Valkey (`just infra`) | Lowest-risk infrastructure first | `wal_level=logical`, schema applied, idempotent re-run |
| 8 | Kafka + Debezium (`just cdc`), capture real events | Highest-risk unknown: the real envelope | Parser assumptions confirmed on captured events; contract tests added |
| 9 | App deploy (`devspace`), first real run | Joins the pieces | `just verify` OK on 971 writes through the real pipeline |
| 10 | `just e2e` with crash and replay, then from a clean checkout | The minimum bar of the challenge | `E2E PASSED` from a fresh clone with one command |
| 11 | ADR, test behaviors, spec, C4 | Written against the working system so they match reality | Documents reference real tests and real events |

## 8. What was cut, and why

| Cut | Why | What it would take |
|---|---|---|
| Alerting on / reprocessing of the dead-letter topic | The DLQ itself exists; acting on it is operational | Alert on `fleet.dlq` growth; a replay tool that re-produces fixed records |
| Metrics (lag, applied / no-op counts) | Not required to prove correctness | `System.Diagnostics.Metrics` + OpenTelemetry exporter |
| Per-partition parallelism / multiple worker replicas | Throughput was not a requirement; correctness already allows it | Partition-aware processing; scale the deployment |
| Tombstone cleanup | Bounded by the number of deleted vehicles | Offline job with a safety horizon beyond max event delay |
| Fault injection against real Valkey/Kafka | Handler logic is covered with in-memory doubles (`CdcMessageHandlerTests`) | Toxiproxy |
| Production hardening (dedicated Debezium role, TLS/auth, persistent volumes, bounded retention) | Out of scope for a local, throwaway environment | Listed in ADR-0001 consequences |

Time spent: _to be filled in by the author_.
