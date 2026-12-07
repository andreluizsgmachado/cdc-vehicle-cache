# ADR-0001: Order-independent CDC projection of vehicles into Valkey

| | |
|---|---|
| **Status** | Accepted |
| **Date** | 2026-12-04 |
| **Deciders** | @andreluizsgmachado |
| **Scope** | Read model, ordering, idempotency, delete/snapshot/replay semantics, technology choices |
| **Related** | [Spec](../spec.md) · [Test behaviors](../test-behaviors.md) · [C4](../c4.md) · [Decision log](../decisions.md) |

## Context

Readers (tracking UIs, alerting, risk rules) need, with very low latency and for any vehicle: *where is it now and
what state is it in?* Querying the operational PostgreSQL does not scale and couples every reader to the write path.

PostgreSQL is captured by Debezium into two Kafka topics (`vehicles`: insert/update/delete; `positions`: insert only).
A .NET 10 worker must maintain a Valkey view from those topics, under hard constraints:

- **CDC only.** The worker never reads the source database.
- **Correct and self-healing.** Replaying the CDC stream from offset 0 must rebuild the identical cache.

The realities that make a naive "consume → `SET`" worker wrong:

| Force | Consequence if ignored |
|---|---|
| Two topics, independently partitioned and lagging | A position can arrive before its vehicle; events of one vehicle arrive interleaved arbitrarily across topics |
| At-least-once delivery, re-emission on connector/worker restart | The same event is applied more than once |
| Out-of-order data | An older position or state overwrites a newer one |
| Snapshot then streaming | A snapshot read can race with changes committed around the snapshot point |
| Deletes | A late event resurrects a deleted vehicle |

## Decision

### D1. Projection model: last-writer-wins registers with a total order, written conditionally

Each vehicle's view has two independent field groups — **state** and **position** — and each group is a
last-writer-wins register keyed by a **version drawn from a total order**. A write is applied only if its version is
**strictly greater** than the stored one. The check-and-set runs atomically in Valkey as a **Lua script on a single
key**.

Taking the maximum over a total order is commutative, associative and idempotent. Therefore the final view is a
function of the *set* of events only — independent of arrival order, partitioning, interleaving across topics and
the number of redeliveries. This one property is what makes out-of-order delivery, duplicates, restarts and replay
safe; there is no separate mechanism for each.

### D2. What "newer" means (ordering keys)

| Field group | Version | Rationale |
|---|---|---|
| **State** | `(phase, source.lsn)` — phase 0 for snapshot reads (`op=r`), 1 for streaming changes (`c`/`u`) | The cache mirrors the **database's commit order**, the source of truth. For a given row, PostgreSQL row locks make change LSNs follow commit order. The phase handles the snapshot edge case (D6). |
| **Position** | `(recorded_at in µs, source.lsn)` | "Where is it now" is about device time. The LSN is only a tiebreaker so equal timestamps resolve identically in any order. |

Versions are encoded as **fixed-width, zero-padded strings** and compared lexicographically in Lua: Lua numbers are
doubles, which cannot represent 64-bit LSNs or µs timestamps exactly.

**Out-of-order updates** (business time `updated_at` going backwards while the DB commits the change last) are
resolved in favour of **commit order**: the cache shows what the database holds.

### D3. Idempotency

No deduplication store is needed: re-applying an event yields the same version, which is not strictly greater, so
the script is a no-op. The consumer is **at-least-once**: `enable.auto.offset.store=false` and the offset is stored
only **after** Valkey acknowledged the write (auto-commit then commits stored offsets). A crash re-delivers events,
which are harmless.

### D4. Valkey schema

One hash per vehicle, so a single read answers both questions:

| Key | Field | Meaning |
|---|---|---|
| `vehicle:{uuid}` | `state`, `state_updated_at` | Current state and its business timestamp |
| | `lat`, `lng`, `recorded_at` | Latest position |
| | `state_ver`, `pos_ver` | Versions (internal; readers ignore them) |
| | `deleted` | `"1"` once the vehicle is deleted (tombstone) |

Reader contract: empty hash → unknown vehicle; `deleted=1` → vehicle no longer exists; position without `state` →
the vehicle row has not been seen yet.

Valkey runs with `maxmemory-policy noeviction` and no persistence. Eviction would silently corrupt the view (an
evicted tombstone lets a late position resurrect a deleted vehicle; an evicted version lets stale events win);
refusing writes is safer, because the worker retries. Persistence is unnecessary because replay rebuilds the cache.

### D5. Delete semantics: terminal tombstone

A delete (`op=d`) wipes the hash and leaves only `deleted=1`; any later event for that vehicle is ignored. This
converges regardless of order ("position then delete" and "delete then position" yield the same hash).

- **Assumption:** vehicle ids (UUIDs) are **never reused**. This is what makes a terminal delete sound.
- Debezium is configured with `tombstones.on.delete=false`; the worker also ignores null-value Kafka tombstones,
  which carry no LSN.
- The delete's before-image is trusted for the **primary key only**: with `REPLICA IDENTITY DEFAULT`, Debezium fills
  `NOT NULL` columns with placeholders (`""`, epoch) — observed on real events and covered by a contract test.

### D6. Snapshot semantics

All snapshot records share one LSN (the snapshot's consistent point). A transaction can write its change to the WAL
*before* that point and commit *after* it, so its streaming event carries a **lower** LSN than the snapshot record of
the same row. Comparing LSNs alone would discard a real change. With the phase in the version, **any streaming change
beats any snapshot read**, and streaming changes are ordered by LSN among themselves.

### D7. Replay semantics

- CDC topics are created explicitly with `cleanup.policy=delete`, `retention.ms=-1`, `retention.bytes=-1`, and broker
  auto-creation is disabled. **Log compaction is rejected**: it would drop a deleted vehicle's events, and the
  replayed cache would lack its tombstone — not identical.
- Every value stored derives from event data (never the worker's clock), so replay is deterministic.
- Replay = stop worker → `FLUSHALL` → reset consumer offsets to earliest → start worker. The rebuilt cache must be
  byte-identical (canonical dump, sha256), which `just e2e` checks.

### D8. Cross-stream race (position before vehicle)

A position for an unseen vehicle is stored immediately; `state` stays absent until the vehicle's event arrives.
The worker **does not buffer** pending events in memory: buffers are lost on restart and make the result depend on
timing, breaking replay.

Device clocks in the future would pin "latest position" forever, so positions with `recorded_at` more than 5 minutes
ahead of the commit time (`source.ts_ms`) are ignored — deterministic, since both values come from the event.

### D9. Technology choices

| Concern | Choice | Why |
|---|---|---|
| Source DB | PostgreSQL 17, `wal_level=logical`, `pgoutput` | Logical decoding built in; no extra plugin |
| CDC | Debezium 3.7.1 (Kafka Connect), full envelope, JSON converter without schemas | The worker needs `op`, `source.lsn`; the unwrap SMT would drop them. JSON keeps events inspectable. |
| Message keys | `positions` keyed by `vehicle_id` (`message.key.columns`) | Per-vehicle locality only; correctness does not depend on it (D1) |
| Broker | Kafka 4.4 in KRaft mode, single node locally | Current stable; no ZooKeeper |
| Cache | Valkey 8.1 | Required; Lua scripting gives the atomic check-and-set |
| Kafka client | Confluent.Kafka 2.16 | Official client on librdkafka; explicit offset store control (D3) |
| Valkey client | StackExchange.Redis 2.8 | Mature, RESP-compatible with Valkey, script evaluation. 3.x (new major) not adopted untested. |
| Worker host | .NET 10 `BackgroundService` | Required; consume loop runs off the startup path |
| Architecture | CQRS at system level (PostgreSQL = write side, Valkey = read model, worker = projector); no CQRS framework inside the worker | The worker has neither commands nor queries; this is a CDC-fed materialized view, **not** event sourcing (the tables are the source of truth) |
| Secrets | The worker has **no** DB credentials; the connector's DB password comes from a Secret via `EnvVarConfigProvider` | "CDC only" enforced structurally; no secret in versioned files |

### D10. Failure policy of the worker

| Failure | Behaviour | Trade-off |
|---|---|---|
| Valkey unavailable | Retry with backoff (≤ 5 s), never skip; the partition stalls | Lag grows during the outage, but no event is lost |
| Malformed event | Produce the original record (key and value unchanged, source topic/partition/offset and error as headers) to `fleet.dlq`, then store the offset; DLQ produce failures are retried like Valkey failures | Nothing is lost and the partition keeps moving. At-least-once into the DLQ too (a crash after the ack can duplicate it). No automatic reprocessing or alerting. |

## Alternatives considered

| Decision | Alternative | Why rejected |
|---|---|---|
| D1 | Blind `HSET` per event | Passes a demo; any late or replayed event corrupts the cache |
| D1 | `WATCH`/`MULTI` optimistic transaction | Needs retry logic for the same guarantee a single-key script gives atomically |
| D1 | Separate keys for state, position and versions | Multi-key scripts; loses cluster-safety of single-key atomicity |
| D2 | Order state by `updated_at` | Business time can go backwards; the cache would disagree with the database |
| D4 | Versions in a separate key (`vehicle:{id}:ver`) | Multi-key scripts plus a hash tag for cluster; readers gain nothing they cannot get by ignoring two fields |
| D10 | Skip malformed events | The event is lost silently |
| D10 | Stall the partition and alert | One bad event stops the whole cache from updating until someone acts |
| D2 | Order by `ts_ms` | Millisecond resolution (ties); in a snapshot it is read time, not change time |
| D2 | Compare versions as Lua numbers | Precision loss above 2^53 |
| D3 | Dedup table of processed offsets/event ids | Redundant with versioned writes; unbounded growth |
| D3 | Exactly-once Kafka → Valkey | No transaction spans Kafka and Valkey; unnecessary given idempotent writes |
| D5 | `DEL` the key on delete | A late position recreates the vehicle |
| D5 | Tombstone with TTL | After expiry the same resurrection bug returns |
| D5 | Allow resurrection via cross-table LSN comparison | Analysed: result depends on arrival order (position with newer `recorded_at` but older LSN) |
| D7 | Compacted topics | Replay loses deleted vehicles' history; cache not identical |
| D8 | Buffer positions until the vehicle arrives | Lost on restart; non-deterministic under replay |
| D9 | Debezium unwrap SMT (`ExtractNewRecordState`) | Drops `source.lsn`/`op` unless re-added; the full envelope is simpler to reason about |

## Consequences

**Positive**

- One mechanism (D1) covers out-of-order, duplicates, restarts, cross-topic interleaving and replay.
- Correctness does not depend on Kafka partitioning or consumer parallelism; the worker could be scaled per partition.
- Proven by tests that are stronger than Kafka's guarantees (arbitrary permutations, every event delivered twice).

**Negative / accepted trade-offs**

- Tombstones accumulate forever (bounded by the number of deleted vehicles); cleanup needs an offline job.
- Version fields are visible to readers (implementation detail leaking into the hash). Kept deliberately: see the alternatives.
- Infinite topic retention is a local/e2e choice; production would bound retention and rebuild from a fresh snapshot.
- Dead-lettered events need a human: there is no alert or automatic reprocessing of `fleet.dlq`.

**Where the design breaks**

| Scenario | Impact | Mitigation |
|---|---|---|
| A deleted vehicle id is reused | The vehicle never reappears | Documented assumption (UUIDs) |
| Re-snapshot after streaming events were lost | Snapshot reads (phase 0) lose to stale streaming state | Full rebuild (flush + replay) instead of an incremental re-snapshot |
| Valkey evicts or loses keys outside our control | Resurrection / stale wins | `noeviction`; rebuild by replay |
| Device clock in the future within the 5 min tolerance | That position stays "latest" until a later one | Tolerance is configurable |

## Verification

| Decision | Evidence |
|---|---|
| D1–D3 | `ProjectionConvergenceTests`: 200 random permutations, each event delivered twice, against real Valkey. Checked once by manual mutation: replacing the conditional position write with a blind write makes it fail (not automated). |
| D2, D6 | `VersionsTests`; snapshot vs streaming case in the convergence scenario |
| D5, D6, D9 | `RealDebeziumEventsTests`: contract tests on events captured from Debezium 3.7.1 + PostgreSQL 17, applied in reverse order |
| D3, D7, D8 (end to end) | `just e2e`: seeded scenario with disorder, duplicates, deletes and races; worker SIGKILLed mid-stream; verify against an independent oracle; full replay must be byte-identical. Passes from a clean checkout. |

## Open questions

None. Resolved: malformed events go to a DLQ (D10); out-of-order updates follow commit order (D2); versions stay in the hash (D4).
