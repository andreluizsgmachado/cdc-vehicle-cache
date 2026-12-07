# Test behaviors

Behaviors the vehicle view must satisfy, as Given/When/Then, each mapped to the automated check that proves it.
Design rationale: [ADR-0001](adr/0001-order-independent-cdc-projection.md).

**Levels**

| Level | What runs | Command |
|---|---|---|
| Unit / component | Parser, versions, oracle, Lua scripts against **real Valkey** and writers against **real PostgreSQL** (Testcontainers) | `dotnet test VehicleCache.slnx` |
| Contract | The parser and projection on events **captured from the real stack** (Debezium 3.7.1 + PostgreSQL 17) | same |
| End to end | Writers → PostgreSQL → Debezium → Kafka → worker → Valkey on a kind cluster, with a worker crash and a full replay | `just e2e` |

Test classes live in `tests/VehicleCache.Tests/`; `BehaviorTests` has one test per required behavior (B1–B8).

## Required behaviors

### B1 — Vehicle state update is reflected in the cache

- **Given** vehicle `V` is cached with state `ACTIVE`
- **When** a CDC update sets `V` to `MAINTENANCE`
- **Then** `vehicle:V` has `state=MAINTENANCE` and `state_updated_at` equal to the row's `updated_at`

Automated: `BehaviorTests.B1_vehicle_state_update_is_reflected` · e2e step 3 (~140 updates across 24 vehicles; the exact count depends on the seed).

### B2 — New position is reflected in the cache

- **Given** `V` has a cached position recorded at `10:00:00`
- **When** a position recorded at `10:00:05` is inserted
- **Then** `vehicle:V` holds the new `lat`, `lng` and `recorded_at`

Automated: `BehaviorTests.B2_new_position_is_reflected` · e2e step 3.

### B3 — Out-of-order position or state is ignored when stale

- **Given** the cache holds `V` with state `IDLE` (LSN 300) and a position recorded at `10:00:05`
- **When** an older state event (LSN 200) arrives, and a position **inserted later** but **recorded earlier**
  (`10:00:03`) arrives
- **Then** both writes are no-ops and the cache still shows `IDLE` and the `10:00:05` position

Automated: `BehaviorTests.B3_stale_position_and_stale_state_are_ignored` · `ProjectionConvergenceTests` (200 random
orders) · e2e step 3 (scenario injects out-of-order `recorded_at` and backwards `updated_at` at the source).

### B4 — A duplicate CDC event is a no-op

- **Given** a state event and a position event were applied
- **When** the very same events (same LSN) are delivered again
- **Then** the scripts return no-op and the hash is byte-identical

Automated: `BehaviorTests.B4_duplicate_cdc_event_is_a_noop`, `ProjectionConvergenceTests.Duplicate_event_is_a_noop` ·
convergence tests deliver every event twice · e2e step 2 (re-delivery after the crash).

### B5 — Delete flags the vehicle, and late events do not resurrect it

- **Given** `V` is cached with state and position
- **When** `V` is deleted, and afterwards a late position and a late state event for `V` arrive
- **Then** `vehicle:V` contains only `deleted=1`

Automated: `BehaviorTests.B5_delete_flags_the_vehicle_and_late_events_do_not_resurrect_it` · convergence scenario
(delete in every order relative to positions) · e2e (3 deleted vehicles receive positions after their delete).

### B6 — A position arrives before the vehicle exists

- **Given** `V` is unknown to the cache
- **When** a position for `V` arrives before any vehicle event
- **Then** the position is cached and `state` is absent; **and when** the vehicle event arrives, both are present

Automated: `BehaviorTests.B6_position_before_vehicle_exists_is_kept_and_state_fills_in_later` · e2e (vehicles whose
first positions are written **before** their row is inserted, and vehicles never registered at all).

### B7 — Worker restart mid-stream loses nothing

- **Given** the worker applied some events but committed offsets only for a prefix
- **When** it crashes and resumes from the last committed offset (re-delivering already applied events)
- **Then** the cache equals the one of a crash-free run

Automated: `BehaviorTests.B7_restart_mid_stream_loses_nothing` · **e2e step 2**: the worker pod is killed with
`SIGKILL` (`--grace-period=0 --force`) while the writers are still writing, so it cannot commit offsets; step 3
then verifies the full view against the oracle.

### B8 — Full replay from offset 0 rebuilds the identical cache

- **Given** a cache built from the CDC history
- **When** the worker is stopped, Valkey is flushed, the consumer offsets are reset to earliest and the worker
  restarts
- **Then** the rebuilt cache is **byte-identical** to the original (canonical dump including versions, same sha256)

Automated: `BehaviorTests.B8_full_replay_rebuilds_the_identical_cache` · **e2e step 4** (real offset reset with
`kafka-consumer-groups --reset-offsets --to-earliest`, then `verifier replay-check`).

## Additional behaviors

| # | Given / When / Then | Automated by |
|---|---|---|
| B9 | **Given** a snapshot read (`op=r`) of `V` with LSN 500 **when** a streaming update of `V` with LSN 450 arrives (written before, committed after the snapshot point) **then** the streaming update wins | `VersionsTests.Streaming_change_beats_snapshot_even_with_lower_lsn`, convergence scenario (vehicle 5) |
| B10 | **Given** two positions of `V` with the same `recorded_at` **when** they arrive in any order **then** the one with the higher LSN wins | `VersionsTests.Position_orders_by_recorded_at_first_then_lsn`, convergence scenario (vehicle 1) |
| B11 | **Given** `updated_at` goes backwards between two committed updates **when** both are applied **then** the cache shows the **last committed** state (commit order, not business time) | `ScenarioTests.Expected_view_follows_commit_order_for_state_not_business_time`, e2e |
| B12 | **Given** a vehicle that never gets a row **when** its positions arrive **then** it is cached with position only | convergence scenario (vehicle 4), e2e |
| B13 | **Given** a position whose `recorded_at` is > 5 min ahead of its commit time **when** it arrives **then** it is ignored | `DebeziumParserTests.Position_far_in_the_future_relative_to_commit_is_ignored` |
| B14 | **Given** a Kafka tombstone (null value) **when** it is consumed **then** it is ignored | `DebeziumParserTests.Tombstones_are_ignored` |
| B15 | **Given** an update or delete on the append-only `positions` table **when** it is consumed **then** it is ignored | `DebeziumParserTests.Positions_are_append_only` |
| B16 | **Given** a real Debezium delete, whose before-image has placeholder values for `NOT NULL` columns **when** it is parsed **then** only the primary key is used | `RealDebeziumEventsTests.Vehicle_events_parse_as_expected` |
| B17 | **Given** the real captured events **when** applied in reverse order **then** the view is still correct | `RealDebeziumEventsTests.Real_events_in_reverse_order_still_produce_the_correct_view` |
| B18 | **Given** a malformed event **when** it is consumed **then** the original record is sent to `fleet.dlq` with the error, it is not applied, and a DLQ failure is retried until it succeeds | `CdcMessageHandlerTests.B18_*`, `DebeziumParserTests.Malformed_json_raises_format_exception` |
| B19 | **Given** Valkey is unavailable **when** an event must be applied **then** the worker retries with backoff and never skips it | `CdcMessageHandlerTests.B19_valkey_outage_is_retried_and_the_event_is_never_skipped` (in-memory store double) |
| B20 | **Given** the verifier **when** an event is missing or a vehicle is absent **then** it reports a mismatch (the oracle can fail) | `VerifierTests.Losing_an_event_is_detected`, `VerifierTests.Missing_vehicle_is_detected` |
| B21 | **Given** the worker deployment **when** inspected **then** it has no database address or credentials ("CDC only" is structural) | Manifest `k8s/app/worker.yaml` (review, not a test) |

## Known gaps

- B18 and B19 are tested against in-memory doubles, not a real Valkey/Kafka outage (that would need fault injection, e.g. Toxiproxy). The e2e does not inject a malformed event.
- The e2e proves the view is **correct** after the crash; it does not count **how many** events were re-delivered.
- The mutation check (a blind write makes the convergence test fail) was done once manually, not in CI.
