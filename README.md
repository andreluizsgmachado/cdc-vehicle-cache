# CDC-Driven Vehicle Cache

.NET 10 worker that projects Debezium CDC events (PostgreSQL → Kafka) into a per-vehicle Valkey view
(latest position + current state), built **only from CDC**, order-independent and replay-safe.

> 🚧 Work in progress. Environment (`devenv` + `devspace` + `just`) not wired yet.

## Layout

| Path | What |
|---|---|
| `src/VehicleCache.Core` | Pure parsing/versioning + Valkey Lua conditional writes |
| `src/VehicleCache.Worker` | `BackgroundService` consuming both CDC topics |
| `src/VehicleCache.Scenario` | Deterministic seeded scenario + independent oracle (expected view) |
| `src/VehicleCache.MockWriters` | Vehicle and position writers (PostgreSQL only) |
| `src/VehicleCache.Verifier` | `verify` (view vs oracle), `dump` and `replay-check` (identical rebuild) |
| `db/schema.sql` | Source tables captured by Debezium |
| `docs/decisions.md` | Decision log (basis for the ADR) |
| `tests/VehicleCache.Tests` | Unit tests + convergence property test against real Valkey (Testcontainers) |

## Commands (target)

```sh
just up    # bring the environment up
just e2e   # writers → Postgres → Debezium → Kafka → worker → Valkey → assertions + replay check
```
