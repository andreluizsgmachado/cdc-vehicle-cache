# CDC-Driven Vehicle Cache

A .NET 10 worker that projects Debezium CDC events (PostgreSQL → Kafka) into a per-vehicle Valkey view
(current state + latest position), built **only from CDC**. The projection is order-independent and
idempotent, so duplicates, out-of-order events, a worker crash and a full replay from offset 0 all
converge to the same cache.

## Prerequisites

| Tool | Notes |
|---|---|
| [Nix](https://nixos.org/download) + [devenv](https://devenv.sh/getting-started/) | Pins every other tool (just, kubectl, kind, devspace, jq, .NET 10 SDK) via `devenv.lock` |
| Docker | Docker Engine, or Docker Desktop (on Windows: WSL 2 with integration enabled for the distro) |
| ~3 GB free RAM for Docker | The full stack uses ~2.6 GB |

Linux, macOS or WSL 2. Nothing else needs to be installed globally.

## The two commands

```sh
devenv shell        # enter the pinned toolchain (first run downloads it)
just up             # kind cluster + PostgreSQL + Kafka + Debezium + Valkey + worker
just e2e            # brings everything up if needed, then runs the end-to-end check
```

`just e2e` on its own is enough from a clean checkout (it depends on `up`). It:

1. writes a freshly seeded scenario to PostgreSQL (out-of-order and duplicate writes, deletes, positions
   before their vehicle exists, a vehicle that is never registered);
2. **hard-kills the worker (SIGKILL) mid-stream**, so it cannot commit offsets and events are re-delivered;
3. verifies the Valkey view against an independent oracle;
4. dumps the cache, stops the worker, flushes Valkey, resets the consumer offsets to 0, restarts the worker and
   checks the **replayed cache is byte-identical** (sha256).

`just down` deletes the whole environment.

## Other recipes

| Recipe | What it does |
|---|---|
| `just write SEED` / `just verify SEED` | Run one scenario and check it |
| `just consume fleet.public.vehicles` | Print raw CDC events (`just consume fleet.dlq` for dead-lettered ones) |
| `just status` | Pods and memory of the cluster node |
| `dotnet test VehicleCache.slnx` | Unit, contract and integration tests (needs Docker: real Valkey and PostgreSQL via Testcontainers) |

## Layout

| Path | What |
|---|---|
| `src/VehicleCache.Core` | Debezium parsing, versioning, Valkey Lua conditional writes |
| `src/VehicleCache.Worker` | `BackgroundService` consuming both CDC topics |
| `src/VehicleCache.Scenario` | Deterministic seeded scenario + independent oracle (expected view) |
| `src/VehicleCache.MockWriters` | Vehicle and position writers (PostgreSQL only) |
| `src/VehicleCache.Verifier` | `verify` (view vs oracle), `dump` and `replay-check` |
| `db/schema.sql` | Source tables captured by Debezium |
| `k8s/` | kind config and manifests (infra, CDC, app) |
| `devspace.yaml`, `justfile`, `devenv.nix` | Build/deploy, task runner, pinned toolchain |
| `scripts/e2e.sh` | The end-to-end check |
| `tests/VehicleCache.Tests` | Tests, incl. contract tests on real captured Debezium events |
| `docs/decisions.md` | Decision log (basis for the ADR) |

> Local-dev credentials in `k8s/infra/postgres.yaml` are for the throwaway kind cluster only.
