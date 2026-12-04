#!/usr/bin/env bash
# End-to-end check, run by `just e2e` after `just up`:
#   1. mock writers write a fresh seeded scenario (out-of-order + duplicates + deletes + races) to PostgreSQL
#   2. the worker is hard-killed (SIGKILL) mid-stream: it cannot commit offsets, so events are re-delivered
#   3. verify: the Valkey view equals the independent oracle for this scenario
#   4. replay: dump -> stop worker -> FLUSHALL -> reset consumer offsets to 0 -> start worker -> identical dump
set -euo pipefail

CLUSTER="${CLUSTER:?}"; NS="${NS:?}"
KC="kubectl --context kind-${CLUSTER} -n ${NS}"
GROUP="vehicle-cache-projector"
SEED="${SEED:-$(( $(date +%s) % 2000000000 ))}"   # new ids every run (ids are never reused by design)
RATE="${RATE:-150}"                                # ops/s: slow enough to kill the worker mid-stream
WORK="$(mktemp -d)"; trap 'rm -rf "$WORK"' EXIT

step() { printf '\n\033[1;36m==> %s\033[0m\n' "$*"; }
fail() { printf '\n\033[1;31mE2E FAILED: %s\033[0m\n' "$*"; exit 1; }

step "1/4 write scenario seed=${SEED} at ${RATE} ops/s (PostgreSQL only)"
$KC exec deploy/mock-writers -- dotnet VehicleCache.MockWriters.dll write --seed "$SEED" --rate "$RATE" > "$WORK/write.log" 2>&1 &
WRITER=$!

step "2/4 hard-kill the worker mid-stream (no graceful shutdown, no offset commit)"
sleep 2
OLD_POD=$($KC get pod -l app=worker -o jsonpath='{.items[0].metadata.name}')
$KC delete pod "$OLD_POD" --grace-period=0 --force >/dev/null 2>&1 || true
echo "killed ${OLD_POD} while the writers were still running"
$KC rollout status deploy/worker --timeout=180s >/dev/null
NEW_POD=$($KC get pod -l app=worker --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}')
echo "replacement pod ${NEW_POD} is running"

wait "$WRITER" || { cat "$WORK/write.log"; fail "mock writers failed"; }
grep -E "^wrote|ops:|expected view" "$WORK/write.log" | sed 's/^ */   /'

step "3/4 verify the Valkey view against the oracle"
$KC exec deploy/verifier -- dotnet VehicleCache.Verifier.dll verify --seed "$SEED" --timeout 180 \
  || fail "view does not match the oracle for seed ${SEED}"

step "4/4 replay from offset 0 must rebuild an identical cache"
$KC exec deploy/verifier -- dotnet VehicleCache.Verifier.dll dump > "$WORK/before.json" 2> "$WORK/dump.log"
cat "$WORK/dump.log"
echo "keys before replay: $(grep -o '"vehicle:' "$WORK/before.json" | wc -l)"

$KC scale deploy/worker --replicas=0 >/dev/null
$KC wait --for=delete pod -l app=worker --timeout=120s >/dev/null 2>&1 || true
echo "worker stopped"

$KC exec deploy/valkey -- valkey-cli flushall >/dev/null
echo "valkey flushed: $($KC exec deploy/valkey -- valkey-cli dbsize) keys left"

# The group must be inactive (no members) before its offsets can be reset.
for i in $(seq 1 60); do
  state=$($KC exec deploy/kafka -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
          --describe --group "$GROUP" --state 2>/dev/null | awk 'NR>1 && NF {print $(NF-1)}' | tail -n 1)
  [[ "$state" == "Empty" ]] && break
  sleep 2
done
[[ "$state" == "Empty" ]] || fail "consumer group did not become inactive (state=${state:-unknown})"
$KC exec deploy/kafka -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group "$GROUP" --reset-offsets --to-earliest --all-topics --execute >/dev/null
echo "consumer offsets reset to the beginning of both topics"

$KC scale deploy/worker --replicas=1 >/dev/null
$KC rollout status deploy/worker --timeout=180s >/dev/null
echo "worker restarted: replaying the whole CDC history"

$KC exec -i deploy/verifier -- dotnet VehicleCache.Verifier.dll replay-check --reference - --timeout 300 < "$WORK/before.json" \
  || fail "cache rebuilt by replay differs from the original"

printf '\n\033[1;32mE2E PASSED\033[0m seed=%s: view correct after duplicates, disorder and a worker crash; full replay rebuilt an identical cache.\n' "$SEED"
