set shell := ["bash", "-euo", "pipefail", "-c"]

cluster := "cdc-vehicle-cache"
ns := "fleet"
# Every kubectl call targets the local kind cluster explicitly: never the user's current context.
kc := "kubectl --context kind-" + cluster + " -n " + ns

default:
    @just --list

# Create the local kind cluster (idempotent)
cluster:
    #!/usr/bin/env bash
    set -euo pipefail
    if kind get clusters 2>/dev/null | grep -qx "{{cluster}}"; then
      echo "cluster {{cluster}} already exists"
    else
      kind create cluster --name "{{cluster}}" --config k8s/kind-config.yaml --wait 180s
    fi

# PostgreSQL (logical replication) + Valkey
infra: cluster
    kubectl --context kind-{{cluster}} apply -f k8s/infra/namespace.yaml
    {{kc}} create configmap postgres-schema --from-file=schema.sql=db/schema.sql --dry-run=client -o yaml | {{kc}} apply -f -
    {{kc}} apply -f k8s/infra/postgres.yaml -f k8s/infra/valkey.yaml
    {{kc}} rollout status deploy/postgres --timeout=180s
    {{kc}} rollout status deploy/valkey --timeout=120s

# Kafka (KRaft) + CDC topics + Kafka Connect/Debezium + connector registration
cdc: infra
    {{kc}} apply -f k8s/cdc/kafka.yaml
    {{kc}} rollout status deploy/kafka --timeout=180s
    just _topics
    {{kc}} apply -f k8s/cdc/connect.yaml
    {{kc}} rollout status deploy/connect --timeout=300s
    just _connector

# CDC topics + dead-letter topic: explicit, infinite retention, no compaction (replay from offset 0 must see every event)
_topics:
    #!/usr/bin/env bash
    set -euo pipefail
    for t in fleet.public.vehicles fleet.public.positions fleet.dlq; do
      {{kc}} exec deploy/kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
        --create --if-not-exists --topic "$t" --partitions 3 --replication-factor 1 \
        --config retention.ms=-1 --config retention.bytes=-1 --config cleanup.policy=delete
    done

# Register (or update) the Debezium connector idempotently and wait until it runs
_connector:
    #!/usr/bin/env bash
    set -euo pipefail
    {{kc}} exec -i deploy/connect -- curl -fsS -o /dev/null -X PUT -H 'Content-Type: application/json' \
      --data @- http://localhost:8083/connectors/fleet-cdc/config < k8s/cdc/fleet-connector.json
    for i in $(seq 1 60); do
      status=$({{kc}} exec deploy/connect -- curl -fsS http://localhost:8083/connectors/fleet-cdc/status || true)
      c=$(echo "$status" | jq -r '.connector.state // "?"'); t=$(echo "$status" | jq -r '.tasks[0].state // "?"')
      echo "connector=$c task=$t"
      if [[ "$c" == RUNNING && "$t" == RUNNING ]]; then exit 0; fi
      if [[ "$t" == FAILED ]]; then echo "$status" | jq -r '.tasks[0].trace' | head -n 20; exit 1; fi
      sleep 2
    done
    echo "connector did not reach RUNNING"; exit 1

# Build the .NET images and deploy worker, mock writers and verifier (devspace)
app: cdc
    devspace deploy --kube-context kind-{{cluster}} --namespace {{ns}} --no-warn
    {{kc}} rollout status deploy/worker --timeout=180s
    {{kc}} rollout status deploy/mock-writers --timeout=120s
    {{kc}} rollout status deploy/verifier --timeout=120s

# Whole environment: cluster, infra, CDC and app
up: app

# Full end-to-end check: brings everything up, then writes, crashes the worker, verifies and replays
e2e: up
    CLUSTER={{cluster}} NS={{ns}} bash scripts/e2e.sh

# Run the mock writers for a scenario (PostgreSQL only). Extra flags: --vehicles, --rate, ...
write seed="42" *flags="":
    {{kc}} exec deploy/mock-writers -- dotnet VehicleCache.MockWriters.dll write --seed {{seed}} {{flags}}

# Check the Valkey view against the oracle for a scenario (same flags as `write`)
verify seed="42" *flags="":
    {{kc}} exec deploy/verifier -- dotnet VehicleCache.Verifier.dll verify --seed {{seed}} {{flags}}

# Print the CDC events of a topic from the beginning (e.g. just consume fleet.public.vehicles)
consume topic max="20":
    {{kc}} exec deploy/kafka -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
      --topic {{topic}} --from-beginning --max-messages {{max}} --timeout-ms 10000 \
      --formatter-property print.key=true --formatter-property key.separator=' | ' 2>/dev/null || true

# Show what is running and memory usage of the cluster node
status:
    {{kc}} get pods -o wide
    docker stats --no-stream --format 'node {{{{.Name}}: {{{{.MemUsage}}' {{cluster}}-control-plane

# Delete the whole local environment
down:
    kind delete cluster --name "{{cluster}}"
