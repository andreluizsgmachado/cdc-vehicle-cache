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

# Show what is running and memory usage of the cluster node
status:
    {{kc}} get pods -o wide
    docker stats --no-stream --format 'node {{{{.Name}}: {{{{.MemUsage}}' {{cluster}}-control-plane

# Delete the whole local environment
down:
    kind delete cluster --name "{{cluster}}"
