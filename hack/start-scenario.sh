#!/usr/bin/env bash
# Clear the previous run and start one scenario from time zero.
# usage: hack/start-scenario.sh <scenario> [controller|runbook]
set -euo pipefail
cd "$(dirname "$0")/.."
name=${1:-default}
method=${2:-controller}
k="kubectl --context ${KUBE_CONTEXT:-kind-fleet}"

$k -n gpu-fleet scale deploy/runbook --replicas=0 >/dev/null
$k -n gpu-fleet delete gpuhosts --all --cascade=foreground --timeout=60s >/dev/null
$k -n gpu-fleet delete jobs --all --timeout=60s >/dev/null
for node in $($k get nodes -o name -l '!node-role.kubernetes.io/control-plane'); do
  $k uncordon "$node" >/dev/null
  $k annotate "$node" fleet.gpu.example.io/cordoned-by- >/dev/null
  $k label "$node" runbook/ticket- >/dev/null
done
$k apply -f config/dev/policy.yaml
[ "$method" = controller ] && n=1 || n=0
$k -n gpu-fleet scale deploy/gpu-fleet-repair-controller --replicas=$n >/dev/null
$k -n gpu-fleet set env deploy/devfleet SCENARIO="$name" >/dev/null
$k -n gpu-fleet rollout restart deploy/devfleet >/dev/null
$k -n gpu-fleet rollout status deploy/devfleet --timeout=60s >/dev/null
go run ./cmd/fleetctl hosts --scenario "hack/devfleet/scenarios/$name.yaml" | $k apply -f -
[ "$method" = controller ] || $k -n gpu-fleet scale deploy/runbook --replicas=1
