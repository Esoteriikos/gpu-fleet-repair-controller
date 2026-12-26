# Measurements on GPU hardware

These commands take the same measurements as `results/`, on real servers.
Run them in order from a checkout of this repository.

**Hardware:** a Kubernetes cluster with one or more GPU nodes that may be
rebooted, a Redfish BMC (Resource schema 1.4 or later for `PowerCycle`, 1.21 or
later for `FullPowerCycle`) on each, and dcgm-exporter connected to the node's
own `nv-hostengine`, so that `dcgmi test --inject` reaches it.

**Permissions:** a BMC account that may reset the system, and cluster-admin to
install the controller.

## 1. Install and observe

```bash
make images IMG=<registry>/gpu-fleet-repair-controller:v1
docker push <registry>/gpu-fleet-repair-controller:v1
kubectl apply --server-side -k config/default
kubectl -n gpu-fleet set image deploy/gpu-fleet-repair-controller controller=<registry>/gpu-fleet-repair-controller:v1
kubectl apply -f config/samples/fleetpolicy.yaml     # dryRun: true
kubectl apply -f my-hosts.yaml                       # from config/samples/gpuhost.yaml
```

Leave it for a day under normal load. Then:

```bash
mkdir -p results/hardware
go run ./cmd/fleetctl report --out results/hardware/dry-run.json
```

Every entry is a repair the controller would have started. Compare each with
what the people on call did. Time: 24 hours.

## 2. GPU reset

Drain one node of real work, set `dryRun: false`, and inject XID 119 on it:

```bash
dcgmi test --inject --gpuid 0 -f 230 -v 119
kubectl -n gpu-fleet get gpuhost <host> -w
go run ./cmd/fleetctl report --out results/hardware/gpu-reset.json
```

Time: two scrapes, the reset, and the burn-in command, which takes most of it.

## 3. Power cycle

```bash
dcgmi test --inject --gpuid 0 -f 230 -v 79
go run ./cmd/fleetctl report --out results/hardware/power-cycle.json
```

Check that the BMC event log shows one reset. Time: one boot plus the burn-in.

## 4. Power cycle with the controller killed

Start this loop, then inject XID 79 again after the cooldown:

```bash
while sleep 20; do
  kubectl -n gpu-fleet delete pod -l app=gpu-fleet-repair-controller --grace-period=0 --force
done
```

```bash
go run ./cmd/fleetctl report --out results/hardware/power-cycle-killed.json
```

`repeated` must be empty, and the BMC event log must again show one reset.
Time: one boot plus the burn-in.

## 5. Scripted runbook on the same fault

Scale the controller to 0, run `go run ./hack/runbook` from a machine that
reaches the BMCs and exporters, inject XID 79, and interrupt and restart the
command once while the host boots. Count the resets in the BMC event log and
write them to `results/hardware/runbook.json`. Time: two boots plus the burn-in.
