# gpu-fleet-repair-controller

A Kubernetes controller in Go that takes a failing GPU host from fault to
repaired or retired, using Redfish and DCGM. It answers one question: can this
run without a person, and without ever sending the same repair to the same host
twice, even if the controller dies in the middle?

```
Healthy -> Suspect -> Draining -> Repairing -> BurnIn -> Healthy
                                      ^           |
                                      +-- fail ---+--> Retired
```

- Reads faults from dcgm-exporter and the BMC: XIDs that need a reset, ECC and
  row-remap failures, hardware thermal slowdown, lost GPUs, NVLink errors.
- Cordons, drains, resets the GPU or power-cycles the host, runs your burn-in
  command, and uncordons only after a clean result.
- Survives being killed at any step without repeating a request to a BMC.
- Holds back when a whole rack or fleet fails at once.

## Quickstart

### On a laptop

Needs Go 1.25, Docker, kind, kubectl and make.

```bash
make kind-up && make demo
```

This starts a five-node kind cluster, the controller, and the development
Redfish and dcgm-exporter endpoints in `hack/devfleet`, which play faults from
a scenario file. Each host's path is printed when all are repaired or retired:

```
HOST     RACK    END      SECONDS  REPAIRS
host-01  rack-a  Healthy  37       ResetGPU=Succeeded BurnIn=Succeeded
host-02  rack-a  Retired  28       PowerCycle=Succeeded BurnIn=Failed FullPowerCycle=Succeeded BurnIn=Failed
host-03  rack-b  Healthy  26       ResetGPU=Succeeded BurnIn=Failed PowerCycle=Succeeded BurnIn=Succeeded
host-04  rack-b  Healthy  31       PowerCycle=Succeeded BurnIn=Succeeded

host-01: Healthy -> Suspect -> Draining -> Repairing -> BurnIn -> Healthy
host-02: Healthy -> Suspect -> Draining -> Repairing -> BurnIn -> Repairing -> BurnIn -> Repairing -> Retired
host-03: Healthy -> Suspect -> Draining -> Repairing -> BurnIn -> Repairing -> BurnIn -> Healthy
host-04: Healthy -> Suspect -> Draining -> Repairing -> BurnIn -> Healthy

BMC requests repeated: 0
```

`make demo SCENARIO=links` plays a GPU that fell off the bus, a failing NVLink,
and application errors that need no repair.

### On GPU nodes

Needs dcgm-exporter, BMCs with Redfish, and a BMC account that may reset the
system.

```bash
make images IMG=<registry>/gpu-fleet-repair-controller:v1
docker push <registry>/gpu-fleet-repair-controller:v1
kubectl apply --server-side -k config/default
kubectl -n gpu-fleet set image deploy/gpu-fleet-repair-controller controller=<registry>/gpu-fleet-repair-controller:v1
```

Describe each server in a `GpuHost` (`config/samples/gpuhost.yaml`) and apply a
`FleetPolicy` (`config/samples/fleetpolicy.yaml`). The sample policy starts with
`dryRun: true`: the controller records the repair each host would get and
touches nothing until you set it to `false`.

```bash
kubectl -n gpu-fleet get gpuhosts,repairactions
kubectl patch fleetpolicy default --type merge -p '{"spec":{"stop":true}}'   # freeze every repair
```

[docs/gpu-runbook.md](docs/gpu-runbook.md) walks through a first rollout on
hardware, one fault at a time.

## Results

Measured on GitHub `ubuntu-24.04` runners with 4 CPUs, commit `4554538`,
against the development endpoints in `hack/devfleet`.

**Repairs on a five-node kind cluster, with the program killed while it works**
(`make measure`):

| Method | Killed | Repairable hosts back in service | Repeated BMC requests |
|---|---|---|---|
| This controller | never | 15 of 15 | 0 |
| This controller | every 20s | 15 of 15 | 0 |
| This controller | every 60s | 15 of 15 | 0 |
| Scripted runbook | never | 15 of 15 | 0 |
| Scripted runbook | every 20s | 6 of 15 | 61 |
| Scripted runbook | every 60s | 15 of 15 | 3 |

The scripted runbook (`hack/runbook`) reads the same signals and takes the same
steps, and keeps its place in memory.

**Killed at every step** (`make designs`): interrupted before and after every
write and every BMC request, 522 repair runs sent no request twice. The common
pattern of sending again after a restart repeated 20 requests in the same runs.

**Many hosts, on a real kube-apiserver** (`make load`):

- 2,000 hosts: a fault is detected in 14.5 s at the median with a 15 s scrape
  interval, and all 91 faulty hosts are repaired, on 0.35 CPU cores.
- 500 hosts, 100 of them with a BMC that never answers: all 23 faulty hosts with a
  working BMC are repaired.
- 500 hosts, 303 failing at once: the storm guard holds every repair back.

All tables: [docs/writeup.md](docs/writeup.md). Raw files: [results/](results).

## Design

**The hard part is a request that may or may not have arrived.** Cordoning a
node twice is harmless. Power-cycling it twice is not: the second request can
land during the first boot. Redfish has no idempotency token, so a controller
that dies between sending and recording cannot ask what happened.

- **One record per action.** Each step is a `RepairAction` named
  `<host>-c<cycle>-a<attempt>-<action>`. The API server refuses a second one.
- **Recorded before sending.** A reset or power cycle is first marked `Issuing`
  with an optimistic-lock write. Only the pass that made that write sends.
- **Never sent on doubt.** An action found in `Issuing`, a timeout or a 5xx
  answer counts as sent, and the burn-in decides whether the host is healthy.
- **Sent again only on proof.** Connection refused or a 4xx answer means the
  BMC did nothing.

Repairs escalate from GPU reset to power cycle, full power cycle and
retirement. The fault picks the first step: XID 79 means the GPU is off the
bus, so it starts with a power cycle. XIDs that NVIDIA's catalog assigns to the
application, such as 13 and 31, never drain a node.

One `FleetPolicy` object holds the guards: hosts under repair per rack,
cooldown, consecutive scrapes before a fault counts, a storm guard for
fleet-wide events, stop, and dry run.

Considered and rejected: sending again after a restart, asking the BMC before
sending again, and searching the BMC event log for the first request.
[docs/writeup.md](docs/writeup.md) explains each, with measurements.

Prometheus metrics are on `:8080/metrics` with the prefix `gpu_fleet_`:
transitions, action durations, recovery time, guard blocks and ambiguous
requests. Each step is also a Kubernetes event on its `GpuHost`.

## Running it safely

- Repairs start only while a `FleetPolicy` exists, and only while the BMC
  answers.
- `DriverLoss` is read from an exporter that still answers, so run
  dcgm-exporter so that it stays up without a driver.
- List dcgm-exporter and the NVIDIA device plugin under `restartPods`, as the
  sample policy does. They remember a fault until they are restarted.
- Keep every `GpuHost` in the `gpu-fleet` namespace, next to its BMC Secret,
  and describe each server once.
- Drains respect PodDisruptionBudgets.
- To return a retired host, delete and re-create its `GpuHost` and uncordon the
  node.

## Resume names

Autonomous GPU Fleet Lab, GPU Burn-In Qualification Harness, Redfish Repair
Workflow Simulator.

## Licence

MIT, see [LICENSE](LICENSE).
