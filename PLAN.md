# Plan: gpu-fleet-repair-controller

From the roadmap in `Github_Updates/github-roadmap.md`. Standards in `Github_Updates/projects/STANDARDS.md`.

**Key features:** Go Kubernetes controller over Redfish and DCGM faults, burn-in gates, idempotent repair and retirement

**Resume names:** Autonomous GPU Fleet Lab, GPU Burn-In Qualification Harness, Redfish Repair Workflow Simulator

## Status

- Level: 0 of 4. Building level 1.
- The controller has not been run against a physical BMC or GPU node. The
  development machine has neither. Everything below that is marked done was
  checked on kind against the development endpoints in `hack/devfleet`.

## The question

Can a controller take a failing GPU host from fault to repaired or retired
without human triage, and without ever issuing the same repair action on the
same host twice, even when the controller dies mid-repair and the health
signals are noisy?

## The baseline

Alerts plus a runbook executed by hand. An alert fires, an operator reads the
host, cordons and drains it, resets the GPU or power-cycles the box over the
BMC, waits, runs a burn-in, reads the result, then uncordons or files a
replacement ticket. Every step is a manual decision, and nothing stops a
retried alert or a second operator from power-cycling the same host again.

## The hard problem

**At-most-once side effects on a device with no transactions.** Cordoning a
node twice is harmless. Power-cycling it twice is not: the second one can land
in the middle of the first boot or of the burn-in. Redfish has no idempotency
token, so a controller that dies between sending the POST and recording it
cannot know whether the BMC acted.

The choice made here:

1. Every side effect is a `RepairAction` object whose name is the idempotency
   key `<host>-c<cycle>-a<attempt>-<action>`. The API server refuses a second.
2. Before a disruptive POST the action is moved to `Issuing` with an
   optimistic-lock write. Only the reconcile that won that write may send.
3. If a reconcile finds an action already `Issuing`, it does not send again.
   It treats the request as sent and lets the burn-in decide. A lost request
   therefore costs one failed burn-in and one rung of the ladder. A repeated
   request cannot happen.
4. A POST that definitely did not reach the BMC (connection refused) or was
   definitely refused (HTTP 4xx) goes back to `Pending` and may be sent again.
   A timeout or 5xx is ambiguous and is treated like a crash.

**Noise.** A rule has to fire on K consecutive scrapes. Application-level XIDs
are ignored. Losing both DCGM and Redfish is a network problem, not a fault.

**Storms.** A rack power event or a broken exporter makes many hosts look sick
at once, and repairing all of them is worse than the fault. Hence a per-rack
cap, a cooldown, a stop switch, a dry-run mode and a storm guard.

## Design

### Resources

- `GpuHost`: node name, rack, BMC (address, system id, credentials secret),
  DCGM exporter endpoint, GPU count. Status: phase, fault, cycle, attempt,
  evidence, conditions, transition history.
- `RepairAction`: one side effect. Phases Pending, Issuing, Waiting,
  Succeeded, Failed, DryRun. `status.sends` counts requests that may have
  reached the BMC.
- `FleetPolicy` (cluster-scoped, `default`): guards, attempts, and the burn-in
  image and command.

### State machine

```
Healthy   -> Suspect     a rule fired on K consecutive scrapes
Suspect   -> Healthy     evidence cleared before repair started
Suspect   -> Draining    every guard allows it
Draining  -> Repairing   node cordoned and drained
Repairing -> BurnIn      repair action finished
Repairing -> Repairing   action refused, next rung
BurnIn    -> Healthy     Job passed and a scrape after it is clean, uncordoned
BurnIn    -> Repairing   burn-in failed, next rung
Repairing/BurnIn -> Retired   attempts or rungs used up, node stays cordoned
```

### Repair ladder

ResetGPU (`Processor.Reset`), PowerCycle (`ComputerSystem.Reset`
`PowerCycle`), FullPowerCycle (`ComputerSystem.Reset` `FullPowerCycle`), then
Retired. The fault class picks the first rung:

| Fault class | Signal | First rung |
|---|---|---|
| ECCUncorrectable | volatile double-bit ECC > 0 or row remap failed | PowerCycle |
| DriverLoss | fewer GPU series than `spec.gpuCount` while Redfish answers | PowerCycle |
| BusLoss | XID 79 | PowerCycle |
| XID | XID 48, 62, 64, 74, 95, 119, 120, 140 | ResetGPU |
| LinkDown | NVLink CRC errors rising, or a critical NVLink entry in the event log | ResetGPU |
| Thermal | hardware thermal slowdown and temperature over the limit | ResetGPU |
| BMCCritical | `Status.HealthRollup` is Critical with no better explanation | PowerCycle |

### Development endpoints

`hack/devfleet` serves the same Redfish resources and dcgm-exporter metric
names from a scenario file, for kind and CI. The controller has no code path
that knows about it.

## Done means

Level 1:

- `make kind-up && make demo` prints each host's path from first evidence to
  Healthy or Retired.
- A test kills the controller at every write and every BMC call and finds no
  repeated BMC request.
- A kind replay with controller kills ends with every host in the state the
  scenario predicts, and the BMC-side counters match the action records.
- Prometheus metrics, and a Kubernetes event for each step.
- CI runs vet, unit tests and the kind replay.

Level 2: hosts recovered, time to recover, repeated BMC requests and manual
steps, against the scripted runbook, across scenario sets.

Level 3: the at-most-once design compared with the alternatives it rejects.

Level 4: a run on real BMCs, load tests, write-up.

## Decisions

- 2026-12-25: the idempotency key is the `RepairAction` name. The API server's
  uniqueness check is the lock, so there is no extra store.
- 2026-12-25: `FleetPolicy` is a CRD, not flags, so the stop switch works with
  `kubectl` while the controller runs.
- 2026-12-25: exporters are scraped directly. A PromQL source can be added
  behind the same interface.
- 2026-12-26: at-most-once, not at-least-once, for disruptive actions. A
  skipped reset is caught by the burn-in. A repeated one is not caught by
  anything.
- 2026-12-26: the third rung is Redfish `FullPowerCycle`, not a reseat. It is
  the closest standard remote action; reseating needs a person, which is what
  Retired is for. BMCs older than Resource v1.21 refuse it, and the host then
  retires one rung early.
- 2026-12-26: XID classes follow the action column of NVIDIA's XID catalog.
  Codes whose action is RESTART_APP or IGNORE (13, 31, 43, 45, 68, 69, 94) do
  not drain a node. XID 79 skips the GPU reset, since the GPU is off the bus.
- 2026-12-26: both generations of dcgm-exporter names are read
  (`DCGM_FI_DEV_GPU_TEMP` and `DCGM_FI_DEV_GPU_TEMP_CELSIUS`, and so on).
- 2026-12-26: the XID gauge is "last XID seen". NVIDIA's docs do not say
  whether it clears after a reset, so a policy setting restarts the exporter
  pod on the node after a repair. Without it a stale XID fails the
  post-burn-in check, which escalates and never hides a fault.
