# Plan: gpu-fleet-repair-controller

From the roadmap in `Github_Updates/github-roadmap.md`. Standards in `Github_Updates/projects/STANDARDS.md`.

**Key features:** Go Kubernetes controller over Redfish and DCGM faults, burn-in gates, idempotent repair and retirement

**Resume names:** Autonomous GPU Fleet Lab, GPU Burn-In Qualification Harness, Redfish Repair Workflow Simulator

## The question

Can a controller take a failing GPU host from fault to repaired or retired
without human triage, and without ever running the same repair action on the
same host twice, even when the controller restarts mid-repair and the health
signals it reads are noisy?

## The baseline

Alerts plus a runbook executed by hand. A DCGM alert fires, an operator reads
the host, cordons and drains it, resets the GPU or power-cycles the box over
the BMC, waits, runs a burn-in, reads the result, uncordons or files a
replacement ticket. Every step is a manual decision and nothing stops two
operators (or one operator and a retried alert) from power-cycling the same
host twice. For level 2 the baseline is made concrete as `cmd/runbook`: the
same steps scripted the obvious way (alert fires, script runs the steps in
order, no durable record of what already ran), so both sides can be measured
on identical scenarios.

## The hard problem

Idempotent, safe repair actions driven from noisy health signals, with guards
against repair storms.

- **Idempotency.** A repair step must run at most once per host per repair
  cycle, across controller crashes and restarts. The record of "this ran"
  has to be committed before the side effect is treated as done, and the
  side effect itself must be safe to re-check.
- **Noise.** XID codes, ECC counters, throttle reasons and BMC health flap.
  A single bad scrape must not drain a node. A missing scrape could be driver
  loss or could be the exporter restarting.
- **Storms.** A bad metrics pipeline or a rack-level power event can make
  every host look sick at once. Repairing all of them at once is worse than
  the fault. The controller needs a per-rack concurrency cap, cooldowns, a
  fleet-wide stop switch, a dry-run mode, and a guard that refuses to act
  when too much of the fleet turns Suspect in a short window.

## Design (level 1)

Everything runs on a `kind` cluster against simulated hosts. There are no GPUs
or BMCs on the build machine, and the simulation is stated as such everywhere.

### Resources

- `GpuHost` (namespaced): spec has node name, rack, BMC address and Redfish
  system id, DCGM metrics endpoint, expected GPU count. Status has `phase`
  (Healthy, Suspect, Draining, Repairing, BurnIn, Retired), conditions with
  the evidence that moved it, the current repair cycle number, the attempt
  count, and a transition history.
- `RepairAction` (namespaced): one per side effect. Its **name is the
  idempotency key** `<host>-c<cycle>-a<attempt>-<action>`. Creating it twice
  fails with AlreadyExists, so a restarted controller finds the record instead
  of acting again. Spec: host ref, action (Cordon, Drain, ResetGPU,
  PowerCycle, Reseat, BurnIn, Uncordon), attempt. Status: phase (Pending,
  Running, Succeeded, Failed, DryRun), timestamps, outcome message.
- `FleetPolicy` (cluster-scoped, singleton `default`): max concurrent repairs
  per rack, cooldown after recovery, max repair attempts before retirement,
  max fraction of hosts allowed to turn Suspect in a window, `stop`, `dryRun`,
  burn-in duration.

### State machine

```
Healthy -> Suspect        evaluator: rule fires for K consecutive scrapes
Suspect -> Draining       guards allow (rack slot, cooldown, storm, stop, dry-run)
Draining -> Repairing     node cordoned and drained
Repairing -> BurnIn       repair action for this attempt Succeeded
BurnIn -> Healthy         burn-in Job passed, node uncordoned
BurnIn -> Repairing       burn-in failed, attempt+1, next action on the ladder
Repairing -> Retired      attempts exhausted, node stays cordoned
Suspect -> Healthy        evidence clears before repair starts (flap)
```

Repair ladder by attempt: ResetGPU, PowerCycle, Reseat (simulated), then
Retired. The first action is chosen by fault class (XID or thermal start at
ResetGPU, ECC uncorrectable and driver loss at PowerCycle, link down at
Reseat); later attempts escalate along the ladder.

### Health evaluator

Scrapes each host's DCGM endpoint and Redfish system resource every interval.
Rules, each debounced over K consecutive scrapes:

| Fault class | Signal |
|---|---|
| XID | `DCGM_FI_DEV_XID_ERRORS` reports a fatal code (31, 43, 45, 48, 61, 62, 63, 64, 68, 69, 74, 79, 94, 95, 119, 120) |
| ECCUncorrectable | `DCGM_FI_DEV_ECC_DBE_VOL_TOTAL` > 0 or `DCGM_FI_DEV_ROW_REMAP_FAILURE` = 1 |
| Thermal | `DCGM_FI_DEV_CLOCK_THROTTLE_REASONS` has the HW slowdown or HW thermal bit and `DCGM_FI_DEV_GPU_TEMP` above the limit |
| DriverLoss | fewer GPU series than `spec.gpuCount` while Redfish still answers |
| LinkDown | `DCGM_FI_DEV_NVLINK_CRC_DATA_ERROR_COUNT_TOTAL` rising or a Redfish SEL entry for NVLink |
| BMCCritical | Redfish `Status.HealthRollup` = Critical |

If both DCGM and Redfish are unreachable the host gets an `Unreachable`
condition and is not repaired: that is a network or exporter problem, not a
GPU fault. Evidence (metric, value, source, time) is written to
`status.conditions` and `status.evidence`.

### Simulated hosts

`cmd/fleet-sim` serves a Redfish subset (`/redfish/v1/Systems/{id}` with
PowerState and Status, `ComputerSystem.Reset`, `Processors/GPU{n}` with
`Processor.Reset`, `LogServices/SEL/Entries`, and an OEM `Reseat` action that
is explicitly fake) and a DCGM exporter clone (`/hosts/{id}/metrics` in
Prometheus text format with DCGM field names). Both read one in-memory fleet
model driven by a scenario file: hosts, racks, faults with a start time, and
what clears each fault (`reset`, `powercycle`, `reseat`, `never`, or
`flaky` which clears and comes back under burn-in load). The burn-in Job runs
the same binary in `burnin` mode: it loads the host for the configured time
and asks the simulator for a verdict.

### Guards

- Rack cap: hosts in Draining, Repairing or BurnIn per rack never exceed
  `maxConcurrentPerRack`. Others wait in Suspect with a `WaitingForRackSlot`
  condition.
- Cooldown: a host that returned to Healthy is not repaired again until
  `cooldown` has passed; it waits in Suspect.
- Storm guard: if more than `maxSuspectFraction` of hosts turned Suspect in
  the last `suspectWindow`, no new repair starts and a fleet event is
  emitted.
- Stop switch: `FleetPolicy.spec.stop = true` freezes every host where it is.
- Dry run: actions are recorded as `RepairAction` objects with phase DryRun
  and nothing is touched.

### Done means (level 1)

- `make kind-up && make demo` creates a kind cluster, deploys the simulator
  and the controller, applies the scenario hosts, and prints each host's
  path from first evidence to Healthy or Retired.
- A kind-based test replays the scenario and asserts: zero duplicate repair
  actions (also after killing the controller mid-repair), and every host ends
  in the terminal state the scenario predicts.
- Prometheus metrics for transitions and repair durations; a Kubernetes event
  for every step.
- CI runs `go vet`, unit tests and the kind replay test on every push.

### Done means (level 2)

Across scenario sets, in `results/` with the command that made them:
hosts recovered, time to recover, duplicate actions (must be zero) with a
controller restart mid-repair, and manual steps avoided against the runbook
baseline. Limits stated: the mocks are not real BMCs, timing is scenario
timing, and the burn-in is a fake load.

## Levels

1. **Works**: one command runs the smallest honest version end to end.
2. **Measured**: compared with the obvious existing tool, numbers in README.
3. **Hard part**: own design for the difficult piece, with tests.
4. **Proven**: failure and load tests, limits, write-up.

## Decisions

- 2026-12-25: idempotency key is the `RepairAction` object name. The API
  server's uniqueness check is the lock; no extra store.
- 2026-12-25: a third CRD `FleetPolicy` instead of flags, so guards can be
  changed and the stop switch thrown with `kubectl` while the controller runs.
- 2026-12-25: the controller scrapes DCGM endpoints directly instead of
  querying a Prometheus server. One fewer moving part in the demo; the
  evaluator takes a scrape interface so a PromQL source can be added.
- 2026-12-25: no envtest. kube-apiserver is not built for Windows, and the
  build machine is Windows. Unit tests use the fake client; the integration
  test targets whatever cluster `KUBECONFIG` points at (kind locally, kind
  in CI).
- 2026-12-25: Redfish has no standard "reseat". The simulator's OEM `Reseat`
  action is labelled simulated in the API and the README.
