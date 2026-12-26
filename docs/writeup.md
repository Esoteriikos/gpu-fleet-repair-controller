# Repairing GPU hosts without repeating a repair

## The question

A GPU host fails. Someone cordons and drains it, resets the GPU or power
cycles the box through its BMC, runs a burn-in, and puts it back or orders a
replacement. Can a controller do all of this, and never send the same reset or
power cycle to the same host twice, even when the controller itself dies in the
middle?

The second half is the hard one. Cordoning a node twice changes nothing. A
second power cycle can land while the host is still booting from the first.
Redfish requests carry no idempotency token, so a controller that dies after
sending a request and before recording it cannot find out from the protocol
whether the BMC acted.

## The design

**One object per action.** Every step is a `RepairAction` named
`<host>-c<cycle>-a<attempt>-<action>`. The name is the idempotency key, and the
API server's uniqueness check is the lock. A restarted controller computes the
same name and finds the earlier object.

**Written before sent.** A disruptive action moves `Pending -> Issuing` in an
optimistic-lock write. Only the reconcile that won that write sends the
request. From there:

| What happened | Next phase | Sent again? |
|---|---|---|
| BMC accepted | Waiting | no |
| Connection refused, bad certificate, 3xx or 4xx | Pending | yes, it provably did nothing |
| The stop switch was thrown while preparing | Pending | when the switch is released |
| Timeout, dropped connection, 5xx | Waiting, marked ambiguous | no |
| Controller found the action already in Issuing | Waiting, marked ambiguous | no |

**The burn-in decides.** An ambiguous request is treated as sent. The host then
has to pass a burn-in Job and a clean read of DCGM and Redfish before it is
uncordoned. If the request had been lost, the fault is still there, the
burn-in fails, and the host moves to the next, stronger repair.

**A restart has to be seen.** After a power cycle the host counts as back when
it is powered on, its node is Ready, and the node reports a new boot id. Power
comes back minutes before the operating system does, and a dead node stays
Ready until its lease runs out. Only the kubelet of the new boot can report a
new boot id. On kind, where every node shares the machine's boot id, the
policy accepts the BMC's `LastResetTime` instead.

**Records outlive a delete.** A `GpuHost` with a request in flight has a
finalizer, so its record and its rack slot stay until the request has run its
course. If the `RepairAction` of a request in flight is deleted by hand, nobody
knows what the BMC was asked to do, and the host is retired without another
request.

**Which repair first.** The ladder is GPU reset, power cycle, full power
cycle, retire. XIDs follow the action column of NVIDIA's catalog. Codes that
belong to the application (13, 31, 43, 45, 68, 69, 94) never drain a node. XID
79 means the GPU has left the bus, so the ladder starts at the power cycle.

**Guards.** Repairs per rack, cooldown, consecutive scrapes, a storm guard,
stop, and dry run live in one `FleetPolicy` object. The rack limit is checked
against a live list under a lock that is held until the new state is stored.
A cached list can miss a repair that began a moment ago.

## What was rejected

- **Send again after a restart.** The usual controller pattern, and right for
  idempotent calls.
- **Ask the BMC first, then send again if nothing shows.** A power cycle shows
  in `PowerState` and `LastResetTime`, but only once the BMC has acted, and a
  BMC answers before it acts. A past GPU reset has no Redfish property at all.
- **Search the BMC event log.** Message ids differ by vendor, clocks drift, and
  logs are cleared.
- **A reseat step.** It needs a person and has no Redfish action. A full power
  cycle is the nearest remote one.

All four were interrupted at every write and every BMC request of every repair
in both scenarios, once before it took effect and once after:

| Design | BMC acts after | Interrupted runs | Repeated requests | Boots cut by a second power cycle | Healthy hosts left cordoned | Repairable hosts retired |
|---|---|---|---|---|---|---|
| at most once | 2s | 522 | 0 | 0 | 0 of 2088 | 2 of 2088 |
| send again after a restart | 2s | 522 | 20 | 14 | 0 of 2088 | 0 of 2088 |
| ask the BMC, then send again | 0s | 522 | 6 | 0 | 0 of 2088 | 0 of 2088 |
| ask the BMC, then send again | 2s | 522 | 20 | 14 | 0 of 2088 | 0 of 2088 |
| scripted runbook | 2s | 64 | 22 | 0 | 22 of 256 | 0 of 256 |

"BMC acts after" is the time between the BMC's answer and the power going off.
Asking first repeats GPU resets even when that time is zero, because nothing in
Redfish shows a past GPU reset. "Repairable hosts retired" counts requests lost
on the last rung of the ladder.

Command: `make designs`. File: [`results/designs.json`](../results/designs.json).
Environment: the development endpoints in `hack/devfleet` and an in-memory API
server on a test clock.

## Against a scripted runbook, on kind

The baseline in `hack/runbook` reads the same signals and climbs the same
ladder, one host after another, and keeps its place in memory. An observer
outside both watches the nodes and counts what each BMC received. Killed means
SIGKILL to the pod, which Kubernetes then starts again. A replay ends when every
host has reached an end or after five minutes.

| Method | Replays | Kills | Repairable hosts back in service | Median time from fault, hosts that came back | Repeated BMC requests |
|---|---|---|---|---|---|
| controller | 6 | 0 | 15 of 15 | 38 s | 0 |
| controller, killed every 20s | 6 | 17 | 15 of 15 | 41 s | 0 |
| controller, killed every 60s | 6 | 3 | 15 of 15 | 39 s | 0 |
| runbook | 6 | 0 | 15 of 15 | 60 s | 0 |
| runbook, killed every 20s | 6 | 84 | 6 of 15 | 69 s | 61 |
| runbook, killed every 60s | 6 | 3 | 15 of 15 | 52 s | 3 |

Command: `make measure METHOD=controller KILL_EVERY=20s`. Files:
[`results/kind/`](../results/kind). Environment: five-node kind cluster with
the development endpoints in `hack/devfleet`, whose power cycles take 3 seconds
and whose burn-in takes 5. GitHub `ubuntu-24.04` runner with 4 CPUs, commit `4554538`, [run 51958499610](https://github.com/Esoteriikos/gpu-fleet-repair-controller/actions/runs/51958499610).

## With many hosts

The real manager with 32 workers and a 15 second scrape interval against a real
kube-apiserver and etcd. Racks have 20 hosts, and one host per rack may be under
repair. Detection needs two scrapes in a row.

| Case | Hosts | Faulty | BMCs hung | Median detection | 99th percentile | Recovered | Requests sent | Repeated | CPU |
|---|---|---|---|---|---|---|---|---|---|
| fleet | 1000 | 52 | 0 | 14.6 s | 15.0 s | 52 | 52 | 0 | 0.11 cores |
| fleet | 200 | 8 | 0 | 14.2 s | 14.2 s | 8 | 8 | 0 | 0.02 cores |
| fleet | 2000 | 91 | 0 | 14.5 s | 15.0 s | 91 | 91 | 0 | 0.35 cores |
| hung-bmc | 500 | 23 | 100 | 14.5 s | 14.5 s | 23 | 23 | 0 | 0.05 cores |
| storm | 500 | 303 | 0 | 14.7 s | 15.0 s | 0 | 0 | 0 | 0.11 cores |

"storm" fails 60% of the fleet within a second. The guard is set to 20%, so
sending nothing is the right answer. "hung-bmc" has BMCs that accept a
connection and never answer. CPU covers the controller and the development
endpoints together.

Command: `make load LOAD_CASE=storm LOAD_HOSTS=500`. Files:
[`results/load/`](../results/load). GitHub `ubuntu-24.04` runner with 4 CPUs, commit `4554538`, [run 51958499610](https://github.com/Esoteriikos/gpu-fleet-repair-controller/actions/runs/51958499610).

This test changed the design in two places. The rows measured before those
changes are in
[`results/load/first-version.json`](../results/load/first-version.json).

- **A silent BMC is left alone for a while.** A BMC that accepts a connection and
  never answers held a worker for the full timeout. With 100 of 500 BMCs in
  that state, median detection went from 14 to 29 seconds and none of the 23
  faulty hosts was repaired in the measured window. Reads now time out after 5
  seconds, and a BMC that does not answer is retried with a growing pause of up
  to 5 minutes, while its DCGM metrics are still read.
- **A storm is seen before the first repair.** Hosts are scraped at different moments, so
  when 303 of 500 failed together, two repairs had started before the guard
  could count the rest. A host now waits one scrape interval between Suspect
  and repair. That adds 15 seconds to every repair.

## What the tests cover

- The controller is killed before and after every write and every BMC request
  of a repair that climbs the whole ladder.
- As a check of the test itself, the at-most-once rule was replaced with
  "send again". The test then failed at each of the three requests and nowhere
  else.
  Switching off five of the safety checks made exactly their five tests fail.
- Stop is thrown between the last BMC read and the request, a host is described
  twice, a record is deleted in flight, a node hangs during its drain and
  during its burn-in, and a BMC answers 401 and 503.
- On kind, the controller pod gets SIGKILL every 20 seconds during a replay.
  What the BMCs received is compared with what the controller recorded.
- CI replays both scenarios on kind for every change. The in-memory API client
  used in unit tests does not apply CRD validation, and a real API server does.
