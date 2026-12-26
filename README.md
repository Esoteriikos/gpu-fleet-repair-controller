# gpu-fleet-repair-controller

A Kubernetes controller in Go that takes a failing GPU host from fault to
repaired or retired, using Redfish and DCGM, without ever issuing the same
repair twice.

The design, the state machine and the decisions behind them are in
[PLAN.md](PLAN.md).
