# gpu-fleet-repair-controller

A Kubernetes controller in Go that takes a failing GPU host from fault to
repaired or retired, using Redfish and DCGM, without ever sending the same
repair to the same host twice.
