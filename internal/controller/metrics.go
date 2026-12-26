package controller

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
)

// Metrics are the controller's own Prometheus series, served on the
// manager's metrics endpoint next to the controller-runtime defaults.
var (
	transitionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gpu_fleet_host_transitions_total",
		Help: "GpuHost state transitions by from, to and reason.",
	}, []string{"from", "to", "reason"})
	actionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gpu_fleet_repair_actions_total",
		Help: "RepairActions that reached a terminal phase, by action and phase.",
	}, []string{"action", "phase"})
	actionDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "gpu_fleet_repair_action_duration_seconds",
		Help:    "Wall time from RepairAction start to finish.",
		Buckets: []float64{1, 2, 5, 10, 20, 30, 60, 120, 300, 600},
	}, []string{"action", "phase"})
	recoveryDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "gpu_fleet_host_recovery_seconds",
		Help:    "Time from a host turning Suspect to returning Healthy.",
		Buckets: []float64{10, 30, 60, 120, 180, 300, 600, 1200},
	})
	guardBlocksTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gpu_fleet_guard_blocks_total",
		Help: "Times a guard kept a Suspect host from starting repair.",
	}, []string{"guard"})
	ambiguousTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gpu_fleet_ambiguous_requests_total",
		Help: "Disruptive actions where it is unknown whether the BMC received the request. They are never sent again.",
	}, []string{"action"})
	scrapeErrorsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gpu_fleet_scrape_errors_total",
		Help: "Failed reads of a host's DCGM or Redfish endpoint.",
	}, []string{"source"})
)

func init() {
	metrics.Registry.MustRegister(transitionsTotal, actionsTotal, actionDuration, recoveryDuration, guardBlocksTotal, ambiguousTotal, scrapeErrorsTotal)
}

// hostsCollector reports gpu_fleet_hosts{phase} from the cache on every
// scrape, so the gauge is right after a restart without replaying history.
type hostsCollector struct {
	c    client.Client
	desc *prometheus.Desc
}

// RegisterHostsGauge adds the live hosts-by-phase gauge.
func RegisterHostsGauge(c client.Client) {
	metrics.Registry.MustRegister(&hostsCollector{c: c,
		desc: prometheus.NewDesc("gpu_fleet_hosts", "GpuHosts by phase.", []string{"phase"}, nil)})
}

func (h *hostsCollector) Describe(ch chan<- *prometheus.Desc) { ch <- h.desc }

func (h *hostsCollector) Collect(ch chan<- prometheus.Metric) {
	var list fleetv1.GpuHostList
	if err := h.c.List(context.Background(), &list); err != nil {
		return
	}
	counts := map[fleetv1.HostPhase]int{fleetv1.PhaseHealthy: 0, fleetv1.PhaseSuspect: 0, fleetv1.PhaseDraining: 0,
		fleetv1.PhaseRepairing: 0, fleetv1.PhaseBurnIn: 0, fleetv1.PhaseRetired: 0}
	for _, host := range list.Items {
		counts[host.Status.Phase]++
	}
	for phase, n := range counts {
		if phase == "" {
			continue
		}
		ch <- prometheus.MustNewConstMetric(h.desc, prometheus.GaugeValue, float64(n), string(phase))
	}
}
