// Package evaluator turns one scrape of DCGM metrics plus one Redfish read
// into a verdict: which fault class, if any, and the evidence for it.
package evaluator

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/dcgm"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/redfish"
)

// resetXIDs are the codes that need the GPU reset, following the action
// column of NVIDIA's XID catalog. Codes whose action is RESTART_APP or IGNORE
// (13, 31, 43, 45, 68, 69, 94) belong to the workload and are left out.
var resetXIDs = map[int]bool{48: true, 62: true, 64: true, 74: true, 95: true, 119: true, 120: true, 140: true}

// xidOffBus means the GPU no longer answers on PCIe, so it cannot be reset.
const xidOffBus = 79

// Field names, newest dcgm-exporter name first, then the older one.
var (
	fieldXID      = []string{"DCGM_FI_DEV_XID_ERROR", "DCGM_FI_DEV_XID_ERRORS"}
	fieldDBE      = []string{"DCGM_FI_DEV_ECC_DBE_VOL_TOTAL"}
	fieldRemap    = []string{"DCGM_FI_DEV_ROW_REMAP_FAILED", "DCGM_FI_DEV_ROW_REMAP_FAILURE"}
	fieldTemp     = []string{"DCGM_FI_DEV_GPU_TEMP_CELSIUS", "DCGM_FI_DEV_GPU_TEMP"}
	fieldThrottle = []string{"DCGM_FI_DEV_CLOCKS_EVENT_REASONS", "DCGM_FI_DEV_CLOCK_THROTTLE_REASONS"}
	fieldNVLink   = []string{"DCGM_FI_DEV_NVLINK_CRC_ERROR_TOTAL", "DCGM_FI_DEV_NVLINK_CRC_DATA_ERROR_TOTAL",
		"DCGM_FI_DEV_NVLINK_CRC_DATA_ERROR_COUNT_TOTAL"}
)

const (
	// throttleHW is NVML's HW slowdown and HW thermal slowdown bits.
	throttleHW = 0x08 | 0x40
	// nvlinkCRCRise is how many new CRC errors between two scrapes count as a
	// failing link.
	nvlinkCRCRise = 10
)

// severity orders fault classes from most to least specific about what to fix.
var severity = []fleetv1.FaultClass{fleetv1.FaultBusLoss, fleetv1.FaultECCUncorrectable, fleetv1.FaultDriverLoss,
	fleetv1.FaultXID, fleetv1.FaultLinkDown, fleetv1.FaultThermal, fleetv1.FaultBMCCritical}

// Input is everything one evaluation sees. A nil part could not be read.
type Input struct {
	GPUCount  int
	TempLimit float64
	Metrics   *dcgm.Sample
	System    *redfish.System
	EventLog  []redfish.LogEntry
	// LogSince: older event log entries are history, not evidence.
	LogSince time.Time
	// PrevNVLink is the NVLink CRC counter per GPU at the last scrape.
	PrevNVLink map[string]float64
	Now        time.Time
}

// Verdict is the result of one evaluation.
type Verdict struct {
	// Fault is empty when no rule fired.
	Fault    fleetv1.FaultClass
	Evidence []fleetv1.Evidence
	NVLink   map[string]float64
	// Complete is true when both sources were read. Only a complete verdict
	// without a fault proves the host is clean.
	Complete bool
	// Compared is false when a GPU exports NVLink errors but there is no
	// earlier value to compare with.
	Compared bool
}

// Clean reports whether the host was fully observed and no rule fired.
func (v Verdict) Clean() bool { return v.Complete && v.Fault == "" }

func field(g *dcgm.GPU, names []string) (float64, string, bool) {
	for _, n := range names {
		if v, ok := g.Fields[n]; ok {
			return v, n, true
		}
	}
	return 0, names[0], false
}

// Evaluate runs every rule and returns the most specific fault found.
func Evaluate(in Input) Verdict {
	v := Verdict{NVLink: map[string]float64{}, Compared: true}
	poweredOn := in.System == nil || in.System.PowerState == "" || in.System.PowerState == "On"
	v.Complete = in.Metrics != nil && in.System != nil && poweredOn

	found := map[fleetv1.FaultClass]bool{}
	add := func(f fleetv1.FaultClass, e fleetv1.Evidence) {
		found[f] = true
		e.Fault, e.ObservedAt = f, metav1.NewTime(in.Now)
		v.Evidence = append(v.Evidence, e)
	}

	if in.System != nil && in.System.Status.HealthRollup == "Critical" {
		add(fleetv1.FaultBMCCritical, fleetv1.Evidence{Source: "redfish", Metric: "Status.HealthRollup", Value: "Critical"})
	}
	for _, e := range in.EventLog {
		if e.Severity == "Critical" && e.After(in.LogSince) && strings.Contains(strings.ToLower(e.Message), "nvlink") {
			add(fleetv1.FaultLinkDown, fleetv1.Evidence{Source: "redfish", Metric: "EventLog/" + e.ID, Value: e.Message})
		}
	}

	if in.Metrics != nil && poweredOn {
		// With Redfish down as well, missing GPUs may just be a dying network.
		if n := len(in.Metrics.GPUs); n < in.GPUCount && in.System != nil {
			add(fleetv1.FaultDriverLoss, fleetv1.Evidence{Source: "dcgm", Metric: "gpu_count", Value: fmt.Sprintf("%d of %d", n, in.GPUCount)})
		}
		for _, idx := range in.Metrics.Indices() {
			evaluateGPU(in, in.Metrics.GPUs[idx], &v, add)
		}
	}

	for _, f := range severity {
		if found[f] {
			v.Fault = f
			break
		}
	}
	return v
}

func evaluateGPU(in Input, g *dcgm.GPU, v *Verdict, add func(fleetv1.FaultClass, fleetv1.Evidence)) {
	ev := func(metric, value string) fleetv1.Evidence {
		return fleetv1.Evidence{Source: "dcgm", Metric: metric, GPU: g.Index, UUID: g.UUID, Value: value}
	}
	if x, name, ok := field(g, fieldXID); ok {
		switch code := int(x); {
		case code == xidOffBus:
			add(fleetv1.FaultBusLoss, ev(name, strconv.Itoa(code)))
		case resetXIDs[code]:
			add(fleetv1.FaultXID, ev(name, strconv.Itoa(code)))
		}
	}
	for _, names := range [][]string{fieldDBE, fieldRemap} {
		if x, name, _ := field(g, names); x > 0 {
			add(fleetv1.FaultECCUncorrectable, ev(name, strconv.FormatFloat(x, 'f', -1, 64)))
		}
	}
	// The default exporter config has no throttle field. Temperature alone
	// decides then.
	if temp, name, _ := field(g, fieldTemp); temp > in.TempLimit {
		if reasons, _, ok := field(g, fieldThrottle); !ok || int(reasons)&throttleHW != 0 {
			add(fleetv1.FaultThermal, ev(name, fmt.Sprintf("%.0f", temp)))
		}
	}
	if crc, name, ok := field(g, fieldNVLink); ok {
		v.NVLink[g.Index] = crc
		prev, seen := in.PrevNVLink[g.Index]
		if crc < prev {
			prev = 0 // the counter restarted with the GPU
		}
		if !seen {
			v.Compared = false
		} else if crc-prev >= nvlinkCRCRise {
			add(fleetv1.FaultLinkDown, ev(name, fmt.Sprintf("+%.0f", crc-prev)))
		}
	}
}

var ladder = []fleetv1.ActionType{fleetv1.ActionResetGPU, fleetv1.ActionPowerCycle, fleetv1.ActionFullPowerCycle}

// Ladder returns the repair action for a fault class and a 1-based attempt.
// It returns false when no rung is left and the host has to be retired.
func Ladder(fault fleetv1.FaultClass, attempt int) (fleetv1.ActionType, bool) {
	i := attempt - 1
	switch fault {
	case fleetv1.FaultXID, fleetv1.FaultThermal, fleetv1.FaultLinkDown:
	default:
		i++ // a GPU reset cannot help
	}
	if attempt < 1 || i >= len(ladder) {
		return "", false
	}
	return ladder[i], true
}
