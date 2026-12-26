package evaluator

import (
	"strings"
	"testing"
	"time"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/dcgm"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/redfish"
)

// page is an exporter page with two GPUs and one extra line.
func page(t *testing.T, extra string) *dcgm.Sample {
	t.Helper()
	s, err := dcgm.Parse(strings.NewReader(`DCGM_FI_DEV_POWER_USAGE{gpu="0",UUID="GPU-a"} 100
DCGM_FI_DEV_POWER_USAGE{gpu="1",UUID="GPU-b"} 100
` + extra + "\n"))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func system(rollup string) *redfish.System {
	s := &redfish.System{PowerState: "On"}
	s.Status.HealthRollup = rollup
	return s
}

func TestRules(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name, line string
		want       fleetv1.FaultClass
	}{
		{"nothing", "", ""},
		{"xid, current name", `DCGM_FI_DEV_XID_ERROR{gpu="0"} 119`, fleetv1.FaultXID},
		{"xid, older name", `DCGM_FI_DEV_XID_ERRORS{gpu="0"} 95`, fleetv1.FaultXID},
		{"off the bus", `DCGM_FI_DEV_XID_ERRORS{gpu="0"} 79`, fleetv1.FaultBusLoss},
		{"application xid 13", `DCGM_FI_DEV_XID_ERRORS{gpu="0"} 13`, ""},
		{"application xid 31", `DCGM_FI_DEV_XID_ERRORS{gpu="0"} 31`, ""},
		{"contained ecc xid 94", `DCGM_FI_DEV_XID_ERRORS{gpu="0"} 94`, ""},
		{"double bit ecc", `DCGM_FI_DEV_ECC_DBE_VOL_TOTAL{gpu="1"} 1`, fleetv1.FaultECCUncorrectable},
		{"row remap, current name", `DCGM_FI_DEV_ROW_REMAP_FAILED{gpu="1"} 1`, fleetv1.FaultECCUncorrectable},
		{"row remap, older name", `DCGM_FI_DEV_ROW_REMAP_FAILURE{gpu="1"} 1`, fleetv1.FaultECCUncorrectable},
		{"hot, throttle not exported", `DCGM_FI_DEV_GPU_TEMP{gpu="0"} 95`, fleetv1.FaultThermal},
		{"hot, not throttling", "DCGM_FI_DEV_GPU_TEMP{gpu=\"0\"} 95\nDCGM_FI_DEV_CLOCK_THROTTLE_REASONS{gpu=\"0\"} 4", ""},
		{"hot and throttling", "DCGM_FI_DEV_GPU_TEMP_CELSIUS{gpu=\"0\"} 95\nDCGM_FI_DEV_CLOCKS_EVENT_REASONS{gpu=\"0\"} 64", fleetv1.FaultThermal},
		{"nvlink errors rising", `DCGM_FI_DEV_NVLINK_CRC_DATA_ERROR_TOTAL{gpu="0"} 150`, fleetv1.FaultLinkDown},
		{"nvlink counter restarted, still failing", `DCGM_FI_DEV_NVLINK_CRC_DATA_ERROR_TOTAL{gpu="0"} 60`, fleetv1.FaultLinkDown},
		{"nvlink counter restarted, clean", `DCGM_FI_DEV_NVLINK_CRC_DATA_ERROR_TOTAL{gpu="0"} 0`, ""},
		{"nvlink errors flat", `DCGM_FI_DEV_NVLINK_CRC_DATA_ERROR_TOTAL{gpu="0"} 101`, ""},
	} {
		v := Evaluate(Input{GPUCount: 2, TempLimit: 90, Metrics: page(t, tc.line), System: system("OK"),
			PrevNVLink: map[string]float64{"0": 100}, Now: now})
		if v.Fault != tc.want {
			t.Errorf("%s: %q, want %q (%v)", tc.name, v.Fault, tc.want, v.Evidence)
		}
		if v.Clean() != (tc.want == "") {
			t.Errorf("%s: clean=%t", tc.name, v.Clean())
		}
	}
}

func TestMissingData(t *testing.T) {
	empty, _ := dcgm.Parse(strings.NewReader("# nothing\n"))
	off := system("OK")
	off.PowerState = "Off"
	for _, tc := range []struct {
		name  string
		in    Input
		want  fleetv1.FaultClass
		clean bool
	}{
		{"driver gone", Input{Metrics: empty, System: system("OK")}, fleetv1.FaultDriverLoss, false},
		{"driver gone but BMC silent", Input{Metrics: empty}, "", false},
		{"powered off", Input{Metrics: empty, System: off}, "", false},
		{"both silent", Input{}, "", false},
		{"exporter silent", Input{System: system("OK")}, "", false},
		{"bmc critical only", Input{Metrics: page(t, ""), System: system("Critical")}, fleetv1.FaultBMCCritical, false},
		{"a gpu fault explains bmc critical", Input{Metrics: page(t, `DCGM_FI_DEV_ECC_DBE_VOL_TOTAL{gpu="0"} 2`), System: system("Critical")}, fleetv1.FaultECCUncorrectable, false},
	} {
		tc.in.GPUCount = 2
		tc.in.TempLimit = 90
		if v := Evaluate(tc.in); v.Fault != tc.want || v.Clean() != tc.clean {
			t.Errorf("%s: fault %q clean %t", tc.name, v.Fault, v.Clean())
		}
	}
}

func TestOldLogEntriesAreIgnored(t *testing.T) {
	entry := func(created string) []redfish.LogEntry {
		return []redfish.LogEntry{{ID: "1", Severity: "Critical", Created: created, Message: "NVLink training failure"}}
	}
	since := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	for created, want := range map[string]fleetv1.FaultClass{
		"2026-01-03T00:00:00Z": fleetv1.FaultLinkDown,
		"2026-01-01T00:00:00Z": fleetv1.FaultBMCCritical,
		"garbage":              fleetv1.FaultBMCCritical,
	} {
		v := Evaluate(Input{GPUCount: 2, TempLimit: 90, Metrics: page(t, ""), System: system("Critical"), EventLog: entry(created), LogSince: since})
		if v.Fault != want {
			t.Errorf("%s: %s, want %s", created, v.Fault, want)
		}
	}
}

func TestLadder(t *testing.T) {
	for fault, want := range map[fleetv1.FaultClass]string{
		fleetv1.FaultXID:              "ResetGPU PowerCycle FullPowerCycle",
		fleetv1.FaultBusLoss:          "PowerCycle FullPowerCycle",
		fleetv1.FaultECCUncorrectable: "PowerCycle FullPowerCycle",
	} {
		var got []string
		for n := 1; ; n++ {
			a, ok := Ladder(fault, n)
			if !ok {
				break
			}
			got = append(got, string(a))
		}
		if s := strings.Join(got, " "); s != want {
			t.Errorf("%s: %s, want %s", fault, s, want)
		}
	}
	if _, ok := Ladder(fleetv1.FaultXID, 0); ok {
		t.Error("attempt 0 has an action")
	}
}
