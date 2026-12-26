package fleet

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"
)

// Metric names as dcgm-exporter publishes them.
const (
	FieldGPUTemp         = "DCGM_FI_DEV_GPU_TEMP_CELSIUS"
	FieldPowerUsage      = "DCGM_FI_DEV_POWER_USAGE"
	FieldGPUUtil         = "DCGM_FI_DEV_GPU_UTIL"
	FieldXIDErrors       = "DCGM_FI_DEV_XID_ERROR"
	FieldECCSBEVolTotal  = "DCGM_FI_DEV_ECC_SBE_VOL_TOTAL"
	FieldECCDBEVolTotal  = "DCGM_FI_DEV_ECC_DBE_VOL_TOTAL"
	FieldRowRemapFailure = "DCGM_FI_DEV_ROW_REMAP_FAILED"
	FieldThrottleReasons = "DCGM_FI_DEV_CLOCKS_EVENT_REASONS"
	FieldNVLinkCRCErrors = "DCGM_FI_DEV_NVLINK_CRC_DATA_ERROR_TOTAL"
)

// Throttle reason bits, as NVML defines them.
const (
	ThrottleHwSlowdown        = 0x08
	ThrottleHwThermalSlowdown = 0x40
)

// DCGMHandler serves /hosts/{id}/metrics (one host, like a dcgm-exporter
// on that node), the start and verdict calls of the development burn-in, and
// /state with the request counters that tests compare against.
func DCGMHandler(f *Fleet) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /hosts/{id}/metrics", func(w http.ResponseWriter, r *http.Request) {
		s, ok := f.Snapshot(r.PathValue("id"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		var b strings.Builder
		writeHostMetrics(&b, s)
		_, _ = w.Write([]byte(b.String()))
	})
	mux.HandleFunc("POST /hosts/{id}/burnin/start", func(w http.ResponseWriter, r *http.Request) {
		if err := f.BurnInStart(r.PathValue("id")); err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /hosts/{id}/burnin/verdict", func(w http.ResponseWriter, r *http.Request) {
		pass, reasons, err := f.BurnInVerdict(r.PathValue("id"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		writeJSON(w, map[string]any{"pass": pass, "reasons": reasons})
	})
	mux.HandleFunc("GET /state", func(w http.ResponseWriter, r *http.Request) {
		out := map[string]any{"scenario": f.Scenario.Name, "elapsedSeconds": f.Elapsed().Seconds()}
		hosts := map[string]Snapshot{}
		for _, id := range f.IDs() {
			s, _ := f.Snapshot(id)
			hosts[id] = s
		}
		out["hosts"] = hosts
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(out)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("ok")) })
	return mux
}

var fieldHelp = map[string][2]string{
	FieldGPUTemp:         {"gauge", "GPU temperature (in C)."},
	FieldPowerUsage:      {"gauge", "Power draw (in W)."},
	FieldGPUUtil:         {"gauge", "GPU utilization (in %)."},
	FieldXIDErrors:       {"gauge", "Value of the last XID error encountered."},
	FieldECCSBEVolTotal:  {"counter", "Total number of single-bit volatile ECC errors."},
	FieldECCDBEVolTotal:  {"counter", "Total number of double-bit volatile ECC errors."},
	FieldRowRemapFailure: {"gauge", "Whether remapping of rows has failed."},
	FieldThrottleReasons: {"gauge", "Current clock throttle reasons (bitmask of DCGM_CLOCKS_THROTTLE_REASON_*)."},
	FieldNVLinkCRCErrors: {"counter", "Total number of NVLink data CRC errors."},
}

var fieldOrder = []string{FieldGPUTemp, FieldPowerUsage, FieldGPUUtil, FieldXIDErrors, FieldECCSBEVolTotal,
	FieldECCDBEVolTotal, FieldRowRemapFailure, FieldThrottleReasons, FieldNVLinkCRCErrors}

// writeHostMetrics writes one host's series. A host that is powered off or
// has lost its driver emits nothing, which is what dcgm-exporter does when
// NVML cannot see the GPUs.
func writeHostMetrics(b *strings.Builder, s Snapshot) {
	driverLost := s.Power != "On"
	for _, a := range s.Active {
		if a.Kind == FaultDriver {
			driverLost = true
		}
	}
	if driverLost {
		fmt.Fprintf(b, "# host %s: NVML unavailable, no GPU series\n", s.ID)
		return
	}
	for _, f := range fieldOrder {
		fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s %s\n", f, fieldHelp[f][1], f, fieldHelp[f][0])
	}
	elapsed := s.Elapsed.Seconds()
	for g := 0; g < s.GPUs; g++ {
		v := map[string]float64{
			FieldGPUTemp:    44 + 3*math.Sin(elapsed/7+float64(g)),
			FieldPowerUsage: 120 + 20*math.Sin(elapsed/5+float64(g)),
			FieldGPUUtil:    30 + 10*math.Sin(elapsed/3+float64(g)),
		}
		for _, a := range s.Active {
			if a.GPU != g {
				continue
			}
			switch a.Kind {
			case FaultXID:
				v[FieldXIDErrors] = float64(a.Code)
			case FaultECC:
				v[FieldECCDBEVolTotal] = 1 + math.Floor(elapsed/10)
				v[FieldECCSBEVolTotal] = 40 + math.Floor(elapsed)
				v[FieldRowRemapFailure] = 1
			case FaultThermal:
				v[FieldGPUTemp] = 96 + math.Sin(elapsed)
				v[FieldThrottleReasons] = ThrottleHwThermalSlowdown | ThrottleHwSlowdown
				v[FieldGPUUtil] = 5
			case FaultLink:
				v[FieldNVLinkCRCErrors] = math.Floor(elapsed * 3)
			}
		}
		labels := fmt.Sprintf(`gpu="%d",UUID="GPU-%s",device="nvidia%d",hostname="%s",pci_bus_id="00000000:%02X:00.0"`,
			g, gpuUUID(s.ID, g), g, s.Node, 0x10+g*0x10)
		for _, f := range fieldOrder {
			fmt.Fprintf(b, "%s{%s} %s\n", f, labels, formatFloat(v[f]))
		}
	}
}

func formatFloat(v float64) string {
	if v == math.Trunc(v) {
		return fmt.Sprintf("%d", int64(v))
	}
	return fmt.Sprintf("%.3f", v)
}
