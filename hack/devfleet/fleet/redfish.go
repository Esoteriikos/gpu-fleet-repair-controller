package fleet

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// RedfishHandler serves the DMTF Redfish resources the controller uses:
// ComputerSystem with Reset, Processors with Reset, and the event log.
func RedfishHandler(f *Fleet) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /redfish/v1", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{
			"@odata.id": "/redfish/v1", "@odata.type": "#ServiceRoot.v1_5_0.ServiceRoot",
			"Id": "RootService", "Name": "Development Redfish Service", "RedfishVersion": "1.6.0",
			"Systems": map[string]string{"@odata.id": "/redfish/v1/Systems"},
		})
	})
	mux.HandleFunc("GET /redfish/v1/Systems", func(w http.ResponseWriter, r *http.Request) {
		var members []map[string]string
		for _, id := range f.IDs() {
			members = append(members, map[string]string{"@odata.id": "/redfish/v1/Systems/" + id})
		}
		writeJSON(w, map[string]any{
			"@odata.id": "/redfish/v1/Systems", "@odata.type": "#ComputerSystemCollection.ComputerSystemCollection",
			"Name": "Computer System Collection", "Members@odata.count": len(members), "Members": members,
		})
	})
	mux.HandleFunc("GET /redfish/v1/Systems/{id}", func(w http.ResponseWriter, r *http.Request) {
		s, ok := f.Snapshot(r.PathValue("id"))
		if !ok {
			redfishError(w, 404, "Base.1.0.ResourceMissingAtURI", "no such system")
			return
		}
		base := "/redfish/v1/Systems/" + s.ID
		health, rollup := systemHealth(s)
		writeJSON(w, map[string]any{
			"@odata.id": base, "@odata.type": "#ComputerSystem.v1_13_0.ComputerSystem",
			"Id": s.ID, "Name": s.ID, "SystemType": "Physical", "HostName": s.Node,
			"PowerState": s.Power, "LastResetTime": s.LastReset.UTC().Format(time.RFC3339Nano),
			"Status":      map[string]string{"State": "Enabled", "Health": health, "HealthRollup": rollup},
			"Processors":  map[string]string{"@odata.id": base + "/Processors"},
			"LogServices": map[string]string{"@odata.id": base + "/LogServices"},
			"Actions": map[string]any{
				"#ComputerSystem.Reset": map[string]any{
					"target":                            base + "/Actions/ComputerSystem.Reset",
					"ResetType@Redfish.AllowableValues": []string{"ForceRestart", "PowerCycle", "FullPowerCycle"},
				},
			},
		})
	})
	mux.HandleFunc("POST /redfish/v1/Systems/{id}/Actions/ComputerSystem.Reset", func(w http.ResponseWriter, r *http.Request) {
		var body struct{ ResetType string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			redfishError(w, 400, "Base.1.0.MalformedJSON", err.Error())
			return
		}
		id := r.PathValue("id")
		var err error
		switch body.ResetType {
		case "PowerCycle", "ForceRestart":
			err = f.PowerCycle(id, false)
		case "FullPowerCycle":
			err = f.PowerCycle(id, true)
		default:
			redfishError(w, 400, "Base.1.0.ActionParameterNotSupported", "ResetType "+body.ResetType)
			return
		}
		if err != nil {
			redfishError(w, 404, "Base.1.0.ResourceMissingAtURI", err.Error())
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /redfish/v1/Systems/{id}/Processors", func(w http.ResponseWriter, r *http.Request) {
		s, ok := f.Snapshot(r.PathValue("id"))
		if !ok {
			redfishError(w, 404, "Base.1.0.ResourceMissingAtURI", "no such system")
			return
		}
		base := "/redfish/v1/Systems/" + s.ID + "/Processors"
		var members []map[string]string
		for i := 0; i < s.GPUs; i++ {
			members = append(members, map[string]string{"@odata.id": fmt.Sprintf("%s/GPU%d", base, i)})
		}
		writeJSON(w, map[string]any{"@odata.id": base, "@odata.type": "#ProcessorCollection.ProcessorCollection",
			"Members@odata.count": len(members), "Members": members})
	})
	mux.HandleFunc("GET /redfish/v1/Systems/{id}/Processors/{gpu}", func(w http.ResponseWriter, r *http.Request) {
		s, ok := f.Snapshot(r.PathValue("id"))
		gpu, gerr := gpuIndex(r.PathValue("gpu"))
		if !ok || gerr != nil || gpu >= s.GPUs {
			redfishError(w, 404, "Base.1.0.ResourceMissingAtURI", "no such processor")
			return
		}
		health := "OK"
		for _, a := range s.Active {
			if a.GPU == gpu || a.Kind == FaultDriver {
				health = "Critical"
			}
		}
		base := fmt.Sprintf("/redfish/v1/Systems/%s/Processors/GPU%d", s.ID, gpu)
		writeJSON(w, map[string]any{
			"@odata.id": base, "@odata.type": "#Processor.v1_12_0.Processor",
			"Id": fmt.Sprintf("GPU%d", gpu), "Name": "GPU", "ProcessorType": "GPU", "UUID": gpuUUID(s.ID, gpu),
			"Status": map[string]string{"State": "Enabled", "Health": health},
			"Actions": map[string]any{"#Processor.Reset": map[string]any{
				"target": base + "/Actions/Processor.Reset", "ResetType@Redfish.AllowableValues": []string{"ForceRestart"},
			}},
		})
	})
	mux.HandleFunc("POST /redfish/v1/Systems/{id}/Processors/{gpu}/Actions/Processor.Reset", func(w http.ResponseWriter, r *http.Request) {
		gpu, err := gpuIndex(r.PathValue("gpu"))
		if err != nil {
			redfishError(w, 404, "Base.1.0.ResourceMissingAtURI", err.Error())
			return
		}
		if err := f.ResetGPU(r.PathValue("id"), gpu); err != nil {
			code := 404
			if err == ErrPowerOff {
				code = 409
			}
			redfishError(w, code, "Base.1.0.ResourceInStandby", err.Error())
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /redfish/v1/Systems/{id}/LogServices", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		base := "/redfish/v1/Systems/" + id + "/LogServices"
		writeJSON(w, map[string]any{"@odata.id": base, "Members@odata.count": 1,
			"Members": []map[string]string{{"@odata.id": base + "/SEL"}}})
	})
	mux.HandleFunc("GET /redfish/v1/Systems/{id}/LogServices/SEL", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		base := "/redfish/v1/Systems/" + id + "/LogServices/SEL"
		writeJSON(w, map[string]any{"@odata.id": base, "@odata.type": "#LogService.v1_1_0.LogService", "Id": "SEL",
			"Name": "System Event Log", "Entries": map[string]string{"@odata.id": base + "/Entries"}})
	})
	mux.HandleFunc("GET /redfish/v1/Systems/{id}/LogServices/SEL/Entries", func(w http.ResponseWriter, r *http.Request) {
		s, ok := f.Snapshot(r.PathValue("id"))
		if !ok {
			redfishError(w, 404, "Base.1.0.ResourceMissingAtURI", "no such system")
			return
		}
		base := "/redfish/v1/Systems/" + s.ID + "/LogServices/SEL/Entries"
		members := []map[string]any{}
		for _, e := range s.SEL {
			members = append(members, map[string]any{
				"@odata.id": fmt.Sprintf("%s/%d", base, e.ID), "@odata.type": "#LogEntry.v1_8_0.LogEntry",
				"Id": strconv.Itoa(e.ID), "EntryType": "SEL", "Severity": e.Severity,
				"Created": e.Created.UTC().Format(time.RFC3339), "MessageId": e.MessageID, "Message": e.Message,
			})
		}
		writeJSON(w, map[string]any{"@odata.id": base, "@odata.type": "#LogEntryCollection.LogEntryCollection",
			"Members@odata.count": len(members), "Members": members})
	})
	return mux
}

func systemHealth(s Snapshot) (health, rollup string) {
	health, rollup = "OK", "OK"
	if s.Power != "On" {
		return "OK", "Warning"
	}
	for _, a := range s.Active {
		switch a.Kind {
		case FaultECC, FaultLink, FaultDriver:
			rollup = "Critical"
		case FaultThermal:
			if rollup == "OK" {
				rollup = "Warning"
			}
		}
	}
	return health, rollup
}

// gpuUUID is the same GPU's identity in Redfish and, with a "GPU-" prefix, in
// DCGM.
func gpuUUID(host string, gpu int) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s/%d", host, gpu)))
	return fmt.Sprintf("%x-%x-%x-%x-%x", sum[0:4], sum[4:6], sum[6:8], sum[8:10], sum[10:16])
}

func gpuIndex(s string) (int, error) {
	if !strings.HasPrefix(s, "GPU") {
		return 0, fmt.Errorf("processor %q is not a GPU", s)
	}
	return strconv.Atoi(strings.TrimPrefix(s, "GPU"))
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("OData-Version", "4.0")
	_ = json.NewEncoder(w).Encode(v)
}

func redfishError(w http.ResponseWriter, code int, msgID, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{
		"code": msgID, "message": msg,
		"@Message.ExtendedInfo": []map[string]string{{"MessageId": msgID, "Message": msg}},
	}})
}
