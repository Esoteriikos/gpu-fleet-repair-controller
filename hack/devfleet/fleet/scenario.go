// Package fleet is an in-memory model of GPU hosts with scripted faults, for
// development and CI. One model backs both the Redfish and the DCGM endpoint,
// so they always agree about a host.
package fleet

import (
	"fmt"
	"os"
	"time"

	"sigs.k8s.io/yaml"
)

// FaultKind is the kind of injected fault.
type FaultKind string

const (
	FaultXID     FaultKind = "xid"
	FaultECC     FaultKind = "ecc"
	FaultThermal FaultKind = "thermal"
	FaultDriver  FaultKind = "driver"
	FaultLink    FaultKind = "link"
)

// ClearsOn says which repair action removes a fault.
type ClearsOn string

const (
	ClearsOnReset          ClearsOn = "reset"          // GPU reset or anything stronger
	ClearsOnPowerCycle     ClearsOn = "powercycle"     // power cycle or full power cycle
	ClearsOnFullPowerCycle ClearsOn = "fullpowercycle" // only a full power cycle
	ClearsNever            ClearsOn = "never"          // nothing: the host has to be retired
)

// Fault is one scripted fault on one host.
type Fault struct {
	Kind FaultKind `json:"kind"`
	// GPU is the GPU index, 0-based. Ignored for driver loss (all GPUs).
	GPU int `json:"gpu"`
	// At is when the fault appears, measured from scenario start.
	At Duration `json:"at"`
	// ClearsOn says which repair removes it.
	ClearsOn ClearsOn `json:"clearsOn"`
	// Code is the XID code for xid faults.
	Code int `json:"code,omitempty"`
	// Transient makes the fault disappear by itself after this long. Used
	// for one-scrape glitches the evaluator must ignore.
	Transient Duration `json:"transient,omitempty"`
	// Returns is how many times the fault comes back under burn-in load
	// after being cleared. 0 means a repair that clears it is final.
	Returns int `json:"returns,omitempty"`
}

// HostSpec describes one host.
type HostSpec struct {
	ID   string `json:"id"`
	Node string `json:"node"`
	Rack string `json:"rack"`
	GPUs int    `json:"gpus"`
	// Expect is the terminal GpuHost phase the scenario predicts: Healthy or Retired.
	Expect string `json:"expect"`
	// NeedsRepair is true when the host is expected to go through a repair.
	NeedsRepair bool `json:"needsRepair,omitempty"`
	// Faults that hit the host, in any order.
	Faults []Fault `json:"faults,omitempty"`
}

// Scenario is the whole script.
type Scenario struct {
	Name        string     `json:"name"`
	Description string     `json:"description,omitempty"`
	Hosts       []HostSpec `json:"hosts"`
	// PowerCycleDuration is how long a host stays off during a power cycle.
	PowerCycleDuration Duration `json:"powerCycleDuration,omitempty"`
	// PowerCycleDelay is how long after answering the BMC acts.
	PowerCycleDelay Duration `json:"powerCycleDelay,omitempty"`
}

// Duration marshals as a Go duration string in YAML/JSON.
type Duration struct{ time.Duration }

// UnmarshalJSON parses "30s" style strings or plain seconds.
func (d *Duration) UnmarshalJSON(b []byte) error {
	s := string(b)
	if len(s) >= 2 && s[0] == '"' {
		s = s[1 : len(s)-1]
	}
	if s == "" || s == "null" {
		d.Duration = 0
		return nil
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		var secs float64
		if _, err2 := fmt.Sscanf(s, "%g", &secs); err2 != nil {
			return fmt.Errorf("bad duration %q: %w", s, err)
		}
		v = time.Duration(secs * float64(time.Second))
	}
	d.Duration = v
	return nil
}

// MarshalJSON writes the duration as a string.
func (d Duration) MarshalJSON() ([]byte, error) {
	return []byte(fmt.Sprintf("%q", d.Duration.String())), nil
}

// LoadScenario reads a YAML scenario file.
func LoadScenario(path string) (*Scenario, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var s Scenario
	if err := yaml.Unmarshal(b, &s); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if err := s.Validate(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &s, nil
}

// Validate checks the scenario is consistent.
func (s *Scenario) Validate() error {
	if len(s.Hosts) == 0 {
		return fmt.Errorf("scenario has no hosts")
	}
	seen := map[string]bool{}
	for _, h := range s.Hosts {
		if h.ID == "" || h.Node == "" {
			return fmt.Errorf("host needs id and node: %+v", h)
		}
		if seen[h.ID] {
			return fmt.Errorf("duplicate host id %s", h.ID)
		}
		seen[h.ID] = true
		if h.GPUs <= 0 {
			return fmt.Errorf("host %s: gpus must be > 0", h.ID)
		}
		if h.Expect != "Healthy" && h.Expect != "Retired" {
			return fmt.Errorf("host %s: expect must be Healthy or Retired", h.ID)
		}
		for _, f := range h.Faults {
			switch f.Kind {
			case FaultXID, FaultECC, FaultThermal, FaultDriver, FaultLink:
			default:
				return fmt.Errorf("host %s: unknown fault kind %q", h.ID, f.Kind)
			}
			switch f.ClearsOn {
			case ClearsOnReset, ClearsOnPowerCycle, ClearsOnFullPowerCycle, ClearsNever:
			default:
				return fmt.Errorf("host %s: unknown clearsOn %q", h.ID, f.ClearsOn)
			}
			if f.GPU < 0 || f.GPU >= h.GPUs {
				return fmt.Errorf("host %s: fault gpu %d out of range", h.ID, f.GPU)
			}
		}
	}
	if s.PowerCycleDuration.Duration == 0 {
		s.PowerCycleDuration.Duration = 3 * time.Second
	}
	return nil
}
