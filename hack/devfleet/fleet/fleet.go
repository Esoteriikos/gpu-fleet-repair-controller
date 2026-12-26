package fleet

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// Clock lets tests drive time.
type Clock interface{ Now() time.Time }

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

// SELEntry is one Redfish system event log record.
type SELEntry struct {
	ID        int       `json:"id"`
	Created   time.Time `json:"created"`
	Severity  string    `json:"severity"`
	MessageID string    `json:"messageId"`
	Message   string    `json:"message"`
}

type powerCycle struct {
	at       time.Time
	strength int
}

type activeFault struct {
	Fault
	since   time.Time
	returns int // how many more times it comes back after being cleared
}

// Host is the live state of one host.
type Host struct {
	Spec HostSpec

	mu        sync.Mutex
	power     string // "On" or "Off"
	cycles    []powerCycle
	powerOnAt time.Time
	lastReset time.Time
	faultAt   time.Time
	active    []*activeFault
	latent    []*activeFault // cleared faults that will come back under load
	pending   []Fault
	sel       []SELEntry
	nextSEL   int

	// Counters the tests read to prove each side effect happened once.
	Counters Counters
}

// Counters count side effects on one host.
type Counters struct {
	GPUResets       int         `json:"gpuResets"`
	ResetsPerGPU    map[int]int `json:"resetsPerGPU,omitempty"`
	PowerCycles     int         `json:"powerCycles"`
	FullPowerCycles int         `json:"fullPowerCycles"`
	// CutBoots counts power cycles that hit a host still coming up.
	CutBoots   int `json:"cutBoots"`
	BurnIns    int `json:"burnIns"`
	BurnInPass int `json:"burnInPass"`
	BurnInFail int `json:"burnInFail"`
}

// GPUResetMax is the largest number of resets any one GPU received.
func (c Counters) GPUResetMax() int {
	m := 0
	for _, n := range c.ResetsPerGPU {
		m = max(m, n)
	}
	return m
}

// Fleet holds every host of a scenario.
type Fleet struct {
	Scenario *Scenario
	clock    Clock
	start    time.Time
	hosts    map[string]*Host
	order    []string
}

// NewFleet builds a fleet from a scenario. Faults start their clocks now.
func NewFleet(s *Scenario, clock Clock) *Fleet {
	if clock == nil {
		clock = realClock{}
	}
	f := &Fleet{Scenario: s, clock: clock, start: clock.Now(), hosts: map[string]*Host{}}
	for _, hs := range f.Scenario.Hosts {
		h := &Host{Spec: hs, power: "On", lastReset: f.start}
		h.pending = append(h.pending, hs.Faults...)
		sort.SliceStable(h.pending, func(i, j int) bool { return h.pending[i].At.Duration < h.pending[j].At.Duration })
		f.hosts[hs.ID] = h
		f.order = append(f.order, hs.ID)
	}
	return f
}

// Restart moves time zero of the scenario to now. Call it before use only.
func (f *Fleet) Restart() { f.start = f.clock.Now() }

// IDs lists host ids in scenario order.
func (f *Fleet) IDs() []string { return append([]string(nil), f.order...) }

// Elapsed is scenario time.
func (f *Fleet) Elapsed() time.Duration { return f.clock.Now().Sub(f.start) }

// tick applies due faults and expiring transients. Called under h.mu.
func (f *Fleet) tick(h *Host) {
	now := f.clock.Now()
	el := now.Sub(f.start)
	for len(h.pending) > 0 && h.pending[0].At.Duration <= el {
		fl := h.pending[0]
		h.pending = h.pending[1:]
		h.activate(fl, now, fl.Returns)
	}
	kept := h.active[:0]
	for _, a := range h.active {
		if a.Transient.Duration > 0 && now.Sub(a.since) >= a.Transient.Duration {
			continue
		}
		kept = append(kept, a)
	}
	h.active = kept
	for len(h.cycles) > 0 && !h.cycles[0].at.After(now) {
		c := h.cycles[0]
		h.cycles = h.cycles[1:]
		if h.power == "Off" && c.at.Before(h.powerOnAt) {
			h.Counters.CutBoots++
		}
		h.power = "Off"
		h.powerOnAt = c.at.Add(f.Scenario.PowerCycleDuration.Duration)
		h.clear(c.strength, -1)
	}
	if h.power == "Off" && now.After(h.powerOnAt) {
		h.power = "On"
		h.lastReset = h.powerOnAt
	}
}

func (h *Host) activate(fl Fault, now time.Time, returns int) {
	if h.faultAt.IsZero() && fl.Transient.Duration == 0 {
		h.faultAt = now
	}
	h.active = append(h.active, &activeFault{Fault: fl, since: now, returns: returns})
	switch fl.Kind {
	case FaultECC:
		h.log(now, "Critical", "DevFleet.1.0.GPUUncorrectableECC", fmt.Sprintf("Uncorrectable ECC error on GPU%d", fl.GPU))
	case FaultLink:
		h.log(now, "Critical", "DevFleet.1.0.NVLinkDown", fmt.Sprintf("NVLink training failure on GPU%d", fl.GPU))
	case FaultThermal:
		h.log(now, "Warning", "DevFleet.1.0.GPUOverTemp", fmt.Sprintf("GPU%d temperature above threshold", fl.GPU))
	}
}

func (h *Host) log(now time.Time, sev, msgID, msg string) {
	h.nextSEL++
	h.sel = append(h.sel, SELEntry{ID: h.nextSEL, Created: now, Severity: sev, MessageID: msgID, Message: msg})
}

// clear removes active faults that the given strength of repair fixes.
// strength: 1 GPU reset, 2 power cycle, 3 full power cycle. Faults with returns left
// move to latent and come back under burn-in load.
func (h *Host) clear(strength int, gpu int) {
	kept := h.active[:0]
	for _, a := range h.active {
		if gpu >= 0 && a.GPU != gpu && a.Kind != FaultDriver {
			kept = append(kept, a)
			continue
		}
		need := map[ClearsOn]int{ClearsOnReset: 1, ClearsOnPowerCycle: 2, ClearsOnFullPowerCycle: 3, ClearsNever: 99}[a.ClearsOn]
		if strength >= need {
			if a.returns > 0 {
				a.returns--
				h.latent = append(h.latent, a)
			}
			continue
		}
		kept = append(kept, a)
	}
	h.active = kept
}

// ResetGPU performs a Redfish Processor.Reset on one GPU.
func (f *Fleet) ResetGPU(id string, gpu int) error {
	h, ok := f.hosts[id]
	if !ok {
		return ErrNotFound
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	f.tick(h)
	if h.power != "On" {
		return ErrPowerOff
	}
	h.Counters.GPUResets++
	per := map[int]int{gpu: 1} // a new map, since snapshots share the old one
	for g, n := range h.Counters.ResetsPerGPU {
		per[g] += n
	}
	h.Counters.ResetsPerGPU = per
	h.clear(1, gpu)
	return nil
}

// PowerCycle turns the host off for PowerCycleDuration, then on again. A full
// cycle also clears faults that survive a normal one.
func (f *Fleet) PowerCycle(id string, full bool) error {
	h, ok := f.hosts[id]
	if !ok {
		return ErrNotFound
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	f.tick(h)
	strength := 2
	if full {
		strength = 3
		h.Counters.FullPowerCycles++
	} else {
		h.Counters.PowerCycles++
	}
	h.cycles = append(h.cycles, powerCycle{at: f.clock.Now().Add(f.Scenario.PowerCycleDelay.Duration), strength: strength})
	f.tick(h)
	return nil
}

// BurnInStart marks the host under load. Latent faults come back now.
func (f *Fleet) BurnInStart(id string) error {
	h, ok := f.hosts[id]
	if !ok {
		return ErrNotFound
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	f.tick(h)
	if h.power != "On" {
		return ErrPowerOff
	}
	h.Counters.BurnIns++
	now := f.clock.Now()
	for _, l := range h.latent {
		h.activate(l.Fault, now, l.returns)
	}
	h.latent = nil
	return nil
}

// BurnInVerdict ends the load and says whether the host is clean.
func (f *Fleet) BurnInVerdict(id string) (bool, []string, error) {
	h, ok := f.hosts[id]
	if !ok {
		return false, nil, ErrNotFound
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	f.tick(h)
	var reasons []string
	for _, a := range h.active {
		reasons = append(reasons, fmt.Sprintf("%s on GPU%d", a.Kind, a.GPU))
	}
	if h.power != "On" {
		reasons = append(reasons, "power off")
	}
	if len(reasons) == 0 {
		h.Counters.BurnInPass++
		return true, nil, nil
	}
	h.Counters.BurnInFail++
	return false, reasons, nil
}

// Snapshot is a read-only view of a host.
type Snapshot struct {
	ID        string
	Node      string
	Rack      string
	GPUs      int
	Power     string
	Active    []Fault
	SEL       []SELEntry
	LastReset time.Time
	// FaultAt is when the first lasting fault began.
	FaultAt  time.Time
	Counters Counters
	Elapsed  time.Duration
}

// Snapshot returns the host state after applying due faults.
func (f *Fleet) Snapshot(id string) (Snapshot, bool) {
	h, ok := f.hosts[id]
	if !ok {
		return Snapshot{}, false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	f.tick(h)
	s := Snapshot{ID: h.Spec.ID, Node: h.Spec.Node, Rack: h.Spec.Rack, GPUs: h.Spec.GPUs, Power: h.power,
		Counters: h.Counters, Elapsed: f.Elapsed(), LastReset: h.lastReset, FaultAt: h.faultAt}
	for _, a := range h.active {
		s.Active = append(s.Active, a.Fault)
	}
	s.SEL = append(s.SEL, h.sel...)
	return s, true
}

// Errors returned by fleet actions.
var (
	ErrNotFound = fmt.Errorf("host not found")
	ErrPowerOff = fmt.Errorf("host is powered off")
)
