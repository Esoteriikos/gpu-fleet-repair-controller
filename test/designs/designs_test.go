// Package designs compares the at-most-once rule with the designs it was
// chosen over. Every method is interrupted at every write and every BMC
// request, once before it takes effect and once after.
package designs

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/hack/devfleet/fleet"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/hack/runbook/steps"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/dcgm"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/test/world"
)

const limit = 420 // seconds of test time per run

// Row sums one method over one scenario.
type Row struct {
	Scenario string `json:"scenario"`
	Method   string `json:"method"`
	// BMCDelay is how long after answering a BMC acts on a power cycle.
	BMCDelay string `json:"bmcDelay"`
	Runs     int    `json:"interruptedRuns"`
	Hosts    int    `json:"hosts"`
	// RepeatedRequests counts resets and power cycles a BMC received again
	// for the same GPU or host in one incident.
	RepeatedRequests int `json:"repeatedRequests"`
	RunsWithRepeat   int `json:"runsWithRepeatedRequest"`
	// CutBoots counts power cycles that hit a host still coming up.
	CutBoots         int `json:"bootsCutByASecondPowerCycle"`
	AsPredicted      int `json:"hostsInPredictedEnd"`
	RetiredTooEarly  int `json:"repairableHostsRetired"`
	LeftOutOfService int `json:"healthyHostsLeftCordoned"`
	StillFaulty      int `json:"faultyHostsInService"`
	// UndisturbedSteps is how many commands a person types without any
	// interruption. Zero for the controller.
	UndisturbedSteps int `json:"manualStepsUndisturbed"`
}

type method struct {
	name   string
	resend func(*world.World) func(*fleetv1.RepairAction) bool // nil: at most once
	play   func(*world.World) int
	delays []int // seconds; 2 when empty
}

func controllerRun(w *world.World) int { w.Settle(limit); return 0 }

func runbookRun(w *world.World) int {
	total := 0
	start := func() *steps.Runbook {
		return &steps.Runbook{Client: w.Client, Scraper: dcgm.New(), Connect: w.Connect,
			Log: func(string, ...any) {},
			Sleep: func(d time.Duration) {
				for ; d > 0; d -= time.Second {
					w.Clock.Add(time.Second)
					w.RunJobs(context.Background())
				}
			}}
	}
	r := start()
	for w.Fleet.Elapsed() < limit*time.Second {
		if err := r.Pass(context.Background()); err != nil {
			if !w.Dead {
				panic(err)
			}
			total += r.Steps
			w.Restart()
			r = start() // whoever takes over knows nothing of the first try
		}
		w.Clock.Add(5 * time.Second)
	}
	return total + r.Steps
}

var methods = []method{
	{name: "at most once", play: controllerRun},
	{name: "send again after a restart", play: controllerRun,
		resend: func(*world.World) func(*fleetv1.RepairAction) bool {
			return func(*fleetv1.RepairAction) bool { return true }
		}},
	{name: "ask the BMC, then send again", play: controllerRun, resend: askBMC, delays: []int{0, 2}},
	{name: "scripted runbook", play: runbookRun},
}

// askBMC sends again unless the BMC shows the first request at work. A power
// cycle shows in PowerState and LastResetTime. Redfish has no property that
// shows a past GPU reset.
func askBMC(w *world.World) func(*fleetv1.RepairAction) bool {
	return func(a *fleetv1.RepairAction) bool {
		if a.Spec.Action == fleetv1.ActionResetGPU {
			return true
		}
		h := w.Host(a.Spec.HostRef)
		bmc, err := w.Connect(context.Background(), &h)
		if err != nil {
			return false
		}
		sys, err := bmc.GetSystem(context.Background(), h.Spec.BMC.SystemID)
		return err == nil && sys.PowerState == "On" && sys.LastResetTime == a.Status.LastResetBefore
	}
}

func (r *Row) add(t testing.TB, w *world.World) {
	repeated := 0
	for _, h := range w.Fleet.Scenario.Hosts {
		s, _ := w.Fleet.Snapshot(h.ID)
		// Every host has one incident, so each rung is due at most once.
		for _, n := range []int{s.Counters.GPUResetMax(), s.Counters.PowerCycles, s.Counters.FullPowerCycles} {
			repeated += max(n-1, 0)
		}
		r.CutBoots += s.Counters.CutBoots
		var node corev1.Node
		if err := w.API.Get(context.Background(), types.NamespacedName{Name: h.Node}, &node); err != nil {
			t.Fatal(err)
		}
		// Hosts without a repair in the script may show application XIDs,
		// which are not faults.
		faulty := h.NeedsRepair && len(s.Active) > 0
		out := node.Spec.Unschedulable
		r.Hosts++
		switch {
		case out == (h.Expect == "Retired") && !(faulty && !out):
			r.AsPredicted++
		case out && faulty:
			r.RetiredTooEarly++
		case out:
			r.LeftOutOfService++
		default:
			r.StillFaulty++
		}
	}
	r.RepeatedRequests += repeated
	if repeated > 0 {
		r.RunsWithRepeat++
	}
}

type testCase struct {
	method
	delay int
}

// cases lists the chosen design alone, or all of them when measuring.
func cases(all bool) []testCase {
	var out []testCase
	for i, m := range methods {
		if i > 0 && !all {
			break
		}
		if len(m.delays) == 0 {
			m.delays = []int{2}
		}
		for _, d := range m.delays {
			out = append(out, testCase{m, d})
		}
	}
	return out
}

// TestDesigns fails if the controller ever repeats a request. The other rows
// are measurements, taken when DESIGNS_OUT names a file for them.
func TestDesigns(t *testing.T) {
	files, _ := filepath.Glob("../../hack/devfleet/scenarios/*.yaml")
	if len(files) == 0 {
		t.Fatal("no scenarios")
	}
	var rows []*Row
	for _, f := range files {
		for _, c := range cases(os.Getenv("DESIGNS_OUT") != "") {
			m := c.method
			row := &Row{Scenario: strings.TrimSuffix(filepath.Base(f), ".yaml"), Method: m.name, BMCDelay: fmt.Sprintf("%ds", c.delay)}
			rows = append(rows, row)
			play := func(t testing.TB, at int, after bool) (*world.World, int) {
				sc, err := fleet.LoadScenario(f)
				if err != nil {
					t.Fatal(err)
				}
				sc.PowerCycleDelay = world.Secs(c.delay)
				w := world.New(t, sc, nil)
				if m.resend != nil {
					w.Resend = m.resend(w)
				}
				w.KillAt, w.KillAfter = at, after
				return w, m.play(w)
			}
			undisturbed, typed := play(t, 0, false)
			row.UndisturbedSteps = typed
			var mu sync.Mutex
			t.Run(row.Scenario+"/"+strings.ReplaceAll(m.name, " ", "-")+"/"+row.BMCDelay, func(t *testing.T) {
				for at := 1; at <= undisturbed.Ops; at++ {
					for _, after := range []bool{false, true} {
						t.Run(fmt.Sprintf("%d/after=%t", at, after), func(t *testing.T) {
							t.Parallel()
							w, _ := play(t, at, after)
							mu.Lock()
							defer mu.Unlock()
							row.Runs++
							row.add(t, w)
						})
					}
				}
			})
			t.Logf("%+v", *row)
			if m.name == "at most once" && (row.RepeatedRequests > 0 || row.LeftOutOfService > 0 || row.StillFaulty > 0) {
				t.Errorf("%+v", *row)
			}
		}
	}
	if out := os.Getenv("DESIGNS_OUT"); out != "" {
		b, _ := json.MarshalIndent(map[string]any{
			"environment": "development endpoints (hack/devfleet) in one process, in-memory API server, test clock",
			"method":      "one run per write or BMC request and side (before, after)",
			"rows":        rows}, "", "  ")
		if err := os.WriteFile(out, append(b, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}
