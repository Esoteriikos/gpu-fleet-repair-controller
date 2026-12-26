package controller_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/hack/devfleet/fleet"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/test/world"
)

// TestScenarios replays every scenario file and checks the predicted end of
// each host.
func TestScenarios(t *testing.T) {
	files, _ := filepath.Glob("../../hack/devfleet/scenarios/*.yaml")
	if len(files) == 0 {
		t.Fatal("no scenarios")
	}
	for _, f := range files {
		t.Run(filepath.Base(f), func(t *testing.T) {
			sc, err := fleet.LoadScenario(f)
			if err != nil {
				t.Fatal(err)
			}
			w := world.New(t, sc, nil)
			w.Run(400)
			w.Verify()
			for _, h := range sc.Hosts {
				got := w.Host(h.ID)
				if string(got.Status.Phase) != h.Expect {
					t.Errorf("%s ended %s, want %s: %s", h.ID, got.Status.Phase, h.Expect, w.Path(h.ID))
				}
				var n corev1.Node
				if err := w.API.Get(context.Background(), types.NamespacedName{Name: h.Node}, &n); err != nil {
					t.Fatal(err)
				}
				if n.Spec.Unschedulable != (h.Expect == "Retired") {
					t.Errorf("%s: node cordoned=%t", h.ID, n.Spec.Unschedulable)
				}
				if len(h.Faults) == 0 && len(got.Status.History) != 1 {
					t.Errorf("%s has no fault but moved: %s", h.ID, w.Path(h.ID))
				}
			}
		})
	}
}

func fleetOf(n, racks, at int) *fleet.Scenario {
	sc := &fleet.Scenario{Name: "many"}
	for i := 0; i < n; i++ {
		sc.Hosts = append(sc.Hosts, fleet.HostSpec{ID: fmt.Sprintf("host-%02d", i), Node: fmt.Sprintf("node-%02d", i),
			Rack: fmt.Sprintf("rack-%d", i%racks), GPUs: 1, Expect: "Healthy",
			Faults: []fleet.Fault{{Kind: fleet.FaultXID, Code: 119, At: world.Secs(at), ClearsOn: fleet.ClearsOnReset}}})
	}
	return sc
}

func policy(t *testing.T, w *world.World, edit func(*fleetv1.FleetPolicySpec)) {
	t.Helper()
	var fp fleetv1.FleetPolicy
	if err := w.API.Get(context.Background(), types.NamespacedName{Name: "default"}, &fp); err != nil {
		t.Fatal(err)
	}
	edit(&fp.Spec)
	if err := w.API.Update(context.Background(), &fp); err != nil {
		t.Fatal(err)
	}
}

func waiting(w *world.World, host string) string {
	h := w.Host(host)
	c := meta.FindStatusCondition(h.Status.Conditions, fleetv1.ConditionWaiting)
	if c == nil || c.Status != metav1.ConditionTrue {
		return ""
	}
	return c.Reason
}

// TestRackLimit: all hosts of two racks fail at once. tick() fails the test
// whenever a rack is over its limit; here all must still recover.
func TestRackLimit(t *testing.T) {
	w := world.New(t, fleetOf(8, 2, 2), nil)
	w.Run(300)
	w.Verify()
	for _, h := range w.ListHosts() {
		if h.Status.Phase != fleetv1.PhaseHealthy || h.Status.LastHealthyAt == nil {
			t.Errorf("%s: %s", h.Name, w.Path(h.Name))
		}
	}
}

func TestStormGuardStopsRepairs(t *testing.T) {
	w := world.New(t, fleetOf(6, 6, 2), func(p *fleetv1.FleetPolicySpec) {
		p.MaxSuspectFraction = "0.5"
		p.SuspectWindow = metav1.Duration{Duration: time.Hour}
	})
	w.Run(120)
	held := 0
	for _, h := range w.ListHosts() {
		if waiting(w, h.Name) == "Storm" {
			held++
		}
	}
	if held == 0 {
		t.Error("every host failed at once and no repair was held back")
	}
	var fp fleetv1.FleetPolicy
	if err := w.API.Get(context.Background(), types.NamespacedName{Name: "default"}, &fp); err != nil || !fp.Status.StormActive {
		t.Errorf("storm not reported: %+v %v", fp.Status, err)
	}
}

func disruptive(w *world.World) int {
	n := 0
	for _, id := range w.Fleet.IDs() {
		s, _ := w.Fleet.Snapshot(id)
		n += s.Counters.GPUResets + s.Counters.PowerCycles + s.Counters.FullPowerCycles
	}
	return n
}

func TestStopFreezesMidRepair(t *testing.T) {
	w := world.New(t, ladderScenario(), nil)
	for i := 0; w.Host("host-01").Status.Phase != fleetv1.PhaseDraining; i++ {
		if i > 60 {
			t.Fatal("never started draining")
		}
		w.Tick()
	}
	policy(t, w, func(p *fleetv1.FleetPolicySpec) { p.Stop = true })
	w.Run(60)
	if n := disruptive(w); n != 0 {
		t.Fatalf("%d request(s) sent while stopped", n)
	}
	policy(t, w, func(p *fleetv1.FleetPolicySpec) { p.Stop = false })
	w.Run(ladderSeconds)
	if p := w.Host("host-01").Status.Phase; p != fleetv1.PhaseHealthy {
		t.Errorf("did not resume: %s", w.Path("host-01"))
	}
	w.Verify()
}

func TestNoPolicyMeansNoRepair(t *testing.T) {
	w := world.New(t, ladderScenario(), nil)
	if err := w.API.Delete(context.Background(), &fleetv1.FleetPolicy{ObjectMeta: metav1.ObjectMeta{Name: "default"}}); err != nil {
		t.Fatal(err)
	}
	w.Run(60)
	if p := w.Host("host-01").Status.Phase; p != fleetv1.PhaseSuspect || disruptive(w) != 0 {
		t.Errorf("phase %s, %d requests", p, disruptive(w))
	}
}

func TestDryRunThenReal(t *testing.T) {
	w := world.New(t, world.One(fleet.Fault{Kind: fleet.FaultXID, Code: 119, At: world.Secs(2), ClearsOn: fleet.ClearsOnReset}),
		func(p *fleetv1.FleetPolicySpec) { p.DryRun = true })
	w.Run(60)
	acts := w.ListActions()
	if len(acts) != 1 || acts[0].Status.Phase != fleetv1.ActionDryRun || disruptive(w) != 0 {
		t.Fatalf("dry run: %d actions, %d requests", len(acts), disruptive(w))
	}
	policy(t, w, func(p *fleetv1.FleetPolicySpec) { p.DryRun = false })
	w.Run(120)
	if p := w.Host("host-01").Status.Phase; p != fleetv1.PhaseHealthy || disruptive(w) != 1 {
		t.Errorf("after dry run: %s, %d requests", w.Path("host-01"), disruptive(w))
	}
}

func TestCooldown(t *testing.T) {
	w := world.New(t, world.One(
		fleet.Fault{Kind: fleet.FaultXID, Code: 119, At: world.Secs(2), ClearsOn: fleet.ClearsOnReset},
		fleet.Fault{Kind: fleet.FaultXID, Code: 119, At: world.Secs(80), ClearsOn: fleet.ClearsOnReset},
	), func(p *fleetv1.FleetPolicySpec) { p.Cooldown = metav1.Duration{Duration: 5 * time.Minute} })
	w.Run(150)
	if g := waiting(w, "host-01"); g != "Cooldown" {
		t.Fatalf("waiting on %q, path %s", g, w.Path("host-01"))
	}
	w.Run(300)
	if h := w.Host("host-01"); h.Status.Phase != fleetv1.PhaseHealthy || h.Status.Cycle != 2 {
		t.Errorf("cycle %d: %s", h.Status.Cycle, w.Path("host-01"))
	}
	w.Verify()
}

// TestUnreachableIsNotAFault: with both endpoints gone nothing is repaired.
func TestUnreachableIsNotAFault(t *testing.T) {
	w := world.New(t, world.One(), nil)
	w.Run(10)
	w.BMC.Close()
	w.Exporter.Close()
	w.Run(60)
	h := w.Host("host-01")
	c := meta.FindStatusCondition(h.Status.Conditions, fleetv1.ConditionObservable)
	if h.Status.Phase != fleetv1.PhaseHealthy || c == nil || c.Reason != "Unreachable" {
		t.Errorf("phase %s, condition %+v", h.Status.Phase, c)
	}
}

// TestOperatorCordonSurvives: a node someone else cordoned stays cordoned.
func TestOperatorCordonSurvives(t *testing.T) {
	w := world.New(t, world.One(fleet.Fault{Kind: fleet.FaultXID, Code: 119, At: world.Secs(2), ClearsOn: fleet.ClearsOnReset}), nil)
	ctx := context.Background()
	var n corev1.Node
	key := types.NamespacedName{Name: "node-1"}
	if err := w.API.Get(ctx, key, &n); err != nil {
		t.Fatal(err)
	}
	n.Spec.Unschedulable = true
	if err := w.API.Update(ctx, &n); err != nil {
		t.Fatal(err)
	}
	w.Run(120)
	if err := w.API.Get(ctx, key, &n); err != nil {
		t.Fatal(err)
	}
	if h := w.Host("host-01"); h.Status.LastHealthyAt == nil || !n.Spec.Unschedulable {
		t.Errorf("recovered=%t cordoned=%t", h.Status.LastHealthyAt != nil, n.Spec.Unschedulable)
	}
}

// TestBMCOutage: without a BMC no repair starts, and an outage in the middle
// of a repair is waited out and uses up no attempt.
func TestBMCOutage(t *testing.T) {
	w := world.New(t, world.One(fleet.Fault{Kind: fleet.FaultXID, Code: 119, At: world.Secs(20), ClearsOn: fleet.ClearsOnReset}), nil)
	w.Run(10)
	w.BMCDown = true
	w.Run(60)
	if p, g := w.Host("host-01").Status.Phase, waiting(w, "host-01"); p != fleetv1.PhaseSuspect || g != "BMCUnreachable" {
		t.Fatalf("%s waiting on %q", p, g)
	}
	w.BMCDown = false
	for i := 0; w.Host("host-01").Status.Phase != fleetv1.PhaseDraining; i++ {
		if i > 400 {
			t.Fatalf("repair never started: %s", w.Path("host-01"))
		}
		w.Tick()
	}
	w.BMCDown = true
	w.Run(40)
	if n := disruptive(w); n != 0 {
		t.Fatalf("%d requests while the BMC was away", n)
	}
	w.BMCDown = false
	w.Settle(200)
	if h := w.Host("host-01"); h.Status.Phase != fleetv1.PhaseHealthy || disruptive(w) != 1 {
		t.Errorf("%s with %d requests: %s", h.Status.Phase, disruptive(w), w.Path("host-01"))
	}
	w.Verify()
}
