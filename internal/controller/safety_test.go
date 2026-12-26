package controller_test

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/hack/devfleet/fleet"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/test/world"
)

func xid(code int, clears fleet.ClearsOn) *fleet.Scenario {
	return world.One(fleet.Fault{Kind: fleet.FaultXID, Code: code, At: world.Secs(3), ClearsOn: clears})
}

func until(t *testing.T, w *world.World, what string, ok func() bool) {
	t.Helper()
	for i := 0; i < 300; i++ {
		if ok() {
			return
		}
		w.Tick()
	}
	t.Fatalf("never happened: %s (%s)", what, w.Path("host-01"))
}

// inFlight finds the disruptive action whose request was sent and is not done.
func inFlight(w *world.World) *fleetv1.RepairAction {
	for _, a := range w.ListActions() {
		if a.Spec.Action.Disruptive() && a.Status.Phase == fleetv1.ActionWaiting {
			return &a
		}
	}
	return nil
}

func node(t *testing.T, w *world.World) *corev1.Node {
	t.Helper()
	var n corev1.Node
	if err := w.API.Get(context.Background(), types.NamespacedName{Name: "node-1"}, &n); err != nil {
		t.Fatal(err)
	}
	return &n
}

// TestStopDuringPreparation: the switch is thrown while the controller reads
// the BMC, just before it would send.
func TestStopDuringPreparation(t *testing.T) {
	w := world.New(t, xid(119, fleet.ClearsOnReset), nil)
	w.OnRead = func(r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/Processors") {
			w.OnRead = nil
			policy(t, w, func(p *fleetv1.FleetPolicySpec) { p.Stop = true })
		}
	}
	w.Run(100)
	if w.OnRead != nil {
		t.Fatal("the repair never got as far as reading the GPUs")
	}
	if n := disruptive(w); n != 0 {
		t.Errorf("%d request(s) sent after stop", n)
	}
}

// TestBootIDDecidesThatAHostIsBack: a BMC that reports power and a new reset
// time says nothing about the operating system.
func TestBootIDDecidesThatAHostIsBack(t *testing.T) {
	w := world.New(t, xid(79, fleet.ClearsOnPowerCycle), func(p *fleetv1.FleetPolicySpec) {
		p.RestartSignal = fleetv1.RestartSignalNodeBootID
		p.BootTimeout = metav1.Duration{Duration: 20 * time.Minute}
	})
	until(t, w, "power cycle sent", func() bool { return inFlight(w) != nil })
	w.Run(120)
	if inFlight(w) == nil {
		t.Fatalf("counted as restarted before the node booted: %s", w.Path("host-01"))
	}
	n := node(t, w)
	n.Status.NodeInfo.BootID = "second-boot"
	if err := w.API.Status().Update(context.Background(), n); err != nil {
		t.Fatal(err)
	}
	w.Settle(100)
	if p := w.Host("host-01").Status.Phase; p != fleetv1.PhaseHealthy || disruptive(w) != 1 {
		t.Errorf("%s after %d request(s): %s", p, disruptive(w), w.Path("host-01"))
	}
}

// TestOldMarkDoesNotLiftAnOperatorsCordon: the node still carries the mark of
// an earlier repair when an operator cordons it.
func TestOldMarkDoesNotLiftAnOperatorsCordon(t *testing.T) {
	w := world.New(t, xid(119, fleet.ClearsOnReset), nil)
	n := node(t, w)
	n.Spec.Unschedulable = true
	n.Annotations = map[string]string{"fleet.gpu.example.io/cordoned-by": "an-earlier-host/1"}
	if err := w.API.Update(context.Background(), n); err != nil {
		t.Fatal(err)
	}
	w.Settle(200)
	if w.Host("host-01").Status.LastHealthyAt == nil || !node(t, w).Spec.Unschedulable {
		t.Errorf("cordoned=%t, %s", node(t, w).Spec.Unschedulable, w.Path("host-01"))
	}
}

// TestTwoHostsForOneServer: neither is repaired until the mistake is fixed.
func TestTwoHostsForOneServer(t *testing.T) {
	w := world.New(t, xid(79, fleet.ClearsOnPowerCycle), nil)
	h := w.Host("host-01")
	twin := &fleetv1.GpuHost{ObjectMeta: metav1.ObjectMeta{Name: "twin", Namespace: world.NS, UID: "twin"}, Spec: h.Spec}
	twin.Spec.Rack = "another-rack"
	if err := w.API.Create(context.Background(), twin); err != nil {
		t.Fatal(err)
	}
	w.Run(100)
	if g := waiting(w, "host-01"); g != "DuplicateHost" || disruptive(w) != 0 {
		t.Errorf("waiting on %q, %d request(s)", g, disruptive(w))
	}
}

// TestDeletedHostWaitsForItsRequest: the record of a request in flight, and
// the rack slot, outlive a kubectl delete.
func TestDeletedHostWaitsForItsRequest(t *testing.T) {
	w := world.New(t, xid(79, fleet.ClearsOnPowerCycle), nil)
	until(t, w, "power cycle sent", func() bool { return inFlight(w) != nil })
	h := w.Host("host-01")
	ctx := context.Background()
	if err := w.API.Delete(ctx, &h); err != nil {
		t.Fatal(err)
	}
	w.Tick()
	if len(w.ListHosts()) != 1 {
		t.Fatal("gone while the server was restarting")
	}
	w.Run(60)
	key := types.NamespacedName{Namespace: world.NS, Name: "host-01"}
	if err := w.API.Get(ctx, key, &fleetv1.GpuHost{}); !apierrors.IsNotFound(err) {
		t.Errorf("still there: %v", err)
	}
	if n := disruptive(w); n != 1 {
		t.Errorf("%d requests", n)
	}
}

// TestRetiredHostCanBeDeleted: deleting the GpuHost is how a replaced server
// comes back, and it has to work from the moment the host is retired.
func TestRetiredHostCanBeDeleted(t *testing.T) {
	w := world.New(t, xid(79, fleet.ClearsNever), nil)
	until(t, w, "retired", func() bool { return w.Host("host-01").Status.Phase == fleetv1.PhaseRetired })
	h := w.Host("host-01")
	if err := w.API.Delete(context.Background(), &h); err != nil {
		t.Fatal(err)
	}
	w.Run(5)
	if n := len(w.ListHosts()); n != 0 {
		t.Errorf("still there, finalizers %v", w.Host("host-01").Finalizers)
	}
}

// TestDeletedRecordIsNotSentAgain: someone deletes the RepairAction of a power
// cycle in flight. Nobody knows any more what was sent, so nothing is.
func TestDeletedRecordIsNotSentAgain(t *testing.T) {
	w := world.New(t, xid(79, fleet.ClearsOnPowerCycle), nil)
	until(t, w, "power cycle sent", func() bool { return inFlight(w) != nil })
	if err := w.API.Delete(context.Background(), inFlight(w)); err != nil {
		t.Fatal(err)
	}
	w.Run(100)
	if p := w.Host("host-01").Status.Phase; p != fleetv1.PhaseRetired || disruptive(w) != 1 {
		t.Errorf("%s after %d request(s): %s", p, disruptive(w), w.Path("host-01"))
	}
}

// TestBusyBMCUsesNoAttempt: 503 and 401 answers are waited out.
func TestBusyBMCUsesNoAttempt(t *testing.T) {
	for _, status := range []int{503, 401} {
		w := world.New(t, xid(119, fleet.ClearsOnReset), nil)
		until(t, w, "draining", func() bool { return w.Host("host-01").Status.Phase == fleetv1.PhaseDraining })
		w.BMCStatus = status
		w.Run(45)
		w.BMCStatus = 0
		w.Settle(200)
		if h := w.Host("host-01"); h.Status.Phase != fleetv1.PhaseHealthy || disruptive(w) != 1 {
			t.Errorf("%d: %s after %d request(s): %s", status, h.Status.Phase, disruptive(w), w.Path("host-01"))
		}
	}
}
