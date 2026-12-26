package controller_test

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync/atomic"
	"testing"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/hack/devfleet/fleet"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/test/world"
)

// ladderScenario climbs every rung: the fault survives the GPU reset and the
// power cycle, and a full power cycle clears it.
func ladderScenario() *fleet.Scenario {
	return world.One(fleet.Fault{Kind: fleet.FaultXID, GPU: 1, Code: 119, At: world.Secs(3), ClearsOn: fleet.ClearsOnFullPowerCycle})
}

const ladderSeconds = 420

// TestKilledAtEveryStep kills the controller at each write and each BMC
// request of a full repair, once just before it takes effect and once just
// after, and starts a new one. No request may reach the BMC twice.
func TestKilledAtEveryStep(t *testing.T) {
	base := world.New(t, ladderScenario(), nil)
	base.Settle(ladderSeconds)
	if got := base.Host("host-01").Status.Phase; got != fleetv1.PhaseHealthy {
		t.Fatalf("undisturbed run ended %s: %s", got, base.Path("host-01"))
	}
	base.Verify()
	t.Logf("%d steps, path %s", base.Ops, base.Path("host-01"))

	var ambiguous atomic.Int32
	t.Cleanup(func() {
		if ambiguous.Load() == 0 {
			t.Error("no kill landed between sending and recording, so the hard case was not tested")
		}
	})
	for step := 1; step <= base.Ops; step++ {
		for _, after := range []bool{false, true} {
			t.Run(fmt.Sprintf("step%d/after=%t", step, after), func(t *testing.T) {
				t.Parallel()
				w := world.New(t, ladderScenario(), nil)
				w.KillAt, w.KillAfter = step, after
				w.Settle(ladderSeconds)
				w.Verify()
				for _, a := range w.ListActions() {
					if a.Status.Ambiguous {
						ambiguous.Add(1)
					}
				}
				// Losing the request for the last rung retires the host, which
				// is safe. Anything else must recover.
				h := w.Host("host-01")
				if h.Status.Phase != fleetv1.PhaseHealthy && h.Status.Phase != fleetv1.PhaseRetired {
					t.Errorf("stuck in %s: %s", h.Status.Phase, w.Path("host-01"))
				}
			})
		}
	}
}

// TestBMCFailures checks what each kind of failed request does.
func TestBMCFailures(t *testing.T) {
	timeout := errors.New("timeout awaiting response headers")
	refused := &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	for name, tc := range map[string]struct {
		deliver   bool
		err       error
		resets    int
		ambiguous bool
		refusals  int
	}{
		"answer lost after delivery": {deliver: true, err: timeout, resets: 1, ambiguous: true},
		"request lost on the way":    {deliver: false, err: timeout, resets: 0, ambiguous: true},
		"connection refused":         {deliver: false, err: refused, resets: 1, refusals: 1},
	} {
		t.Run(name, func(t *testing.T) {
			w := world.New(t, world.One(fleet.Fault{Kind: fleet.FaultXID, Code: 119, At: world.Secs(3), ClearsOn: fleet.ClearsOnReset}), nil)
			w.BMCFault = func(n int, _ *http.Request) (bool, error) {
				if n == 1 {
					return tc.deliver, tc.err
				}
				return true, nil
			}
			w.Run(200)
			w.Verify()
			s, _ := w.Fleet.Snapshot("host-01")
			if s.Counters.GPUResets != tc.resets {
				t.Errorf("BMC saw %d resets, want %d", s.Counters.GPUResets, tc.resets)
			}
			for _, a := range w.ListActions() {
				if a.Spec.Action == fleetv1.ActionResetGPU && (a.Status.Ambiguous != tc.ambiguous || a.Status.Refusals != tc.refusals) {
					t.Errorf("ambiguous=%t refusals=%d, want %t and %d", a.Status.Ambiguous, a.Status.Refusals, tc.ambiguous, tc.refusals)
				}
			}
			if p := w.Host("host-01").Status.Phase; p != fleetv1.PhaseHealthy {
				t.Errorf("ended %s: %s", p, w.Path("host-01"))
			}
		})
	}
}
