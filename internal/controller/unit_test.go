package controller

import (
	"context"
	"fmt"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/redfish"
)

// TestActionOfDeletedHostIsNotReused: a re-created GpuHost must not mistake
// the old host's finished actions for its own.
func TestActionOfDeletedHostIsNotReused(t *testing.T) {
	yes := true
	scheme := runtime.NewScheme()
	if err := fleetv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	old := &fleetv1.RepairAction{ObjectMeta: metav1.ObjectMeta{Name: "host-01-c1-a0-cordon", Namespace: "gpu-fleet",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "fleet.gpu.example.io/v1alpha1", Kind: "GpuHost", Name: "host-01", UID: "old", Controller: &yes}}}}
	h := &fleetv1.GpuHost{ObjectMeta: metav1.ObjectMeta{Name: "host-01", Namespace: "gpu-fleet", UID: "new"}}
	h.Status.Cycle = 1
	r := &GpuHostReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(old, h).Build()}
	if _, err := r.ensureAction(context.Background(), &step{host: h, now: time.Now()}, fleetv1.ActionCordon, 0); err != errStaleAction {
		t.Errorf("got %v", err)
	}
}

func TestResetTargets(t *testing.T) {
	host := func(ev ...fleetv1.Evidence) *fleetv1.GpuHost {
		h := &fleetv1.GpuHost{}
		h.Status.Fault = fleetv1.FaultXID
		h.Status.Evidence = ev
		return h
	}
	ev := func(gpu, uuid string) fleetv1.Evidence {
		return fleetv1.Evidence{Fault: fleetv1.FaultXID, GPU: gpu, UUID: uuid}
	}
	// The baseboard numbers GPUs differently from the driver.
	gpus := []redfish.GPU{{ID: "GPU_SXM_1", UUID: "AAAA"}, {ID: "GPU_SXM_2", UUID: "bbbb"}}
	for name, tc := range map[string]struct {
		host *fleetv1.GpuHost
		gpus []redfish.GPU
		want string
	}{
		"uuid wins over position":   {host(ev("0", "GPU-bbbb")), gpus, "[GPU_SXM_2]"},
		"position without uuid":     {host(ev("1", "GPU-x")), []redfish.GPU{{ID: "A"}, {ID: "B"}}, "[B]"},
		"no gpu named means all":    {host(), gpus, "[GPU_SXM_1 GPU_SXM_2]"},
		"same gpu only once":        {host(ev("0", "GPU-aaaa"), ev("0", "GPU-aaaa")), gpus, "[GPU_SXM_1]"},
		"index the BMC has not got": {host(ev("7", "")), gpus, "error"},
	} {
		got, err := resetTargets(tc.host, tc.gpus)
		s := fmt.Sprint(got)
		if err != nil {
			s = "error"
		}
		if s != tc.want {
			t.Errorf("%s: %s, want %s (%v)", name, s, tc.want, err)
		}
	}
}
