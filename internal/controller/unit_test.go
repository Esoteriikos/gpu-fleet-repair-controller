package controller

import (
	"context"
	"fmt"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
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

func hangingNode(t *testing.T, ready corev1.ConditionStatus, objs ...client.Object) (*RepairActionReconciler, *fleetv1.RepairAction, *fleetv1.GpuHost) {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{fleetv1.AddToScheme, clientgoscheme.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	h := &fleetv1.GpuHost{ObjectMeta: metav1.ObjectMeta{Name: "h", Namespace: "gpu-fleet", UID: "h"}, Spec: fleetv1.GpuHostSpec{NodeName: "n"}}
	ra := &fleetv1.RepairAction{ObjectMeta: metav1.ObjectMeta{Name: "h-c1-a1-x", Namespace: "gpu-fleet", UID: "ra"},
		Spec: fleetv1.RepairActionSpec{HostRef: "h", NodeName: "n"}, Status: fleetv1.RepairActionStatus{Phase: fleetv1.ActionWaiting, StartedAt: &metav1.Time{Time: time.Now()}}}
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n"}, Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: ready}}}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(append(objs, h, ra, n)...).WithStatusSubresource(ra).
		WithIndex(&corev1.Pod{}, PodNodeIndex, PodNode).Build()
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ra), ra); err != nil {
		t.Fatal(err)
	}
	return &RepairActionReconciler{Client: c, Live: c, Recorder: record.NewFakeRecorder(10)}, ra, h
}

// TestDrainOfADeadNode: a pod that no kubelet will ever confirm as gone holds
// up a drain only while the node is up.
func TestDrainOfADeadNode(t *testing.T) {
	for ready, want := range map[corev1.ConditionStatus]fleetv1.ActionPhase{corev1.ConditionTrue: fleetv1.ActionWaiting, corev1.ConditionUnknown: fleetv1.ActionSucceeded} {
		gone := metav1.NewTime(time.Now().Add(-time.Minute))
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "work", DeletionTimestamp: &gone, Finalizers: []string{"x/y"}}, Spec: corev1.PodSpec{NodeName: "n"}}
		r, ra, h := hangingNode(t, ready, pod)
		if _, err := r.drain(context.Background(), ra, h); err != nil {
			t.Fatal(err)
		}
		if ra.Status.Phase != want {
			t.Errorf("node ready=%s: %s, want %s", ready, ra.Status.Phase, want)
		}
	}
}

// TestBurnInOnAHangingNode: Kubernetes sets FailureTarget at the deadline and
// Failed only when the pod has ended.
func TestBurnInOnAHangingNode(t *testing.T) {
	yes := true
	for name, tc := range map[string]struct {
		owner types.UID
		cond  batchv1.JobConditionType
		want  fleetv1.ActionPhase
	}{
		"deadline passed":       {"ra", batchv1.JobFailureTarget, fleetv1.ActionFailed},
		"passed":                {"ra", batchv1.JobComplete, fleetv1.ActionSucceeded},
		"job of a deleted host": {"old", batchv1.JobComplete, fleetv1.ActionWaiting},
	} {
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "h-c1-a1-x", Namespace: "gpu-fleet",
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "fleet.gpu.example.io/v1alpha1", Kind: "RepairAction", Name: "h-c1-a1-x", UID: tc.owner, Controller: &yes}}},
			Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: tc.cond, Status: corev1.ConditionTrue}}}}
		r, ra, h := hangingNode(t, corev1.ConditionTrue, job)
		if _, err := r.burnIn(context.Background(), ra, h, Policy{}); err != nil {
			t.Fatal(err)
		}
		if ra.Status.Phase != tc.want {
			t.Errorf("%s: %s, want %s", name, ra.Status.Phase, tc.want)
		}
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
