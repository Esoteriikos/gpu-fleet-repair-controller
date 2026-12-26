// Package world runs the controller against development endpoints and an
// in-memory API server on a test clock, and can kill it at any step.
package world

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/hack/devfleet/fleet"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/controller"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/dcgm"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/redfish"
)

// NS is the namespace hosts live in.
const NS = "gpu-fleet"

// Clock is test time. Nothing in these tests sleeps.
type Clock struct {
	mu sync.Mutex
	t  time.Time
}

// Now is the test time.
func (c *Clock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }

// Add moves time forward.
func (c *Clock) Add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// World is an API server, a set of hosts with Redfish and DCGM endpoints, and
// a controller that can be killed at any write or BMC request.
type World struct {
	t        testing.TB
	Clock    *Clock
	Fleet    *fleet.Fleet
	API      client.WithWatch
	BMC      *httptest.Server
	Exporter *httptest.Server

	// Resend, when set, replaces the at-most-once rule with another design. It
	// is asked once about every request whose fate is unknown.
	Resend func(*fleetv1.RepairAction) bool
	asked  map[string]bool

	Connect controller.ConnectBMC
	// Client is the controller's view of the API server. It dies with it.
	Client   client.Client
	GPUHosts *controller.GpuHostReconciler
	Actions  *controller.RepairActionReconciler

	// ops counts writes and BMC requests. The controller dies at op KillAt,
	// before or after it takes effect.
	Ops       int
	KillAt    int
	KillAfter bool
	Dead      bool
	// BMCFault, when set, decides what happens to a BMC POST instead.
	BMCFault func(n int, r *http.Request) (deliver bool, err error)
	posts    int
	// BMCDown makes every BMC refuse connections.
	BMCDown bool
	// BMCStatus, when set, is the HTTP status of every BMC answer.
	BMCStatus int
	// OnRead runs before every BMC read.
	OnRead func(*http.Request)
}

// ErrKilled is what a dead controller's calls return.
var ErrKilled = errors.New("controller killed")

func newScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = fleetv1.AddToScheme(s)
	return s
}

// New builds a world for a scenario. edit may change the policy.
func New(t testing.TB, sc *fleet.Scenario, edit func(*fleetv1.FleetPolicySpec)) *World {
	t.Helper()
	if err := sc.Validate(); err != nil {
		t.Fatal(err)
	}
	w := &World{t: t, Clock: &Clock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}}
	w.Fleet = fleet.NewFleet(sc, w.Clock)
	w.BMC = httptest.NewServer(fleet.RedfishHandler(w.Fleet))
	w.Exporter = httptest.NewServer(fleet.DCGMHandler(w.Fleet))
	t.Cleanup(w.BMC.Close)
	t.Cleanup(w.Exporter.Close)

	spec := fleetv1.FleetPolicySpec{RestartSignal: fleetv1.RestartSignalBMC, MaxConcurrentPerRack: 1, MaxRepairAttempts: 3, Strikes: 2, MaxSuspectFraction: "1",
		Cooldown: metav1.Duration{Duration: 30 * time.Second}, BootTimeout: metav1.Duration{Duration: time.Minute},
		ResetSettle: metav1.Duration{Duration: 2 * time.Second}, BurnIn: fleetv1.BurnInSpec{Image: "burn-in"}}
	if edit != nil {
		edit(&spec)
	}
	objs := []client.Object{&fleetv1.FleetPolicy{ObjectMeta: metav1.ObjectMeta{Name: "default"}, Spec: spec}}
	for _, h := range sc.Hosts {
		objs = append(objs,
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: h.Node},
				Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}}},
			&fleetv1.GpuHost{ObjectMeta: metav1.ObjectMeta{Name: h.ID, Namespace: NS, UID: types.UID("uid-" + h.ID), CreationTimestamp: metav1.NewTime(w.Clock.Now())},
				Spec: fleetv1.GpuHostSpec{NodeName: h.Node, Rack: h.Rack, GPUCount: h.GPUs,
					BMC:     fleetv1.BMCSpec{Address: w.BMC.URL, SystemID: h.ID},
					Metrics: fleetv1.MetricsSpec{Endpoint: w.Exporter.URL + "/hosts/" + h.ID + "/metrics"}}})
	}
	w.API = fake.NewClientBuilder().WithScheme(newScheme()).WithObjects(objs...).
		WithStatusSubresource(&fleetv1.GpuHost{}, &fleetv1.RepairAction{}, &fleetv1.FleetPolicy{}, &batchv1.Job{}).
		WithIndex(&corev1.Pod{}, controller.PodNodeIndex, controller.PodNode).Build()
	w.Restart()
	return w
}

// op runs one write or BMC request, or dies there.
func (w *World) op(do func() error) error {
	if w.Dead {
		return ErrKilled
	}
	w.Ops++
	if w.Ops != w.KillAt {
		return do()
	}
	w.Dead = true
	if w.KillAfter {
		_ = do()
	}
	return ErrKilled
}

type transport struct{ w *World }

func (t transport) RoundTrip(r *http.Request) (*http.Response, error) {
	w := t.w
	if w.Dead {
		return nil, ErrKilled
	}
	if w.BMCDown && strings.HasPrefix(r.URL.Path, "/redfish") {
		return nil, &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	}
	if w.BMCStatus != 0 && strings.HasPrefix(r.URL.Path, "/redfish") {
		rec := httptest.NewRecorder()
		rec.WriteHeader(w.BMCStatus)
		return rec.Result(), nil
	}
	if w.OnRead != nil && r.Method == http.MethodGet {
		w.OnRead(r)
	}
	if r.Method != http.MethodPost {
		return http.DefaultTransport.RoundTrip(r)
	}
	if w.BMCFault != nil {
		w.posts++
		deliver, err := w.BMCFault(w.posts, r)
		if !deliver {
			return nil, err
		}
		resp, rerr := http.DefaultTransport.RoundTrip(r)
		if err != nil {
			if rerr == nil {
				resp.Body.Close()
			}
			return nil, err
		}
		return resp, rerr
	}
	var resp *http.Response
	err := w.op(func() (err error) { resp, err = http.DefaultTransport.RoundTrip(r); return err })
	if err != nil && resp != nil {
		resp.Body.Close()
		resp = nil
	}
	return resp, err
}

// Restart brings up a controller with no memory of the previous one.
func (w *World) Restart() {
	w.Dead = false
	c := interceptor.NewClient(w.API, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.CreateOption) error {
			o.SetCreationTimestamp(metav1.NewTime(w.Clock.Now()))
			return w.op(func() error { return c.Create(ctx, o, opts...) })
		},
		Patch: func(ctx context.Context, c client.WithWatch, o client.Object, p client.Patch, opts ...client.PatchOption) error {
			return w.op(func() error { return c.Patch(ctx, o, p, opts...) })
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, o client.Object, opts ...client.SubResourceUpdateOption) error {
			return w.op(func() error { return c.SubResource(sub).Update(ctx, o, opts...) })
		},
	})
	w.Connect = func(_ context.Context, h *fleetv1.GpuHost) (controller.BMC, error) {
		b := redfish.New(h.Spec.BMC.Address, "", "", false)
		hc := *b.HTTP
		hc.Transport = transport{w}
		b.HTTP = &hc
		return b, nil
	}
	rec := record.NewFakeRecorder(10000)
	w.Client = c
	// The in-memory API server answers a read without a name with NotFound. A
	// real one refuses it.
	live := interceptor.NewClient(w.API, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			if key.Name == "" {
				return errors.New("resource name may not be empty")
			}
			return c.Get(ctx, key, o, opts...)
		},
	})
	w.GPUHosts = &controller.GpuHostReconciler{Client: c, Live: live, Recorder: rec, Scraper: dcgm.New(), Connect: w.Connect, ScrapeInterval: 5 * time.Second, Now: w.Clock.Now}
	w.Actions = &controller.RepairActionReconciler{Client: c, Live: live, Recorder: rec, Connect: w.Connect, Now: w.Clock.Now}
}

// ListHosts returns every GpuHost.
func (w *World) ListHosts() []fleetv1.GpuHost {
	var l fleetv1.GpuHostList
	if err := w.API.List(context.Background(), &l); err != nil {
		w.t.Fatal(err)
	}
	return l.Items
}

// ListActions returns every RepairAction.
func (w *World) ListActions() []fleetv1.RepairAction {
	var l fleetv1.RepairActionList
	if err := w.API.List(context.Background(), &l); err != nil {
		w.t.Fatal(err)
	}
	return l.Items
}

// Host returns one GpuHost.
func (w *World) Host(name string) fleetv1.GpuHost {
	for _, h := range w.ListHosts() {
		if h.Name == name {
			return h
		}
	}
	w.t.Fatalf("no host %s", name)
	return fleetv1.GpuHost{}
}

// Tick is one second: every object is reconciled, burn-in Jobs run, and a
// killed controller is replaced.
func (w *World) Tick() {
	ctx := context.Background()
	for _, h := range w.ListHosts() {
		_, err := w.GPUHosts.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(&h)})
		w.check(err)
	}
	for _, a := range w.ListActions() {
		w.askResend(ctx, &a)
		_, err := w.Actions.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(&a)})
		w.check(err)
	}
	w.RunJobs(ctx)
	w.checkRackLimit()
	w.Clock.Add(time.Second)
}

func (w *World) askResend(ctx context.Context, a *fleetv1.RepairAction) {
	unknown := a.Status.Phase == fleetv1.ActionIssuing || (a.Status.Phase == fleetv1.ActionWaiting && a.Status.Ambiguous && a.Spec.Action.Disruptive())
	key := fmt.Sprint(a.Name, a.Status.Sends)
	if w.Resend == nil || !unknown || w.asked[key] {
		return
	}
	if w.asked == nil {
		w.asked = map[string]bool{}
	}
	w.asked[key] = true
	if !w.Resend(a) {
		return
	}
	a.Status.Phase, a.Status.Ambiguous = fleetv1.ActionPending, false
	if err := w.API.Status().Update(ctx, a); err != nil {
		w.t.Fatal(err)
	}
}

func (w *World) check(err error) {
	if w.Dead {
		w.Restart()
		return
	}
	if err != nil {
		w.t.Fatalf("reconcile: %v", err)
	}
}

// RunJobs plays the kubelet for burn-in Jobs.
func (w *World) RunJobs(ctx context.Context) {
	var jobs batchv1.JobList
	if err := w.API.List(ctx, &jobs); err != nil {
		w.t.Fatal(err)
	}
	for i := range jobs.Items {
		j := &jobs.Items[i]
		if len(j.Status.Conditions) > 0 {
			continue
		}
		id := j.Labels[controller.HostLabel]
		if err := w.Fleet.BurnInStart(id); err != nil {
			continue
		}
		pass, _, err := w.Fleet.BurnInVerdict(id)
		if err != nil {
			w.t.Fatal(err)
		}
		kind := batchv1.JobFailed
		if pass {
			kind = batchv1.JobComplete
		}
		j.Status.Conditions = []batchv1.JobCondition{{Type: kind, Status: corev1.ConditionTrue}}
		if err := w.API.Status().Update(ctx, j); err != nil {
			w.t.Fatal(err)
		}
	}
}

func (w *World) checkRackLimit() {
	var fp fleetv1.FleetPolicy
	if err := w.API.Get(context.Background(), types.NamespacedName{Name: "default"}, &fp); err != nil {
		return
	}
	n := map[string]int{}
	for _, h := range w.ListHosts() {
		if controller.UnderRepair(h.Status.Phase) {
			n[h.Spec.Rack]++
		}
	}
	for rack, c := range n {
		if c > fp.Spec.MaxConcurrentPerRack {
			w.t.Fatalf("%s has %d hosts under repair, limit %d", rack, c, fp.Spec.MaxConcurrentPerRack)
		}
	}
}

// Run ticks for a number of seconds.
func (w *World) Run(seconds int) {
	for i := 0; i < seconds; i++ {
		w.Tick()
	}
}

// Settle runs until every host that needs a repair is back or retired, then
// 30 seconds more, so a late repeat would still be seen.
func (w *World) Settle(limit int) {
	for i := 0; i < limit; i++ {
		w.Tick()
		open := 0
		for _, h := range w.Fleet.Scenario.Hosts {
			st := w.Host(h.ID).Status
			if h.NeedsRepair && st.Phase != fleetv1.PhaseRetired && (st.Phase != fleetv1.PhaseHealthy || st.LastHealthyAt == nil) {
				open++
			}
		}
		if open == 0 {
			w.Run(30)
			return
		}
	}
}

// Verify compares what the BMCs received with what the actions recorded.
// This is the claim of the project: no request arrived twice.
func (w *World) Verify() {
	w.t.Helper()
	type key struct {
		host   string
		action fleetv1.ActionType
	}
	asked := map[key]int{}
	for _, a := range w.ListActions() {
		if a.Spec.Action.Disruptive() {
			if a.Status.Sends > 1 {
				w.t.Errorf("%s was sent %d times", a.Name, a.Status.Sends)
			}
			asked[key{a.Spec.HostRef, a.Spec.Action}] += a.Status.Sends
		}
	}
	for _, id := range w.Fleet.IDs() {
		s, _ := w.Fleet.Snapshot(id)
		for action, got := range map[fleetv1.ActionType]int{fleetv1.ActionResetGPU: s.Counters.GPUResets,
			fleetv1.ActionPowerCycle: s.Counters.PowerCycles, fleetv1.ActionFullPowerCycle: s.Counters.FullPowerCycles} {
			if limit := asked[key{id, action}]; got > limit {
				w.t.Errorf("%s: BMC received %d %s request(s), actions account for %d", id, got, action, limit)
			}
		}
	}
}

// Path is the host's phases in order.
func (w *World) Path(name string) string {
	var out []string
	for _, tr := range w.Host(name).Status.History {
		out = append(out, string(tr.To))
	}
	return strings.Join(out, " ")
}

// One is a scenario with a single host.
func One(faults ...fleet.Fault) *fleet.Scenario {
	return &fleet.Scenario{Name: "one", Hosts: []fleet.HostSpec{{ID: "host-01", Node: "node-1", Rack: "rack-a", GPUs: 2, Expect: "Healthy", NeedsRepair: true, Faults: faults}}}
}

// Secs is n seconds in scenario form.
func Secs(n int) fleet.Duration { return fleet.Duration{Duration: time.Duration(n) * time.Second} }
