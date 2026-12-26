// Package e2e replays a scenario on a running cluster; see the Makefile
// targets "e2e" and "measure".
//
//	FLEET_SCENARIO    scenario name
//	FLEET_METHOD      controller (default) or runbook
//	FLEET_KILL_EVERY  kill the method's pod at this interval
//	FLEET_REPEAT      number of replays
//	FLEET_OUT         write measurements to this JSON file
package e2e

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/hack/devfleet/fleet"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/hack/runbook/steps"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/report"
)

const ns = "gpu-fleet"

// Measurement is one replay as seen from outside: node state and the BMC-side
// counters. It does not trust either method's own records.
type Measurement struct {
	Scenario  string `json:"scenario"`
	Method    string `json:"method"`
	KillEvery string `json:"killEvery"`
	Kills     int    `json:"kills"`
	Hosts     []Host `json:"hosts"`
	// Repeated counts resets and power cycles a BMC received again for the
	// same GPU or host.
	Repeated int `json:"repeatedRequests"`
}

// Host is one faulty host.
type Host struct {
	Name     string `json:"name"`
	Expected string `json:"expected"`
	// End is Healthy, Retired or Open when the replay ran out of time.
	End string `json:"end"`
	// Seconds from the start of the fault to the end.
	Seconds float64 `json:"seconds"`
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func TestReplay(t *testing.T) {
	name := os.Getenv("FLEET_SCENARIO")
	if name == "" {
		t.Skip("set FLEET_SCENARIO and run against a cluster; see make e2e")
	}
	sc, err := fleet.LoadScenario("../../hack/devfleet/scenarios/" + name + ".yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := ctrl.GetConfig()
	if err != nil {
		t.Fatal(err)
	}
	if err := fleetv1.AddToScheme(clientgoscheme.Scheme); err != nil {
		t.Fatal(err)
	}
	c, err := client.New(cfg, client.Options{Scheme: clientgoscheme.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	r := &replay{sc: sc, method: env("FLEET_METHOD", "controller"), kube: kubernetes.NewForConfigOrDie(cfg), c: c}
	n, err := strconv.Atoi(env("FLEET_REPEAT", "1"))
	if err != nil {
		t.Fatal(err)
	}
	var all []Measurement
	for i := 1; i <= n; i++ {
		t.Run(strconv.Itoa(i), func(t *testing.T) { all = append(all, r.run(t)) })
	}
	if out := os.Getenv("FLEET_OUT"); out != "" {
		b, _ := json.MarshalIndent(all, "", "  ")
		if err := os.WriteFile(out, append(b, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

type replay struct {
	sc     *fleet.Scenario
	method string
	kube   kubernetes.Interface
	c      client.Client
}

func (r *replay) run(t *testing.T) Measurement {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "../../hack/start-scenario.sh", r.sc.Name, r.method)
	cmd.WaitDelay = time.Second
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("start-scenario: %v\n%s", err, out)
	}
	m := Measurement{Scenario: r.sc.Name, Method: r.method, KillEvery: os.Getenv("FLEET_KILL_EVERY")}

	killCtx, stopKilling := context.WithCancel(ctx)
	kills := make(chan int, 1)
	go func() { kills <- r.killLoop(killCtx) }()
	ends := r.watch(ctx, t)
	stopKilling()
	m.Kills = <-kills

	// A late second request would arrive about now.
	time.Sleep(10 * time.Second)
	state := r.state(t)
	for _, h := range r.sc.Hosts {
		k := state[h.ID].Counters
		for _, n := range []int{k.GPUResetMax(), k.PowerCycles, k.FullPowerCycles} {
			m.Repeated += max(n-1, 0)
		}
		if !h.NeedsRepair {
			if k.GPUResets+k.PowerCycles+k.FullPowerCycles > 0 {
				t.Errorf("%s had no fault and was repaired", h.ID)
			}
			continue
		}
		e, done := ends[h.ID]
		if !done {
			e = Host{End: "Open"}
		}
		e.Name, e.Expected = h.ID, h.Expect
		m.Hosts = append(m.Hosts, e)
	}
	t.Logf("%+v", m)
	if m.KillEvery != "" && m.Kills == 0 && os.Getenv("FLEET_OUT") == "" {
		t.Error("nothing was killed")
	}
	if r.method == "controller" {
		r.checkController(t, m, state)
	}
	return m
}

// checkController holds the controller to the scenario and compares its own
// records with what the BMCs received.
func (r *replay) checkController(t *testing.T, m Measurement, state map[string]fleet.Snapshot) {
	rep, err := report.Collect(context.Background(), r.c, ns)
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	rep.Print(&b)
	t.Logf("\n%s", b.String())
	for _, h := range m.Hosts {
		if h.End != h.Expected {
			t.Errorf("%s ended %s, expected %s", h.Name, h.End, h.Expected)
		}
	}
	if m.Repeated != 0 || len(rep.Repeated) != 0 {
		t.Errorf("repeated requests: %d at the BMC, %v in the records", m.Repeated, rep.Repeated)
	}
	for _, h := range rep.Hosts {
		k := state[h.Name].Counters
		got := k.GPUResets + k.PowerCycles + k.FullPowerCycles
		// A request whose fate is unknown may have arrived or not. Nothing
		// else may differ.
		if got > h.Requests || got < h.Requests-h.Ambiguous {
			t.Errorf("%s: BMC received %d request(s), recorded %d of which %d unknown", h.Name, got, h.Requests, h.Ambiguous)
		}
	}
}

// watch looks once a second until every faulty host has reached an end.
func (r *replay) watch(ctx context.Context, t *testing.T) map[string]Host {
	ends := map[string]Host{}
	open := 0
	for _, h := range r.sc.Hosts {
		if h.NeedsRepair {
			open++
		}
	}
	for len(ends) < open {
		select {
		case <-ctx.Done():
			return ends
		case <-time.After(time.Second):
		}
		nodes, err := r.kube.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		if err != nil {
			continue
		}
		byName := map[string]corev1.Node{}
		for _, n := range nodes.Items {
			byName[n.Name] = n
		}
		state := r.state(t)
		for _, h := range r.sc.Hosts {
			s, n := state[h.ID], byName[h.Node]
			if _, done := ends[h.ID]; done || !h.NeedsRepair || s.FaultAt.IsZero() {
				continue
			}
			end := ""
			switch {
			case !n.Spec.Unschedulable && len(s.Active) == 0 && s.Power == "On":
				end = "Healthy"
			case n.Labels[steps.TicketLabel] != "" || r.retired(ctx, h.ID):
				end = "Retired"
			default:
				continue
			}
			ends[h.ID] = Host{End: end, Seconds: time.Since(s.FaultAt).Round(time.Second).Seconds()}
		}
	}
	return ends
}

func (r *replay) retired(ctx context.Context, name string) bool {
	var h fleetv1.GpuHost
	err := r.c.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &h)
	return err == nil && h.Status.Phase == fleetv1.PhaseRetired
}

func (r *replay) state(t *testing.T) map[string]fleet.Snapshot {
	raw, err := r.kube.CoreV1().RESTClient().Get().Namespace(ns).Resource("services").Name("devfleet:9400").
		SubResource("proxy").Suffix("state").DoRaw(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var state struct {
		Hosts map[string]fleet.Snapshot `json:"hosts"`
	}
	if err := json.Unmarshal(raw, &state); err != nil {
		t.Fatal(err)
	}
	return state.Hosts
}

// killLoop deletes the method's pod without grace, which the kubelet turns
// into SIGKILL, and lets the Deployment start a new one.
func (r *replay) killLoop(ctx context.Context) int {
	every, err := time.ParseDuration(os.Getenv("FLEET_KILL_EVERY"))
	if err != nil {
		return 0
	}
	n := 0
	for {
		select {
		case <-ctx.Done():
			return n
		case <-time.After(every):
		}
		pods, err := r.kube.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: "app=" + map[string]string{"controller": "gpu-fleet-repair-controller", "runbook": "runbook"}[r.method]})
		if err != nil {
			continue
		}
		for _, p := range pods.Items {
			if p.Status.Phase == corev1.PodRunning && p.DeletionTimestamp == nil {
				zero := int64(0)
				if err := r.kube.CoreV1().Pods(ns).Delete(ctx, p.Name, metav1.DeleteOptions{GracePeriodSeconds: &zero}); err == nil {
					n++
				}
			}
		}
	}
}
