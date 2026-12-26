//go:build linux

// Package load runs the real manager with many hosts against a real
// kube-apiserver and etcd (envtest) and the development endpoints. Nodes are
// plain objects, and a small loop here plays the kubelet for burn-in Jobs.
//
//	LOAD_CASE     fleet, storm or hung-bmc
//	LOAD_HOSTS    number of hosts
//	LOAD_OUT      write the row to this JSON file
package load

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http/httptest"
	"os"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apiruntime "k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/hack/devfleet/fleet"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/controller"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/dcgm"
)

const (
	ns       = "gpu-fleet"
	rackSize = 20
	gpus     = 8
	interval = 15 * time.Second
	workers  = 32
	warmup   = 40 * time.Second // hosts are registered and scraped before faults begin
	runFor   = 200 * time.Second
)

// Row is one measured run.
type Row struct {
	Case    string `json:"case"`
	Hosts   int    `json:"hosts"`
	Faulty  int    `json:"faultyHosts"`
	HungBMC int    `json:"hungBMCs"`
	Workers int    `json:"workers"`
	// Detection is from the start of a fault to phase Suspect, on hosts whose
	// BMC answers. Two scrapes 15 s apart are needed.
	Detected     int     `json:"detected"`
	DetectP50    float64 `json:"detectionSecondsP50"`
	DetectP99    float64 `json:"detectionSecondsP99"`
	Recovered    int     `json:"recovered"`
	RecoverP50   float64 `json:"suspectToHealthySecondsP50"`
	Requests     int     `json:"requestsSent"`
	Repeated     int     `json:"repeatedRequests"`
	HealthyHit   int     `json:"healthyHostsRepaired"`
	MaxPerRack   int     `json:"mostHostsUnderRepairInARack"`
	CPUSeconds   float64 `json:"processCPUSeconds"`
	WallSeconds  float64 `json:"wallSeconds"`
	HeapMB       float64 `json:"heapMB"`
	CPUs         int     `json:"machineCPUs"`
	KubeVersion  string  `json:"kubeAPIServer"`
	Environment  string  `json:"environment"`
	ScrapePeriod string  `json:"scrapeInterval"`
}

func TestLoad(t *testing.T) {
	kind := os.Getenv("LOAD_CASE")
	if kind == "" {
		t.Skip("set LOAD_CASE and KUBEBUILDER_ASSETS; see make load")
	}
	n, err := strconv.Atoi(os.Getenv("LOAD_HOSTS"))
	if err != nil {
		t.Fatal(err)
	}
	row := &Row{Case: kind, Hosts: n, Workers: workers, CPUs: runtime.NumCPU(), ScrapePeriod: interval.String(),
		Environment: "envtest kube-apiserver and etcd, development endpoints (hack/devfleet), all on one machine"}

	rng := rand.New(rand.NewSource(1))
	sc := &fleet.Scenario{Name: kind}
	fraction, spread, guard := 0.05, 40*time.Second, "0.5"
	if kind == "storm" {
		fraction, spread, guard = 0.6, time.Second, "0.2"
	}
	hung := map[string]bool{}
	for i := 0; i < n; i++ {
		h := fleet.HostSpec{ID: fmt.Sprintf("host-%04d", i), Node: fmt.Sprintf("node-%04d", i), Rack: fmt.Sprintf("rack-%03d", i/rackSize), GPUs: gpus, Expect: "Healthy"}
		if kind == "hung-bmc" && i%5 == 0 {
			hung[h.ID] = true
		} else if rng.Float64() < fraction {
			h.NeedsRepair = true
			row.Faulty++
			at := warmup + time.Duration(rng.Int63n(int64(spread)))
			h.Faults = []fleet.Fault{{Kind: fleet.FaultXID, Code: 119, GPU: rng.Intn(gpus), At: fleet.Duration{Duration: at}, ClearsOn: fleet.ClearsOnReset}}
		}
		sc.Hosts = append(sc.Hosts, h)
	}
	row.HungBMC = len(hung)
	if err := sc.Validate(); err != nil {
		t.Fatal(err)
	}

	env := &envtest.Environment{CRDDirectoryPaths: []string{"../../config/crd/bases"}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = env.Stop() }()
	cfg.QPS, cfg.Burst = 500, 1000
	ctrl.SetLogger(zap.New(zap.WriteTo(io.Discard)))
	scheme := apiruntime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = fleetv1.AddToScheme(scheme)
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stuck := hungListener(t)
	hosts := fleet.NewFleet(sc, nil)
	bmc := httptest.NewServer(fleet.RedfishHandler(hosts))
	defer bmc.Close()
	exporter := httptest.NewServer(fleet.DCGMHandler(hosts))
	defer exporter.Close()
	must(t, c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
	must(t, c.Create(ctx, &fleetv1.FleetPolicy{ObjectMeta: metav1.ObjectMeta{Name: "default"}, Spec: fleetv1.FleetPolicySpec{
		MaxConcurrentPerRack: 1, MaxRepairAttempts: 3, RestartSignal: fleetv1.RestartSignalBMC, Strikes: 2, Cooldown: metav1.Duration{Duration: 10 * time.Minute},
		MaxSuspectFraction: guard, SuspectWindow: metav1.Duration{Duration: 10 * time.Minute}, ResetSettle: metav1.Duration{Duration: 5 * time.Second},
		BurnIn: fleetv1.BurnInSpec{Image: "burn-in"}}}))
	parallel(32, sc.Hosts, func(h fleet.HostSpec) {
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: h.Node}}
		if err := c.Create(ctx, node); err != nil {
			t.Error(err)
			return
		}
		node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
		if err := c.Status().Update(ctx, node); err != nil {
			t.Error(err)
		}
		addr := bmc.URL
		if hung[h.ID] {
			addr = "http://" + stuck
		}
		if err := c.Create(ctx, &fleetv1.GpuHost{ObjectMeta: metav1.ObjectMeta{Name: h.ID, Namespace: ns}, Spec: fleetv1.GpuHostSpec{
			NodeName: h.Node, Rack: h.Rack, GPUCount: h.GPUs, BMC: fleetv1.BMCSpec{Address: addr, SystemID: h.ID},
			Metrics: fleetv1.MetricsSpec{Endpoint: exporter.URL + "/hosts/" + h.ID + "/metrics"}}}); err != nil {
			t.Error(err)
		}
	})
	if t.Failed() {
		return
	}

	hosts.Restart() // the fault clock starts with the controller
	startManager(ctx, t, cfg, scheme)
	go kubelet(ctx, c, hosts)
	began, cpu := time.Now(), cpuSeconds()
	for time.Since(began) < runFor {
		time.Sleep(2 * time.Second)
		var l fleetv1.GpuHostList
		if err := c.List(ctx, &l); err != nil {
			t.Fatal(err)
		}
		busy := map[string]int{}
		for _, h := range l.Items {
			if controller.UnderRepair(h.Status.Phase) {
				busy[h.Spec.Rack]++
				row.MaxPerRack = max(row.MaxPerRack, busy[h.Spec.Rack])
			}
		}
	}
	row.WallSeconds = time.Since(began).Round(time.Second).Seconds()
	row.CPUSeconds = float64(int((cpuSeconds()-cpu)*10)) / 10
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	row.HeapMB = float64(mem.HeapAlloc >> 20)

	var l fleetv1.GpuHostList
	must(t, c.List(ctx, &l))
	var detect, recover []float64
	for _, h := range l.Items {
		s, _ := hosts.Snapshot(h.Name)
		sent := s.Counters.GPUResets + s.Counters.PowerCycles + s.Counters.FullPowerCycles
		row.Requests += sent
		row.Repeated += max(s.Counters.GPUResetMax()-1, 0) + max(s.Counters.PowerCycles-1, 0) + max(s.Counters.FullPowerCycles-1, 0)
		if s.FaultAt.IsZero() {
			if sent > 0 {
				row.HealthyHit++
			}
			continue
		}
		if h.Status.SuspectAt != nil {
			detect = append(detect, max(h.Status.SuspectAt.Sub(s.FaultAt).Seconds(), 0))
			if h.Status.LastHealthyAt != nil {
				recover = append(recover, h.Status.LastHealthyAt.Sub(h.Status.SuspectAt.Time).Seconds())
			}
		}
	}
	row.Detected, row.DetectP50, row.DetectP99 = len(detect), quantile(detect, 0.5), quantile(detect, 0.99)
	row.Recovered, row.RecoverP50 = len(recover), quantile(recover, 0.5)
	row.KubeVersion = os.Getenv("ENVTEST_K8S_VERSION")
	b, _ := json.Marshal(row)
	t.Logf("%s", b)
	if out := os.Getenv("LOAD_OUT"); out != "" {
		b, _ = json.MarshalIndent(row, "", "  ")
		must(t, os.WriteFile(out, append(b, '\n'), 0o644))
	}
	if row.Repeated > 0 || row.HealthyHit > 0 || row.MaxPerRack > 1 {
		t.Error("a safety rule was broken")
	}
}

func startManager(ctx context.Context, t *testing.T, cfg *rest.Config, scheme *apiruntime.Scheme) {
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}})
	must(t, err)
	rec := mgr.GetEventRecorderFor("load")
	connect := controller.RedfishConnector(mgr.GetAPIReader())
	must(t, (&controller.GpuHostReconciler{Client: mgr.GetClient(), Live: mgr.GetAPIReader(), Recorder: rec, Scraper: dcgm.New(), Connect: connect,
		ScrapeInterval: interval, Workers: workers}).SetupWithManager(mgr))
	must(t, (&controller.RepairActionReconciler{Client: mgr.GetClient(), Live: mgr.GetAPIReader(), Recorder: rec, Connect: connect, Workers: workers}).SetupWithManager(mgr))
	go func() {
		if err := mgr.Start(ctx); err != nil {
			t.Error(err)
		}
	}()
}

// kubelet finishes burn-in Jobs with the development fleet's verdict.
func kubelet(ctx context.Context, c client.Client, hosts *fleet.Fleet) {
	for ctx.Err() == nil {
		time.Sleep(time.Second)
		var jobs batchv1.JobList
		if err := c.List(ctx, &jobs); err != nil {
			continue
		}
		for i := range jobs.Items {
			j := &jobs.Items[i]
			if len(j.Status.Conditions) > 0 {
				continue
			}
			id := j.Labels[controller.HostLabel]
			if hosts.BurnInStart(id) != nil {
				continue
			}
			pass, _, _ := hosts.BurnInVerdict(id)
			now := metav1.Now()
			first, last := batchv1.JobFailureTarget, batchv1.JobFailed
			j.Status.StartTime = &now
			if pass {
				first, last = batchv1.JobSuccessCriteriaMet, batchv1.JobComplete
				j.Status.CompletionTime, j.Status.Succeeded = &now, 1
			}
			for _, k := range []batchv1.JobConditionType{first, last} {
				j.Status.Conditions = append(j.Status.Conditions, batchv1.JobCondition{Type: k, Status: corev1.ConditionTrue, LastTransitionTime: now, LastProbeTime: now})
			}
			if err := c.Status().Update(ctx, j); err != nil && ctx.Err() == nil {
				fmt.Println("job status:", err)
			}
		}
	}
}

// hungListener accepts connections and never answers, as a wedged BMC does.
func hungListener(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				buf := make([]byte, 4096)
				for {
					if _, err := conn.Read(buf); err != nil {
						conn.Close()
						return
					}
				}
			}()
		}
	}()
	return l.Addr().String()
}

func parallel[T any](n int, in []T, f func(T)) {
	ch := make(chan T)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for v := range ch {
				f(v)
			}
		}()
	}
	for _, v := range in {
		ch <- v
	}
	close(ch)
	wg.Wait()
}

func quantile(v []float64, q float64) float64 {
	if len(v) == 0 {
		return -1
	}
	sort.Float64s(v)
	return v[min(int(q*float64(len(v))), len(v)-1)]
}

func cpuSeconds() float64 {
	var u syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &u)
	return float64(u.Utime.Nano()+u.Stime.Nano()) / 1e9
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
