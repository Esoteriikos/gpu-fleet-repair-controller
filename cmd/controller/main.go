// controller runs the GpuHost and RepairAction reconcilers.
package main

import (
	"flag"
	"os"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/controller"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/dcgm"
)

var scheme = runtime.NewScheme()

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(fleetv1.AddToScheme(scheme))
}

func main() {
	var metricsAddr, probeAddr string
	var leaderElect bool
	var workers int
	var lease time.Duration
	var scrapeInterval time.Duration
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "metrics endpoint")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "health probe endpoint")
	flag.BoolVar(&leaderElect, "leader-elect", true, "hold a lease so that only one replica acts; the rack limit depends on it")
	flag.DurationVar(&lease, "leader-elect-lease", 15*time.Second, "lease duration: how long a dead controller blocks the next one")
	flag.IntVar(&workers, "workers", 8, "hosts and actions handled in parallel")
	flag.DurationVar(&scrapeInterval, "scrape-interval", 15*time.Second, "how often each host is observed")
	opts := zap.Options{}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	log := ctrl.Log.WithName("setup")

	renew, retry := lease*2/3, lease/8
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         leaderElect,
		LeaseDuration:          &lease, RenewDeadline: &renew, RetryPeriod: &retry,
		LeaderElectionID:              "gpu-fleet-repair-controller.fleet.gpu.example.io",
		LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		log.Error(err, "unable to start manager")
		os.Exit(1)
	}
	recorder := mgr.GetEventRecorderFor("gpu-fleet-repair-controller")
	connect := controller.RedfishConnector(mgr.GetAPIReader())
	if err := (&controller.GpuHostReconciler{
		Client: mgr.GetClient(), Live: mgr.GetAPIReader(), Recorder: recorder, Scraper: dcgm.New(), Connect: connect,
		ScrapeInterval: scrapeInterval, Workers: workers,
	}).SetupWithManager(mgr); err != nil {
		log.Error(err, "unable to create controller", "controller", "GpuHost")
		os.Exit(1)
	}
	if err := (&controller.RepairActionReconciler{
		Client: mgr.GetClient(), Live: mgr.GetAPIReader(), Recorder: recorder, Connect: connect, Workers: workers,
	}).SetupWithManager(mgr); err != nil {
		log.Error(err, "unable to create controller", "controller", "RepairAction")
		os.Exit(1)
	}
	controller.RegisterHostsGauge(mgr.GetClient())
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		log.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		log.Error(err, "unable to set up ready check")
		os.Exit(1)
	}
	log.Info("starting manager", "scrapeInterval", scrapeInterval)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		log.Error(err, "problem running manager")
		os.Exit(1)
	}
}
