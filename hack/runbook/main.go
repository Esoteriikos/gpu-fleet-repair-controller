// runbook runs the scripted runbook against the GpuHosts in the cluster. It is
// the baseline that hack/measure compares the controller with.
package main

import (
	"context"
	"log"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/hack/runbook/steps"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/controller"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/dcgm"
)

func main() {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = fleetv1.AddToScheme(s)
	c, err := client.New(ctrl.GetConfigOrDie(), client.Options{Scheme: s})
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	policy, _, err := controller.LoadPolicy(ctx, c)
	if err != nil {
		log.Fatal(err)
	}
	r := &steps.Runbook{Client: c, Scraper: dcgm.New(), Connect: controller.RedfishConnector(c), BurnIn: policy.BurnIn,
		Sleep: time.Sleep, Log: log.Printf}
	for {
		if err := r.Pass(ctx); err != nil {
			log.Print(err)
		}
		time.Sleep(3 * time.Second)
	}
}
