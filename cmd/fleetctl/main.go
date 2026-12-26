// fleetctl prints what the controller did.
//
//	fleetctl report    each host's path, action and request counts
//	fleetctl wait      wait until every host with a predicted end has reached it
//	fleetctl hosts     GpuHost manifests for a devfleet scenario
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/config"
	"sigs.k8s.io/yaml"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/hack/devfleet/fleet"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/report"
)

const namespace = "gpu-fleet"

func main() {
	if len(os.Args) < 2 {
		fail(fmt.Errorf("usage: fleetctl report|wait|hosts [flags]"))
	}
	fs := flag.NewFlagSet(os.Args[1], flag.ExitOnError)
	scenario := fs.String("scenario", "", "devfleet scenario file, for predicted ends")
	timeout := fs.Duration("timeout", 8*time.Minute, "how long wait may take")
	kubeContext := fs.String("context", "", "kubeconfig context")
	out := fs.String("out", "", "also write the report as JSON to this file")
	_ = fs.Parse(os.Args[2:])
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var sc *fleet.Scenario
	if *scenario != "" {
		var err error
		if sc, err = fleet.LoadScenario(*scenario); err != nil {
			fail(err)
		}
	}
	switch os.Args[1] {
	case "hosts":
		if sc == nil {
			fail(fmt.Errorf("hosts needs --scenario"))
		}
		printHosts(sc)
	case "wait":
		if sc == nil {
			fail(fmt.Errorf("wait needs --scenario"))
		}
		ctx, cancel := context.WithTimeout(ctx, *timeout)
		defer cancel()
		if err := report.Wait(ctx, connect(*kubeContext), namespace, sc); err != nil {
			fail(err)
		}
	case "report":
		r, err := report.Collect(ctx, connect(*kubeContext), namespace)
		if err != nil {
			fail(err)
		}
		r.Print(os.Stdout)
		if *out != "" {
			b, _ := json.MarshalIndent(r, "", "  ")
			if err := os.WriteFile(*out, append(b, '\n'), 0o644); err != nil {
				fail(err)
			}
		}
	default:
		fail(fmt.Errorf("unknown command %q", os.Args[1]))
	}
}

func connect(kubeContext string) client.Client {
	s := runtime.NewScheme()
	_ = fleetv1.AddToScheme(s)
	cfg, err := config.GetConfigWithContext(kubeContext)
	if err != nil {
		fail(err)
	}
	c, err := client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		fail(err)
	}
	return c
}

func printHosts(sc *fleet.Scenario) {
	var docs []string
	for _, h := range sc.Hosts {
		b, err := yaml.Marshal(&fleetv1.GpuHost{
			TypeMeta:   metav1.TypeMeta{APIVersion: fleetv1.GroupVersion.String(), Kind: "GpuHost"},
			ObjectMeta: metav1.ObjectMeta{Name: h.ID, Namespace: namespace},
			Spec: fleetv1.GpuHostSpec{NodeName: h.Node, Rack: h.Rack, GPUCount: h.GPUs,
				BMC:     fleetv1.BMCSpec{Address: "http://devfleet:8000", SystemID: h.ID},
				Metrics: fleetv1.MetricsSpec{Endpoint: "http://devfleet:9400/hosts/" + h.ID + "/metrics"}},
		})
		if err != nil {
			fail(err)
		}
		docs = append(docs, string(b))
	}
	fmt.Print(strings.Join(docs, "---\n"))
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "fleetctl:", err)
	os.Exit(1)
}
