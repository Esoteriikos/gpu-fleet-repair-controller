// Package report reads what the controller recorded and summarises it.
package report

import (
	"context"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/hack/devfleet/fleet"
)

// Host is one host's story.
type Host struct {
	Name  string `json:"name"`
	Rack  string `json:"rack"`
	Phase string `json:"phase"`
	// Path is every phase entered, in order.
	Path []string `json:"path"`
	// Repairs lists disruptive actions and burn-ins in order.
	Repairs []string `json:"repairs"`
	// Requests counts disruptive requests that may have reached the BMC.
	Requests  int `json:"requests"`
	Ambiguous int `json:"ambiguous"`
	// RepairSeconds is the time from Suspect to Healthy or Retired in the
	// last cycle.
	RepairSeconds float64 `json:"repairSeconds"`
}

// Report covers all hosts.
type Report struct {
	Hosts []Host `json:"hosts"`
	// Repeated lists actions sent more than once. It must be empty.
	Repeated []string `json:"repeated"`
}

// Collect reads hosts and actions from the cluster.
func Collect(ctx context.Context, c client.Client, ns string) (*Report, error) {
	var hosts fleetv1.GpuHostList
	if err := c.List(ctx, &hosts, client.InNamespace(ns)); err != nil {
		return nil, err
	}
	var actions fleetv1.RepairActionList
	if err := c.List(ctx, &actions, client.InNamespace(ns)); err != nil {
		return nil, err
	}
	r := &Report{Repeated: []string{}}
	for _, h := range hosts.Items {
		out := Host{Name: h.Name, Rack: h.Spec.Rack, Phase: string(h.Status.Phase), Repairs: []string{}}
		var suspect, end time.Time
		for _, t := range h.Status.History {
			out.Path = append(out.Path, string(t.To))
			switch t.To {
			case fleetv1.PhaseSuspect:
				suspect = t.At.Time
			case fleetv1.PhaseHealthy, fleetv1.PhaseRetired:
				end = t.At.Time
			}
		}
		if end.After(suspect) && !suspect.IsZero() {
			out.RepairSeconds = end.Sub(suspect).Seconds()
		}
		for cycle := 1; cycle <= h.Status.Cycle; cycle++ {
			for attempt := 1; attempt <= 10; attempt++ {
				for _, kind := range []fleetv1.ActionType{fleetv1.ActionResetGPU, fleetv1.ActionPowerCycle, fleetv1.ActionFullPowerCycle, fleetv1.ActionBurnIn} {
					for _, a := range actions.Items {
						if a.Name != fleetv1.ActionKey(h.Name, cycle, attempt, kind) {
							continue
						}
						out.Repairs = append(out.Repairs, string(kind)+"="+string(a.Status.Phase))
						if kind.Disruptive() {
							out.Requests += a.Status.Sends
							if a.Status.Ambiguous {
								out.Ambiguous++
							}
							if a.Status.Sends > 1 {
								r.Repeated = append(r.Repeated, a.Name)
							}
						}
					}
				}
			}
		}
		r.Hosts = append(r.Hosts, out)
	}
	return r, nil
}

// Print writes the report for people.
func (r *Report) Print(w io.Writer) {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "HOST\tRACK\tEND\tSECONDS\tREPAIRS")
	for _, h := range r.Hosts {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%.0f\t%s\n", h.Name, h.Rack, h.Phase, h.RepairSeconds, strings.Join(h.Repairs, " "))
	}
	_ = tw.Flush()
	fmt.Fprintln(w)
	for _, h := range r.Hosts {
		fmt.Fprintf(w, "%s: %s\n", h.Name, strings.Join(h.Path, " -> "))
	}
	fmt.Fprintf(w, "\nBMC requests repeated: %d\n", len(r.Repeated))
}

// Wait blocks until every host reached the end its scenario predicts. A
// faulty host that should recover has to have been repaired first.
func Wait(ctx context.Context, c client.Client, ns string, sc *fleet.Scenario) error {
	for {
		var hosts fleetv1.GpuHostList
		err := c.List(ctx, &hosts, client.InNamespace(ns))
		var open []string
		for _, want := range sc.Hosts {
			done, state := false, "missing"
			for _, h := range hosts.Items {
				if h.Name == want.ID {
					state = string(h.Status.Phase)
					if state == "Retired" && want.Expect != state {
						return fmt.Errorf("%s was retired, expected %s", want.ID, want.Expect)
					}
					done = state == want.Expect && (want.Expect == "Retired" || h.Status.LastHealthyAt != nil || !want.NeedsRepair)
				}
			}
			if !done {
				open = append(open, want.ID+"="+state)
			}
		}
		if err == nil && len(open) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("still open: %s (last error: %v)", strings.Join(open, ", "), err)
		case <-time.After(2 * time.Second):
		}
	}
}
