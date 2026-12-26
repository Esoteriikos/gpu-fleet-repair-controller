// Package steps is the baseline: what an operator's runbook lists for a
// failing GPU host, scripted in order. It reads the same signals and climbs
// the same repair ladder as the controller. The difference is memory: it keeps
// its place only while it runs, and starts over after an interruption.
package steps

import (
	"context"
	"fmt"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/controller"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/evaluator"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/redfish"
)

// TicketLabel marks a node whose replacement has been requested.
const TicketLabel = "runbook/ticket"

// Runbook works through the hosts one after another, as one person would.
type Runbook struct {
	Client  client.Client
	Scraper controller.Scraper
	Connect controller.ConnectBMC
	BurnIn  fleetv1.BurnInSpec
	Sleep   func(time.Duration)
	Log     func(format string, args ...any)

	// Steps counts the commands a person would type.
	Steps   int
	strikes map[string]int
}

// Pass checks every host once and repairs those that failed two checks in a
// row.
func (r *Runbook) Pass(ctx context.Context) error {
	if r.strikes == nil {
		r.strikes = map[string]int{}
	}
	var hosts fleetv1.GpuHostList
	if err := r.Client.List(ctx, &hosts); err != nil {
		return err
	}
	for i := range hosts.Items {
		h := &hosts.Items[i]
		var node corev1.Node
		if err := r.Client.Get(ctx, types.NamespacedName{Name: h.Spec.NodeName}, &node); err != nil {
			return err
		}
		if node.Labels[TicketLabel] != "" {
			continue
		}
		v := r.check(ctx, h)
		if v.Fault == "" {
			r.strikes[h.Name] = 0
			continue
		}
		if r.strikes[h.Name]++; r.strikes[h.Name] < 2 {
			continue
		}
		r.strikes[h.Name] = 0
		if err := r.repair(ctx, h, v.Fault); err != nil {
			return fmt.Errorf("%s: %w", h.Name, err)
		}
	}
	return nil
}

func (r *Runbook) check(ctx context.Context, h *fleetv1.GpuHost) evaluator.Verdict {
	in := evaluator.Input{GPUCount: h.Spec.GPUCount, TempLimit: 90, Now: time.Now()}
	if s, err := r.Scraper.Scrape(ctx, h.Spec.Metrics.Endpoint); err == nil {
		in.Metrics = s
	}
	if bmc, err := r.Connect(ctx, h); err == nil {
		if s, err := bmc.GetSystem(ctx, h.Spec.BMC.SystemID); err == nil {
			in.System = s
		}
	}
	return evaluator.Evaluate(in)
}

func (r *Runbook) repair(ctx context.Context, h *fleetv1.GpuHost, fault fleetv1.FaultClass) error {
	bmc, err := r.Connect(ctx, h)
	if err != nil {
		return err
	}
	r.Log("%s: %s, cordon and drain", h.Name, fault)
	if err := r.node(ctx, h, func(n *corev1.Node) { n.Spec.Unschedulable = true }); err != nil {
		return err
	}
	r.Steps++ // drain; the nodes in these scenarios run only DaemonSets
	for attempt := 1; attempt <= 3; attempt++ {
		action, ok := evaluator.Ladder(fault, attempt)
		if !ok {
			break
		}
		r.Log("%s: %s", h.Name, action)
		r.Steps++
		if err := r.send(ctx, bmc, h, action); err != nil {
			return err
		}
		r.Sleep(5 * time.Second)
		pass, err := r.burnIn(ctx, h)
		if err != nil {
			return err
		}
		if pass {
			r.Log("%s: burn-in passed, uncordon", h.Name)
			return r.node(ctx, h, func(n *corev1.Node) { n.Spec.Unschedulable = false })
		}
	}
	r.Log("%s: request replacement", h.Name)
	return r.node(ctx, h, func(n *corev1.Node) { metav1.SetMetaDataLabel(&n.ObjectMeta, TicketLabel, "replace") })
}

func (r *Runbook) send(ctx context.Context, bmc controller.BMC, h *fleetv1.GpuHost, action fleetv1.ActionType) error {
	switch action {
	case fleetv1.ActionPowerCycle:
		return bmc.Reset(ctx, h.Spec.BMC.SystemID, redfish.PowerCycle)
	case fleetv1.ActionFullPowerCycle:
		return bmc.Reset(ctx, h.Spec.BMC.SystemID, redfish.FullPowerCycle)
	}
	gpus, err := bmc.GPUs(ctx, h.Spec.BMC.SystemID)
	if err != nil {
		return err
	}
	for _, g := range gpus {
		if err := bmc.ResetGPU(ctx, h.Spec.BMC.SystemID, g.ID); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runbook) node(ctx context.Context, h *fleetv1.GpuHost, edit func(*corev1.Node)) error {
	r.Steps++
	var n corev1.Node
	if err := r.Client.Get(ctx, types.NamespacedName{Name: h.Spec.NodeName}, &n); err != nil {
		return err
	}
	old := n.DeepCopy()
	edit(&n)
	return r.Client.Patch(ctx, &n, client.MergeFrom(old))
}

func (r *Runbook) burnIn(ctx context.Context, h *fleetv1.GpuHost) (bool, error) {
	r.Steps++
	job := controller.BurnInJob("", h, r.BurnIn)
	job.Name = fmt.Sprintf("%s-runbook-%d", h.Name, time.Now().UnixNano())
	if err := r.Client.Create(ctx, &job); err != nil {
		return false, err
	}
	for i := 0; i < 90; i++ {
		r.Sleep(2 * time.Second)
		if err := r.Client.Get(ctx, client.ObjectKeyFromObject(&job), &job); err != nil {
			return false, err
		}
		for _, c := range job.Status.Conditions {
			if c.Status == corev1.ConditionTrue && (c.Type == batchv1.JobComplete || c.Type == batchv1.JobFailed) {
				return c.Type == batchv1.JobComplete, nil
			}
		}
	}
	return false, nil
}
