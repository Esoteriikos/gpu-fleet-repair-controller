package controller

import (
	"context"
	"fmt"
	"strconv"
	"time"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Policy is FleetPolicy.spec with defaults filled in.
type Policy struct {
	MaxConcurrentPerRack int
	MaxRepairAttempts    int
	Cooldown             time.Duration
	Strikes              int
	MaxSuspectFraction   float64
	SuspectWindow        time.Duration
	BootTimeout          time.Duration
	ResetSettle          time.Duration
	TempLimit            float64
	Stop                 bool
	DryRun               bool
	RestartOnBMC         bool
	RestartPods          []labels.Selector
	BurnIn               fleetv1.BurnInSpec
}

// frozen names the switch that forbids sending anything, or "".
func (p Policy) frozen() string {
	switch {
	case p.Stop:
		return "Stop"
	case p.DryRun:
		return "DryRun"
	}
	return ""
}

// LoadPolicy reads the FleetPolicy named "default". Without one the
// controller observes hosts but repairs nothing: there is no safe default for
// the burn-in, and a deleted policy must not lift the guards.
func LoadPolicy(ctx context.Context, c client.Reader) (Policy, *fleetv1.FleetPolicy, error) {
	p := Policy{MaxConcurrentPerRack: 1, MaxRepairAttempts: 3, Cooldown: 2 * time.Minute, Strikes: 2,
		MaxSuspectFraction: 0.5, SuspectWindow: 5 * time.Minute, BootTimeout: 15 * time.Minute,
		ResetSettle: 15 * time.Second, TempLimit: 90}
	var fp fleetv1.FleetPolicy
	if err := c.Get(ctx, types.NamespacedName{Name: fleetv1.DefaultPolicyName}, &fp); err != nil {
		if apierrors.IsNotFound(err) {
			p.Stop = true
			return p, nil, nil
		}
		return p, nil, err
	}
	s := fp.Spec
	setInt := func(dst *int, v int) {
		if v > 0 {
			*dst = v
		}
	}
	setDur := func(dst *time.Duration, v metav1.Duration) {
		if v.Duration > 0 {
			*dst = v.Duration
		}
	}
	setInt(&p.MaxConcurrentPerRack, s.MaxConcurrentPerRack)
	setInt(&p.MaxRepairAttempts, s.MaxRepairAttempts)
	setInt(&p.Strikes, s.Strikes)
	setDur(&p.Cooldown, s.Cooldown)
	setDur(&p.SuspectWindow, s.SuspectWindow)
	setDur(&p.BootTimeout, s.BootTimeout)
	setDur(&p.ResetSettle, s.ResetSettle)
	if s.TempLimitCelsius > 0 {
		p.TempLimit = float64(s.TempLimitCelsius)
	}
	if s.MaxSuspectFraction != "" {
		f, err := strconv.ParseFloat(s.MaxSuspectFraction, 64)
		if err != nil {
			return p, nil, fmt.Errorf("FleetPolicy maxSuspectFraction: %w", err)
		}
		p.MaxSuspectFraction = f
	}
	p.RestartOnBMC = s.RestartSignal == fleetv1.RestartSignalBMC
	for i := range s.RestartPods {
		sel, err := metav1.LabelSelectorAsSelector(&s.RestartPods[i])
		if err != nil {
			return p, nil, fmt.Errorf("FleetPolicy restartPods: %w", err)
		}
		if !sel.Empty() { // an empty selector would match every pod
			p.RestartPods = append(p.RestartPods, sel)
		}
	}
	p.BurnIn = s.BurnIn
	if p.BurnIn.Timeout.Duration <= 0 {
		p.BurnIn.Timeout.Duration = time.Hour
	}
	p.Stop, p.DryRun = s.Stop, s.DryRun
	return p, &fp, nil
}
