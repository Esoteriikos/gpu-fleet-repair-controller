package controller

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/dcgm"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/evaluator"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/redfish"
)

const (
	// finalizer keeps a GpuHost, and with it the record of what was sent,
	// until a request in flight has run its course.
	finalizer = "fleet.gpu.example.io/repair-in-flight"

	maxHistory = 50
	// readTimeout bounds one look at a host. maxBackoff bounds how long a BMC
	// that does not answer is left alone.
	readTimeout = 5 * time.Second
	maxBackoff  = 5 * time.Minute
	maxEvidence = 20
	// HostLabel names the GpuHost on everything created for it.
	HostLabel = "fleet.gpu.example.io/host"
)

// Scraper reads a DCGM exporter page.
type Scraper interface {
	Scrape(ctx context.Context, url string) (*dcgm.Sample, error)
}

// GpuHostReconciler drives the host state machine. It performs no side effect
// itself: each one is a RepairAction, created under its idempotency key and
// carried out by the RepairActionReconciler.
type GpuHostReconciler struct {
	client.Client
	// Live reads the API server directly. The rack cap and storm guard need
	// it: a cached list can miss a repair that started a moment ago.
	Live           client.Reader
	Recorder       record.EventRecorder
	Scraper        Scraper
	Connect        ConnectBMC
	ScrapeInterval time.Duration
	Workers        int
	Now            func() time.Time

	// startMu makes "check the guards, then record the start" one step across
	// workers.
	startMu sync.Mutex

	seenMu sync.Mutex
	seen   map[types.UID]observation
}

// observation is what one scrape leaves for the next. Losing it in a restart
// costs one scrape interval.
type observation struct {
	at     time.Time
	nvlink map[string]float64
	// bmcFailures counts failed BMC reads in a row, and bmcAfter is when to
	// try again. A wedged BMC costs a full timeout per read, and enough of
	// them would hold every worker.
	bmcFailures int
	bmcAfter    time.Time
	bmcOK       bool
}

// +kubebuilder:rbac:groups=fleet.gpu.example.io,resources=gpuhosts,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=fleet.gpu.example.io,resources=gpuhosts/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=fleet.gpu.example.io,resources=gpuhosts/finalizers,verbs=update
// +kubebuilder:rbac:groups=fleet.gpu.example.io,resources=repairactions,verbs=get;list;watch;create
// +kubebuilder:rbac:groups=fleet.gpu.example.io,resources=repairactions/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=fleet.gpu.example.io,resources=repairactions/finalizers,verbs=update
// +kubebuilder:rbac:groups=fleet.gpu.example.io,resources=fleetpolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=fleet.gpu.example.io,resources=fleetpolicies/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=coordination.k8s.io,namespace=gpu-fleet,resources=leases,verbs=get;create;update

// step is one pass over one host.
type step struct {
	host   *fleetv1.GpuHost
	policy Policy
	now    time.Time
	// release drops the start lock after the status is stored.
	release func()
	// after runs once the new status is stored, so events and metrics never
	// describe a transition that lost a write conflict.
	after []func()
}

// Reconcile moves one host by at most one transition.
func (r *GpuHostReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var host fleetv1.GpuHost
	if err := r.Get(ctx, req.NamespacedName, &host); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !host.DeletionTimestamp.IsZero() {
		return r.deleted(ctx, &host)
	}
	if !UnderRepair(host.Status.Phase) && controllerutil.ContainsFinalizer(&host, finalizer) {
		if err := r.setFinalizer(ctx, &host, false); err != nil {
			if apierrors.IsConflict(err) {
				return soon, nil
			}
			return ctrl.Result{}, err
		}
	}
	policy, _, err := LoadPolicy(ctx, r.Client)
	if err != nil {
		return ctrl.Result{}, err
	}
	s := &step{host: &host, policy: policy, now: r.now()}
	stored := host.DeepCopy()

	var res ctrl.Result
	switch host.Status.Phase {
	case "":
		r.transition(s, fleetv1.PhaseHealthy, "Registered")
		res = soon
	case fleetv1.PhaseHealthy:
		res = r.healthy(ctx, s)
	case fleetv1.PhaseSuspect:
		res, err = r.suspect(ctx, s)
		if s.release != nil {
			defer s.release()
		}
	case fleetv1.PhaseRetired:
		return ctrl.Result{}, nil
	default:
		if sw := policy.frozen(); sw != "" {
			r.condition(s, fleetv1.ConditionWaiting, true, sw, "repair is frozen by FleetPolicy")
			res = ctrl.Result{RequeueAfter: r.interval()}
			break
		}
		r.condition(s, fleetv1.ConditionWaiting, false, "Running", "")
		switch host.Status.Phase {
		case fleetv1.PhaseDraining:
			res, err = r.draining(ctx, s)
		case fleetv1.PhaseRepairing:
			res, err = r.repairing(ctx, s)
		case fleetv1.PhaseBurnIn:
			res, err = r.burnIn(ctx, s)
		}
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if UnderRepair(host.Status.Phase) && !controllerutil.ContainsFinalizer(&host, finalizer) {
		if err := r.setFinalizer(ctx, &host, true); err != nil {
			if apierrors.IsConflict(err) {
				return soon, nil
			}
			return ctrl.Result{}, err
		}
	}
	if !equality.Semantic.DeepEqual(stored.Status, host.Status) {
		if err := r.Status().Update(ctx, &host); err != nil {
			if apierrors.IsConflict(err) {
				return soon, nil
			}
			return ctrl.Result{}, err
		}
	}
	for _, f := range s.after {
		f()
	}
	return res, nil
}

// setFinalizer changes only the finalizer and keeps the status built so far.
func (r *GpuHostReconciler) setFinalizer(ctx context.Context, host *fleetv1.GpuHost, on bool) error {
	obj := host.DeepCopy()
	old := host.DeepCopy()
	if on {
		controllerutil.AddFinalizer(obj, finalizer)
	} else {
		controllerutil.RemoveFinalizer(obj, finalizer)
	}
	if err := r.Patch(ctx, obj, client.MergeFromWithOptions(old, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	host.ResourceVersion, host.Finalizers = obj.ResourceVersion, obj.Finalizers
	return nil
}

// deleted lets a GpuHost go once no disruptive request is in flight.
func (r *GpuHostReconciler) deleted(ctx context.Context, host *fleetv1.GpuHost) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(host, finalizer) {
		return ctrl.Result{}, nil
	}
	if host.Status.CurrentAction == "" {
		return ctrl.Result{}, r.setFinalizer(ctx, host, false) // recovered or retired
	}
	var ra fleetv1.RepairAction
	err := r.Live.Get(ctx, types.NamespacedName{Namespace: host.Namespace, Name: host.Status.CurrentAction}, &ra)
	if client.IgnoreNotFound(err) != nil {
		return ctrl.Result{}, err
	}
	if err == nil && ra.Spec.Action.Disruptive() && !ra.Status.Phase.Terminal() && ra.Status.Phase != fleetv1.ActionPending && ra.Status.Phase != "" {
		return ctrl.Result{RequeueAfter: r.interval()}, nil
	}
	return ctrl.Result{}, r.setFinalizer(ctx, host, false)
}

// soon asks for another pass right away. It is not zero so that the cache has
// a moment to catch up with the write that was just made.
var soon = ctrl.Result{RequeueAfter: 100 * time.Millisecond}

func (r *GpuHostReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *GpuHostReconciler) interval() time.Duration {
	if r.ScrapeInterval > 0 {
		return r.ScrapeInterval
	}
	return 15 * time.Second
}

// observe reads both sources and evaluates the rules.
func (r *GpuHostReconciler) observe(ctx context.Context, s *step) evaluator.Verdict {
	log := logf.FromContext(ctx)
	h := s.host
	in := evaluator.Input{GPUCount: h.Spec.GPUCount, TempLimit: s.policy.TempLimit, Now: s.now, LogSince: h.CreationTimestamp.Time}
	if h.Status.LastHealthyAt != nil {
		in.LogSince = h.Status.LastHealthyAt.Time
	}
	r.seenMu.Lock()
	last := r.seen[h.UID]
	r.seenMu.Unlock()
	in.PrevNVLink = last.nvlink

	sample, err := r.scrape(ctx, h)
	if err != nil {
		scrapeErrorsTotal.WithLabelValues("dcgm").Inc()
		log.V(1).Info("DCGM scrape failed", "err", err.Error())
	} else {
		in.Metrics = sample
	}
	next := observation{at: s.now, bmcFailures: last.bmcFailures, bmcAfter: last.bmcAfter}
	if !s.now.Before(last.bmcAfter) {
		in.System, in.EventLog, err = r.readBMC(ctx, h)
		next.bmcOK = err == nil
		if err != nil {
			scrapeErrorsTotal.WithLabelValues("redfish").Inc()
			log.V(1).Info("Redfish read failed", "err", err.Error())
			next.bmcFailures++
			next.bmcAfter = s.now.Add(min(r.interval()<<min(next.bmcFailures, 10), maxBackoff))
		} else {
			next.bmcFailures = 0
		}
	}

	v := evaluator.Evaluate(in)
	r.seenMu.Lock()
	if r.seen == nil {
		r.seen = map[types.UID]observation{}
	}
	next.nvlink = v.NVLink
	r.seen[h.UID] = next
	r.seenMu.Unlock()

	switch {
	case in.Metrics == nil && in.System == nil:
		r.condition(s, fleetv1.ConditionObservable, false, "Unreachable", "neither DCGM nor Redfish answered")
	case in.Metrics == nil:
		r.condition(s, fleetv1.ConditionObservable, false, "ExporterUnreachable", "Redfish answers, DCGM exporter does not")
	case in.System == nil:
		r.condition(s, fleetv1.ConditionObservable, false, "BMCUnreachable", "DCGM exporter answers, Redfish does not")
	default:
		r.condition(s, fleetv1.ConditionObservable, true, "Reachable", "")
	}
	return v
}

func (r *GpuHostReconciler) scrape(ctx context.Context, h *fleetv1.GpuHost) (*dcgm.Sample, error) {
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	return r.Scraper.Scrape(ctx, h.Spec.Metrics.Endpoint)
}

// readBMC reads the system, and the event log only when it can explain
// something, since BMCs are slow.
func (r *GpuHostReconciler) readBMC(ctx context.Context, h *fleetv1.GpuHost) (*redfish.System, []redfish.LogEntry, error) {
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	bmc, err := r.Connect(ctx, h)
	if err != nil {
		return nil, nil, err
	}
	sys, err := bmc.GetSystem(ctx, h.Spec.BMC.SystemID)
	if err != nil {
		return nil, nil, err
	}
	if sys.Status.HealthRollup != "Critical" {
		return sys, nil, nil
	}
	entries, _ := bmc.EventLog(ctx, h.Spec.BMC.SystemID)
	return sys, entries, nil
}

func (r *GpuHostReconciler) bmcAnswers(h *fleetv1.GpuHost) bool {
	r.seenMu.Lock()
	defer r.seenMu.Unlock()
	return r.seen[h.UID].bmcOK
}

// untilNextScrape is how long to wait so that extra reconciles, for example
// from an edit, do not count as extra strikes.
func (r *GpuHostReconciler) untilNextScrape(s *step) time.Duration {
	r.seenMu.Lock()
	defer r.seenMu.Unlock()
	last, ok := r.seen[s.host.UID]
	if !ok {
		return 0
	}
	return r.interval() - s.now.Sub(last.at)
}

func (r *GpuHostReconciler) healthy(ctx context.Context, s *step) ctrl.Result {
	next := ctrl.Result{RequeueAfter: r.interval()}
	st := &s.host.Status
	if wait := r.untilNextScrape(s); wait > r.interval()/10 {
		return ctrl.Result{RequeueAfter: wait}
	}
	v := r.observe(ctx, s)
	if v.Fault == "" {
		// Strikes are only cleared by a full, clean observation. A failed
		// scrape neither adds nor removes one.
		if v.Clean() {
			st.Strikes = 0
		}
		return next
	}
	if st.Strikes == 0 {
		st.Evidence = nil
	}
	st.Strikes++
	st.Evidence = mergeEvidence(st.Evidence, v.Evidence)
	if st.Strikes < s.policy.Strikes {
		return next
	}
	why := fmt.Sprintf("%s, seen on %d scrapes: %s", v.Fault, st.Strikes, summarize(v))
	st.Fault, st.Strikes, st.Attempt = v.Fault, 0, 0
	st.Cycle++
	st.SuspectAt = &metav1.Time{Time: s.now}
	r.condition(s, fleetv1.ConditionSuspect, true, string(v.Fault), why)
	r.transition(s, fleetv1.PhaseSuspect, string(v.Fault))
	s.event(r, corev1.EventTypeWarning, "Suspect", why)
	return soon
}

func (r *GpuHostReconciler) suspect(ctx context.Context, s *step) (ctrl.Result, error) {
	st := &s.host.Status
	next := ctrl.Result{RequeueAfter: r.interval()}
	v := r.observe(ctx, s)
	if v.Clean() {
		st.Fault = ""
		r.condition(s, fleetv1.ConditionSuspect, false, "EvidenceCleared", "fault cleared before repair started")
		r.condition(s, fleetv1.ConditionWaiting, false, "NotWaiting", "")
		r.transition(s, fleetv1.PhaseHealthy, "EvidenceCleared")
		return next, nil
	}
	st.Evidence = mergeEvidence(st.Evidence, v.Evidence)

	// The cache is enough to say no. Only a yes needs the live list and the
	// lock, which is held until the status is stored, so that the next
	// worker's list shows this start.
	guard, why, err := r.guard(ctx, s, r.Client)
	if err == nil && guard == "" {
		r.startMu.Lock()
		s.release = r.startMu.Unlock
		guard, why, err = r.guard(ctx, s, r.Live)
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if guard == "" {
		st.Attempt = 1
		r.condition(s, fleetv1.ConditionWaiting, false, "NotWaiting", "")
		r.transition(s, fleetv1.PhaseDraining, "GuardsPassed")
		return soon, nil
	}
	guardBlocksTotal.WithLabelValues(guard).Inc()
	if c := meta.FindStatusCondition(st.Conditions, fleetv1.ConditionWaiting); c == nil || c.Status != metav1.ConditionTrue || c.Reason != guard {
		s.event(r, corev1.EventTypeNormal, "Waiting", guard+": "+why)
	}
	r.condition(s, fleetv1.ConditionWaiting, true, guard, why)
	if guard == "DryRun" {
		return next, r.recordDryRun(ctx, s)
	}
	return next, nil
}

// guard returns the first guard that forbids starting a repair, or "".
func (r *GpuHostReconciler) guard(ctx context.Context, s *step, from client.Reader) (name, why string, err error) {
	p := s.policy
	switch p.frozen() {
	case "Stop":
		return "Stop", "FleetPolicy has stop set, or there is no FleetPolicy", nil
	case "DryRun":
		return "DryRun", "FleetPolicy has dryRun set", nil
	}
	if at := s.host.Status.LastHealthyAt; at != nil {
		if since := s.now.Sub(at.Time); since < p.Cooldown {
			return "Cooldown", fmt.Sprintf("repaired less than %s ago", p.Cooldown), nil
		}
	}
	if !r.bmcAnswers(s.host) {
		return "BMCUnreachable", "every repair goes through the BMC, and it does not answer", nil
	}
	// Hosts are scraped at different moments, so a fleet-wide event shows up
	// over one interval. Waiting that long lets the storm guard see all of it.
	if since := s.now.Sub(s.host.Status.SuspectAt.Time); since < r.interval() {
		return "Settling", "waiting one scrape interval for other hosts to report", nil
	}
	var hosts fleetv1.GpuHostList
	if err := from.List(ctx, &hosts); err != nil {
		return "", "", err
	}
	recent, inRack := 0, 0
	for _, h := range hosts.Items {
		if h.Status.SuspectAt != nil && h.Status.Phase != fleetv1.PhaseHealthy && s.now.Sub(h.Status.SuspectAt.Time) <= p.SuspectWindow {
			recent++
		}
		if h.Spec.Rack == s.host.Spec.Rack && h.UID != s.host.UID && UnderRepair(h.Status.Phase) {
			inRack++
		}
	}
	for _, h := range hosts.Items {
		if h.UID != s.host.UID && (h.Spec.NodeName == s.host.Spec.NodeName ||
			(h.Spec.BMC.Address == s.host.Spec.BMC.Address && h.Spec.BMC.SystemID == s.host.Spec.BMC.SystemID)) {
			return "DuplicateHost", fmt.Sprintf("%s describes the same server", h.Name), nil
		}
	}
	storm := p.MaxSuspectFraction > 0 && len(hosts.Items) > 1 && float64(recent) > p.MaxSuspectFraction*float64(len(hosts.Items))
	r.reportStorm(ctx, storm, recent, len(hosts.Items))
	if storm {
		return "Storm", fmt.Sprintf("more than %.0f%% of hosts turned Suspect within %s", p.MaxSuspectFraction*100, p.SuspectWindow), nil
	}
	if inRack >= p.MaxConcurrentPerRack {
		return "RackLimit", fmt.Sprintf("%s already has %d host(s) under repair", s.host.Spec.Rack, inRack), nil
	}
	return "", "", nil
}

// UnderRepair reports whether a phase takes one of the rack's repair slots.
func UnderRepair(p fleetv1.HostPhase) bool {
	return p == fleetv1.PhaseDraining || p == fleetv1.PhaseRepairing || p == fleetv1.PhaseBurnIn
}

// reportStorm mirrors the storm guard into FleetPolicy.status. It is for
// people only; the guard never reads it back.
func (r *GpuHostReconciler) reportStorm(ctx context.Context, storm bool, recent, hosts int) {
	_, fp, err := LoadPolicy(ctx, r.Client)
	if err != nil || fp == nil {
		return
	}
	want := fleetv1.FleetPolicyStatus{StormActive: storm, RecentSuspects: recent, Hosts: hosts}
	if fp.Status == want {
		return
	}
	fp.Status = want
	if err := r.Status().Update(ctx, fp); err != nil {
		logf.FromContext(ctx).V(1).Info("FleetPolicy status not updated", "err", err.Error())
	}
}

func (r *GpuHostReconciler) draining(ctx context.Context, s *step) (ctrl.Result, error) {
	for _, a := range []fleetv1.ActionType{fleetv1.ActionCordon, fleetv1.ActionDrain} {
		ra, err := r.ensureAction(ctx, s, a, 0)
		if err != nil {
			return ctrl.Result{}, err
		}
		if ra.Status.Phase != fleetv1.ActionSucceeded {
			return ctrl.Result{RequeueAfter: r.interval()}, nil
		}
	}
	r.transition(s, fleetv1.PhaseRepairing, "Drained")
	return soon, nil
}

func (r *GpuHostReconciler) repairing(ctx context.Context, s *step) (ctrl.Result, error) {
	st := &s.host.Status
	action, ok := evaluator.Ladder(st.Fault, st.Attempt)
	if !ok {
		return r.retire(s, fmt.Sprintf("no repair left for %s after %d attempt(s)", st.Fault, st.Attempt-1)), nil
	}
	ra, err := r.ensureAction(ctx, s, action, st.Attempt)
	if errors.Is(err, errRecordLost) {
		return r.retire(s, fmt.Sprintf("the record of %s was deleted, so it is unknown what the BMC was asked to do", st.CurrentAction)), nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	switch ra.Status.Phase {
	case fleetv1.ActionSucceeded:
		r.transition(s, fleetv1.PhaseBurnIn, string(action)+"Done")
		return soon, nil
	case fleetv1.ActionFailed:
		return r.nextAttempt(s, string(action)+"Failed", ra.Status.Outcome), nil
	}
	return ctrl.Result{RequeueAfter: r.interval()}, nil
}

func (r *GpuHostReconciler) burnIn(ctx context.Context, s *step) (ctrl.Result, error) {
	st := &s.host.Status
	burn, err := r.ensureAction(ctx, s, fleetv1.ActionBurnIn, st.Attempt)
	if err != nil {
		return ctrl.Result{}, err
	}
	switch burn.Status.Phase {
	case fleetv1.ActionSucceeded:
	case fleetv1.ActionFailed:
		return r.nextAttempt(s, "BurnInFailed", burn.Status.Outcome), nil
	default:
		return ctrl.Result{RequeueAfter: r.interval()}, nil
	}

	// Second gate: the Job can pass while DCGM or the BMC still reports the
	// fault. Checked until the uncordon has been requested.
	key := types.NamespacedName{Namespace: s.host.Namespace, Name: fleetv1.ActionKey(s.host.Name, st.Cycle, 0, fleetv1.ActionUncordon)}
	if err := r.Get(ctx, key, &fleetv1.RepairAction{}); apierrors.IsNotFound(err) {
		if wait := r.untilNextScrape(s); wait > r.interval()/10 {
			return ctrl.Result{RequeueAfter: wait}, nil
		}
		v := r.observe(ctx, s)
		if !v.Clean() || !v.Compared {
			if v.Fault != "" {
				st.Strikes++
			} else if burn.Status.FinishedAt != nil && s.now.Sub(burn.Status.FinishedAt.Time) > s.policy.BootTimeout {
				return r.nextAttempt(s, "BurnInCheckTimedOut", "DCGM or the BMC did not come back after the burn-in"), nil
			}
			if st.Strikes >= s.policy.Strikes {
				return r.nextAttempt(s, "BurnInCheckFailed", string(v.Fault)+" still reported after the burn-in: "+summarize(v)), nil
			}
			return ctrl.Result{RequeueAfter: r.interval()}, nil
		}
		st.Strikes = 0
	} else if err != nil {
		return ctrl.Result{}, err
	}

	unc, err := r.ensureAction(ctx, s, fleetv1.ActionUncordon, 0)
	if err != nil {
		return ctrl.Result{}, err
	}
	if unc.Status.Phase != fleetv1.ActionSucceeded {
		return ctrl.Result{RequeueAfter: r.interval()}, nil
	}
	took := s.now.Sub(st.SuspectAt.Time).Round(time.Second)
	msg := fmt.Sprintf("recovered from %s on attempt %d after %s", st.Fault, st.Attempt, took)
	r.condition(s, fleetv1.ConditionRepairResult, true, "Recovered", msg)
	r.condition(s, fleetv1.ConditionSuspect, false, "Repaired", "")
	st.LastHealthyAt = &metav1.Time{Time: s.now}
	st.Fault, st.Attempt, st.CurrentAction = "", 0, ""
	r.transition(s, fleetv1.PhaseHealthy, "BurnInPassed")
	s.event(r, corev1.EventTypeNormal, "Recovered", msg)
	s.after = append(s.after, func() { recoveryDuration.Observe(took.Seconds()) })
	return ctrl.Result{RequeueAfter: r.interval()}, nil
}

// nextAttempt climbs one rung or retires the host.
func (r *GpuHostReconciler) nextAttempt(s *step, reason, why string) ctrl.Result {
	st := &s.host.Status
	s.event(r, corev1.EventTypeWarning, reason, fmt.Sprintf("attempt %d: %s", st.Attempt, why))
	st.Strikes = 0
	if st.Attempt >= s.policy.MaxRepairAttempts {
		return r.retire(s, fmt.Sprintf("%d attempt(s) used, last: %s", st.Attempt, why))
	}
	st.Attempt++
	r.transition(s, fleetv1.PhaseRepairing, reason)
	return soon
}

func (r *GpuHostReconciler) retire(s *step, why string) ctrl.Result {
	s.host.Status.CurrentAction = ""
	r.condition(s, fleetv1.ConditionRepairResult, false, "Retired", why)
	r.transition(s, fleetv1.PhaseRetired, "RepairsExhausted")
	s.event(r, corev1.EventTypeWarning, "Retired", fmt.Sprintf("%s; node %s stays cordoned", why, s.host.Spec.NodeName))
	return soon // one more pass, to release the finalizer
}

// errRecordLost means a disruptive action that was created is gone. It may
// have been sent, so it must not be created again.
var errRecordLost = errors.New("the RepairAction in progress was deleted")

var errStaleAction = errors.New("action belongs to a deleted GpuHost of the same name; waiting for garbage collection")

// ensureAction returns the RepairAction for this host, cycle, attempt and
// action type, creating it if it does not exist. The name is the idempotency
// key, so a restarted controller finds the earlier one.
func (r *GpuHostReconciler) ensureAction(ctx context.Context, s *step, action fleetv1.ActionType, attempt int) (*fleetv1.RepairAction, error) {
	name := fleetv1.ActionKey(s.host.Name, s.host.Status.Cycle, attempt, action)
	known := s.host.Status.CurrentAction == name
	s.host.Status.CurrentAction = name
	if known && action.Disruptive() {
		// This action was created on an earlier pass. If the cache does not
		// have it, ask the API server before concluding anything.
		var ra fleetv1.RepairAction
		err := r.Get(ctx, types.NamespacedName{Namespace: s.host.Namespace, Name: name}, &ra)
		if apierrors.IsNotFound(err) {
			err = r.Live.Get(ctx, types.NamespacedName{Namespace: s.host.Namespace, Name: name}, &ra)
		}
		if apierrors.IsNotFound(err) {
			return nil, errRecordLost
		}
		if err != nil {
			return nil, err
		}
	}
	return r.ensureNamed(ctx, s, name, action, attempt)
}

func (r *GpuHostReconciler) ensureNamed(ctx context.Context, s *step, name string, action fleetv1.ActionType, attempt int) (*fleetv1.RepairAction, error) {
	h := s.host
	key := types.NamespacedName{Namespace: h.Namespace, Name: name}
	var ra fleetv1.RepairAction
	err := r.Get(ctx, key, &ra)
	if err == nil {
		if !metav1.IsControlledBy(&ra, h) {
			return nil, errStaleAction
		}
		return &ra, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, err
	}
	ra = fleetv1.RepairAction{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: h.Namespace, Labels: map[string]string{HostLabel: h.Name}},
		Spec: fleetv1.RepairActionSpec{HostRef: h.Name, NodeName: h.Spec.NodeName, Action: action, IdempotencyKey: name,
			Cycle: h.Status.Cycle, Attempt: attempt, Fault: h.Status.Fault},
	}
	if err := controllerutil.SetControllerReference(h, &ra, r.Scheme()); err != nil {
		return nil, err
	}
	// AlreadyExists means the cache is behind. The error requeues, and the
	// next pass reads the existing action.
	if err := r.Create(ctx, &ra); err != nil {
		return nil, err
	}
	return &ra, nil
}

// recordDryRun stores what would have been done under a name that a real
// action never uses, so turning dryRun off starts the real repair.
func (r *GpuHostReconciler) recordDryRun(ctx context.Context, s *step) error {
	action, ok := evaluator.Ladder(s.host.Status.Fault, 1)
	if !ok {
		return nil
	}
	name := fleetv1.ActionKey(s.host.Name, s.host.Status.Cycle, 1, action) + "-dryrun"
	ra, err := r.ensureNamed(ctx, s, name, action, 1)
	if err != nil || ra.Status.Phase == fleetv1.ActionDryRun {
		return err
	}
	ra.Status.Phase = fleetv1.ActionDryRun
	ra.Status.Outcome = "dry run: would cordon, drain, then " + string(action)
	ra.Status.FinishedAt = &metav1.Time{Time: s.now}
	return r.Status().Update(ctx, ra)
}

func (r *GpuHostReconciler) transition(s *step, to fleetv1.HostPhase, reason string) {
	st := &s.host.Status
	from := st.Phase
	st.Phase = to
	st.History = append(st.History, fleetv1.Transition{From: from, To: to, Reason: reason, At: metav1.NewTime(s.now)})
	if n := len(st.History); n > maxHistory {
		st.History = st.History[n-maxHistory:]
	}
	s.after = append(s.after, func() { transitionsTotal.WithLabelValues(string(from), string(to), reason).Inc() })
	if from != "" {
		s.event(r, corev1.EventTypeNormal, "Transition", fmt.Sprintf("%s -> %s (%s)", from, to, reason))
	}
}

func (s *step) event(r *GpuHostReconciler, kind, reason, msg string) {
	s.after = append(s.after, func() { r.Recorder.Event(s.host, kind, reason, msg) })
}

func (r *GpuHostReconciler) condition(s *step, kind string, ok bool, reason, msg string) {
	status := metav1.ConditionFalse
	if ok {
		status = metav1.ConditionTrue
	}
	meta.SetStatusCondition(&s.host.Status.Conditions, metav1.Condition{Type: kind, Status: status, Reason: reason, Message: msg,
		LastTransitionTime: metav1.NewTime(s.now), ObservedGeneration: s.host.Generation})
}

// mergeEvidence adds evidence not seen yet in this cycle. A repeated
// observation changes nothing, so a waiting host causes no writes.
func mergeEvidence(have, add []fleetv1.Evidence) []fleetv1.Evidence {
	for _, e := range add {
		known := false
		for _, h := range have {
			if h.Fault == e.Fault && h.Metric == e.Metric && h.GPU == e.GPU {
				known = true
				break
			}
		}
		if !known && len(have) < maxEvidence {
			have = append(have, e)
		}
	}
	return have
}

func summarize(v evaluator.Verdict) string {
	for _, e := range v.Evidence {
		if e.Fault != v.Fault {
			continue
		}
		if e.GPU != "" {
			return fmt.Sprintf("%s=%s on GPU %s", e.Metric, e.Value, e.GPU)
		}
		return e.Metric + "=" + e.Value
	}
	return "no evidence"
}

// SetupWithManager wires the reconciler. Status writes do not trigger it, so
// strikes are counted per scrape. Changes to owned actions do.
func (r *GpuHostReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&fleetv1.GpuHost{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&fleetv1.RepairAction{}).
		WithOptions(controller.Options{MaxConcurrentReconciles: max(r.Workers, 1)}).
		Named("gpuhost").
		Complete(r)
}
