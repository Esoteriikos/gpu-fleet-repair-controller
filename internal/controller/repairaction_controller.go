package controller

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/redfish"
)

const (
	// maxRefusals is how often a request may be refused before the action
	// fails and the host moves to the next rung.
	maxRefusals = 5
	poll        = 2 * time.Second

	// PodNodeIndex is the field index for pods by node name.
	PodNodeIndex = "spec.nodeName"
	// cordonedBy marks a node cordoned for one repair cycle of one GpuHost.
	// Only that cycle uncordons it, so an operator's cordon stays.
	cordonedBy = "fleet.gpu.example.io/cordoned-by"
)

// RepairActionReconciler carries out RepairActions.
//
// Cordon, drain, burn-in and uncordon are idempotent and simply retried.
// Disruptive actions follow an at-most-once protocol:
//
//	Pending -> Issuing   stored with an optimistic lock, before the request
//	Issuing -> Waiting   the BMC accepted, or it is unknown whether it did
//	Issuing -> Pending   the request provably had no effect
//
// A reconcile that starts on an action already in Issuing never sends.
type RepairActionReconciler struct {
	client.Client
	// Live reads the API server directly. The last look at the stop switch
	// before a request must not come from a cache.
	Live     client.Reader
	Recorder record.EventRecorder
	Connect  ConnectBMC
	Workers  int
	Now      func() time.Time
}

// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups="",resources=pods/eviction,verbs=create
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create

// Reconcile advances one action.
func (r *RepairActionReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var ra fleetv1.RepairAction
	if err := r.Get(ctx, req.NamespacedName, &ra); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if ra.Status.Phase.Terminal() || strings.HasSuffix(ra.Name, "-dryrun") || !ra.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	policy, _, err := LoadPolicy(ctx, r.Client)
	if err != nil {
		return ctrl.Result{}, err
	}
	var host fleetv1.GpuHost
	if err := r.Get(ctx, types.NamespacedName{Namespace: ra.Namespace, Name: ra.Spec.HostRef}, &host); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(&ra, &host) {
		return ctrl.Result{}, nil
	}
	res, err := r.advance(ctx, &ra, &host, policy)
	if apierrors.IsConflict(err) {
		return soon, nil
	}
	return res, err
}

func (r *RepairActionReconciler) advance(ctx context.Context, ra *fleetv1.RepairAction, host *fleetv1.GpuHost, policy Policy) (ctrl.Result, error) {
	if ra.Status.Phase == "" {
		ra.Status.Phase = fleetv1.ActionPending
	}
	if ra.Status.Phase == fleetv1.ActionIssuing {
		// The writer of Issuing died, or lost its answer, before it could
		// record the result. The request may have been sent.
		return r.sent(ctx, ra, true, "unknown whether the request arrived; not sending it again")
	}
	if policy.frozen() != "" {
		if ra.Status.BlockedSince != nil {
			ra.Status.BlockedSince = nil // a pause is not the BMC's fault
			return ctrl.Result{RequeueAfter: 5 * poll}, r.Status().Update(ctx, ra)
		}
		return ctrl.Result{RequeueAfter: 5 * poll}, nil
	}
	switch ra.Spec.Action {
	case fleetv1.ActionCordon:
		return r.finishOr(ctx, ra, host, "node cordoned", r.cordon(ctx, ra.Spec.NodeName, cordonOwner(ra, host)))
	case fleetv1.ActionUncordon:
		return r.finishOr(ctx, ra, host, "node uncordoned", r.uncordon(ctx, ra.Spec.NodeName, cordonOwner(ra, host)))
	case fleetv1.ActionDrain:
		return r.drain(ctx, ra, host)
	case fleetv1.ActionBurnIn:
		return r.burnIn(ctx, ra, host, policy)
	case fleetv1.ActionResetGPU, fleetv1.ActionPowerCycle, fleetv1.ActionFullPowerCycle:
		if ra.Status.Phase == fleetv1.ActionPending {
			return r.issue(ctx, ra, host, policy)
		}
		return r.await(ctx, ra, host, policy)
	}
	return ctrl.Result{}, r.finish(ctx, ra, host, fleetv1.ActionFailed, "unknown action "+string(ra.Spec.Action))
}

// issue sends a disruptive request at most once.
func (r *RepairActionReconciler) issue(ctx context.Context, ra *fleetv1.RepairAction, host *fleetv1.GpuHost, policy Policy) (ctrl.Result, error) {
	bmc, err := r.Connect(ctx, host)
	if err != nil {
		return ctrl.Result{}, err
	}
	// Reads first. They are free to fail and be repeated.
	send, err := r.prepare(ctx, bmc, ra, host)
	if err != nil {
		var no notPossible
		if errors.As(err, &no) {
			return ctrl.Result{}, r.finish(ctx, ra, host, fleetv1.ActionFailed, no.Error())
		}
		return r.refused(ctx, ra, host, policy, err)
	}
	// The reads above can take a while, and someone may have thrown the stop
	// switch meanwhile.
	if frozen, err := r.frozenNow(ctx); err != nil || frozen {
		return ctrl.Result{RequeueAfter: poll}, err
	}

	ra.Status.Phase = fleetv1.ActionIssuing
	ra.Status.BlockedSince = nil
	ra.Status.Sends++
	ra.Status.Outcome = ""
	ra.Status.StartedAt = r.stamp()
	if err := r.Status().Update(ctx, ra); err != nil {
		return ctrl.Result{}, err // nothing was sent
	}
	r.Recorder.Eventf(host, corev1.EventTypeNormal, "ActionIssued", "%s", ra.Name)

	err = send(ctx)
	switch {
	case err == nil:
		return r.sent(ctx, ra, false, "accepted by the BMC")
	case redfish.NoEffect(err):
		ra.Status.Sends--
		return r.refused(ctx, ra, host, policy, err)
	default:
		return r.sent(ctx, ra, true, "unknown whether the request arrived: "+err.Error())
	}
}

func (r *RepairActionReconciler) sent(ctx context.Context, ra *fleetv1.RepairAction, ambiguous bool, outcome string) (ctrl.Result, error) {
	ra.Status.Phase = fleetv1.ActionWaiting
	ra.Status.Ambiguous = ambiguous
	ra.Status.Outcome = outcome
	return ctrl.Result{RequeueAfter: poll}, r.Status().Update(ctx, ra)
}

func (r *RepairActionReconciler) frozenNow(ctx context.Context) (bool, error) {
	p, _, err := LoadPolicy(ctx, r.Live)
	return p.frozen() != "", err
}

// refused puts the action back in Pending after an attempt that provably did
// nothing. A BMC that rejects the request itself gets a few tries. One that is
// away, busy or refuses the login gets as long as a boot may take: climbing
// the ladder would not help, since every rung goes through the same BMC.
func (r *RepairActionReconciler) refused(ctx context.Context, ra *fleetv1.RepairAction, host *fleetv1.GpuHost, policy Policy, cause error) (ctrl.Result, error) {
	ra.Status.Phase = fleetv1.ActionPending
	ra.Status.Outcome = "will retry: " + cause.Error()
	if redfish.Rejected(cause) {
		ra.Status.Refusals++
		if ra.Status.Refusals >= maxRefusals {
			return ctrl.Result{}, r.finish(ctx, ra, host, fleetv1.ActionFailed, fmt.Sprintf("refused %d times: %v", ra.Status.Refusals, cause))
		}
		return ctrl.Result{RequeueAfter: time.Duration(ra.Status.Refusals) * poll}, r.Status().Update(ctx, ra)
	}
	if ra.Status.BlockedSince == nil {
		ra.Status.BlockedSince = r.stamp()
	} else if r.now().Sub(ra.Status.BlockedSince.Time) > policy.BootTimeout {
		return ctrl.Result{}, r.finish(ctx, ra, host, fleetv1.ActionFailed, "BMC not usable: "+cause.Error())
	}
	return ctrl.Result{RequeueAfter: 5 * poll}, r.Status().Update(ctx, ra)
}

// notPossible is a reason the action can never work on this host.
type notPossible string

func (n notPossible) Error() string { return string(n) }

// prepare does every read an action needs and returns the function that sends
// it.
func (r *RepairActionReconciler) prepare(ctx context.Context, bmc BMC, ra *fleetv1.RepairAction, host *fleetv1.GpuHost) (func(context.Context) error, error) {
	if ra.Spec.Action == fleetv1.ActionResetGPU {
		sys := gpuSystem(host)
		gpus, err := bmc.GPUs(ctx, sys)
		if err != nil {
			return nil, err
		}
		ids, err := resetTargets(host, gpus)
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context) error {
			for i, id := range ids {
				if i > 0 {
					if frozen, err := r.frozenNow(ctx); err != nil || frozen {
						return fmt.Errorf("stopped after %d of %d GPUs", i, len(ids))
					}
				}
				if err := bmc.ResetGPU(ctx, sys, id); err != nil {
					if i > 0 {
						// An earlier GPU was reset, so the action as a whole
						// must not be repeated.
						return fmt.Errorf("%s after %d other GPU(s) were reset: %s", id, i, err.Error())
					}
					return err
				}
			}
			return nil
		}, nil
	}

	resetType := redfish.PowerCycle
	if ra.Spec.Action == fleetv1.ActionFullPowerCycle {
		resetType = redfish.FullPowerCycle
	}
	sys, err := bmc.GetSystem(ctx, host.Spec.BMC.SystemID)
	if err != nil {
		return nil, err
	}
	if !sys.Supports(resetType) {
		return nil, notPossible("BMC does not support " + resetType)
	}
	var node corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: ra.Spec.NodeName}, &node); err != nil {
		return nil, err
	}
	ra.Status.LastResetBefore = sys.LastResetTime
	ra.Status.BootIDBefore = node.Status.NodeInfo.BootID
	return func(ctx context.Context) error { return bmc.Reset(ctx, host.Spec.BMC.SystemID, resetType) }, nil
}

// resetTargets maps the GPUs named in the evidence to Redfish processors: by
// UUID when the BMC reports one, else by position. Evidence without a GPU
// means every GPU.
func resetTargets(host *fleetv1.GpuHost, gpus []redfish.GPU) ([]string, error) {
	if len(gpus) == 0 {
		return nil, notPossible("BMC lists no GPU processors")
	}
	norm := func(u string) string { return strings.TrimPrefix(strings.ToLower(u), "gpu-") }
	byUUID := map[string]string{}
	for _, g := range gpus {
		if g.UUID != "" {
			byUUID[norm(g.UUID)] = g.ID
		}
	}
	seen := map[string]bool{}
	var ids []string
	for _, e := range host.Status.Evidence {
		if e.Fault != host.Status.Fault || e.GPU == "" {
			continue
		}
		id := byUUID[norm(e.UUID)]
		if id == "" {
			i, err := strconv.Atoi(e.GPU)
			if err != nil || i < 0 || i >= len(gpus) {
				return nil, notPossible("no Redfish processor for GPU " + e.GPU)
			}
			id = gpus[i].ID
		}
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		for _, g := range gpus {
			ids = append(ids, g.ID)
		}
	}
	return ids, nil
}

// await waits for a sent request to take effect.
func (r *RepairActionReconciler) await(ctx context.Context, ra *fleetv1.RepairAction, host *fleetv1.GpuHost, policy Policy) (ctrl.Result, error) {
	waited := r.now().Sub(ra.Status.StartedAt.Time)
	again := ctrl.Result{RequeueAfter: poll}
	if ra.Spec.Action == fleetv1.ActionResetGPU {
		// Redfish has no "reset finished" signal for a processor. The
		// burn-in is the check.
		if waited < policy.ResetSettle {
			return again, nil
		}
		if err := r.restartPods(ctx, ra.Spec.NodeName, policy); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.finish(ctx, ra, host, fleetv1.ActionSucceeded, settled(ra, "GPU reset"))
	}

	back, err := r.restarted(ctx, ra, host, policy)
	if err != nil {
		logf.FromContext(ctx).V(1).Info("host not readable yet", "err", err.Error())
	}
	if back {
		if err := r.restartPods(ctx, ra.Spec.NodeName, policy); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.finish(ctx, ra, host, fleetv1.ActionSucceeded, "host restarted")
	}
	if waited > policy.BootTimeout {
		return ctrl.Result{}, r.finish(ctx, ra, host, fleetv1.ActionFailed, settled(ra, "no restart seen before the boot timeout"))
	}
	return again, nil
}

func settled(ra *fleetv1.RepairAction, what string) string {
	if ra.Status.Ambiguous {
		return what + " (unknown whether the BMC received it)"
	}
	return what
}

// restarted reports whether the host is back up after a power cycle. Power
// being on is not enough, since a host is on long before it has booted, and
// neither is a Ready node, which stays Ready for a while after it dies. A new
// boot id comes only from the kubelet of the new boot.
func (r *RepairActionReconciler) restarted(ctx context.Context, ra *fleetv1.RepairAction, host *fleetv1.GpuHost, policy Policy) (bool, error) {
	bmc, err := r.Connect(ctx, host)
	if err != nil {
		return false, err
	}
	sys, err := bmc.GetSystem(ctx, host.Spec.BMC.SystemID)
	if err != nil {
		return false, err
	}
	var node corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: ra.Spec.NodeName}, &node); err != nil {
		return false, err
	}
	changed := node.Status.NodeInfo.BootID != ra.Status.BootIDBefore
	if policy.RestartOnBMC {
		changed = changed || (sys.LastResetTime != "" && sys.LastResetTime != ra.Status.LastResetBefore)
	}
	return sys.PowerState == "On" && nodeReady(&node) && changed, nil
}

func nodeReady(node *corev1.Node) bool {
	for _, c := range node.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// restartPods deletes the DaemonSet pods the policy names on the node, so that
// they come back without what they remember of the fault.
func (r *RepairActionReconciler) restartPods(ctx context.Context, node string, policy Policy) error {
	for _, sel := range policy.RestartPods {
		var pods corev1.PodList
		if err := r.List(ctx, &pods, client.MatchingFields{PodNodeIndex: node}, client.MatchingLabelsSelector{Selector: sel}); err != nil {
			return err
		}
		for i := range pods.Items {
			if err := r.Delete(ctx, &pods.Items[i]); client.IgnoreNotFound(err) != nil {
				return err
			}
		}
	}
	return nil
}

func cordonOwner(ra *fleetv1.RepairAction, host *fleetv1.GpuHost) string {
	return fmt.Sprintf("%s/%d", host.UID, ra.Spec.Cycle)
}

func (r *RepairActionReconciler) cordon(ctx context.Context, name, owner string) error {
	var node corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: name}, &node); err != nil {
		return err
	}
	if node.Spec.Unschedulable {
		return nil
	}
	old := node.DeepCopy()
	node.Spec.Unschedulable = true
	metav1.SetMetaDataAnnotation(&node.ObjectMeta, cordonedBy, owner)
	// The lock makes this fail if an operator cordoned the node just now.
	return r.Patch(ctx, &node, client.MergeFromWithOptions(old, client.MergeFromWithOptimisticLock{}))
}

func (r *RepairActionReconciler) uncordon(ctx context.Context, name, owner string) error {
	var node corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: name}, &node); err != nil {
		return err
	}
	if node.Annotations[cordonedBy] != owner {
		return nil
	}
	old := node.DeepCopy()
	node.Spec.Unschedulable = false
	delete(node.Annotations, cordonedBy)
	return r.Patch(ctx, &node, client.MergeFromWithOptions(old, client.MergeFromWithOptimisticLock{}))
}

// drain evicts the node's pods through the eviction API, so
// PodDisruptionBudgets hold. It waits for as long as a budget says no. On a
// node that is down, pods past their grace period no longer count: no kubelet
// is left to confirm them, and the power cycle is what will bring it back.
func (r *RepairActionReconciler) drain(ctx context.Context, ra *fleetv1.RepairAction, host *fleetv1.GpuHost) (ctrl.Result, error) {
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.MatchingFields{PodNodeIndex: ra.Spec.NodeName}); err != nil {
		return ctrl.Result{}, err
	}
	var node corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: ra.Spec.NodeName}, &node); err != nil {
		return ctrl.Result{}, err
	}
	down := !nodeReady(&node)
	left := 0
	var refusal error
	for i := range pods.Items {
		p := &pods.Items[i]
		if down && p.DeletionTimestamp != nil && r.now().After(p.DeletionTimestamp.Time) {
			continue
		}
		_, static := p.Annotations[corev1.MirrorPodAnnotationKey]
		owner := metav1.GetControllerOf(p)
		if static || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed || (owner != nil && owner.Kind == "DaemonSet") {
			continue
		}
		left++
		if p.DeletionTimestamp != nil {
			continue
		}
		err := r.SubResource("eviction").Create(ctx, p, &policyv1.Eviction{ObjectMeta: metav1.ObjectMeta{Name: p.Name, Namespace: p.Namespace}})
		if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsTooManyRequests(err) {
			refusal = fmt.Errorf("evict %s/%s: %w", p.Namespace, p.Name, err)
		}
	}
	if refusal != nil {
		return r.waiting(ctx, ra, fmt.Sprintf("waiting for %d pod(s) to leave; %v", left, refusal))
	}
	if left == 0 {
		return ctrl.Result{}, r.finish(ctx, ra, host, fleetv1.ActionSucceeded, "node drained")
	}
	return r.waiting(ctx, ra, fmt.Sprintf("waiting for %d pod(s) to leave", left))
}

// burnIn runs the qualification Job. The Job carries the action's name, so
// creating it again finds the first one.
func (r *RepairActionReconciler) burnIn(ctx context.Context, ra *fleetv1.RepairAction, host *fleetv1.GpuHost, policy Policy) (ctrl.Result, error) {
	var job batchv1.Job
	err := r.Get(ctx, types.NamespacedName{Namespace: ra.Namespace, Name: ra.Name}, &job)
	if apierrors.IsNotFound(err) {
		job = BurnInJob(ra.Name, host, policy.BurnIn)
		if err := controllerutil.SetControllerReference(ra, &job, r.Scheme()); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.Create(ctx, &job); err != nil && !apierrors.IsAlreadyExists(err) {
			return ctrl.Result{}, err
		}
		return r.waiting(ctx, ra, "burn-in Job created")
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if !metav1.IsControlledBy(&job, ra) {
		return r.waiting(ctx, ra, "waiting for an older Job of the same name to be deleted")
	}
	for _, c := range job.Status.Conditions {
		if c.Status != corev1.ConditionTrue {
			continue
		}
		switch c.Type {
		case batchv1.JobComplete:
			return ctrl.Result{}, r.finish(ctx, ra, host, fleetv1.ActionSucceeded, "burn-in passed")
		// FailureTarget comes first. Failed waits for the pod to end, which
		// never happens on a node that hangs.
		case batchv1.JobFailed, batchv1.JobFailureTarget:
			return ctrl.Result{}, r.finish(ctx, ra, host, fleetv1.ActionFailed, "burn-in failed: "+c.Reason)
		}
	}
	return r.waiting(ctx, ra, "burn-in running")
}

// BurnInJob builds the qualification Job for a host.
func BurnInJob(name string, host *fleetv1.GpuHost, b fleetv1.BurnInSpec) batchv1.Job {
	labels := map[string]string{HostLabel: host.Name}
	return batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: host.Namespace, Labels: labels},
		Spec: batchv1.JobSpec{
			BackoffLimit:          ptr.To[int32](0),
			ActiveDeadlineSeconds: ptr.To(max(int64(b.Timeout.Seconds()), 1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
							MatchFields: []corev1.NodeSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{host.Spec.NodeName}}},
						}}},
					}},
					// It has to run on this node whatever its taints are. The
					// node is cordoned, and GPU nodes are often dedicated.
					Tolerations: []corev1.Toleration{{Operator: corev1.TolerationOpExists}},
					Containers: []corev1.Container{{
						Name: "burn-in", Image: b.Image, Command: b.Command, Args: b.Args, Resources: b.Resources,
						Env: []corev1.EnvVar{
							{Name: "HOST_NAME", Value: host.Name},
							{Name: "NODE_NAME", Value: host.Spec.NodeName},
							{Name: "GPU_COUNT", Value: strconv.Itoa(host.Spec.GPUCount)},
							{Name: "METRICS_ENDPOINT", Value: host.Spec.Metrics.Endpoint},
						},
					}},
				},
			},
		},
	}
}

// waiting records progress of an idempotent action.
func (r *RepairActionReconciler) waiting(ctx context.Context, ra *fleetv1.RepairAction, outcome string) (ctrl.Result, error) {
	res := ctrl.Result{RequeueAfter: poll}
	if ra.Status.Phase == fleetv1.ActionWaiting && ra.Status.Outcome == outcome {
		return res, nil
	}
	if ra.Status.StartedAt == nil {
		ra.Status.StartedAt = r.stamp()
		ra.Status.Sends = 1
	}
	ra.Status.Phase = fleetv1.ActionWaiting
	ra.Status.Outcome = outcome
	return res, r.Status().Update(ctx, ra)
}

func (r *RepairActionReconciler) finishOr(ctx context.Context, ra *fleetv1.RepairAction, host *fleetv1.GpuHost, outcome string, err error) (ctrl.Result, error) {
	if err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, r.finish(ctx, ra, host, fleetv1.ActionSucceeded, outcome)
}

func (r *RepairActionReconciler) finish(ctx context.Context, ra *fleetv1.RepairAction, host *fleetv1.GpuHost, phase fleetv1.ActionPhase, outcome string) error {
	ra.Status.Phase = phase
	ra.Status.Outcome = outcome
	ra.Status.FinishedAt = r.stamp()
	if ra.Status.StartedAt == nil {
		ra.Status.StartedAt = ra.Status.FinishedAt
		if !ra.Spec.Action.Disruptive() {
			ra.Status.Sends = 1
		}
	}
	if err := r.Status().Update(ctx, ra); err != nil {
		return err
	}
	action := string(ra.Spec.Action)
	actionsTotal.WithLabelValues(action, string(phase)).Inc()
	actionDuration.WithLabelValues(action, string(phase)).Observe(ra.Status.FinishedAt.Sub(ra.Status.StartedAt.Time).Seconds())
	if ra.Status.Ambiguous {
		ambiguousTotal.WithLabelValues(action).Inc()
	}
	kind := corev1.EventTypeNormal
	if phase == fleetv1.ActionFailed {
		kind = corev1.EventTypeWarning
	}
	r.Recorder.Eventf(host, kind, "Action"+string(phase), "%s: %s", ra.Name, outcome)
	return nil
}

func (r *RepairActionReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *RepairActionReconciler) stamp() *metav1.Time { return &metav1.Time{Time: r.now()} }

// SetupWithManager wires the reconciler and indexes pods by node.
func (r *RepairActionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &corev1.Pod{}, PodNodeIndex, PodNode); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&fleetv1.RepairAction{}).
		Owns(&batchv1.Job{}).
		WithOptions(controller.Options{MaxConcurrentReconciles: max(r.Workers, 1)}).
		Named("repairaction").
		Complete(r)
}

// PodNode is the index function for pods by node name.
func PodNode(o client.Object) []string { return []string{o.(*corev1.Pod).Spec.NodeName} }
