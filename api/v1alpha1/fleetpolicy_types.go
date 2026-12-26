package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// FleetPolicySpec holds the guards. One cluster-scoped object named "default".
type FleetPolicySpec struct {
	// MaxConcurrentPerRack caps hosts in Draining, Repairing or BurnIn per rack.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	MaxConcurrentPerRack int `json:"maxConcurrentPerRack,omitempty"`
	// MaxRepairAttempts is how many attempts before a host is Retired.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	MaxRepairAttempts int `json:"maxRepairAttempts,omitempty"`
	// Cooldown is how long after returning to Healthy a host may not be repaired again.
	// +kubebuilder:default="2m"
	Cooldown metav1.Duration `json:"cooldown,omitempty"`
	// Strikes is how many consecutive scrapes a rule must fire before Suspect.
	// +kubebuilder:default=2
	// +kubebuilder:validation:Minimum=1
	Strikes int `json:"strikes,omitempty"`
	// MaxSuspectFraction: if more than this fraction of hosts turned Suspect
	// within SuspectWindow, no new repair starts. 0 disables the guard.
	// +kubebuilder:default="0.5"
	// +kubebuilder:validation:Pattern=`^(0(\.[0-9]+)?|1(\.0+)?)$`
	MaxSuspectFraction string `json:"maxSuspectFraction,omitempty"`
	// +kubebuilder:default="5m"
	SuspectWindow metav1.Duration `json:"suspectWindow,omitempty"`
	// Stop freezes every host where it is. No request is sent while it is set.
	// +optional
	Stop bool `json:"stop,omitempty"`
	// DryRun records the action a Suspect host would get and performs nothing.
	// Hosts already under repair are frozen as with Stop.
	// +optional
	DryRun bool `json:"dryRun,omitempty"`
	// BootTimeout is how long a host may take to come back after a power cycle
	// before the attempt counts as failed.
	// +kubebuilder:default="15m"
	BootTimeout metav1.Duration `json:"bootTimeout,omitempty"`
	// ResetSettle is how long to wait after a GPU reset before the burn-in.
	// +kubebuilder:default="15s"
	ResetSettle metav1.Duration `json:"resetSettle,omitempty"`
	// TempLimitCelsius is the temperature above which a hardware thermal
	// slowdown counts as a fault.
	// +kubebuilder:default=90
	// +kubebuilder:validation:Minimum=1
	TempLimitCelsius int `json:"tempLimitCelsius,omitempty"`
	// RestartSignal says what proves that a host has restarted. NodeBootID
	// waits for the node to report a new boot id, which means the operating
	// system is back. BMC accepts a new LastResetTime, for nodes whose boot id
	// does not follow the host, as in kind.
	// +kubebuilder:default=NodeBootID
	// +kubebuilder:validation:Enum=NodeBootID;BMC
	RestartSignal string `json:"restartSignal,omitempty"`
	// RestartPods picks DaemonSet pods to delete on a repaired node, so that
	// they start clean: dcgm-exporter, which keeps the last XID, and the
	// NVIDIA device plugin, which keeps a GPU marked unhealthy.
	// +optional
	RestartPods []metav1.LabelSelector `json:"restartPods,omitempty"`
	BurnIn      BurnInSpec             `json:"burnIn"`
}

// Values of FleetPolicySpec.RestartSignal.
const (
	RestartSignalNodeBootID = "NodeBootID"
	RestartSignalBMC        = "BMC"
)

// BurnInSpec is the qualification Job run on a repaired node. The Job passes
// when its container exits 0. HOST_NAME, NODE_NAME, GPU_COUNT and
// METRICS_ENDPOINT are set in its environment.
type BurnInSpec struct {
	Image string `json:"image"`
	// Command is the qualification command, for example ["dcgmi","diag","-r","3"].
	// +optional
	Command []string `json:"command,omitempty"`
	// +optional
	Args []string `json:"args,omitempty"`
	// Resources for the container, for example nvidia.com/gpu limits.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
	// Timeout ends a hung burn-in, which then counts as failed.
	// +kubebuilder:default="1h"
	Timeout metav1.Duration `json:"timeout,omitempty"`
}

// FleetPolicyStatus reports what the guards are doing.
type FleetPolicyStatus struct {
	// +optional
	StormActive bool `json:"stormActive,omitempty"`
	// +optional
	RecentSuspects int `json:"recentSuspects,omitempty"`
	// +optional
	Hosts int `json:"hosts,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=fp
// +kubebuilder:printcolumn:name="Stop",type=boolean,JSONPath=`.spec.stop`
// +kubebuilder:printcolumn:name="DryRun",type=boolean,JSONPath=`.spec.dryRun`
// +kubebuilder:printcolumn:name="PerRack",type=integer,JSONPath=`.spec.maxConcurrentPerRack`
// +kubebuilder:printcolumn:name="Storm",type=boolean,JSONPath=`.status.stormActive`

// FleetPolicy holds the fleet-wide guards.
type FleetPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   FleetPolicySpec   `json:"spec,omitempty"`
	Status FleetPolicyStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// FleetPolicyList is a list of FleetPolicy.
type FleetPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []FleetPolicy `json:"items"`
}

// DefaultPolicyName is the one FleetPolicy the controller reads.
const DefaultPolicyName = "default"

func init() {
	SchemeBuilder.Register(&FleetPolicy{}, &FleetPolicyList{})
}
