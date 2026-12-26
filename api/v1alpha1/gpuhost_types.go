package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// HostPhase is one state of the GpuHost state machine.
// +kubebuilder:validation:Enum=Healthy;Suspect;Draining;Repairing;BurnIn;Retired
type HostPhase string

const (
	PhaseHealthy   HostPhase = "Healthy"
	PhaseSuspect   HostPhase = "Suspect"
	PhaseDraining  HostPhase = "Draining"
	PhaseRepairing HostPhase = "Repairing"
	PhaseBurnIn    HostPhase = "BurnIn"
	PhaseRetired   HostPhase = "Retired"
)

// FaultClass names the kind of fault the evaluator found.
type FaultClass string

const (
	FaultXID              FaultClass = "XID"
	FaultBusLoss          FaultClass = "BusLoss"
	FaultECCUncorrectable FaultClass = "ECCUncorrectable"
	FaultThermal          FaultClass = "Thermal"
	FaultDriverLoss       FaultClass = "DriverLoss"
	FaultLinkDown         FaultClass = "LinkDown"
	FaultBMCCritical      FaultClass = "BMCCritical"
)

// Condition types on GpuHost.status.conditions.
const (
	ConditionSuspect      = "Suspect"
	ConditionObservable   = "Observable"
	ConditionWaiting      = "Waiting"
	ConditionRepairResult = "RepairResult"
)

// BMCSpec says how to reach the host's baseboard management controller.
type BMCSpec struct {
	// Address is the base URL of the Redfish service, for example
	// https://10.0.12.7.
	Address string `json:"address"`
	// SystemID is the Redfish ComputerSystem id under /redfish/v1/Systems/.
	SystemID string `json:"systemID"`
	// GPUSystemID is the ComputerSystem that lists the GPUs as Processors, when
	// it is not SystemID. HGX baseboards expose them under their own system.
	// +optional
	GPUSystemID string `json:"gpuSystemID,omitempty"`
	// CredentialsSecretRef names a Secret in the host's namespace with keys
	// "username" and "password".
	// +optional
	CredentialsSecretRef string `json:"credentialsSecretRef,omitempty"`
	// InsecureSkipVerify disables TLS verification for self-signed BMCs.
	// +optional
	InsecureSkipVerify bool `json:"insecureSkipVerify,omitempty"`
}

// MetricsSpec says where the host's DCGM exporter is scraped.
type MetricsSpec struct {
	// Endpoint is the full URL of the DCGM exporter metrics page.
	Endpoint string `json:"endpoint"`
}

// GpuHostSpec describes a GPU host the controller looks after.
type GpuHostSpec struct {
	// NodeName is the Kubernetes node this host is.
	NodeName string `json:"nodeName"`
	// Rack groups hosts for the per-rack concurrency cap.
	Rack    string      `json:"rack"`
	BMC     BMCSpec     `json:"bmc"`
	Metrics MetricsSpec `json:"metrics"`
	// GPUCount is how many GPUs the host should report. Fewer means driver loss.
	// +kubebuilder:validation:Minimum=1
	GPUCount int `json:"gpuCount"`
}

// Evidence is one observation that supported a verdict.
type Evidence struct {
	// Source is "dcgm" or "redfish".
	Source string `json:"source"`
	// Metric is the DCGM field or Redfish property.
	Metric string `json:"metric"`
	// GPU is the GPU index if the evidence is per GPU.
	// +optional
	GPU string `json:"gpu,omitempty"`
	// UUID is the GPU UUID as DCGM reports it.
	// +optional
	UUID string `json:"uuid,omitempty"`
	// Value is the observed value as text.
	Value string `json:"value"`
	// Fault is the fault class this evidence supports.
	Fault      FaultClass  `json:"fault"`
	ObservedAt metav1.Time `json:"observedAt"`
}

// Transition is one state change in the host's history.
type Transition struct {
	// From is empty for the first entry.
	// +optional
	From   HostPhase   `json:"from,omitempty"`
	To     HostPhase   `json:"to"`
	Reason string      `json:"reason"`
	At     metav1.Time `json:"at"`
}

// GpuHostStatus is what the controller knows about a host.
type GpuHostStatus struct {
	// +optional
	Phase HostPhase `json:"phase,omitempty"`
	// Fault is the fault class being repaired, if any.
	// +optional
	Fault FaultClass `json:"fault,omitempty"`
	// Cycle counts repair cycles. It increments when a host leaves Healthy for
	// repair and is part of every RepairAction name.
	// +optional
	Cycle int `json:"cycle,omitempty"`
	// Attempt counts repair attempts within the current cycle, starting at 1.
	// +optional
	Attempt int `json:"attempt,omitempty"`
	// CurrentAction is the name of the RepairAction in flight.
	// +optional
	CurrentAction string `json:"currentAction,omitempty"`
	// Strikes is how many consecutive scrapes the current rule has fired.
	// +optional
	Strikes int `json:"strikes,omitempty"`
	// LastHealthyAt is when the host last entered Healthy, for cooldown.
	// +optional
	LastHealthyAt *metav1.Time `json:"lastHealthyAt,omitempty"`
	// SuspectAt is when the host last entered Suspect, for the storm guard.
	// +optional
	SuspectAt *metav1.Time `json:"suspectAt,omitempty"`
	// +optional
	Evidence []Evidence `json:"evidence,omitempty"`
	// +optional
	History []Transition `json:"history,omitempty"`
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=gh
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 40",message="name must be at most 40 characters: action and Job names are built from it"
// +kubebuilder:printcolumn:name="Node",type=string,JSONPath=`.spec.nodeName`
// +kubebuilder:printcolumn:name="Rack",type=string,JSONPath=`.spec.rack`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Fault",type=string,JSONPath=`.status.fault`
// +kubebuilder:printcolumn:name="Cycle",type=integer,JSONPath=`.status.cycle`
// +kubebuilder:printcolumn:name="Attempt",type=integer,JSONPath=`.status.attempt`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// GpuHost is a GPU server the controller watches and repairs.
type GpuHost struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   GpuHostSpec   `json:"spec"`
	Status GpuHostStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// GpuHostList is a list of GpuHost.
type GpuHostList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []GpuHost `json:"items"`
}

func init() {
	SchemeBuilder.Register(&GpuHost{}, &GpuHostList{})
}
