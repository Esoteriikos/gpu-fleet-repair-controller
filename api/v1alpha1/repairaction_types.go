package v1alpha1

import (
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ActionType is one side effect the controller can perform.
// +kubebuilder:validation:Enum=Cordon;Drain;ResetGPU;PowerCycle;FullPowerCycle;BurnIn;Uncordon
type ActionType string

const (
	ActionCordon     ActionType = "Cordon"
	ActionDrain      ActionType = "Drain"
	ActionResetGPU   ActionType = "ResetGPU"
	ActionPowerCycle ActionType = "PowerCycle"
	// ActionFullPowerCycle also drops standby power. It is the closest remote
	// equivalent of reseating the hardware.
	ActionFullPowerCycle ActionType = "FullPowerCycle"
	ActionBurnIn         ActionType = "BurnIn"
	ActionUncordon       ActionType = "Uncordon"
)

// Disruptive reports whether issuing the action twice could do harm. These
// actions follow the at-most-once protocol.
func (a ActionType) Disruptive() bool {
	return a == ActionResetGPU || a == ActionPowerCycle || a == ActionFullPowerCycle
}

// ActionPhase is where a RepairAction is.
// +kubebuilder:validation:Enum=Pending;Issuing;Waiting;Succeeded;Failed;DryRun
type ActionPhase string

const (
	// ActionPending: nothing has been sent, or the last request provably had
	// no effect.
	ActionPending ActionPhase = "Pending"
	// ActionIssuing: written before the request is sent. Whoever finds an
	// action in this phase must assume the request was sent.
	ActionIssuing ActionPhase = "Issuing"
	// ActionWaiting: the request was sent, its effect is not complete yet.
	ActionWaiting   ActionPhase = "Waiting"
	ActionSucceeded ActionPhase = "Succeeded"
	ActionFailed    ActionPhase = "Failed"
	ActionDryRun    ActionPhase = "DryRun"
)

// Terminal reports whether the phase is final.
func (p ActionPhase) Terminal() bool {
	return p == ActionSucceeded || p == ActionFailed || p == ActionDryRun
}

// RepairActionSpec is the request. It never changes once created.
type RepairActionSpec struct {
	// HostRef is the GpuHost name in the same namespace.
	HostRef string `json:"hostRef"`
	// NodeName is copied from the host so the action is self-contained.
	NodeName string     `json:"nodeName"`
	Action   ActionType `json:"action"`
	// IdempotencyKey equals metadata.name. It is repeated in the spec so a
	// reader can see the key without knowing the naming rule.
	IdempotencyKey string `json:"idempotencyKey"`
	// Cycle and Attempt say which repair cycle and attempt this belongs to.
	Cycle   int `json:"cycle"`
	Attempt int `json:"attempt"`
	// Fault is the fault class that caused the repair.
	// +optional
	Fault FaultClass `json:"fault,omitempty"`
}

// RepairActionStatus is the result.
type RepairActionStatus struct {
	// +optional
	Phase ActionPhase `json:"phase,omitempty"`
	// Sends counts requests that may have taken effect. For a disruptive
	// action it never exceeds 1.
	// +optional
	Sends int `json:"sends,omitempty"`
	// Refusals counts requests that provably had no effect: the BMC could not
	// be reached or answered with a client error.
	// +optional
	Refusals int `json:"refusals,omitempty"`
	// Ambiguous is true when the controller could not learn whether the
	// request reached the BMC and chose not to send it again.
	// +optional
	Ambiguous bool `json:"ambiguous,omitempty"`
	// BlockedSince is when the BMC first could not be used for this action.
	// +optional
	BlockedSince *metav1.Time `json:"blockedSince,omitempty"`
	// BootIDBefore and LastResetBefore are read before a power cycle is sent.
	// A change in either proves the host restarted.
	// +optional
	BootIDBefore string `json:"bootIDBefore,omitempty"`
	// +optional
	LastResetBefore string `json:"lastResetBefore,omitempty"`
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// +optional
	FinishedAt *metav1.Time `json:"finishedAt,omitempty"`
	// Outcome is a short result in words.
	// +optional
	Outcome string `json:"outcome,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=ra
// +kubebuilder:printcolumn:name="Host",type=string,JSONPath=`.spec.hostRef`
// +kubebuilder:printcolumn:name="Action",type=string,JSONPath=`.spec.action`
// +kubebuilder:printcolumn:name="Cycle",type=integer,JSONPath=`.spec.cycle`
// +kubebuilder:printcolumn:name="Attempt",type=integer,JSONPath=`.spec.attempt`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Sends",type=integer,JSONPath=`.status.sends`
// +kubebuilder:printcolumn:name="Outcome",type=string,JSONPath=`.status.outcome`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// RepairAction records one side effect on one host. Its name is the
// idempotency key, so the API server refuses a second copy.
type RepairAction struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   RepairActionSpec   `json:"spec"`
	Status RepairActionStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// RepairActionList is a list of RepairAction.
type RepairActionList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []RepairAction `json:"items"`
}

// ActionKey builds the idempotency key for one action on one host.
func ActionKey(host string, cycle, attempt int, action ActionType) string {
	return fmt.Sprintf("%s-c%d-a%d-%s", host, cycle, attempt, strings.ToLower(string(action)))
}

func init() {
	SchemeBuilder.Register(&RepairAction{}, &RepairActionList{})
}
