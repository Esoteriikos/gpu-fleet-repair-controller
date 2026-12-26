package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	fleetv1 "github.com/Esoteriikos/gpu-fleet-repair-controller/api/v1alpha1"
	"github.com/Esoteriikos/gpu-fleet-repair-controller/internal/redfish"
)

// BMC is the part of the Redfish client the reconcilers use.
type BMC interface {
	GetSystem(ctx context.Context, id string) (*redfish.System, error)
	GPUs(ctx context.Context, id string) ([]redfish.GPU, error)
	Reset(ctx context.Context, id, resetType string) error
	ResetGPU(ctx context.Context, id, processor string) error
	EventLog(ctx context.Context, id string) ([]redfish.LogEntry, error)
}

// ConnectBMC returns a client for one host's BMC.
type ConnectBMC func(ctx context.Context, host *fleetv1.GpuHost) (BMC, error)

// +kubebuilder:rbac:groups="",namespace=gpu-fleet,resources=secrets,verbs=get

// RedfishConnector reads the host's credentials Secret through r and returns
// a Redfish client.
func RedfishConnector(r client.Reader) ConnectBMC {
	return func(ctx context.Context, host *fleetv1.GpuHost) (BMC, error) {
		b := host.Spec.BMC
		var user, pass string
		if b.CredentialsSecretRef != "" {
			var s corev1.Secret
			if err := r.Get(ctx, types.NamespacedName{Namespace: host.Namespace, Name: b.CredentialsSecretRef}, &s); err != nil {
				return nil, fmt.Errorf("BMC credentials: %w", err)
			}
			user, pass = string(s.Data["username"]), string(s.Data["password"])
		}
		return redfish.New(b.Address, user, pass, b.InsecureSkipVerify), nil
	}
}

func gpuSystem(host *fleetv1.GpuHost) string {
	if host.Spec.BMC.GPUSystemID != "" {
		return host.Spec.BMC.GPUSystemID
	}
	return host.Spec.BMC.SystemID
}
