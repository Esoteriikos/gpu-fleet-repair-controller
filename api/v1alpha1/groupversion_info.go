// Package v1alpha1 contains the fleet.gpu.example.io API types.
//
// +kubebuilder:object:generate=true
// +groupName=fleet.gpu.example.io
package v1alpha1

import (
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/scheme"
)

var (
	// GroupVersion identifies the API group and version.
	GroupVersion = schema.GroupVersion{Group: "fleet.gpu.example.io", Version: "v1alpha1"}

	// SchemeBuilder registers the types with a scheme.
	SchemeBuilder = &scheme.Builder{GroupVersion: GroupVersion}

	// AddToScheme adds the types to a scheme.
	AddToScheme = SchemeBuilder.AddToScheme
)
