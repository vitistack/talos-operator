/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha3

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// TalosConfigSpec is the Talos bootstrap config of one Machine. Whoever
// creates the Machine fills it in: the per-machine fields, and a copy of the
// class's template, so a later template edit doesn't reach the Machine.
type TalosConfigSpec struct {
	// ClusterName is the KubernetesCluster in the TalosConfig's namespace.
	// +kubebuilder:validation:MinLength=1
	ClusterName string `json:"clusterName"`
	Role        Role   `json:"role"`
	// Version is the Kubernetes version, e.g. 1.33.2.
	// +kubebuilder:validation:MinLength=1
	Version string `json:"version"`
	// OSVersion is the Talos version, e.g. v1.14.2.
	// +kubebuilder:validation:MinLength=1
	OSVersion string `json:"osVersion"`
	// Labels are the Kubernetes Node labels.
	// +optional
	Labels map[string]string `json:"labels,omitempty"`
	// Taints are the Kubernetes Node taints.
	// +optional
	// +listType=atomic
	Taints []corev1.Taint `json:"taints,omitempty"`
	// TemplateRef is the template the spec was copied from (display).
	// +optional
	TemplateRef *TemplateReference `json:"templateRef,omitempty"`
	// Template is a copy of the template's spec.
	Template TalosConfigTemplateSpec `json:"template"`
}

// Role is a Machine's role in its cluster.
// +kubebuilder:validation:Enum=controlplane;worker
type Role string

// Roles, the values of the vitistack.io/role label.
const (
	RoleControlPlane Role = "controlplane"
	RoleWorker       Role = "worker"
)

// TemplateReference names a bootstrap config template.
type TemplateReference struct {
	// +kubebuilder:validation:MinLength=1
	Group string `json:"group"`
	// +kubebuilder:validation:MinLength=1
	Kind string `json:"kind"`
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
}

// TalosConfigStatus is the generic bootstrap contract (proposal §8.2), the
// Talos-specific display fields, and the install record.
type TalosConfigStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// DataSecretName is the Secret with the data to deliver at first boot.
	// +optional
	DataSecretName string `json:"dataSecretName,omitempty"`
	// DataFormat is how the machine provider delivers the data, e.g. nocloud.
	// +optional
	DataFormat string `json:"dataFormat,omitempty"`
	// Image is the image to boot.
	// +optional
	Image string `json:"image,omitempty"`
	// +optional
	Versions *Versions `json:"versions,omitempty"`
	// Conditions are Accepted and BootstrapReady.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// RenderedContract is the Talos config contract rendered, e.g. v1.14.
	// +optional
	RenderedContract string `json:"renderedContract,omitempty"`
	// SchematicID is the image factory schematic of Image.
	// +optional
	SchematicID string `json:"schematicID,omitempty"`
	// ConfigHash is the SHA-256 of the rendered data, e.g. sha256:3f1c....
	// +optional
	ConfigHash string `json:"configHash,omitempty"`
	// Install is the in-place OS install the cluster provider started on the
	// Machine and has not finished. At most one per cluster (ADR 0022).
	// +optional
	Install *InstallStatus `json:"install,omitempty"`
}

// Versions are the versions the data was rendered for (display).
type Versions struct {
	// +optional
	Kubernetes string `json:"kubernetes,omitempty"`
	// +optional
	OS string `json:"os,omitempty"`
}

// InstallStatus records an in-place OS install until the node runs it.
type InstallStatus struct {
	// OSVersion is the version installed.
	// +kubebuilder:validation:MinLength=1
	OSVersion string `json:"osVersion"`
	// BootID is the node's boot ID when the install was made; a new one
	// means the node has rebooted.
	// +kubebuilder:validation:MinLength=1
	BootID string `json:"bootID"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:ac:generate=true

// TalosConfig is the Talos bootstrap config of one Machine, owned by the
// Machine.
type TalosConfig struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec TalosConfigSpec `json:"spec,omitzero"`

	// +optional
	Status TalosConfigStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// TalosConfigList is a list of TalosConfigs.
type TalosConfigList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []TalosConfig `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &TalosConfig{}, &TalosConfigList{})
		return nil
	})
}
