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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// TalosConfigSpec is the Talos bootstrap config of one Machine.
type TalosConfigSpec struct {
	// TODO: add the fields of proposal-v1alpha3 examples/providers/talos/talosconfig.yaml
	// when the bootstrap provider is built; the install record needs none of them.
}

// TalosConfigStatus is the observed state of the Machine's Talos config.
type TalosConfigStatus struct {
	// Install is the in-place OS install the cluster provider started on the
	// Machine and has not finished. At most one per cluster (ADR 0022).
	// +optional
	Install *InstallStatus `json:"install,omitempty"`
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
