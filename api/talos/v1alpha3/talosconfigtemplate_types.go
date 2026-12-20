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

// TalosConfigTemplateSpec is the Talos config intent a class gives its
// Machines. It holds no versions: the bootstrap provider renders it for each
// Machine's Talos version, and an edit reaches a Machine only when the
// Machine is created or upgraded (ADR 0024).
type TalosConfigTemplateSpec struct {
	Image InstallerImage `json:"image"`
	// +optional
	Network NetworkIntent `json:"network,omitzero"`
	// +optional
	Kubelet KubeletIntent `json:"kubelet,omitzero"`
	// MachineClasses adds settings for Machines of a machine class, keyed by
	// class name.
	// +optional
	MachineClasses map[string]MachineClassIntent `json:"machineClasses,omitempty"`
	// Patches are raw Talos config patches, applied in order to the Talos
	// versions they declare.
	// +optional
	// +listType=atomic
	Patches []VersionedPatch `json:"patches,omitempty"`
}

// InstallerImage declares the image factory installer the Machines boot and
// install (ADR 0019).
type InstallerImage struct {
	// Factory is the image factory host, e.g. factory.sky.nhn.no.
	// +kubebuilder:validation:MinLength=1
	Factory string `json:"factory"`
	// Platform is the Talos platform, e.g. nocloud. It must match a data
	// format the machine provider delivers.
	// +kubebuilder:validation:MinLength=1
	Platform string `json:"platform"`
	// Extensions are system extensions baked into the image, e.g.
	// siderolabs/iscsi-tools.
	// +optional
	// +listType=set
	Extensions []string `json:"extensions,omitempty"`
}

// NetworkIntent is the network every Machine of the template gets. Addresses
// are per Machine and come from its NetworkConfiguration.
type NetworkIntent struct {
	// +optional
	// +listType=atomic
	Nameservers []string `json:"nameservers,omitempty"`
	// +optional
	// +listType=atomic
	TimeServers []string `json:"timeServers,omitempty"`
	// +optional
	HostDNS *HostDNS `json:"hostDNS,omitempty"`
	// Links name network links by hardware, never by kernel name, which
	// depends on the image.
	// +optional
	// +listType=map
	// +listMapKey=alias
	// +kubebuilder:validation:MaxItems=1
	Links []Link `json:"links,omitempty"`
}

// HostDNS configures Talos' host DNS resolver.
type HostDNS struct {
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// +optional
	ForwardKubeDNSToHost bool `json:"forwardKubeDNSToHost,omitempty"`
}

// Link is one network link, named by an alias and selected by hardware.
type Link struct {
	// Alias is the link's name in the Talos config, e.g. net0.
	// +kubebuilder:validation:MinLength=1
	Alias  string       `json:"alias"`
	Select LinkSelector `json:"select"`
	// +optional
	// +kubebuilder:validation:Minimum=576
	// +kubebuilder:validation:Maximum=9216
	MTU int32 `json:"mtu,omitempty"`
}

// LinkSelector selects a link by hardware.
type LinkSelector struct {
	// MAC selects by MAC address. primary is the first interface in
	// Machine.status.hardware.interfaces.
	// +kubebuilder:validation:Enum=primary
	MAC string `json:"mac"`
}

// KubeletIntent configures the kubelet.
type KubeletIntent struct {
	// +optional
	ExtraArgs map[string]string `json:"extraArgs,omitempty"`
}

// MachineClassIntent is what Machines of one machine class add, e.g. GPU
// drivers.
type MachineClassIntent struct {
	// Extensions are added to the image's extensions.
	// +optional
	// +listType=set
	Extensions []string `json:"extensions,omitempty"`
	// +optional
	// +listType=set
	KernelModules []string `json:"kernelModules,omitempty"`
}

// VersionedPatch is a raw Talos config patch for a range of Talos versions.
type VersionedPatch struct {
	// OSVersions is a semver constraint, e.g. ">=1.12.0 <1.14.0".
	// +kubebuilder:validation:MinLength=1
	OSVersions string `json:"osVersions"`
	// Patch is a strategic merge patch in YAML.
	// +kubebuilder:validation:MinLength=1
	Patch string `json:"patch"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster

// TalosConfigTemplate is a class's Talos config template. Whoever creates a
// Machine copies its spec into the Machine's TalosConfig.
type TalosConfigTemplate struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`
	Spec              TalosConfigTemplateSpec `json:"spec"`
}

// +kubebuilder:object:root=true

// TalosConfigTemplateList is a list of TalosConfigTemplates.
type TalosConfigTemplateList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []TalosConfigTemplate `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &TalosConfigTemplate{}, &TalosConfigTemplateList{})
		return nil
	})
}
