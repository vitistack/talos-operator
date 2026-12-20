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

// TalosClusterConfigSpec holds the cluster-wide Talos settings of a class.
// It holds no versions; changes roll out to every cluster of the class.
type TalosClusterConfigSpec struct {
	// +optional
	Endpoint EndpointConfig `json:"endpoint,omitzero"`
	// +optional
	Kubernetes KubernetesConfig `json:"kubernetes,omitzero"`
}

// EndpointMode is how the Kubernetes API endpoint is provided.
// +kubebuilder:validation:Enum=networkconfiguration;talosvip;custom
type EndpointMode string

// Endpoint modes.
const (
	EndpointModeNetworkConfiguration EndpointMode = "networkconfiguration"
	EndpointModeTalosVIP             EndpointMode = "talosvip"
	EndpointModeCustom               EndpointMode = "custom"
)

// EndpointConfig says how the cluster's API endpoint is provided.
type EndpointConfig struct {
	// +optional
	Mode EndpointMode `json:"mode,omitempty"`
	// LoadBalancerProvider is the load balancer behind a networkconfiguration
	// endpoint, e.g. nam or static-ip-operator.
	// +optional
	LoadBalancerProvider string `json:"loadBalancerProvider,omitempty"`
}

// KubernetesConfig is the Kubernetes part of the cluster config.
type KubernetesConfig struct {
	// +optional
	APIServer APIServerConfig `json:"apiServer,omitzero"`
	// +optional
	KubeProxy Toggle `json:"kubeProxy,omitzero"`
	// Discovery is Talos cluster discovery.
	// +optional
	Discovery Toggle `json:"discovery,omitzero"`
	// +optional
	CNI CNIConfig `json:"cni,omitzero"`
	// BootstrapManifests are applied once when the cluster is initialized;
	// later changes don't reach running clusters.
	// +optional
	// +listType=atomic
	BootstrapManifests []BootstrapManifest `json:"bootstrapManifests,omitempty"`
}

// Toggle switches a Talos feature. Enabled nil means the Talos default.
type Toggle struct {
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
}

// APIServerConfig configures the Kubernetes API server.
type APIServerConfig struct {
	// +optional
	OIDC *OIDCConfig `json:"oidc,omitempty"`
	// +optional
	PodSecurity PodSecurityConfig `json:"podSecurity,omitzero"`
	// +optional
	AuditPolicy *AuditPolicyConfig `json:"auditPolicy,omitempty"`
}

// OIDCConfig configures API server OIDC authentication.
type OIDCConfig struct {
	// +kubebuilder:validation:MinLength=1
	IssuerURL string `json:"issuerURL"`
	// +kubebuilder:validation:MinLength=1
	ClientID string `json:"clientID"`
	// +optional
	UsernameClaim string `json:"usernameClaim,omitempty"`
	// +optional
	UsernamePrefix string `json:"usernamePrefix,omitempty"`
	// +optional
	GroupsClaim string `json:"groupsClaim,omitempty"`
	// +optional
	GroupsPrefix string `json:"groupsPrefix,omitempty"`
	// +optional
	// +listType=atomic
	SigningAlgs []string `json:"signingAlgs,omitempty"`
	// RequiredClaims may use {{ .ClusterID }}.
	// +optional
	RequiredClaims map[string]string `json:"requiredClaims,omitempty"`
}

// PodSecurityConfig configures the Pod Security admission plugin.
type PodSecurityConfig struct {
	// +optional
	// +listType=set
	ExemptNamespaces []string `json:"exemptNamespaces,omitempty"`
}

// AuditPolicyConfig points at the API server audit policy.
type AuditPolicyConfig struct {
	ConfigMapRef ConfigMapKeyReference `json:"configMapRef"`
}

// ConfigMapKeyReference is a key in a ConfigMap.
type ConfigMapKeyReference struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +kubebuilder:validation:MinLength=1
	Namespace string `json:"namespace"`
	// +kubebuilder:validation:MinLength=1
	Key string `json:"key"`
}

// CNIConfig is the cluster's CNI.
type CNIConfig struct {
	// Manifests are URLs of CNI manifests.
	// +optional
	// +listType=atomic
	Manifests []string `json:"manifests,omitempty"`
}

// BootstrapManifest is one manifest applied at initialization: a URL or a
// Secret holding credentials.
// +kubebuilder:validation:XValidation:rule="has(self.url) != has(self.secretRef)",message="exactly one of url and secretRef must be set"
type BootstrapManifest struct {
	// +optional
	URL string `json:"url,omitempty"`
	// +optional
	SecretRef *SecretReference `json:"secretRef,omitempty"`
}

// SecretReference names a Secret.
type SecretReference struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +kubebuilder:validation:MinLength=1
	Namespace string `json:"namespace"`
}

// TalosClusterConfigStatus is the observed TalosClusterConfig.
type TalosClusterConfigStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster

// TalosClusterConfig holds a class's cluster-wide Talos settings, referenced
// by the class's clusterProvider.parametersRef.
type TalosClusterConfig struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`
	// +optional
	Spec TalosClusterConfigSpec `json:"spec,omitzero"`
	// +optional
	Status TalosClusterConfigStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// TalosClusterConfigList is a list of TalosClusterConfigs.
type TalosClusterConfigList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []TalosClusterConfig `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &TalosClusterConfig{}, &TalosClusterConfigList{})
		return nil
	})
}
