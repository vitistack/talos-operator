package talos

import (
	"slices"

	vitistackv1alpha1 "github.com/vitistack/common/pkg/v1alpha1"
	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
)

// The fixtures are a worker whose inputs are all there. Cases change only
// what they test.

func talosConfig() *talosv1alpha3.TalosConfig {
	return &talosv1alpha3.TalosConfig{
		Name: testConfig, Namespace: testNamespace, Generation: 2, UID: "tc-uid",
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: vitistackv1alpha3.GroupVersion.String(), Kind: machineKind, Name: testConfig, UID: "m-uid", Controller: new(true),
		}},
		Spec: talosv1alpha3.TalosConfigSpec{
			ClusterName: testCluster,
			Role:        talosv1alpha3.RoleWorker,
			Version:     testKubernetesVersion,
			OSVersion:   testOSVersion,
			Labels:      map[string]string{"pool": testPool},
			Taints:      []corev1.Taint{{Key: "gpu", Value: "present", Effect: corev1.TaintEffectNoSchedule}},
			Template: talosv1alpha3.TalosConfigTemplateSpec{
				Image: talosv1alpha3.InstallerImage{Factory: "factory.example", Platform: testPlatform, Extensions: []string{"siderolabs/iscsi-tools"}},
				Network: talosv1alpha3.NetworkIntent{
					Nameservers: []string{"10.0.0.53"},
					TimeServers: []string{"ntp.example"},
					HostDNS:     &talosv1alpha3.HostDNS{Enabled: true},
					Links:       []talosv1alpha3.Link{{Alias: defaultLinkAlias, Select: talosv1alpha3.LinkSelector{MAC: "primary"}, MTU: 1450}},
				},
				Kubelet: talosv1alpha3.KubeletIntent{ExtraArgs: map[string]string{"rotate-server-certificates": "true"}},
				MachineClasses: map[string]talosv1alpha3.MachineClassIntent{
					testClass: {Extensions: []string{"siderolabs/nvidia"}, KernelModules: []string{"nvidia"}},
				},
				Patches: []talosv1alpha3.VersionedPatch{{OSVersions: ">=1.12.0", Patch: "machine: {}\n"}},
			},
		},
	}
}

func machine() *vitistackv1alpha3.Machine {
	return &vitistackv1alpha3.Machine{
		Name: testConfig, Namespace: testNamespace, UID: "m-uid",
		Labels: map[string]string{vitistackv1alpha3.PoolLabel: testPool},
		Spec:   vitistackv1alpha3.MachineSpec{ClassName: testClass},
		Status: vitistackv1alpha3.MachineStatus{Hardware: &vitistackv1alpha3.Hardware{
			Interfaces: []vitistackv1alpha3.HardwareInterface{{MAC: testMAC}, {MAC: "52:54:00:00:00:02"}},
			Disks:      []vitistackv1alpha3.HardwareDisk{{Path: "/dev/vda"}, {Path: "/dev/vdb"}},
		}},
	}
}

func kubernetesCluster() *vitistackv1alpha3.KubernetesCluster {
	return &vitistackv1alpha3.KubernetesCluster{
		Name: testCluster, Namespace: testNamespace,
		Spec:   vitistackv1alpha3.KubernetesClusterSpec{ClassName: "standard"},
		Status: vitistackv1alpha3.KubernetesClusterStatus{Endpoint: &vitistackv1alpha3.APIEndpoint{Host: "10.0.0.10", Port: 6443}},
	}
}

func clusterClass() *vitistackv1alpha3.KubernetesClusterClass {
	return &vitistackv1alpha3.KubernetesClusterClass{
		Name: "standard",
		Spec: vitistackv1alpha3.KubernetesClusterClassSpec{ClusterProvider: vitistackv1alpha3.ClusterProvider{
			ControllerName: "talos.vitistack.io/cluster",
			ParametersRef:  &vitistackv1alpha3.ObjectReference{Group: talosv1alpha3.GroupVersion.Group, Kind: "TalosClusterConfig", Name: "std"},
		}},
	}
}

func clusterConfig() *talosv1alpha3.TalosClusterConfig {
	return &talosv1alpha3.TalosClusterConfig{
		Name: "std",
		Spec: talosv1alpha3.TalosClusterConfigSpec{Kubernetes: talosv1alpha3.KubernetesConfig{
			Discovery: talosv1alpha3.Toggle{Enabled: new(false)},
		}},
	}
}

func networkConfiguration() *vitistackv1alpha1.NetworkConfiguration {
	return &vitistackv1alpha1.NetworkConfiguration{
		Name: testConfig, Namespace: testNamespace,
		Spec: vitistackv1alpha1.NetworkConfigurationSpec{Name: testConfig},
		Status: vitistackv1alpha1.NetworkConfigurationStatus{NetworkInterfaces: []vitistackv1alpha1.NetworkConfigurationInterface{
			{MacAddress: "52:54:00:00:00:02", IPv4Addresses: []string{"192.168.0.5"}, IPv4Subnet: "192.168.0.0/24"},
			{MacAddress: "52:54:00:12:34:56", IPv4Addresses: []string{"10.0.0.21"}, IPv4Subnet: "10.0.0.0/24", IPv4Gateway: "10.0.0.1"},
		}},
	}
}

func clusterSecrets() *corev1.Secret {
	return &corev1.Secret{
		Name: testCluster + "-talos-secrets", Namespace: testNamespace,
		Data: map[string][]byte{"secrets.yaml": []byte("bundle"), "talosconfig": []byte("tc")},
	}
}

func bootstrapSecret() *corev1.Secret {
	return &corev1.Secret{
		Name: testConfig + "-bootstrap", Namespace: testNamespace,
		Data: map[string][]byte{"value": []byte("old"), "format": []byte(testPlatform)},
	}
}

// inputs are the objects a worker's config is rendered from.
func inputs() []client.Object {
	return []client.Object{machine(), kubernetesCluster(), clusterClass(), clusterConfig(), networkConfiguration(), clusterSecrets()}
}

// rendered marks tc as rendered at its generation, with acceptance status.
func rendered(tc *talosv1alpha3.TalosConfig, accepted metav1.ConditionStatus) *talosv1alpha3.TalosConfig {
	tc.Status.ObservedGeneration = tc.Generation
	tc.Status.DataSecretName = testConfig + "-bootstrap"
	tc.Status.Conditions = []metav1.Condition{{Type: conditionAccepted, Status: accepted, Reason: "Test"}}
	return tc
}

// without returns objs without the object of the same type and name as drop.
func without(objs []client.Object, drop client.Object) []client.Object {
	return slices.DeleteFunc(slices.Clone(objs), func(o client.Object) bool {
		return o.GetName() == drop.GetName() && typeName(o) == typeName(drop)
	})
}

func typeName(o client.Object) string {
	switch o.(type) {
	case *vitistackv1alpha3.Machine:
		return machineKind
	case *vitistackv1alpha3.KubernetesCluster:
		return "KubernetesCluster"
	case *vitistackv1alpha3.KubernetesClusterClass:
		return "KubernetesClusterClass"
	case *talosv1alpha3.TalosClusterConfig:
		return "TalosClusterConfig"
	case *vitistackv1alpha1.NetworkConfiguration:
		return "NetworkConfiguration"
	case *corev1.Secret:
		return "Secret"
	}
	return ""
}

// replace returns objs with obj in place of the object of its type and name.
func replace(objs []client.Object, obj client.Object) []client.Object {
	return append(without(objs, obj), obj)
}
