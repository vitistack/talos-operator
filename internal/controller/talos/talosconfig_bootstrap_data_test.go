package talos

import (
	"crypto/sha256"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
)

func TestReconcileWritesBootstrapData(t *testing.T) {
	t.Parallel()
	builder := newFakeBuilder()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).
		WithObjects(append(inputs(), talosConfig())...).
		WithStatusSubresource(&talosv1alpha3.TalosConfig{}).
		Build()
	r := &TalosConfigReconciler{Client: c, Scheme: c.Scheme(), Builder: builder}

	if _, err := r.Reconcile(testCtx(t), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(talosConfig())}); err != nil {
		t.Fatalf("Reconcile error = %v", err)
	}

	if builder.factory != "factory.example" || !slices.Equal(builder.extensions, []string{"siderolabs/iscsi-tools", "siderolabs/nvidia"}) {
		t.Errorf("SchematicID(%q, %v), want factory.example with template and machine class extensions", builder.factory, builder.extensions)
	}
	if string(builder.bundle) != "bundle" {
		t.Errorf("rendered from bundle %q, want the cluster's secrets.yaml", builder.bundle)
	}
	checkIntent(t, builder.intent)

	var secret corev1.Secret
	if err := c.Get(t.Context(), client.ObjectKey{Namespace: testNamespace, Name: testConfig + "-bootstrap"}, &secret); err != nil {
		t.Fatalf("getting bootstrap Secret: %v", err)
	}
	if string(secret.Data["value"]) != "rendered" || string(secret.Data["format"]) != testPlatform {
		t.Errorf("bootstrap Secret data = %q, want value rendered and format nocloud", secret.Data)
	}
	owner := metav1.GetControllerOf(&secret)
	if owner == nil || owner.Kind != "TalosConfig" || owner.UID != "tc-uid" {
		t.Errorf("bootstrap Secret controller = %+v, want the TalosConfig", owner)
	}

	var got talosv1alpha3.TalosConfig
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(talosConfig()), &got); err != nil {
		t.Fatal(err)
	}
	want := talosv1alpha3.TalosConfigStatus{
		ConfigHash:         fmt.Sprintf("sha256:%x", sha256.Sum256([]byte("rendered"))),
		ObservedGeneration: 2,
		DataSecretName:     testConfig + "-bootstrap",
		DataFormat:         testPlatform,
		Image:              testImage,
		Versions:           &talosv1alpha3.Versions{Kubernetes: testKubernetesVersion, OS: testOSVersion},
		RenderedContract:   "v1.14",
		SchematicID:        "abc123",
	}
	if got.Status.ObservedGeneration != want.ObservedGeneration || got.Status.DataSecretName != want.DataSecretName ||
		got.Status.DataFormat != want.DataFormat || got.Status.Image != want.Image || *got.Status.Versions != *want.Versions ||
		got.Status.RenderedContract != want.RenderedContract || got.Status.SchematicID != want.SchematicID ||
		got.Status.ConfigHash != want.ConfigHash {
		t.Errorf("status = %+v, want %+v", got.Status, want)
	}
}

// reporter is what checkIntent needs from *testing.T and GinkgoT().
type reporter interface {
	Helper()
	Errorf(format string, args ...any)
	Fatal(args ...any)
}

// checkIntent fails unless intent was built from the fixtures.
func checkIntent(t reporter, intent *MachineIntent) {
	t.Helper()
	if intent == nil {
		t.Fatal("not rendered")
	}
	mac, _ := net.ParseMAC(testMAC)
	wantLink := LinkIntent{Alias: defaultLinkAlias, MAC: mac, MTU: 1450, Address: netip.MustParsePrefix("10.0.0.21/24"), Gateway: netip.MustParseAddr("10.0.0.1")}
	if intent.Link.Alias != wantLink.Alias || intent.Link.MAC.String() != wantLink.MAC.String() || intent.Link.MTU != wantLink.MTU ||
		intent.Link.Address != wantLink.Address || intent.Link.Gateway != wantLink.Gateway {
		t.Errorf("link = %+v, want %+v", intent.Link, wantLink)
	}
	for _, f := range []struct{ name, got, want string }{
		{"cluster name", intent.ClusterName, testCluster},
		{"endpoint", intent.Endpoint, "https://10.0.0.10:6443"},
		{"Kubernetes version", intent.KubernetesVersion, testKubernetesVersion},
		{"OS version", intent.OSVersion, testOSVersion},
		{"install image", intent.InstallImage, testImage},
		{"install disk", intent.InstallDisk, "/dev/vda"},
		{"hostname", intent.Hostname, testConfig},
	} {
		if f.got != f.want {
			t.Errorf("%s = %q, want %q", f.name, f.got, f.want)
		}
	}
	if !slices.Equal(intent.Nameservers, []string{"10.0.0.53"}) || !slices.Equal(intent.TimeServers, []string{"ntp.example"}) ||
		intent.HostDNS == nil || !intent.HostDNS.Enabled {
		t.Errorf("network = %v %v %+v, want the template's", intent.Nameservers, intent.TimeServers, intent.HostDNS)
	}
	if intent.KubeletExtraArgs["rotate-server-certificates"] != "true" || !slices.Equal(intent.KernelModules, []string{"nvidia"}) {
		t.Errorf("kubelet args %v, kernel modules %v, want the template's and machine class's", intent.KubeletExtraArgs, intent.KernelModules)
	}
	if intent.NodeLabels["pool"] != testPool || len(intent.NodeTaints) != 1 || intent.NodeTaints[0].Key != "gpu" {
		t.Errorf("labels %v, taints %v, want the TalosConfig's", intent.NodeLabels, intent.NodeTaints)
	}
	if intent.Discovery == nil || *intent.Discovery {
		t.Errorf("discovery = %v, want false from the TalosClusterConfig", intent.Discovery)
	}
	if len(intent.Patches) != 1 {
		t.Errorf("patches = %v, want the template's", intent.Patches)
	}
	checkNodeAnnotations(t, intent.NodeAnnotations)
}

func checkNodeAnnotations(t reporter, got map[string]string) {
	t.Helper()
	want := map[string]string{
		"vitistack.io/clustername":  testCluster,
		"vitistack.io/machineid":    testConfig,
		"vitistack.io/machineclass": testClass,
		"vitistack.io/nodepool":     testPool,
	}
	if !maps.Equal(got, want) {
		t.Errorf("node annotations = %v, want %v", got, want)
	}
}

func TestNodeAnnotationsWithoutPool(t *testing.T) {
	t.Parallel()
	m := machine()
	m.Labels = nil

	got := nodeAnnotations(testCluster, m)
	if _, ok := got["vitistack.io/nodepool"]; ok || len(got) != 3 {
		t.Errorf("nodeAnnotations = %v, want three annotations without a pool", got)
	}
}

func TestLinkIntentWithoutTemplateLink(t *testing.T) {
	t.Parallel()
	mac, _ := net.ParseMAC(testMAC)
	addr := machineAddress{address: netip.MustParsePrefix("10.0.0.21/24")}

	got := linkIntent(nil, mac, addr)
	if got.Alias != defaultLinkAlias || got.MTU != 0 || got.Address != addr.address {
		t.Errorf("linkIntent = %+v, want net0 with the address and no MTU", got)
	}
}
