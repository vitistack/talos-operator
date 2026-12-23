package main

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
	"github.com/vitistack/talos-operator/internal/controller/vitistack"
	"github.com/vitistack/talos-operator/internal/talos"
)

const (
	testNamespace = "tenant"
	testCluster   = "prod"
	testClusterID = "d-abc"
	testClass     = "talos"
	testTemplate  = "talos-cp"
	testFactory   = "factory.example"
	testSchematic = "schematic-large"
	testVersion   = "v1.13.4"
	testPlatform  = "nocloud"
	// otherName names objects that are not the ones adoption looks for.
	otherName      = "other"
	otherClusterID = "d-other"
	// holdFinalizer keeps an object that is being deleted in the API.
	holdFinalizer = "test.example/hold"
	kindCluster   = "KubernetesCluster"
	kindMachine   = "Machine"
)

var testIPs = []string{"10.0.0.10", "10.0.0.11", "10.0.0.12"}

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// v1Cluster is a cluster as v1 left it: a KubernetesCluster, its class and
// template, three control plane Machines and v1's Secret.
type v1Cluster struct {
	cluster  *vitistackv1alpha3.KubernetesCluster
	class    *vitistackv1alpha3.KubernetesClusterClass
	template *talosv1alpha3.TalosConfigTemplate
	machines []*vitistackv1alpha3.Machine
	secret   *corev1.Secret
	extra    []client.Object
}

func newV1Cluster() *v1Cluster {
	kc := &vitistackv1alpha3.KubernetesCluster{
		Name: testCluster, Namespace: testNamespace, UID: "kc-uid",
		Spec: vitistackv1alpha3.KubernetesClusterSpec{Version: "1.33.2"},
	}
	c := &v1Cluster{
		cluster: kc,
		class: &vitistackv1alpha3.KubernetesClusterClass{
			Name: testClass,
			Spec: vitistackv1alpha3.KubernetesClusterClassSpec{
				ClusterProvider: vitistackv1alpha3.ClusterProvider{ControllerName: clusterProviderName},
				Bootstrap: &vitistackv1alpha3.ClassBootstrap{ControlPlane: &vitistackv1alpha3.BootstrapTemplate{
					TemplateRef: vitistackv1alpha3.ObjectReference{
						Group: talosv1alpha3.GroupVersion.Group,
						Kind:  talosConfigTemplateKind,
						Name:  testTemplate,
					},
				}},
			},
		},
		template: &talosv1alpha3.TalosConfigTemplate{
			Name: testTemplate,
			Spec: talosv1alpha3.TalosConfigTemplateSpec{
				Image: talosv1alpha3.InstallerImage{
					Factory:    testFactory,
					Platform:   testPlatform,
					Extensions: []string{"siderolabs/iscsi-tools"},
				},
				MachineClasses: map[string]talosv1alpha3.MachineClassIntent{
					"large": {Extensions: []string{"siderolabs/qemu-guest-agent"}},
				},
			},
		},
		secret: &corev1.Secret{
			Name: testClusterID, Namespace: testNamespace,
			Data: map[string][]byte{
				v1TalosconfigKey:   []byte("talosconfig"),
				v1SecretsBundleKey: []byte("bundle"),
				v1KubeconfigKey:    []byte("kubeconfig"),
			},
		},
	}
	for i, ip := range testIPs {
		name := testClusterID + "-ctp" + string(rune('0'+i))
		c.machines = append(c.machines, &vitistackv1alpha3.Machine{
			Name:            name,
			Namespace:       testNamespace,
			UID:             types.UID(name + "-uid"),
			Labels:          map[string]string{v1ClusterIDLabel: testClusterID, v1RoleLabel: v1RoleControlPlane},
			OwnerReferences: []metav1.OwnerReference{controllerRef(kc)},
			Spec:            vitistackv1alpha3.MachineSpec{ClassName: "large"},
			Status: vitistackv1alpha3.MachineStatus{Addresses: []vitistackv1alpha3.MachineAddress{
				{Type: vitistackv1alpha3.MachineAddressInternalIP, Address: ip},
			}},
		})
	}
	return c
}

func controllerRef(kc *vitistackv1alpha3.KubernetesCluster) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion: vitistackv1alpha3.GroupVersion.String(), Kind: kindCluster,
		Name: kc.Name, UID: kc.UID, Controller: new(true),
	}
}

func (c *v1Cluster) objects() []client.Object {
	objs := []client.Object{c.cluster, c.class, c.template, c.secret}
	for _, m := range c.machines {
		objs = append(objs, m)
	}
	return append(objs, c.extra...)
}

// fakeTalos answers like the cluster's healthy nodes on testVersion with the
// template's image.
type fakeTalos struct {
	nodes  map[string]vitistack.NodeInfo
	images map[string]talos.InstalledImage
	// schematics maps the joined extensions to a schematic ID.
	schematics map[string]string
	err        error
}

func newFakeTalos() *fakeTalos {
	f := &fakeTalos{
		nodes:  map[string]vitistack.NodeInfo{},
		images: map[string]talos.InstalledImage{},
		schematics: map[string]string{
			"siderolabs/iscsi-tools,siderolabs/qemu-guest-agent": testSchematic,
		},
	}
	for i, ip := range testIPs {
		f.nodes[ip] = vitistack.NodeInfo{
			State:     vitistack.NodeStateRunning,
			NodeName:  "cp-" + string(rune('0'+i)),
			BootID:    "boot",
			OSVersion: testVersion,
			Ready:     true,
		}
		f.images[ip] = talos.InstalledImage{SchematicID: testSchematic, Platform: testPlatform}
	}
	return f
}

func (f *fakeTalos) Node(_ context.Context, talosconfig []byte, nodeIP string) (vitistack.NodeInfo, error) {
	if string(talosconfig) != "talosconfig" {
		return vitistack.NodeInfo{}, errors.New("wrong talosconfig")
	}
	if f.err != nil {
		return vitistack.NodeInfo{}, f.err
	}
	n, ok := f.nodes[nodeIP]
	if !ok {
		return vitistack.NodeInfo{}, errors.New("no node at " + nodeIP)
	}
	return n, nil
}

func (f *fakeTalos) InstalledImage(_ context.Context, _ []byte, nodeIP string) (talos.InstalledImage, error) {
	return f.images[nodeIP], nil
}

func (f *fakeTalos) SchematicID(_ context.Context, factory string, extensions []string) (string, error) {
	if factory != testFactory {
		return "", errors.New("unknown factory " + factory)
	}
	return f.schematics[strings.Join(slices.Sorted(slices.Values(extensions)), ",")], nil
}

// fakeWorkload has the Nodes the fake Talos nodes registered.
type fakeWorkload struct {
	nodes []string
}

func newFakeWorkload() *fakeWorkload {
	return &fakeWorkload{nodes: []string{"cp-0", "cp-1", "cp-2"}}
}

func (f *fakeWorkload) NodeExists(_ context.Context, kubeconfig []byte, name string) (bool, error) {
	if string(kubeconfig) != "kubeconfig" {
		return false, errors.New("wrong kubeconfig")
	}
	return slices.Contains(f.nodes, name), nil
}

func newAdopter(t *testing.T, objs ...client.Object) (*adopter, client.Client) {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(objs...).
		WithStatusSubresource(
			&vitistackv1alpha3.KubernetesCluster{}, &vitistackv1alpha3.Machine{}, &talosv1alpha3.TalosConfig{},
		).Build()
	return &adopter{client: c, talos: newFakeTalos(), workload: newFakeWorkload(), className: testClass}, c
}

var clusterKey = client.ObjectKey{Namespace: testNamespace, Name: testCluster}

// assertNothingWritten fails when adopt wrote anything to the cluster c
// started from.
func assertNothingWritten(t *testing.T, cl client.Client, c *v1Cluster) {
	t.Helper()
	ctx := testCtx(t)
	for _, name := range []string{testCluster + talosSecretsSuffix, testCluster + kubeconfigSecretSuffix} {
		var s corev1.Secret
		err := cl.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: name}, &s)
		if err == nil && !slicesContainsObject(c.extra, name) {
			t.Errorf("Secret %s was written", name)
		}
	}
	var configs talosv1alpha3.TalosConfigList
	if err := cl.List(ctx, &configs); err != nil {
		t.Fatal(err)
	}
	if len(configs.Items) > countKind[*talosv1alpha3.TalosConfig](c.extra) {
		t.Errorf("%d TalosConfigs were written", len(configs.Items))
	}
	assertUnchanged(t, cl, c)
}

// assertUnchanged checks that the Machines and the KubernetesCluster are as
// in c.
func assertUnchanged(t *testing.T, cl client.Client, c *v1Cluster) {
	t.Helper()
	ctx := testCtx(t)
	for _, want := range c.machines {
		var got vitistackv1alpha3.Machine
		if err := cl.Get(ctx, client.ObjectKeyFromObject(want), &got); err != nil {
			continue
		}
		if !equality.Semantic.DeepEqual(got.Labels, want.Labels) || !equality.Semantic.DeepEqual(got.Spec, want.Spec) {
			t.Errorf("Machine %s was changed: labels %v, spec %+v", want.Name, got.Labels, got.Spec)
		}
	}
	var kc vitistackv1alpha3.KubernetesCluster
	if err := cl.Get(ctx, client.ObjectKeyFromObject(c.cluster), &kc); err != nil {
		if !apierrors.IsNotFound(err) {
			t.Fatal(err)
		}
		return
	}
	if !equality.Semantic.DeepEqual(kc.Annotations, c.cluster.Annotations) ||
		kc.Spec.ClassName != c.cluster.Spec.ClassName {
		t.Errorf("KubernetesCluster was changed: annotations %v, class %q", kc.Annotations, kc.Spec.ClassName)
	}
}

func slicesContainsObject(objs []client.Object, name string) bool {
	for _, o := range objs {
		if o.GetName() == name {
			return true
		}
	}
	return false
}

func countKind[T client.Object](objs []client.Object) int {
	n := 0
	for _, o := range objs {
		if _, ok := o.(T); ok {
			n++
		}
	}
	return n
}
