package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
	"github.com/vitistack/talos-operator/internal/controller/vitistack"
	"github.com/vitistack/talos-operator/internal/talos"
)

func testCtx(t *testing.T) context.Context {
	return logr.NewContext(t.Context(), logr.Discard())
}

func TestAdoptWrites(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	a, cl := newAdopter(t, c.objects()...)

	if err := a.adopt(testCtx(t), clusterKey); err != nil {
		t.Fatal(err)
	}

	ctx := testCtx(t)
	var kc vitistackv1alpha3.KubernetesCluster
	if err := cl.Get(ctx, clusterKey, &kc); err != nil {
		t.Fatal(err)
	}
	if kc.Annotations[managedByAnnotation] != managedByV2 || kc.Spec.ClassName != testClass {
		t.Errorf(
			"KubernetesCluster annotations %v, class %q; want managed by v2 and class %q",
			kc.Annotations,
			kc.Spec.ClassName,
			testClass,
		)
	}
	assertSecret(
		t,
		cl,
		testCluster+talosSecretsSuffix,
		map[string][]byte{talosconfigKey: []byte("talosconfig"), secretsBundleKey: []byte("bundle")},
	)
	assertSecret(t, cl, testCluster+kubeconfigSecretSuffix, map[string][]byte{kubeconfigKey: []byte("kubeconfig")})

	for _, want := range c.machines {
		assertAdoptedMachine(t, cl, c, want)
	}
}

// assertAdoptedMachine checks that want points at a TalosConfig adoption
// created for it and carries v1's and v2's labels.
func assertAdoptedMachine(t *testing.T, cl client.Client, c *v1Cluster, want *vitistackv1alpha3.Machine) {
	t.Helper()
	ctx := testCtx(t)
	var m vitistackv1alpha3.Machine
	if err := cl.Get(ctx, client.ObjectKeyFromObject(want), &m); err != nil {
		t.Fatal(err)
	}
	wantRef := vitistackv1alpha3.ObjectReference{
		Group: talosv1alpha3.GroupVersion.Group,
		Kind:  talosConfigKind,
		Name:  m.Name,
	}
	if m.Spec.Bootstrap == nil || m.Spec.Bootstrap.ConfigRef != wantRef {
		t.Errorf("Machine %s bootstrap = %+v, want %+v", m.Name, m.Spec.Bootstrap, wantRef)
	}
	if m.Labels[vitistackv1alpha3.ClusterLabel] != testCluster ||
		m.Labels[vitistackv1alpha3.RoleLabel] != vitistackv1alpha3.RoleControlPlane ||
		m.Labels[v1ClusterIDLabel] != testClusterID {
		t.Errorf("Machine %s labels = %v, want v1's and v2's", m.Name, m.Labels)
	}

	var config talosv1alpha3.TalosConfig
	if err := cl.Get(ctx, client.ObjectKeyFromObject(want), &config); err != nil {
		t.Fatal(err)
	}
	if !metav1.IsControlledBy(&config, &m) {
		t.Errorf("TalosConfig %s owners = %+v, want controlled by its Machine", config.Name, config.OwnerReferences)
	}
	if !equality.Semantic.DeepEqual(config.Spec, wantTalosConfigSpec(c)) {
		t.Errorf("TalosConfig %s spec = %+v\nwant %+v", config.Name, config.Spec, wantTalosConfigSpec(c))
	}
}

func wantTalosConfigSpec(c *v1Cluster) talosv1alpha3.TalosConfigSpec {
	return talosv1alpha3.TalosConfigSpec{
		ClusterName: testCluster,
		Role:        talosv1alpha3.RoleControlPlane,
		Version:     c.cluster.Spec.Version,
		OSVersion:   testVersion,
		TemplateRef: &talosv1alpha3.TemplateReference{
			Group: talosv1alpha3.GroupVersion.Group,
			Kind:  talosConfigTemplateKind,
			Name:  testTemplate,
		},
		Template: c.template.Spec,
	}
}

func assertSecret(t *testing.T, cl client.Client, name string, want map[string][]byte) {
	t.Helper()
	var s corev1.Secret
	if err := cl.Get(testCtx(t), client.ObjectKey{Namespace: testNamespace, Name: name}, &s); err != nil {
		t.Fatal(err)
	}
	if !equality.Semantic.DeepEqual(s.Data, want) {
		t.Errorf("Secret %s data = %q, want %q", name, s.Data, want)
	}
	owner := metav1.GetControllerOf(&s)
	if owner == nil || owner.Kind != kindCluster || owner.UID != "kc-uid" {
		t.Errorf("Secret %s controller = %+v, want KubernetesCluster %s", name, owner, testCluster)
	}
}

func TestAdoptDryRunWritesNothing(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	a, cl := newAdopter(t, c.objects()...)
	a.dryRun = true

	if err := a.adopt(testCtx(t), clusterKey); err != nil {
		t.Fatal(err)
	}
	assertNothingWritten(t, cl, c)
}

func TestAdoptDryRunRefusesUnreadableClassAtHandover(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	a, cl := newAdopter(t, c.objects()...)
	a.dryRun = true
	readErr := errors.New("class read failed")
	machinePatched := false
	funcs := afterPatch(func(obj client.Object, _ bool) {
		if _, ok := obj.(*vitistackv1alpha3.Machine); ok {
			machinePatched = true
		}
	})
	funcs.Get = func(
		ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption,
	) error {
		if _, ok := obj.(*vitistackv1alpha3.KubernetesClusterClass); ok && machinePatched {
			return readErr
		}
		return cl.Get(ctx, key, obj, opts...)
	}
	a.client = interceptor.NewClient(cl.(client.WithWatch), funcs)
	if err := a.adopt(testCtx(t), clusterKey); !errors.Is(err, readErr) {
		t.Errorf("adopt() error = %v, want %v", err, readErr)
	}
	assertNothingWritten(t, cl, c)
}

// A dry run asks the real image factory for the schematic, an idempotent
// POST, and still writes nothing.
func TestAdoptDryRunWithImageFactoryWritesNothing(t *testing.T) {
	t.Parallel()
	factory := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/schematics" {
			w.WriteHeader(http.StatusCreated)
		}
		if err := json.NewEncoder(w).Encode(map[string]string{"id": testSchematic}); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(factory.Close)
	c := newV1Cluster()
	c.template.Spec.Image.Factory = strings.TrimPrefix(factory.URL, "https://")
	a, cl := newAdopter(t, c.objects()...)
	a.talos = talosWithFactory{
		fakeTalos: newFakeTalos(),
		client:    talos.NewClient(talos.Config{HTTPClient: factory.Client(), RPCTimeout: time.Second}),
	}
	a.dryRun = true
	if err := a.adopt(testCtx(t), clusterKey); err != nil {
		t.Fatal(err)
	}
	assertNothingWritten(t, cl, c)
}

type talosWithFactory struct {
	*fakeTalos
	client *talos.Client
}

func (t talosWithFactory) SchematicID(ctx context.Context, factory string, extensions []string) (string, error) {
	return t.client.SchematicID(ctx, factory, extensions)
}

// A run that stopped half way is finished by the next one.
func TestAdoptFinishesAnInterruptedRun(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	c.cluster.Spec.ClassName = testClass
	c.cluster.Spec.OSVersion = testVersion
	m := c.machines[0]
	m.Labels[vitistackv1alpha3.ClusterLabel] = testCluster
	m.Labels[vitistackv1alpha3.RoleLabel] = vitistackv1alpha3.RoleControlPlane
	m.Spec.Bootstrap = &vitistackv1alpha3.Bootstrap{
		ConfigRef: vitistackv1alpha3.ObjectReference{
			Group: talosv1alpha3.GroupVersion.Group,
			Kind:  talosConfigKind,
			Name:  m.Name,
		},
	}
	c.extra = append(c.extra,
		&corev1.Secret{
			Name:      testCluster + talosSecretsSuffix,
			Namespace: testNamespace,
			Data:      map[string][]byte{talosconfigKey: []byte("talosconfig"), secretsBundleKey: []byte("bundle")},
		},
		&talosv1alpha3.TalosConfig{
			Name:            m.Name,
			Namespace:       testNamespace,
			OwnerReferences: machineOwner(m),
			Spec:            wantTalosConfigSpec(c),
		})
	a, cl := newAdopter(t, c.objects()...)

	if err := a.adopt(testCtx(t), clusterKey); err != nil {
		t.Fatal(err)
	}
	var kc vitistackv1alpha3.KubernetesCluster
	if err := cl.Get(testCtx(t), clusterKey, &kc); err != nil {
		t.Fatal(err)
	}
	if kc.Annotations[managedByAnnotation] != managedByV2 {
		t.Errorf("KubernetesCluster annotations = %v, want managed by v2", kc.Annotations)
	}
}

// TestAdoptedClusterIsManagedByV2 runs v2's reconciler on an adopted cluster:
// it must find the class, the credentials and every control plane's
// TalosConfig, and report the control planes up to date.
func TestAdoptedClusterIsManagedByV2(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	a, cl := newAdopter(t, c.objects()...)
	ctx := testCtx(t)
	if err := a.adopt(ctx, clusterKey); err != nil {
		t.Fatal(err)
	}
	var kc vitistackv1alpha3.KubernetesCluster
	if err := cl.Get(ctx, clusterKey, &kc); err != nil {
		t.Fatal(err)
	}
	kc.Spec.OSVersion = testVersion
	if err := cl.Update(ctx, &kc); err != nil {
		t.Fatal(err)
	}

	tal := newFakeTalos()
	r := &vitistack.KubernetesClusterReconciler{
		Client: cl, Scheme: cl.Scheme(),
		Talos: v2Talos{tal}, Workload: v2Workload{}, ImageFactory: tal,
	}
	for range 3 {
		if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: clusterKey}); err != nil {
			t.Fatal(err)
		}
	}
	if err := cl.Get(ctx, clusterKey, &kc); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(kc.Status.Conditions, "ControlPlaneUpgraded")
	if cond == nil || cond.Status != metav1.ConditionTrue {
		t.Errorf("ControlPlaneUpgraded = %+v, want True; conditions %+v", cond, kc.Status.Conditions)
	}
}

// v2Talos answers v2's reconciler for a converged cluster.
type v2Talos struct{ *fakeTalos }

var errUnexpected = errors.New("unexpected call on a converged cluster")

func (v2Talos) Upgrade(context.Context, []byte, string, string) error { return errUnexpected }
func (v2Talos) Reboot(context.Context, []byte, string) error          { return errUnexpected }
func (v2Talos) CheckUpgrade(string, string, string) error             { return errUnexpected }
func (v2Talos) ForfeitEtcdLeadership(context.Context, []byte, string) error {
	return errUnexpected
}

func (v2Talos) EtcdHealth(context.Context, []byte, string) (vitistack.EtcdHealth, error) {
	return vitistack.EtcdHealth{
		Members: []vitistack.EtcdMember{{Hostname: "cp-0"}, {Hostname: "cp-1"}, {Hostname: "cp-2"}},
	}, nil
}

type v2Workload struct{}

func (v2Workload) Drain(context.Context, []byte, string) (bool, error) { return false, errUnexpected }
func (v2Workload) Uncordon(_ context.Context, kubeconfig []byte, _ string) (bool, error) {
	if string(kubeconfig) != "kubeconfig" {
		return false, errors.New("wrong kubeconfig")
	}
	return false, nil
}

func machineOwner(m *vitistackv1alpha3.Machine) []metav1.OwnerReference {
	return []metav1.OwnerReference{{
		APIVersion: vitistackv1alpha3.GroupVersion.String(),
		Kind:       kindMachine,
		Name:       m.Name,
		UID:        m.UID,
		Controller: new(true),
	}}
}

// Control planes of another cluster in the namespace are neither adopted
// nor in the way.
func TestAdoptLeavesOtherClustersAlone(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	other := c.machines[0].DeepCopy()
	other.Name, other.UID = "d-other-ctp0", "other-uid"
	other.Labels[v1ClusterIDLabel] = otherClusterID
	other.OwnerReferences[0].Name, other.OwnerReferences[0].UID = otherName, "other-kc-uid"
	c.extra = append(c.extra, other)
	a, cl := newAdopter(t, c.objects()...)

	if err := a.adopt(testCtx(t), clusterKey); err != nil {
		t.Fatal(err)
	}
	var got vitistackv1alpha3.Machine
	if err := cl.Get(testCtx(t), client.ObjectKeyFromObject(other), &got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.Bootstrap != nil || got.Labels[vitistackv1alpha3.ClusterLabel] != "" {
		t.Errorf("Machine %s was adopted: bootstrap %+v, labels %v", got.Name, got.Spec.Bootstrap, got.Labels)
	}
}
