package vitistack

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/go-logr/logr"
	vitistackv1alpha1 "github.com/vitistack/common/pkg/v1alpha1"
	vitistackv1alpha1ac "github.com/vitistack/common/pkg/v1alpha1/applyconfiguration/pkg/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

const (
	testNamespace     = "tenant"
	testClusterID     = "c1"
	testProvider      = "talos"
	testTargetVersion = "v1.14.7"
	testSecretPrefix  = "viticonfig-"
	testK8sVersion    = "1.36.3"
	oldTalosVersion   = "v1.13.5"
	// earlierTalosVersion is a target the spec asked for before testTargetVersion.
	earlierTalosVersion = "v1.14.0"
)

// Control plane machine names and node IPs used by controlPlanes.
const (
	cp0 = "cp-0"
	cp1 = "cp-1"
	cp2 = "cp-2"

	// Talos hostnames, and so Kubernetes Node names, differ from the Machine
	// names so tests catch draining by the wrong name.
	cp0Node = "node-0"
	cp1Node = "node-1"
	cp2Node = "node-2"

	cp0IP = "10.0.0.0"
	cp1IP = "10.0.0.1"
	cp2IP = "10.0.0.2"
)

// errAny matches any non-nil error in test tables.
var errAny = errors.New("any error")

type fakeTalos struct {
	nodes   map[string]NodeInfo
	nodeErr error
	// nodeErrs fails Node for single nodes by IP.
	nodeErrs   map[string]error
	upgradeErr error
	forfeitErr error
	rebootErr  error
	// etcd holds each node's view of etcd by IP. Nodes without one see every
	// node in nodes as a healthy voting member.
	etcd    map[string]EtcdHealth
	etcdErr error

	upgraded  []string
	forfeited []string
	rebooted  []string
}

func (f *fakeTalos) Node(_ context.Context, _ []byte, nodeIP string) (NodeInfo, error) {
	if f.nodeErr != nil {
		return NodeInfo{}, f.nodeErr
	}
	if err := f.nodeErrs[nodeIP]; err != nil {
		return NodeInfo{}, err
	}
	return f.nodes[nodeIP], nil
}

func (f *fakeTalos) Upgrade(_ context.Context, _ []byte, nodeIP, _ string) error {
	f.upgraded = append(f.upgraded, nodeIP)
	return f.upgradeErr
}

func (f *fakeTalos) Reboot(_ context.Context, _ []byte, nodeIP string) error {
	f.rebooted = append(f.rebooted, nodeIP)
	return f.rebootErr
}

func (f *fakeTalos) ForfeitEtcdLeadership(_ context.Context, _ []byte, nodeIP string) error {
	f.forfeited = append(f.forfeited, nodeIP)
	return f.forfeitErr
}

func (f *fakeTalos) EtcdHealth(_ context.Context, _ []byte, nodeIP string) (EtcdHealth, error) {
	if f.etcdErr != nil {
		return EtcdHealth{}, f.etcdErr
	}
	if h, ok := f.etcd[nodeIP]; ok {
		return h, nil
	}
	var h EtcdHealth
	for _, n := range f.nodes {
		h.Members = append(h.Members, EtcdMember{Hostname: n.NodeName})
	}
	return h, nil
}

// etcdMembers returns a view of etcd with the given voting members.
func etcdMembers(hostnames ...string) EtcdHealth {
	var h EtcdHealth
	for _, n := range hostnames {
		h.Members = append(h.Members, EtcdMember{Hostname: n})
	}
	return h
}

type fakeWorkload struct {
	// podsLeft makes Drain report that the node still has pods to evict.
	podsLeft bool
	drainErr error
	// cordoned holds the nodes Drain cordoned that are still unschedulable.
	cordoned    map[string]bool
	uncordonErr error

	drained    []string
	uncordoned []string
}

func (f *fakeWorkload) Drain(_ context.Context, _ []byte, nodeName string) (bool, error) {
	f.drained = append(f.drained, nodeName)
	return !f.podsLeft, f.drainErr
}

func (f *fakeWorkload) Uncordon(_ context.Context, _ []byte, nodeName string) (bool, error) {
	if f.uncordonErr != nil {
		return false, f.uncordonErr
	}
	if !f.cordoned[nodeName] {
		return false, nil
	}
	delete(f.cordoned, nodeName)
	f.uncordoned = append(f.uncordoned, nodeName)
	return true, nil
}

func testCtx(t *testing.T) context.Context {
	return logr.NewContext(t.Context(), logr.Discard())
}

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := vitistackv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

func testCluster() *vitistackv1alpha1.KubernetesCluster {
	return &vitistackv1alpha1.KubernetesCluster{
		Name: "cluster", Namespace: testNamespace, Generation: 1,
		Annotations: map[string]string{vitistackv1alpha1.ManagedByAnnotation: managedByV2},
		Spec: vitistackv1alpha1.KubernetesClusterSpec{
			Cluster: vitistackv1alpha1.KubernetesClusterSpecData{ClusterId: testClusterID, Provider: testProvider},
		},
	}
}

func talosconfigSecret() *corev1.Secret {
	return &corev1.Secret{
		Name: testClusterID, Namespace: testNamespace,
		Data: map[string][]byte{
			talosconfigKey: []byte("talosconfig"),
			kubeconfigKey:  []byte("kubeconfig"),
		},
	}
}

func machine(name, role, ip string) *vitistackv1alpha1.Machine {
	m := &vitistackv1alpha1.Machine{
		Name:      name,
		Namespace: testNamespace,
		Labels: map[string]string{
			vitistackv1alpha1.ClusterIdAnnotation: testClusterID,
			vitistackv1alpha1.NodeRoleAnnotation:  role,
		},
	}
	if ip != "" {
		m.Status.PublicIPAddresses = []string{ip}
	}
	return m
}

func controlPlanes() []client.Object {
	return []client.Object{
		talosconfigSecret(),
		machine(cp2, controlPlaneRole, cp2IP),
		machine(cp0, controlPlaneRole, cp0IP),
		machine(cp1, controlPlaneRole, cp1IP),
		machine("worker-0", workerRole, wrk0IP),
	}
}

func running(nodeName, version string) NodeInfo {
	return NodeInfo{State: NodeStateRunning, NodeName: nodeName, BootID: bootID(nodeName), TalosVersion: version, Ready: true}
}

// previousBootID is a boot ID from before the node's last reboot.
const previousBootID = "previous-boot"

// bootID is the boot ID running gives a node.
func bootID(nodeName string) string {
	return nodeName + "-boot"
}

// upgradeStatus returns the upgrade status recorded in the patch.
func upgradeStatus(ac *vitistackv1alpha1ac.KubernetesClusterUpgradeStatusApplyConfiguration) *vitistackv1alpha1.KubernetesClusterUpgradeStatus {
	if ac == nil {
		return nil
	}
	return &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: *ac.Machine, BootID: *ac.BootID, TalosVersion: *ac.TalosVersion}
}

func TestReconcileUpgradesToSpecOSVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		osVersion    string
		running      string
		wantResult   ctrl.Result
		wantUpgraded []string
	}{
		{name: "no OS version leaves the cluster alone", running: oldTalosVersion},
		{
			name:         "OS version upgrades the first control plane",
			osVersion:    testTargetVersion,
			running:      oldTalosVersion,
			wantResult:   ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantUpgraded: []string{cp0IP},
		},
		{name: "control planes on the OS version are left alone", osVersion: testTargetVersion, running: testTargetVersion},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cluster := testCluster()
			cluster.Finalizers = []string{finalizerName}
			cluster.Spec.Cluster.OSVersion = tt.osVersion
			// Without workers the pass ends once the control planes converge.
			objs := slices.DeleteFunc(controlPlanes(), func(o client.Object) bool { return o.GetName() == "worker-0" })
			c := fake.NewClientBuilder().
				WithScheme(testScheme(t)).
				WithObjects(append(objs, cluster)...).
				WithStatusSubresource(&vitistackv1alpha1.KubernetesCluster{}).
				Build()
			talos := &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, tt.running),
				cp1IP: running(cp1Node, tt.running),
				cp2IP: running(cp2Node, tt.running),
			}}
			r := &KubernetesClusterReconciler{Client: c, Talos: talos, Workload: &fakeWorkload{}}

			res, err := r.Reconcile(testCtx(t), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
			if err != nil {
				t.Fatal(err)
			}
			if res != tt.wantResult {
				t.Errorf("result = %+v, want %+v", res, tt.wantResult)
			}
			if !slices.Equal(talos.upgraded, tt.wantUpgraded) {
				t.Errorf("upgraded = %v, want %v", talos.upgraded, tt.wantUpgraded)
			}
		})
	}
}

func TestEnsureOSVersionReadsSecretWithConfiguredPrefix(t *testing.T) {
	t.Parallel()

	secret := talosconfigSecret()
	secret.Name = testSecretPrefix + testClusterID
	objs := append(controlPlanes()[1:], secret)
	talos := &fakeTalos{nodes: map[string]NodeInfo{
		cp0IP: running(cp0Node, oldTalosVersion),
		cp1IP: running(cp1Node, oldTalosVersion),
		cp2IP: running(cp2Node, oldTalosVersion),
	}}
	r := &KubernetesClusterReconciler{
		Client:   fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(objs...).Build(),
		Talos:    talos,
		Workload: &fakeWorkload{},
		Config:   ControllerConfig{SecretPrefix: testSecretPrefix},
	}

	cluster := testCluster()
	statusPatch, err := vitistackv1alpha1ac.KubernetesClusterStatusUpdater(cluster, string(StatusFieldOwner))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.ensureOSVersion(testCtx(t), cluster, statusPatch, testTargetVersion); err != nil {
		t.Fatal(err)
	}
	if want := []string{cp0IP}; !slices.Equal(talos.upgraded, want) {
		t.Errorf("upgraded = %v, want %v", talos.upgraded, want)
	}
}

// Until v1 is trimmed, v2 acts only on clusters handed to it by annotation.
// Taking the annotation away hands the cluster back, so v2 releases its
// finalizer; otherwise deleting the cluster would hang.
func TestReconcileActsOnlyOnClustersManagedByV2(t *testing.T) {
	t.Parallel()

	const v1Finalizer = "kubernetescluster.vitistack.io/finalizer"
	tests := []struct {
		name           string
		managedBy      string
		finalizers     []string
		deleting       bool
		wantFinalizers []string
	}{
		{name: "unannotated cluster gets no finalizer", finalizers: []string{v1Finalizer}, wantFinalizers: []string{v1Finalizer}},
		{name: "cluster managed by another operator gets no finalizer", managedBy: "talos-operator", wantFinalizers: nil},
		{name: "unannotated cluster loses our finalizer", finalizers: []string{v1Finalizer, finalizerName}, wantFinalizers: []string{v1Finalizer}},
		{name: "unannotated deleting cluster loses our finalizer", finalizers: []string{v1Finalizer, finalizerName}, deleting: true, wantFinalizers: []string{v1Finalizer}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cluster := testCluster()
			cluster.Annotations = nil
			if tt.managedBy != "" {
				cluster.Annotations = map[string]string{vitistackv1alpha1.ManagedByAnnotation: tt.managedBy}
			}
			cluster.Finalizers = tt.finalizers
			if tt.deleting {
				cluster.DeletionTimestamp = &metav1.Time{Time: time.Unix(1, 0)}
			}
			cluster.Spec.Cluster.OSVersion = testTargetVersion
			c := fake.NewClientBuilder().
				WithScheme(testScheme(t)).
				WithObjects(append(controlPlanes(), cluster)...).
				WithStatusSubresource(&vitistackv1alpha1.KubernetesCluster{}).
				Build()
			talos := &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}}
			r := &KubernetesClusterReconciler{Client: c, Talos: talos, Workload: &fakeWorkload{}}

			res, err := r.Reconcile(testCtx(t), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
			if err != nil {
				t.Fatal(err)
			}
			if res != (ctrl.Result{}) {
				t.Errorf("result = %+v, want none", res)
			}
			if len(talos.upgraded) != 0 {
				t.Errorf("upgraded = %v, want none", talos.upgraded)
			}
			var got vitistackv1alpha1.KubernetesCluster
			if err := c.Get(testCtx(t), client.ObjectKeyFromObject(cluster), &got); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got.Finalizers, tt.wantFinalizers) {
				t.Errorf("finalizers = %v, want %v", got.Finalizers, tt.wantFinalizers)
			}
		})
	}
}

func TestReconcileDeletionRemovesOnlyOurFinalizer(t *testing.T) {
	t.Parallel()

	const v1Finalizer = "kubernetescluster.vitistack.io/finalizer"
	cluster := testCluster()
	cluster.Finalizers = []string{v1Finalizer, finalizerName}
	cluster.DeletionTimestamp = &metav1.Time{Time: time.Unix(1, 0)}
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(cluster).
		WithStatusSubresource(&vitistackv1alpha1.KubernetesCluster{}).
		Build()
	r := &KubernetesClusterReconciler{Client: c, Talos: &fakeTalos{}}

	if _, err := r.Reconcile(testCtx(t), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)}); err != nil {
		t.Fatal(err)
	}

	var got vitistackv1alpha1.KubernetesCluster
	if err := c.Get(testCtx(t), client.ObjectKeyFromObject(cluster), &got); err != nil {
		t.Fatal(err)
	}
	if want := []string{v1Finalizer}; !slices.Equal(got.Finalizers, want) {
		t.Errorf("finalizers = %v, want %v", got.Finalizers, want)
	}
}
