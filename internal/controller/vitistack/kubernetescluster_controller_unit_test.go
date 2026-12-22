package vitistack

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/go-logr/logr"
	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"
	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
	talosv1alpha3ac "github.com/vitistack/talos-operator/api/talos/v1alpha3/applyconfiguration/talos/v1alpha3"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

const (
	testNamespace     = "tenant"
	testClusterName   = "cluster"
	testClassName     = "talos"
	testTargetVersion = "v1.14.7"
	testFactory       = "factory.example"
	testSchematicID   = "abc123"
	testMachineClass  = "local"
	// testKubernetesVersion is the Kubernetes version the cluster declares.
	testKubernetesVersion = "1.33.2"
	// testRejection is the message of an upgrade Talos refuses.
	testRejection   = "not supported"
	oldTalosVersion = "v1.13.5"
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

	// wrk0IP and otherCPIP belong to Machines the control plane upgrade must
	// not touch: a worker and another cluster's control plane.
	wrk0IP    = "10.0.1.0"
	otherCPIP = "10.0.2.0"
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
	// checkErrs fails CheckUpgrade by node version.
	checkErrs map[string]error

	upgraded []string
	// images are the installer image refs Upgrade was given, in call order.
	images    []string
	forfeited []string
	rebooted  []string
	checked   []upgradeCheck
}

// upgradeCheck is one CheckUpgrade call.
type upgradeCheck struct {
	nodeVersion       string
	targetVersion     string
	kubernetesVersion string
}

func (f *fakeTalos) CheckUpgrade(nodeVersion, targetVersion, kubernetesVersion string) error {
	f.checked = append(f.checked, upgradeCheck{nodeVersion: nodeVersion, targetVersion: targetVersion, kubernetesVersion: kubernetesVersion})
	return f.checkErrs[nodeVersion]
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

func (f *fakeTalos) Upgrade(_ context.Context, _ []byte, nodeIP, imageRef string) error {
	f.upgraded = append(f.upgraded, nodeIP)
	f.images = append(f.images, imageRef)
	return f.upgradeErr
}

// fakeImageFactory returns schematicID, or err, for every request.
type fakeImageFactory struct {
	schematicID string
	err         error

	requests []schematicRequest
}

// schematicRequest is one SchematicID call.
type schematicRequest struct {
	factory    string
	extensions []string
}

func (f *fakeImageFactory) SchematicID(_ context.Context, factory string, extensions []string) (string, error) {
	f.requests = append(f.requests, schematicRequest{factory: factory, extensions: extensions})
	return f.schematicID, f.err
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
	for _, add := range []func(*runtime.Scheme) error{
		clientgoscheme.AddToScheme, vitistackv1alpha3.AddToScheme, talosv1alpha3.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	return scheme
}

// testClient builds a fake client with objs that applies status like the API
// server does for the kinds the reconciler writes status on.
func testClient(t *testing.T, funcs interceptor.Funcs, objs ...client.Object) client.WithWatch {
	t.Helper()
	return fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(objs...).
		WithStatusSubresource(&vitistackv1alpha3.KubernetesCluster{}, &talosv1alpha3.TalosConfig{}).
		WithInterceptorFuncs(funcs).
		Build()
}

func testCluster() *vitistackv1alpha3.KubernetesCluster {
	return &vitistackv1alpha3.KubernetesCluster{
		Name: testClusterName, Namespace: testNamespace, Generation: 1,
		Annotations: map[string]string{managedByAnnotation: managedByV2},
		Spec:        vitistackv1alpha3.KubernetesClusterSpec{ClassName: testClassName},
	}
}

// testClass is a KubernetesClusterClass whose clusters controllerName reconciles.
func testClass(name, controllerName string) *vitistackv1alpha3.KubernetesClusterClass {
	return &vitistackv1alpha3.KubernetesClusterClass{
		Name: name,
		Spec: vitistackv1alpha3.KubernetesClusterClassSpec{
			ClusterProvider: vitistackv1alpha3.ClusterProvider{ControllerName: controllerName},
		},
	}
}

func talosSecrets() *corev1.Secret {
	return &corev1.Secret{
		Name: testClusterName + talosSecretsSuffix, Namespace: testNamespace,
		Data: map[string][]byte{talosconfigKey: []byte("talosconfig")},
	}
}

func kubeconfigSecret() *corev1.Secret {
	return &corev1.Secret{
		Name: testClusterName + kubeconfigSecretSuffix, Namespace: testNamespace,
		Data: map[string][]byte{kubeconfigKey: []byte("kubeconfig")},
	}
}

// machine returns a Machine of the test cluster whose bootstrap names the
// TalosConfig talosConfig(name) returns.
func machine(name, role, ip string) *vitistackv1alpha3.Machine {
	m := &vitistackv1alpha3.Machine{
		Name:      name,
		Namespace: testNamespace,
		Labels: map[string]string{
			vitistackv1alpha3.ClusterLabel: testClusterName,
			vitistackv1alpha3.RoleLabel:    role,
		},
		Spec: vitistackv1alpha3.MachineSpec{
			ClassName: testMachineClass,
			Bootstrap: &vitistackv1alpha3.Bootstrap{ConfigRef: vitistackv1alpha3.ObjectReference{
				Group: talosv1alpha3.GroupVersion.Group, Kind: talosConfigKind, Name: name,
			}},
		},
	}
	if ip != "" {
		m.Status.Addresses = []vitistackv1alpha3.MachineAddress{{Type: vitistackv1alpha3.MachineAddressInternalIP, Address: ip}}
	}
	return m
}

// talosConfig returns the TalosConfig of control plane Machine name. Its
// template declares the installer image and extensions for the Machines'
// class.
func talosConfig(name string) *talosv1alpha3.TalosConfig {
	return &talosv1alpha3.TalosConfig{
		Name: name, Namespace: testNamespace,
		Spec: talosv1alpha3.TalosConfigSpec{
			ClusterName: testClusterName,
			Role:        talosv1alpha3.RoleControlPlane,
			Version:     testKubernetesVersion,
			OSVersion:   oldTalosVersion,
			Template: talosv1alpha3.TalosConfigTemplateSpec{
				Image: talosv1alpha3.InstallerImage{
					Factory: testFactory, Platform: "nocloud", Extensions: []string{"siderolabs/iscsi-tools"},
				},
				MachineClasses: map[string]talosv1alpha3.MachineClassIntent{
					testMachineClass: {Extensions: []string{"siderolabs/qemu-guest-agent"}},
				},
			},
		},
	}
}

// installRecord is the install recorded in the TalosConfig of a control plane
// Machine.
type installRecord struct {
	machine, bootID, osVersion string
}

// seedRecord records an install in the TalosConfig of record.machine the way
// the reconciler does, so its field manager owns the record and can drop it.
func seedRecord(t *testing.T, c client.Client, record installRecord) {
	t.Helper()
	config := talosv1alpha3ac.TalosConfig(record.machine, testNamespace).WithStatus(talosv1alpha3ac.TalosConfigStatus().
		WithInstall(talosv1alpha3ac.InstallStatus().WithBootID(record.bootID).WithOSVersion(record.osVersion)))
	if err := c.Status().Apply(testCtx(t), config, StatusFieldOwner, client.ForceOwnership); err != nil {
		t.Fatal(err)
	}
}

// installRecords returns the installs recorded in the TalosConfigs in c.
func installRecords(t *testing.T, c client.Client) []installRecord {
	t.Helper()
	var configs talosv1alpha3.TalosConfigList
	if err := c.List(testCtx(t), &configs); err != nil {
		t.Fatal(err)
	}
	var records []installRecord
	for _, config := range configs.Items {
		if i := config.Status.Install; i != nil {
			records = append(records, installRecord{machine: config.Name, bootID: i.BootID, osVersion: i.OSVersion})
		}
	}
	return records
}

// without returns objs without the object of the given type and name.
func without[T client.Object](objs []client.Object, name string) []client.Object {
	return slices.DeleteFunc(slices.Clone(objs), func(o client.Object) bool {
		_, ok := o.(T)
		return ok && o.GetName() == name
	})
}

// controlPlanes returns the test cluster's class, credentials, three control
// plane Machines with their TalosConfigs, a worker, and a control plane of
// another cluster. The upgrade must leave the last two alone.
func controlPlanes() []client.Object {
	other := machine("other-cp-0", vitistackv1alpha3.RoleControlPlane, otherCPIP)
	other.Labels[vitistackv1alpha3.ClusterLabel] = "other"
	workerConfig := talosConfig("worker-0")
	workerConfig.Spec.Role = talosv1alpha3.RoleWorker
	return []client.Object{
		testClass(testClassName, clusterProviderName),
		talosSecrets(),
		kubeconfigSecret(),
		machine(cp2, vitistackv1alpha3.RoleControlPlane, cp2IP), talosConfig(cp2),
		machine(cp0, vitistackv1alpha3.RoleControlPlane, cp0IP), talosConfig(cp0),
		machine(cp1, vitistackv1alpha3.RoleControlPlane, cp1IP), talosConfig(cp1),
		machine("worker-0", vitistackv1alpha3.RoleWorker, wrk0IP), workerConfig,
		other, talosConfig(other.Name),
	}
}

func running(nodeName, version string) NodeInfo {
	return NodeInfo{State: NodeStateRunning, NodeName: nodeName, BootID: bootID(nodeName), OSVersion: version, Ready: true}
}

// previousBootID is a boot ID from before the node's last reboot.
const previousBootID = "previous-boot"

// bootID is the boot ID running gives a node.
func bootID(nodeName string) string {
	return nodeName + "-boot"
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
			cluster.Spec.OSVersion = tt.osVersion
			c := testClient(t, interceptor.Funcs{}, append(controlPlanes(), cluster)...)
			talos := &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, tt.running),
				cp1IP: running(cp1Node, tt.running),
				cp2IP: running(cp2Node, tt.running),
			}}
			r := &KubernetesClusterReconciler{Client: c, Talos: talos, ImageFactory: &fakeImageFactory{schematicID: testSchematicID}, Workload: &fakeWorkload{}}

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

// The class's cluster provider decides which operator reconciles a cluster.
// Clusters of other providers get no finalizer and no status from us, and
// lose ours.
func TestMachineIP(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		addresses []vitistackv1alpha3.MachineAddress
		want      string
	}{
		{name: "no addresses"},
		{
			name: "first internal address",
			addresses: []vitistackv1alpha3.MachineAddress{
				{Type: vitistackv1alpha3.MachineAddressHostname, Address: "cp-0"},
				{Type: vitistackv1alpha3.MachineAddressExternalIP, Address: "192.0.2.1"},
				{Type: vitistackv1alpha3.MachineAddressInternalIP, Address: cp0IP},
				{Type: vitistackv1alpha3.MachineAddressInternalIP, Address: cp1IP},
			},
			want: cp0IP,
		},
		{
			name:      "only an external address",
			addresses: []vitistackv1alpha3.MachineAddress{{Type: vitistackv1alpha3.MachineAddressExternalIP, Address: "192.0.2.1"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			m := machine(cp0, vitistackv1alpha3.RoleControlPlane, "")
			m.Status.Addresses = tt.addresses
			if got := machineIP(m); got != tt.want {
				t.Errorf("machineIP = %q, want %q", got, tt.want)
			}
		})
	}
}

// Until v1 is trimmed, v2 acts only on clusters handed to it by annotation.
// Taking the annotation away hands the cluster back, so v2 releases its
// finalizer; otherwise deleting the cluster would hang.
