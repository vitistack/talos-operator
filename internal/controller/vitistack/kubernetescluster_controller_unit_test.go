package vitistack

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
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
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	testNamespace    = "tenant"
	testClusterID    = "c1"
	testProvider     = "talos"
	testTalosVersion = "v1.14.7"
	testSecretPrefix = "viticonfig-"
	oldTalosVersion  = "v1.13.5"
	// earlierTalosVersion is a target the spec asked for before testTalosVersion.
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
	nodes      map[string]NodeInfo
	nodeErr    error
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
		machine("worker-0", "worker", "10.0.1.0"),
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

func TestHandleUpdate(t *testing.T) {
	t.Parallel()

	errBoom := errors.New("boom")

	tests := []struct {
		name     string
		talos    *fakeTalos
		workload *fakeWorkload
		objs     []client.Object
		funcs    interceptor.Funcs

		wantResult     ctrl.Result
		wantErr        error
		wantCondition  string
		wantReason     string
		wantDrained    []string
		wantUpgraded   []string
		wantRebooted   []string
		wantUncordoned []string
		wantForfeited  []string
		// upgrade is the status.upgrade the cluster starts with.
		upgrade     *vitistackv1alpha1.KubernetesClusterUpgradeStatus
		wantUpgrade *vitistackv1alpha1.KubernetesClusterUpgradeStatus
	}{
		{
			name:          "talosconfig secret missing waits",
			talos:         &fakeTalos{},
			objs:          controlPlanes()[1:],
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForCredentials,
		},
		{
			name:  "talosconfig secret read error is returned",
			talos: &fakeTalos{},
			objs:  controlPlanes(),
			funcs: interceptor.Funcs{Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
				return errBoom
			}},
			wantErr:       errBoom,
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonTransientError,
		},
		{
			name:  "talosconfig secret without talosconfig is an error",
			talos: &fakeTalos{},
			objs: []client.Object{&corev1.Secret{
				Name: testClusterID, Namespace: testNamespace,
			}},
			wantErr:       errAny,
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonTransientError,
		},
		{
			name:  "control plane list error is returned",
			talos: &fakeTalos{},
			objs:  controlPlanes(),
			funcs: interceptor.Funcs{List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
				return errBoom
			}},
			wantErr:       errBoom,
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonTransientError,
		},
		{
			name:          "no control plane machines waits",
			talos:         &fakeTalos{},
			objs:          []client.Object{talosconfigSecret()},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForNodes,
		},
		{
			name:  "control plane without IP waits",
			talos: &fakeTalos{},
			objs: []client.Object{
				talosconfigSecret(),
				machine(cp0, controlPlaneRole, ""),
			},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForNodes,
		},
		{
			name: "control plane not ready waits",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTalosVersion),
				cp1IP: {State: NodeStateRebooting, TalosVersion: oldTalosVersion},
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForNodes,
		},
		{
			name: "control plane running but not ready waits",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: {State: NodeStateRunning, TalosVersion: testTalosVersion},
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForNodes,
		},
		{
			name: "all control planes at desired version completes",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTalosVersion),
				cp1IP: running(cp1Node, testTalosVersion),
				cp2IP: running(cp2Node, testTalosVersion),
			}},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonUpgradeCompleted,
		},
		{
			name: "single pending control plane is installed and recorded",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTalosVersion),
				cp1IP: running(cp1Node, testTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonUpgradingControlPlane,
			wantDrained:   []string{cp2Node},
			wantUpgraded:  []string{cp2IP},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp2, BootID: bootID(cp2Node), TalosVersion: testTalosVersion},
		},
		{
			name: "first pending control plane by name is installed and recorded",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, oldTalosVersion),
				},
			},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonUpgradingControlPlane,
			wantDrained:   []string{cp0Node},
			wantUpgraded:  []string{cp0IP},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
		},
		{
			name: "installed control plane is rebooted",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonRebootingNode,
			wantForfeited: []string{cp0IP},
			wantRebooted:  []string{cp0IP},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
		},
		{
			name: "installed control plane waits while the other control planes are not ready",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: {State: NodeStateBooting, NodeName: cp1Node, BootID: bootID(cp1Node), TalosVersion: oldTalosVersion},
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForNodes,
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
		},
		{
			name: "installed for another target version is installed again",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: earlierTalosVersion},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonUpgradingControlPlane,
			wantDrained:   []string{cp0Node},
			wantUpgraded:  []string{cp0IP},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
		},
		{
			name: "rebooting control plane on its old boot waits",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: {State: NodeStateRebooting, NodeName: cp0Node, BootID: bootID(cp0Node), TalosVersion: oldTalosVersion, Ready: true},
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonRebootingNode,
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
		},
		{
			name: "rebooted control plane on the new version is uncordoned and its record cleared",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTalosVersion),
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			workload:       &fakeWorkload{cordoned: map[string]bool{cp0Node: true}},
			objs:           controlPlanes(),
			upgrade:        &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, TalosVersion: testTalosVersion},
			wantResult:     ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:  conditionTalosUpgrading,
			wantReason:     reasonUpgradingControlPlane,
			wantUncordoned: []string{cp0Node},
		},
		{
			name: "rebooted control plane on the new version keeps the record until ready",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: {State: NodeStateRunning, NodeName: cp0Node, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, TalosVersion: testTalosVersion},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForNodes,
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, TalosVersion: testTalosVersion},
		},
		{
			name: "rebooted control plane back on the old version is fatal",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, TalosVersion: testTalosVersion},
			wantErr:       reconcile.TerminalError(nil),
			wantCondition: conditionReady,
			wantReason:    conditionReadyReasonError,
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, TalosVersion: testTalosVersion},
		},
		{
			name: "rebooted control plane still booting waits",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: {State: NodeStateBooting, NodeName: cp0Node, BootID: bootID(cp0Node), TalosVersion: oldTalosVersion},
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, TalosVersion: testTalosVersion},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForNodes,
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, TalosVersion: testTalosVersion},
		},
		{
			name: "rebooted control plane with a record for another target version is uncordoned before it is installed again",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, testTalosVersion),
				cp2IP: running(cp2Node, testTalosVersion),
			}},
			workload:       &fakeWorkload{cordoned: map[string]bool{cp0Node: true}},
			objs:           controlPlanes(),
			upgrade:        &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, TalosVersion: earlierTalosVersion},
			wantResult:     ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:  conditionTalosUpgrading,
			wantReason:     reasonUpgradingControlPlane,
			wantUncordoned: []string{cp0Node},
		},
		{
			name: "stale etcd member waits before draining",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, oldTalosVersion),
				},
				etcd: map[string]EtcdHealth{
					cp0IP: etcdMembers(cp0Node, cp1Node, cp2Node, "node-gone"),
					cp1IP: etcdMembers(cp0Node, cp1Node, cp2Node, "node-gone"),
					cp2IP: etcdMembers(cp0Node, cp1Node, cp2Node, "node-gone"),
				},
			},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForEtcd,
		},
		{
			name: "missing etcd member waits before draining",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, oldTalosVersion),
				},
				etcd: map[string]EtcdHealth{
					cp0IP: etcdMembers(cp0Node, cp1Node),
					cp1IP: etcdMembers(cp0Node, cp1Node),
					cp2IP: etcdMembers(cp0Node, cp1Node),
				},
			},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForEtcd,
		},
		{
			name: "etcd learner waits before draining",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, oldTalosVersion),
				},
				etcd: map[string]EtcdHealth{
					cp0IP: {Members: []EtcdMember{{Hostname: cp0Node}, {Hostname: cp1Node}, {Hostname: cp2Node, Learner: true}}},
					cp1IP: {Members: []EtcdMember{{Hostname: cp0Node}, {Hostname: cp1Node}, {Hostname: cp2Node, Learner: true}}},
					cp2IP: {Members: []EtcdMember{{Hostname: cp0Node}, {Hostname: cp1Node}, {Hostname: cp2Node, Learner: true}}},
				},
			},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForEtcd,
		},
		{
			name: "etcd alarm on one node waits before draining",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, oldTalosVersion),
				},
				etcd: map[string]EtcdHealth{
					cp1IP: {Members: etcdMembers(cp0Node, cp1Node, cp2Node).Members, Alarms: []string{"NOSPACE"}},
				},
			},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForEtcd,
		},
		{
			name: "one node seeing other etcd members waits before draining",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, oldTalosVersion),
				},
				etcd: map[string]EtcdHealth{
					cp2IP: etcdMembers(cp1Node, cp2Node),
				},
			},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForEtcd,
		},
		{
			name: "installed control plane is not rebooted while etcd is unhealthy",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, oldTalosVersion),
				},
				etcd: map[string]EtcdHealth{
					cp1IP: {Members: etcdMembers(cp0Node, cp1Node, cp2Node).Members, Alarms: []string{"NOSPACE"}},
				},
			},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForEtcd,
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
		},
		{
			name: "etcd unreachable requeues after its delay",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, oldTalosVersion),
				},
				etcdErr: &RetryError{Message: "etcd is not answering", RetryAfter: 7 * time.Second},
			},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: 7 * time.Second},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonNodeUnreachable,
		},
		{
			name: "etcd error is returned",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, oldTalosVersion),
				},
				etcdErr: errBoom,
			},
			objs:          controlPlanes(),
			wantErr:       errBoom,
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonTransientError,
		},
		{
			name:  "single control plane is installed",
			talos: &fakeTalos{nodes: map[string]NodeInfo{cp0IP: running(cp0Node, oldTalosVersion)}},
			objs: []client.Object{
				talosconfigSecret(),
				machine(cp0, controlPlaneRole, cp0IP),
			},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonUpgradingControlPlane,
			wantDrained:   []string{cp0Node},
			wantUpgraded:  []string{cp0IP},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
		},
		{
			name:          "node unreachable requeues after its delay",
			talos:         &fakeTalos{nodeErr: &RetryError{Message: "Node is rebooting", RetryAfter: 7 * time.Second}},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: 7 * time.Second},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonNodeUnreachable,
		},
		{
			name:          "node rejected is fatal",
			talos:         &fakeTalos{nodeErr: &RejectedError{Message: "Unsupported Talos version"}},
			objs:          controlPlanes(),
			wantErr:       reconcile.TerminalError(nil),
			wantCondition: conditionReady,
			wantReason:    conditionReadyReasonError,
		},
		{
			name:          "node error is returned",
			talos:         &fakeTalos{nodeErr: errBoom},
			objs:          controlPlanes(),
			wantErr:       errBoom,
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonTransientError,
		},
		{
			name: "kubeconfig missing from secret is an error",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, testTalosVersion),
				cp2IP: running(cp2Node, testTalosVersion),
			}},
			objs: []client.Object{&corev1.Secret{
				Name: testClusterID, Namespace: testNamespace,
				Data: map[string][]byte{talosconfigKey: []byte("talosconfig")},
			}},
			wantErr:       errAny,
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonTransientError,
		},
		{
			name: "drain with pods left waits before upgrading",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, testTalosVersion),
				cp2IP: running(cp2Node, testTalosVersion),
			}},
			workload:      &fakeWorkload{podsLeft: true},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonDrainingNode,
			wantDrained:   []string{cp0Node},
		},
		{
			name: "drain unreachable requeues after its delay",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, testTalosVersion),
				cp2IP: running(cp2Node, testTalosVersion),
			}},
			workload:      &fakeWorkload{drainErr: &RetryError{Message: "Kubernetes API is not answering", RetryAfter: 7 * time.Second}},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: 7 * time.Second},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWorkloadUnreachable,
			wantDrained:   []string{cp0Node},
		},
		{
			name: "drain rejected is fatal",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, testTalosVersion),
				cp2IP: running(cp2Node, testTalosVersion),
			}},
			workload:      &fakeWorkload{drainErr: &RejectedError{Message: "Node cp-0 does not exist"}},
			objs:          controlPlanes(),
			wantErr:       reconcile.TerminalError(nil),
			wantCondition: conditionReady,
			wantReason:    conditionReadyReasonError,
			wantDrained:   []string{cp0Node},
		},
		{
			name: "drain error is returned",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, testTalosVersion),
				cp2IP: running(cp2Node, testTalosVersion),
			}},
			workload:      &fakeWorkload{drainErr: errBoom},
			objs:          controlPlanes(),
			wantErr:       errBoom,
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonTransientError,
			wantDrained:   []string{cp0Node},
		},
		{
			name: "forfeit unreachable requeues after its delay before rebooting",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, testTalosVersion),
					cp2IP: running(cp2Node, testTalosVersion),
				},
				forfeitErr: &RetryError{Message: "etcd is not answering", RetryAfter: 7 * time.Second},
			},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
			wantResult:    ctrl.Result{RequeueAfter: 7 * time.Second},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonNodeUnreachable,
			wantForfeited: []string{cp0IP},
		},
		{
			name: "forfeit rejected is fatal",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, testTalosVersion),
					cp2IP: running(cp2Node, testTalosVersion),
				},
				forfeitErr: &RejectedError{Message: "etcd is not configured"},
			},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
			wantErr:       reconcile.TerminalError(nil),
			wantCondition: conditionReady,
			wantReason:    conditionReadyReasonError,
			wantForfeited: []string{cp0IP},
		},
		{
			name: "forfeit error is returned",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, testTalosVersion),
					cp2IP: running(cp2Node, testTalosVersion),
				},
				forfeitErr: errBoom,
			},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
			wantErr:       errBoom,
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonTransientError,
			wantForfeited: []string{cp0IP},
		},
		{
			name: "reboot unreachable requeues after its delay",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, testTalosVersion),
					cp2IP: running(cp2Node, testTalosVersion),
				},
				rebootErr: &RetryError{Message: "Node is not answering", RetryAfter: 7 * time.Second},
			},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
			wantResult:    ctrl.Result{RequeueAfter: 7 * time.Second},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonNodeUnreachable,
			wantForfeited: []string{cp0IP},
			wantRebooted:  []string{cp0IP},
		},
		{
			name: "reboot rejected is fatal",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, testTalosVersion),
					cp2IP: running(cp2Node, testTalosVersion),
				},
				rebootErr: &RejectedError{Message: "Reboot is not supported"},
			},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
			wantErr:       reconcile.TerminalError(nil),
			wantCondition: conditionReady,
			wantReason:    conditionReadyReasonError,
			wantForfeited: []string{cp0IP},
			wantRebooted:  []string{cp0IP},
		},
		{
			name: "reboot error is returned",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, testTalosVersion),
					cp2IP: running(cp2Node, testTalosVersion),
				},
				rebootErr: errBoom,
			},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), TalosVersion: testTalosVersion},
			wantErr:       errBoom,
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonTransientError,
			wantForfeited: []string{cp0IP},
			wantRebooted:  []string{cp0IP},
		},
		{
			name: "rebooted control plane someone else cordoned stays cordoned and its record is cleared",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTalosVersion),
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, TalosVersion: testTalosVersion},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonUpgradingControlPlane,
		},
		{
			name: "upgraded control plane without a record is not uncordoned",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTalosVersion),
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			workload:      &fakeWorkload{cordoned: map[string]bool{cp0Node: true}},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonUpgradingControlPlane,
			wantDrained:   []string{cp1Node},
			wantUpgraded:  []string{cp1IP},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp1, BootID: bootID(cp1Node), TalosVersion: testTalosVersion},
		},
		{
			name: "last rebooted control plane is uncordoned before completing",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTalosVersion),
				cp1IP: running(cp1Node, testTalosVersion),
				cp2IP: running(cp2Node, testTalosVersion),
			}},
			workload:       &fakeWorkload{cordoned: map[string]bool{cp2Node: true}},
			objs:           controlPlanes(),
			upgrade:        &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp2, BootID: previousBootID, TalosVersion: testTalosVersion},
			wantResult:     ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:  conditionTalosUpgrading,
			wantReason:     reasonUpgradingControlPlane,
			wantUncordoned: []string{cp2Node},
		},
		{
			name: "uncordon unreachable requeues after its delay",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTalosVersion),
				cp1IP: running(cp1Node, testTalosVersion),
				cp2IP: running(cp2Node, testTalosVersion),
			}},
			workload:      &fakeWorkload{uncordonErr: &RetryError{Message: "Kubernetes API is not answering", RetryAfter: 7 * time.Second}},
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, TalosVersion: testTalosVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, TalosVersion: testTalosVersion},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: 7 * time.Second},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWorkloadUnreachable,
		},
		{
			name: "uncordon rejected is fatal",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTalosVersion),
				cp1IP: running(cp1Node, testTalosVersion),
				cp2IP: running(cp2Node, testTalosVersion),
			}},
			workload:      &fakeWorkload{uncordonErr: &RejectedError{Message: "Node cp-0 does not exist"}},
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, TalosVersion: testTalosVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, TalosVersion: testTalosVersion},
			objs:          controlPlanes(),
			wantErr:       reconcile.TerminalError(nil),
			wantCondition: conditionReady,
			wantReason:    conditionReadyReasonError,
		},
		{
			name: "uncordon error is returned",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTalosVersion),
				cp1IP: running(cp1Node, testTalosVersion),
				cp2IP: running(cp2Node, testTalosVersion),
			}},
			workload:      &fakeWorkload{uncordonErr: errBoom},
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, TalosVersion: testTalosVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, TalosVersion: testTalosVersion},
			objs:          controlPlanes(),
			wantErr:       errBoom,
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonTransientError,
		},
		{
			name: "upgrade unreachable requeues after its delay",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, testTalosVersion),
					cp2IP: running(cp2Node, testTalosVersion),
				},
				upgradeErr: &RetryError{Message: "Node is not answering", RetryAfter: 7 * time.Second},
			},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: 7 * time.Second},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonNodeUnreachable,
			wantDrained:   []string{cp0Node},
			wantUpgraded:  []string{cp0IP},
		},
		{
			name: "upgrade rejected is fatal",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, testTalosVersion),
					cp2IP: running(cp2Node, testTalosVersion),
				},
				upgradeErr: &RejectedError{Message: "Talos is not installed"},
			},
			objs:          controlPlanes(),
			wantErr:       reconcile.TerminalError(nil),
			wantCondition: conditionReady,
			wantReason:    conditionReadyReasonError,
			wantDrained:   []string{cp0Node},
			wantUpgraded:  []string{cp0IP},
		},
		{
			name: "upgrade error is returned",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, testTalosVersion),
					cp2IP: running(cp2Node, testTalosVersion),
				},
				upgradeErr: errBoom,
			},
			objs:          controlPlanes(),
			wantErr:       errBoom,
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonTransientError,
			wantDrained:   []string{cp0Node},
			wantUpgraded:  []string{cp0IP},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cluster := testCluster()
			workload := tt.workload
			if workload == nil {
				workload = &fakeWorkload{}
			}
			r := &KubernetesClusterReconciler{
				Client: fake.NewClientBuilder().
					WithScheme(testScheme(t)).
					WithObjects(tt.objs...).
					WithInterceptorFuncs(tt.funcs).
					Build(),
				Talos:    tt.talos,
				Workload: workload,
			}
			cluster.Status.Upgrade = tt.upgrade
			statusPatch, err := vitistackv1alpha1ac.KubernetesClusterStatusUpdater(cluster, string(StatusFieldOwner))
			if err != nil {
				t.Fatal(err)
			}
			// The fake object has no managed fields, so seed what the field
			// owner would already own on a real API server.
			if u := tt.upgrade; u != nil {
				statusPatch.Status().WithUpgrade(vitistackv1alpha1ac.KubernetesClusterUpgradeStatus().
					WithMachine(u.Machine).WithBootID(u.BootID).WithTalosVersion(u.TalosVersion))
			}

			res, err := r.handleUpdate(testCtx(t), cluster, statusPatch, testTalosVersion)

			if tt.wantErr == errAny {
				if err == nil {
					t.Error("err = nil, want an error")
				}
			} else if !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
			if res != tt.wantResult {
				t.Errorf("result = %+v, want %+v", res, tt.wantResult)
			}
			cond, ok := statusPatch.GetCondition(tt.wantCondition)
			if !ok {
				t.Errorf("condition %s not set", tt.wantCondition)
			} else if cond.Reason != tt.wantReason {
				t.Errorf("condition %s reason = %q, want %q", tt.wantCondition, cond.Reason, tt.wantReason)
			}
			if !slices.Equal(workload.drained, tt.wantDrained) {
				t.Errorf("drained = %v, want %v", workload.drained, tt.wantDrained)
			}
			if !slices.Equal(tt.talos.upgraded, tt.wantUpgraded) {
				t.Errorf("upgraded = %v, want %v", tt.talos.upgraded, tt.wantUpgraded)
			}
			if !slices.Equal(tt.talos.rebooted, tt.wantRebooted) {
				t.Errorf("rebooted = %v, want %v", tt.talos.rebooted, tt.wantRebooted)
			}
			if !slices.Equal(workload.uncordoned, tt.wantUncordoned) {
				t.Errorf("uncordoned = %v, want %v", workload.uncordoned, tt.wantUncordoned)
			}
			if got := upgradeStatus(statusPatch.Status().Upgrade); !reflect.DeepEqual(got, tt.wantUpgrade) {
				t.Errorf("status.upgrade = %+v, want %+v", got, tt.wantUpgrade)
			}
			if !slices.Equal(tt.talos.forfeited, tt.wantForfeited) {
				t.Errorf("forfeited = %v, want %v", tt.talos.forfeited, tt.wantForfeited)
			}
		})
	}
}

func TestErrorResult(t *testing.T) {
	t.Parallel()

	errBoom := errors.New("boom")
	const (
		stepMsg  = "Could not reach node"
		retryMsg = "Node is not answering"
	)
	tests := []struct {
		name          string
		err           error
		wantResult    ctrl.Result
		wantErr       error
		wantCondition string
		wantReason    string
		wantMessage   string
	}{
		{
			name: "retry requeues with the step reason and the adapter message",
			err: &stepError{Reason: reasonNodeUnreachable, Message: stepMsg, Err: &RetryError{
				Message: retryMsg, RetryAfter: time.Minute, Err: errBoom,
			}},
			wantResult:    ctrl.Result{RequeueAfter: time.Minute},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonNodeUnreachable,
			wantMessage:   retryMsg,
		},
		{
			name: "rejected is fatal and terminal",
			err: &stepError{Reason: reasonNodeUnreachable, Message: stepMsg, Err: &RejectedError{
				Message: "Unsupported version", Err: errBoom,
			}},
			wantErr:       reconcile.TerminalError(nil),
			wantCondition: conditionReady,
			wantReason:    conditionReadyReasonError,
			wantMessage:   "Unsupported version",
		},
		{
			name:          "other error shows the step message",
			err:           &stepError{Reason: reasonNodeUnreachable, Message: stepMsg, Err: errBoom},
			wantErr:       errBoom,
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonTransientError,
			wantMessage:   stepMsg,
		},
		{
			name:          "unwrapped error falls back to a generic message",
			err:           errBoom,
			wantErr:       errBoom,
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonTransientError,
			wantMessage:   "Could not upgrade the cluster",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			statusPatch, err := vitistackv1alpha1ac.KubernetesClusterStatusUpdater(testCluster(), string(StatusFieldOwner))
			if err != nil {
				t.Fatal(err)
			}

			res, err := errorResult(statusPatch, tt.err)

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
			if res != tt.wantResult {
				t.Errorf("result = %+v, want %+v", res, tt.wantResult)
			}
			cond, ok := statusPatch.GetCondition(tt.wantCondition)
			if !ok {
				t.Fatalf("condition %s not set", tt.wantCondition)
			}
			if cond.Reason != tt.wantReason || cond.Message != tt.wantMessage {
				t.Errorf("condition = %s %q, want %s %q", cond.Reason, cond.Message, tt.wantReason, tt.wantMessage)
			}
		})
	}
}

// The node keeps running the old version while it drains and while Talos
// installs the new one, so the next pass can still see it Running, Ready, and
// on the old version. The next pass must pick the same node: the target may not
// depend on which node leads etcd.
// recordingHandler keeps the level and message of every log record.
type recordingHandler struct {
	records *[]slog.Record
}

func (h recordingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h recordingHandler) Handle(_ context.Context, r slog.Record) error {
	*h.records = append(*h.records, r)
	return nil
}

func (h recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h recordingHandler) WithGroup(string) slog.Handler      { return h }

// A rollback while the spec still asks for the installed version is fatal and
// visible in the condition. Once the spec has moved on, the node is upgraded
// again, so the rollback would go unnoticed without a warning.
func TestHandleUpdateWarnsAboutRollbackOfEarlierTarget(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		running    string
		recordBoot string
		wantWarn   bool
	}{
		{name: "rolled back", running: oldTalosVersion, recordBoot: previousBootID, wantWarn: true},
		{name: "booted the earlier target", running: earlierTalosVersion, recordBoot: previousBootID},
		// Right after Reboot the old boot still reports the old version.
		{name: "not rebooted yet", running: oldTalosVersion, recordBoot: bootID(cp0Node)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := &KubernetesClusterReconciler{
				Client: fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(controlPlanes()...).Build(),
				Talos: &fakeTalos{nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, tt.running),
					cp1IP: running(cp1Node, testTalosVersion),
					cp2IP: running(cp2Node, testTalosVersion),
				}},
				Workload: &fakeWorkload{},
			}
			cluster := testCluster()
			cluster.Status.Upgrade = &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: tt.recordBoot, TalosVersion: earlierTalosVersion}
			statusPatch, err := vitistackv1alpha1ac.KubernetesClusterStatusUpdater(cluster, string(StatusFieldOwner))
			if err != nil {
				t.Fatal(err)
			}
			var records []slog.Record
			ctx := logr.NewContext(t.Context(), logr.FromSlogHandler(recordingHandler{records: &records}))

			if _, err := r.handleUpdate(ctx, cluster, statusPatch, testTalosVersion); err != nil {
				t.Fatal(err)
			}

			warned := slices.ContainsFunc(records, func(r slog.Record) bool { return r.Level == slog.LevelWarn })
			if warned != tt.wantWarn {
				t.Errorf("warned = %v, want %v; records: %v", warned, tt.wantWarn, records)
			}
		})
	}
}

func TestHandleUpdateNeverUpgradesTwoNodes(t *testing.T) {
	t.Parallel()

	talos := &fakeTalos{
		nodes: map[string]NodeInfo{
			cp0IP: running(cp0Node, oldTalosVersion),
			cp1IP: running(cp1Node, oldTalosVersion),
			cp2IP: running(cp2Node, oldTalosVersion),
		},
	}
	workload := &fakeWorkload{}
	r := &KubernetesClusterReconciler{
		Client:   fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(controlPlanes()...).Build(),
		Talos:    talos,
		Workload: workload,
	}

	for range 2 {
		cluster := testCluster()
		statusPatch, err := vitistackv1alpha1ac.KubernetesClusterStatusUpdater(cluster, string(StatusFieldOwner))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.handleUpdate(testCtx(t), cluster, statusPatch, testTalosVersion); err != nil {
			t.Fatal(err)
		}
	}

	if got := slices.Compact(slices.Sorted(slices.Values(talos.upgraded))); len(got) > 1 {
		t.Errorf("upgraded nodes = %v, want at most one node", got)
	}
	if got := slices.Compact(slices.Sorted(slices.Values(workload.drained))); len(got) > 1 {
		t.Errorf("drained nodes = %v, want at most one node", got)
	}
}

// The record of an install must be stored before the node is asked to reboot:
// after Reboot returns, the node reports the old version as running and ready
// for a few seconds, and a pass in that window must not install again. Passes
// in the window may repeat Reboot; Talos ignores a reboot while one runs.
func TestHandleUpdateRebootsOnlyAfterRecordingTheInstall(t *testing.T) {
	t.Parallel()

	talos := &fakeTalos{nodes: map[string]NodeInfo{
		cp0IP: running(cp0Node, oldTalosVersion),
		cp1IP: running(cp1Node, oldTalosVersion),
		cp2IP: running(cp2Node, oldTalosVersion),
	}}
	cluster := testCluster()
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(append(controlPlanes(), cluster)...).
		WithStatusSubresource(&vitistackv1alpha1.KubernetesCluster{}).
		Build()
	r := &KubernetesClusterReconciler{Client: c, Talos: talos, Workload: &fakeWorkload{}}

	pass := func() {
		t.Helper()
		var got vitistackv1alpha1.KubernetesCluster
		if err := c.Get(testCtx(t), client.ObjectKeyFromObject(cluster), &got); err != nil {
			t.Fatal(err)
		}
		statusPatch, err := vitistackv1alpha1ac.KubernetesClusterStatusUpdater(&got, string(StatusFieldOwner))
		if err != nil {
			t.Fatal(err)
		}
		// The fake client records status applies without the status
		// subresource, so the updater finds no owned fields. Seed the record
		// a real API server would hand back.
		if u := got.Status.Upgrade; u != nil {
			statusPatch.Status().WithUpgrade(vitistackv1alpha1ac.KubernetesClusterUpgradeStatus().
				WithMachine(u.Machine).WithBootID(u.BootID).WithTalosVersion(u.TalosVersion))
		}
		if _, err := r.handleUpdate(testCtx(t), &got, statusPatch, testTalosVersion); err != nil {
			t.Fatal(err)
		}
		if err := statusPatch.Apply(testCtx(t), c, StatusFieldOwner, client.ForceOwnership); err != nil {
			t.Fatal(err)
		}
	}

	pass()
	if len(talos.rebooted) != 0 {
		t.Fatalf("rebooted = %v in the installing pass, want none", talos.rebooted)
	}
	pass()
	pass()

	if want := []string{cp0IP}; !slices.Equal(talos.upgraded, want) {
		t.Errorf("upgraded = %v, want %v", talos.upgraded, want)
	}
	if want := []string{cp0IP, cp0IP}; !slices.Equal(talos.rebooted, want) {
		t.Errorf("rebooted = %v, want %v", talos.rebooted, want)
	}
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
			osVersion:    testTalosVersion,
			running:      oldTalosVersion,
			wantResult:   ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantUpgraded: []string{cp0IP},
		},
		{name: "control planes on the OS version are left alone", osVersion: testTalosVersion, running: testTalosVersion},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cluster := testCluster()
			cluster.Finalizers = []string{finalizerName}
			cluster.Spec.Cluster.OSVersion = tt.osVersion
			c := fake.NewClientBuilder().
				WithScheme(testScheme(t)).
				WithObjects(append(controlPlanes(), cluster)...).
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

func TestHandleUpdateReadsSecretWithConfiguredPrefix(t *testing.T) {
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
	if _, err := r.handleUpdate(testCtx(t), cluster, statusPatch, testTalosVersion); err != nil {
		t.Fatal(err)
	}
	if want := []string{cp0IP}; !slices.Equal(talos.upgraded, want) {
		t.Errorf("upgraded = %v, want %v", talos.upgraded, want)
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
