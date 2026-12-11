package vitistack

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	vitistackv1alpha1 "github.com/vitistack/common/pkg/v1alpha1"
	vitistackv1alpha1ac "github.com/vitistack/common/pkg/v1alpha1/applyconfiguration/pkg/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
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
	testK8sVersion   = "1.36.3"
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
			name: "all control planes at desired version stops at workers it does not manage",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTalosVersion),
				cp1IP: running(cp1Node, testTalosVersion),
				cp2IP: running(cp2Node, testTalosVersion),
			}},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWorkersNotManaged,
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

// Worker machine IPs used by TestHandleUpdateWorkers.
const (
	wrk0IP = "10.0.1.0"
	wrk1IP = "10.0.1.1"
	wrk2IP = "10.0.1.2"
)

// worker returns a worker Machine in pool, created minutes after a fixed time
// so tests can order workers by age.
func worker(name, pool, ip string, minutes int) *vitistackv1alpha1.Machine {
	m := machine(name, workerRole, ip)
	m.Annotations = map[string]string{vitistackv1alpha1.NodePoolAnnotation: pool}
	m.CreationTimestamp = metav1.NewTime(time.Date(2026, 1, 1, 0, minutes, 0, 0, time.UTC))
	return m
}

// managedCluster returns a cluster whose workers v2 manages, with the given
// node pools in spec order.
func managedCluster(pools ...string) *vitistackv1alpha1.KubernetesCluster {
	c := testCluster()
	c.Annotations = map[string]string{vitistackv1alpha1.ManagedByAnnotation: managedByV2}
	for _, p := range pools {
		c.Spec.Topology.Workers.NodePools = append(c.Spec.Topology.Workers.NodePools, vitistackv1alpha1.KubernetesClusterNodePool{Name: p})
	}
	return c
}

// convergedTalos returns a fake whose control planes run testTalosVersion,
// plus the given worker nodes by IP.
func convergedTalos(workers map[string]NodeInfo) *fakeTalos {
	nodes := map[string]NodeInfo{
		cp0IP: running(cp0Node, testTalosVersion),
		cp1IP: running(cp1Node, testTalosVersion),
		cp2IP: running(cp2Node, testTalosVersion),
	}
	maps.Copy(nodes, workers)
	return &fakeTalos{nodes: nodes}
}

// failWorkerList fails listing the cluster's worker Machines with err and
// lets every other List through.
func failWorkerList(err error) interceptor.Funcs {
	workers := labels.Set{vitistackv1alpha1.ClusterIdAnnotation: testClusterID, vitistackv1alpha1.NodeRoleAnnotation: workerRole}
	return interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		o := (&client.ListOptions{}).ApplyOptions(opts)
		if o.LabelSelector != nil && o.LabelSelector.Matches(workers) {
			return err
		}
		return c.List(ctx, list, opts...)
	}}
}

func TestHandleUpdateWorkers(t *testing.T) {
	t.Parallel()

	errBoom := errors.New("boom")
	retry := &RetryError{Message: "worker is unreachable", RetryAfter: 7 * time.Second}

	deleting := markDeleting(worker("wrk-deleting", "a", "", 0))
	failedSurge := surge("wrk-0")
	failedSurge.Status.Phase = vitistackv1alpha1.MachinePhaseFailed
	failedSurge.Status.FailureReason = new("FailedScheduling")
	// outdatedWrk0 would fail the scan if the reconciler scanned while a
	// replacement is in flight.
	outdatedWrk0 := func() *fakeTalos {
		f := convergedTalos(nil)
		f.nodeErrs = map[string]error{wrk0IP: errBoom}
		return f
	}

	tests := []struct {
		name    string
		cluster *vitistackv1alpha1.KubernetesCluster
		talos   *fakeTalos
		workers []client.Object
		funcs   interceptor.Funcs

		wantResult ctrl.Result
		// wantReplaces is the worker the one new surge Machine must replace;
		// empty means no Machine is created.
		wantReplaces string
		wantErr      error
		wantStatus   metav1.ConditionStatus
		wantReason   string
		// wantMachine is the worker the condition message must name.
		wantMachine string
	}{
		{
			name:       "cluster without the managed-by annotation leaves workers alone",
			cluster:    testCluster(),
			talos:      convergedTalos(nil),
			workers:    []client.Object{worker("wrk-a", "a", wrk0IP, 0)},
			wantStatus: metav1.ConditionFalse,
			wantReason: reasonWorkersNotManaged,
		},
		{
			name: "cluster managed by another operator leaves workers alone",
			cluster: func() *vitistackv1alpha1.KubernetesCluster {
				c := managedCluster("a")
				c.Annotations[vitistackv1alpha1.ManagedByAnnotation] = "talos-operator"
				return c
			}(),
			talos:      convergedTalos(nil),
			workers:    []client.Object{worker("wrk-a", "a", wrk0IP, 0)},
			wantStatus: metav1.ConditionFalse,
			wantReason: reasonWorkersNotManaged,
		},
		{
			name:       "no workers completes",
			cluster:    managedCluster("a"),
			talos:      convergedTalos(nil),
			wantStatus: metav1.ConditionFalse,
			wantReason: reasonUpgradeCompleted,
		},
		{
			name:    "all workers at desired version completes",
			cluster: managedCluster("a"),
			talos: convergedTalos(map[string]NodeInfo{
				wrk0IP: running("wrk-0", testTalosVersion),
				wrk1IP: running("wrk-1", testTalosVersion),
			}),
			workers:    []client.Object{worker("wrk-0", "a", wrk0IP, 0), worker("wrk-1", "a", wrk1IP, 1)},
			wantStatus: metav1.ConditionFalse,
			wantReason: reasonUpgradeCompleted,
		},
		{
			name:       "worker list error is returned",
			cluster:    managedCluster("a"),
			talos:      convergedTalos(nil),
			funcs:      failWorkerList(errBoom),
			wantErr:    errBoom,
			wantStatus: metav1.ConditionTrue,
			wantReason: reasonTransientError,
		},
		{
			name:        "worker without IP waits",
			cluster:     managedCluster("a"),
			talos:       convergedTalos(nil),
			workers:     []client.Object{worker("wrk-0", "a", "", 0)},
			wantResult:  ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  reasonWaitingForNodes,
			wantMachine: "wrk-0",
		},
		{
			name:    "unreachable worker blocks even after an outdated one",
			cluster: managedCluster("a"),
			talos: func() *fakeTalos {
				f := convergedTalos(map[string]NodeInfo{wrk0IP: running("wrk-0", oldTalosVersion)})
				f.nodeErrs = map[string]error{wrk1IP: retry}
				return f
			}(),
			workers:    []client.Object{worker("wrk-0", "a", wrk0IP, 0), worker("wrk-1", "a", wrk1IP, 1)},
			wantResult: ctrl.Result{RequeueAfter: retry.RetryAfter},
			wantStatus: metav1.ConditionTrue,
			wantReason: reasonNodeUnreachable,
		},
		{
			name:    "worker not ready waits",
			cluster: managedCluster("a"),
			talos: convergedTalos(map[string]NodeInfo{
				wrk0IP: running("wrk-0", oldTalosVersion),
				wrk1IP: {State: NodeStateRunning, NodeName: "wrk-1", TalosVersion: testTalosVersion},
			}),
			workers:     []client.Object{worker("wrk-0", "a", wrk0IP, 0), worker("wrk-1", "a", wrk1IP, 1)},
			wantResult:  ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  reasonWaitingForNodes,
			wantMachine: "wrk-1",
		},
		{
			name:    "outdated worker in the first pool in spec order, oldest first, is next",
			cluster: managedCluster("b", "a"),
			talos: convergedTalos(map[string]NodeInfo{
				wrk0IP:     running("wrk-a-old", oldTalosVersion),
				wrk1IP:     running("wrk-b-new", oldTalosVersion),
				wrk2IP:     running("wrk-b-old", oldTalosVersion),
				"10.0.1.3": running("wrk-b-oldest", testTalosVersion),
			}),
			workers: []client.Object{
				worker("wrk-a-old", "a", wrk0IP, 0),
				worker("wrk-b-new", "b", wrk1IP, 3),
				worker("wrk-b-old", "b", wrk2IP, 2),
				worker("wrk-b-oldest", "b", "10.0.1.3", 1),
			},
			wantResult:   ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantStatus:   metav1.ConditionTrue,
			wantReason:   reasonReplacingWorker,
			wantMachine:  "wrk-b-old",
			wantReplaces: "wrk-b-old",
		},
		{
			name:    "workers in pools missing from the spec come last",
			cluster: managedCluster("a"),
			talos: convergedTalos(map[string]NodeInfo{
				wrk0IP: running("wrk-gone", oldTalosVersion),
				wrk1IP: running("wrk-a", oldTalosVersion),
			}),
			workers:      []client.Object{worker("wrk-gone", "gone", wrk0IP, 0), worker("wrk-a", "a", wrk1IP, 1)},
			wantResult:   ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantStatus:   metav1.ConditionTrue,
			wantReason:   reasonReplacingWorker,
			wantMachine:  "wrk-a",
			wantReplaces: "wrk-a",
		},
		{
			name:    "worker being deleted is not scanned",
			cluster: managedCluster("a"),
			talos: convergedTalos(map[string]NodeInfo{
				wrk0IP: running("wrk-0", testTalosVersion),
			}),
			workers:    []client.Object{deleting, worker("wrk-0", "a", wrk0IP, 0)},
			wantStatus: metav1.ConditionFalse,
			wantReason: reasonUpgradeCompleted,
		},
		{
			name:       "surge machine create error is returned",
			cluster:    managedCluster("a"),
			talos:      convergedTalos(map[string]NodeInfo{wrk0IP: running("wrk-0", oldTalosVersion)}),
			workers:    []client.Object{worker("wrk-0", "a", wrk0IP, 0)},
			funcs:      failCreate(errBoom),
			wantErr:    errBoom,
			wantStatus: metav1.ConditionTrue,
			wantReason: reasonTransientError,
		},
		{
			name:        "replacement in flight waits for the surge node without scanning",
			cluster:     managedCluster("a"),
			talos:       outdatedWrk0(),
			workers:     []client.Object{worker("wrk-0", "a", wrk0IP, 0), surge("wrk-0")},
			wantResult:  ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  reasonWaitingForSurgeNode,
			wantMachine: testSurge,
		},
		{
			name:        "failed surge machine keeps waiting and says why",
			cluster:     managedCluster("a"),
			talos:       outdatedWrk0(),
			workers:     []client.Object{worker("wrk-0", "a", wrk0IP, 0), failedSurge},
			wantResult:  ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  reasonWaitingForSurgeNode,
			wantMachine: "FailedScheduling",
		},
		{
			name:        "replaced worker being deleted waits until it is gone",
			cluster:     managedCluster("a"),
			talos:       outdatedWrk0(),
			workers:     []client.Object{markDeleting(worker("wrk-0", "a", wrk0IP, 0)), surge("wrk-0")},
			wantResult:  ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  reasonDeletingMachine,
			wantMachine: "wrk-0",
		},
		{
			name:        "surge machine being deleted waits until it is gone",
			cluster:     managedCluster("a"),
			talos:       outdatedWrk0(),
			workers:     []client.Object{worker("wrk-0", "a", wrk0IP, 0), markDeleting(surge("wrk-0"))},
			wantResult:  ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  reasonDeletingMachine,
			wantMachine: testSurge,
		},
		{
			name:    "surge machine whose worker is gone is a normal worker",
			cluster: managedCluster("a"),
			talos:   convergedTalos(map[string]NodeInfo{wrk0IP: running(testSurge, testTalosVersion)}),
			workers: []client.Object{func() *vitistackv1alpha1.Machine {
				m := surge("wrk-gone")
				m.Status.PublicIPAddresses = []string{wrk0IP}
				return m
			}()},
			wantStatus: metav1.ConditionFalse,
			wantReason: reasonUpgradeCompleted,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			objs := append(controlPlanes()[:4], tt.workers...)
			r := &KubernetesClusterReconciler{
				Client: fake.NewClientBuilder().
					WithScheme(testScheme(t)).
					WithObjects(objs...).
					WithInterceptorFuncs(tt.funcs).
					Build(),
				Talos:    tt.talos,
				Workload: &fakeWorkload{},
				Rand:     bytes.NewReader([]byte{0xd3, 0x4d}),
			}
			statusPatch, err := vitistackv1alpha1ac.KubernetesClusterStatusUpdater(tt.cluster, string(StatusFieldOwner))
			if err != nil {
				t.Fatal(err)
			}

			res, err := r.handleUpdate(testCtx(t), tt.cluster, statusPatch, testTalosVersion)

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
			if res != tt.wantResult {
				t.Errorf("result = %+v, want %+v", res, tt.wantResult)
			}
			cond, ok := statusPatch.GetCondition(conditionTalosUpgrading)
			if !ok {
				t.Fatalf("condition %s not set", conditionTalosUpgrading)
			}
			if cond.Status != tt.wantStatus || cond.Reason != tt.wantReason {
				t.Errorf("condition = %s/%s, want %s/%s", cond.Status, cond.Reason, tt.wantStatus, tt.wantReason)
			}
			if tt.wantMachine != "" && !strings.Contains(cond.Message, tt.wantMachine) {
				t.Errorf("condition message %q does not name %s", cond.Message, tt.wantMachine)
			}
			if len(tt.talos.upgraded)+len(tt.talos.rebooted) > 0 {
				t.Errorf("upgraded %v, rebooted %v; want no Talos changes", tt.talos.upgraded, tt.talos.rebooted)
			}

			var machines vitistackv1alpha1.MachineList
			if err := r.List(testCtx(t), &machines); err != nil {
				t.Fatal(err)
			}
			var replaces []string
			for _, m := range machines.Items {
				if !slices.ContainsFunc(objs, func(o client.Object) bool { return o.GetName() == m.Name }) {
					replaces = append(replaces, m.Annotations[replacesAnnotation])
				}
			}
			var want []string
			if tt.wantReplaces != "" {
				want = []string{tt.wantReplaces}
			}
			if !slices.Equal(replaces, want) {
				t.Errorf("created surge machines replacing %v, want %v", replaces, want)
			}
		})
	}
}

// testSurge is the name of the surge Machine surge returns.
const testSurge = "c1-a-0001"

// surge returns a surge Machine in pool "a" that replaces the worker old,
// with no IP yet.
func surge(old string) *vitistackv1alpha1.Machine {
	m := worker(testSurge, "a", "", 10)
	m.Annotations[replacesAnnotation] = old
	return m
}

// markDeleting gives m a deletion timestamp; the fake client needs a
// finalizer to accept it.
func markDeleting(m *vitistackv1alpha1.Machine) *vitistackv1alpha1.Machine {
	m.DeletionTimestamp = &metav1.Time{Time: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)}
	m.Finalizers = []string{"test"}
	return m
}

// failCreate fails every Create with err.
func failCreate(err error) interceptor.Funcs {
	return interceptor.Funcs{Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
		return err
	}}
}

func TestSurgeName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		clusterID string
		pool      string
		random    []byte
		want      string
		wantErr   bool
	}{
		{name: "short name is kept whole", clusterID: "c1", pool: "a", random: []byte{0xd3, 0x4d}, want: "c1-a-d34d"},
		{name: "long pool is cut to fit 32 bytes", clusterID: "d-sfm-001-ijpj", pool: "highmem-workers", random: []byte{0xd3, 0x4d}, want: "d-sfm-001-ijpj-highmem-work-d34d"},
		{name: "cut ending in a dash drops the dash", clusterID: "d-sfm-001-ijpj", pool: "abcdefghijk-lmnop", random: []byte{0x00, 0x0f}, want: "d-sfm-001-ijpj-abcdefghijk-000f"},
		{name: "worker without pool", clusterID: "c1", random: []byte{0xab, 0xcd}, want: "c1-abcd"},
		{name: "no randomness is an error", clusterID: "c1", pool: "a", random: []byte{0x01}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := surgeName(tt.clusterID, tt.pool, bytes.NewReader(tt.random))
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, want error %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Errorf("name = %q, want %q", got, tt.want)
			}
			if len(got) > maxMachineName {
				t.Errorf("name %q is %d bytes, want at most %d", got, len(got), maxMachineName)
			}
		})
	}
}

func TestSurgeMachineClonesOnlyTheAllowlist(t *testing.T) {
	t.Parallel()

	const (
		oldName = "c1-wrk0"
		disk    = "root"
		dropped = "dropped"
	)
	cluster := managedCluster("a")
	cluster.UID = "cluster-uid"
	userData := &vitistackv1alpha1.CloudInitSecretRef{Name: "user-data"}
	old := &vitistackv1alpha1.Machine{
		Name:            oldName,
		Namespace:       testNamespace,
		UID:             "old-uid",
		ResourceVersion: "42",
		Finalizers:      []string{"vitistack.io/machine"},
		OwnerReferences: []metav1.OwnerReference{{Kind: "Something", Name: "else"}},
		Labels: map[string]string{
			vitistackv1alpha1.ClusterIdAnnotation: testClusterID,
			vitistackv1alpha1.NodeRoleAnnotation:  workerRole,
			"other":                               dropped,
		},
		Annotations: map[string]string{
			vitistackv1alpha1.NodePoolAnnotation:               "a",
			bootSourceAnnotation:                               "talos-iso",
			bootSourceTypeAnnotation:                           "pvc",
			kubevirtConfigAnnotation:                           "kv1",
			replacesAnnotation:                                 "c1-wrk-older",
			"kubectl.kubernetes.io/last-applied-configuration": "{}",
		},
		Spec: vitistackv1alpha1.MachineSpec{
			Name:         oldName,
			MachineClass: "large",
			MachineType:  dropped,
			CPU:          vitistackv1alpha1.MachineCPU{Cores: 4},
			Memory:       8192,
			Disks:        []vitistackv1alpha1.MachineSpecDisk{{Name: disk, SizeGB: 50, Boot: true}},
			Network: vitistackv1alpha1.MachineNetwork{
				NetworkNamespaceName: "nn",
				PrivateIP:            "10.0.0.9",
				Interfaces:           []vitistackv1alpha1.NetworkInterface{{Name: "eth0"}},
			},
			OS:             vitistackv1alpha1.MachineOS{Family: "linux", Distribution: "talos"},
			Provider:       vitistackv1alpha1.MachineProviderTypeKubevirt,
			ProviderConfig: vitistackv1alpha1.CloudProviderConfig{Name: dropped},
			SSHKeys:        []string{dropped},
			UserData:       dropped,
			Tags:           map[string]string{"team": "x"},
			CloudInit: &vitistackv1alpha1.CloudInitConfig{
				Type:                    vitistackv1alpha1.CloudInitTypeNoCloud,
				UserData:                "#cloud-config",
				UserDataSecretRef:       userData,
				NetworkData:             dropped,
				NetworkDataBase64:       dropped,
				NetworkDataSecretRef:    &vitistackv1alpha1.CloudInitSecretRef{Name: dropped},
				NetworkDataConfigMapRef: &vitistackv1alpha1.CloudInitConfigMapRef{Name: dropped},
			},
		},
		Status: vitistackv1alpha1.MachineStatus{Phase: "Running", PublicIPAddresses: []string{wrk0IP}},
	}

	got := surgeMachine(cluster, old, "c1-a-d34d")

	want := &vitistackv1alpha1.Machine{
		Name:      "c1-a-d34d",
		Namespace: testNamespace,
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion:         "vitistack.io/v1alpha1",
			Kind:               "KubernetesCluster",
			Name:               cluster.Name,
			UID:                "cluster-uid",
			Controller:         new(true),
			BlockOwnerDeletion: new(true),
		}},
		Labels: map[string]string{
			vitistackv1alpha1.ClusterIdAnnotation: testClusterID,
			vitistackv1alpha1.NodeRoleAnnotation:  workerRole,
		},
		Annotations: map[string]string{
			vitistackv1alpha1.NodePoolAnnotation: "a",
			bootSourceAnnotation:                 "talos-iso",
			bootSourceTypeAnnotation:             "pvc",
			kubevirtConfigAnnotation:             "kv1",
			replacesAnnotation:                   oldName,
		},
		Spec: vitistackv1alpha1.MachineSpec{
			MachineClass: "large",
			Disks:        []vitistackv1alpha1.MachineSpecDisk{{Name: disk, SizeGB: 50, Boot: true}},
			Network:      vitistackv1alpha1.MachineNetwork{NetworkNamespaceName: "nn"},
			OS:           vitistackv1alpha1.MachineOS{Family: "linux", Distribution: "talos"},
			Provider:     vitistackv1alpha1.MachineProviderTypeKubevirt,
			Tags:         map[string]string{"team": "x"},
			CloudInit: &vitistackv1alpha1.CloudInitConfig{
				Type:              vitistackv1alpha1.CloudInitTypeNoCloud,
				UserData:          "#cloud-config",
				UserDataSecretRef: userData,
			},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("surge machine =\n%+v\nwant\n%+v", got, want)
	}

	got.Spec.Disks[0].Name = "changed"
	got.Spec.Tags["team"] = "changed"
	if old.Spec.Disks[0].Name != disk || old.Spec.Tags["team"] != "x" {
		t.Error("surge machine shares disks or tags with the old machine")
	}
}
