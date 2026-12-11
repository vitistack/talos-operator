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
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	testNamespace    = "tenant"
	testClusterID    = "c1"
	testTalosVersion = "v1.14.7"
	oldTalosVersion  = "v1.13.5"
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
	leader     string
	leaderErr  error
	upgradeErr error
	rebootErr  error

	leaderCalls int
	upgraded    []string
	rebooted    []string
}

func (f *fakeTalos) Node(_ context.Context, _ []byte, nodeIP string) (NodeInfo, error) {
	if f.nodeErr != nil {
		return NodeInfo{}, f.nodeErr
	}
	return f.nodes[nodeIP], nil
}

func (f *fakeTalos) ApplyMaintenanceConfig(context.Context, string, []byte) error {
	return nil
}

func (f *fakeTalos) Upgrade(_ context.Context, _ []byte, nodeIP, _ string) error {
	f.upgraded = append(f.upgraded, nodeIP)
	return f.upgradeErr
}

func (f *fakeTalos) Reboot(_ context.Context, _ []byte, nodeIP string) error {
	f.rebooted = append(f.rebooted, nodeIP)
	return f.rebootErr
}

func (f *fakeTalos) EtcdLeader(context.Context, []byte, []string) (string, error) {
	f.leaderCalls++
	return f.leader, f.leaderErr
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
			Cluster: vitistackv1alpha1.KubernetesClusterSpecData{ClusterId: testClusterID, Provider: "talos"},
		},
	}
}

func talosconfigSecret() *corev1.Secret {
	return &corev1.Secret{
		Name: "talosconfig-" + testClusterID, Namespace: testNamespace,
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
	return NodeInfo{State: NodeStateRunning, NodeName: nodeName, TalosVersion: version, Ready: true}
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

		wantResult      ctrl.Result
		wantErr         error
		wantCondition   string
		wantReason      string
		wantDrained     []string
		wantUpgraded    []string
		wantRebooted    []string
		wantUncordoned  []string
		wantLeaderCalls int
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
				Name: "talosconfig-" + testClusterID, Namespace: testNamespace,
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
			name: "single pending control plane is upgraded without asking for the leader",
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
			wantRebooted:  []string{cp2IP},
		},
		{
			name: "first pending control plane by name is upgraded",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, oldTalosVersion),
				},
				leader: cp2IP,
			},
			objs:            controlPlanes(),
			wantResult:      ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:   conditionTalosUpgrading,
			wantReason:      reasonUpgradingControlPlane,
			wantDrained:     []string{cp0Node},
			wantUpgraded:    []string{cp0IP},
			wantRebooted:    []string{cp0IP},
			wantLeaderCalls: 1,
		},
		{
			name: "etcd leader is upgraded last",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, testTalosVersion),
				},
				leader: cp0IP,
			},
			objs:            controlPlanes(),
			wantResult:      ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:   conditionTalosUpgrading,
			wantReason:      reasonUpgradingControlPlane,
			wantDrained:     []string{cp1Node},
			wantUpgraded:    []string{cp1IP},
			wantRebooted:    []string{cp1IP},
			wantLeaderCalls: 1,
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
			name: "etcd leader unreachable requeues after its delay",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, oldTalosVersion),
				},
				leaderErr: &RetryError{Message: "etcd is not answering", RetryAfter: 7 * time.Second},
			},
			objs:            controlPlanes(),
			wantResult:      ctrl.Result{RequeueAfter: 7 * time.Second},
			wantCondition:   conditionTalosUpgrading,
			wantReason:      reasonNodeUnreachable,
			wantLeaderCalls: 1,
		},
		{
			name: "etcd leader rejected is fatal",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, oldTalosVersion),
				},
				leaderErr: &RejectedError{Message: "etcd is not configured"},
			},
			objs:            controlPlanes(),
			wantErr:         reconcile.TerminalError(nil),
			wantCondition:   conditionReady,
			wantReason:      conditionReadyReasonError,
			wantLeaderCalls: 1,
		},
		{
			name: "etcd leader error is returned",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, oldTalosVersion),
				},
				leaderErr: errBoom,
			},
			objs:            controlPlanes(),
			wantErr:         errBoom,
			wantCondition:   conditionTalosUpgrading,
			wantReason:      reasonTransientError,
			wantLeaderCalls: 1,
		},
		{
			name: "kubeconfig missing from secret is an error",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, testTalosVersion),
				cp2IP: running(cp2Node, testTalosVersion),
			}},
			objs: []client.Object{&corev1.Secret{
				Name: "talosconfig-" + testClusterID, Namespace: testNamespace,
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
			wantResult:    ctrl.Result{RequeueAfter: 7 * time.Second},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonNodeUnreachable,
			wantDrained:   []string{cp0Node},
			wantUpgraded:  []string{cp0IP},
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
			wantErr:       reconcile.TerminalError(nil),
			wantCondition: conditionReady,
			wantReason:    conditionReadyReasonError,
			wantDrained:   []string{cp0Node},
			wantUpgraded:  []string{cp0IP},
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
			wantErr:       errBoom,
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonTransientError,
			wantDrained:   []string{cp0Node},
			wantUpgraded:  []string{cp0IP},
			wantRebooted:  []string{cp0IP},
		},
		{
			name: "upgraded control plane is uncordoned before the next is drained",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, testTalosVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, oldTalosVersion),
				},
				leader: cp2IP,
			},
			workload:       &fakeWorkload{cordoned: map[string]bool{cp0Node: true}},
			objs:           controlPlanes(),
			wantResult:     ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:  conditionTalosUpgrading,
			wantReason:     reasonUpgradingControlPlane,
			wantUncordoned: []string{cp0Node},
		},
		{
			name: "last upgraded control plane is uncordoned before completing",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTalosVersion),
				cp1IP: running(cp1Node, testTalosVersion),
				cp2IP: running(cp2Node, testTalosVersion),
			}},
			workload:       &fakeWorkload{cordoned: map[string]bool{cp2Node: true}},
			objs:           controlPlanes(),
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
			statusPatch, err := vitistackv1alpha1ac.KubernetesClusterStatusUpdater(cluster, string(StatusFieldOwner))
			if err != nil {
				t.Fatal(err)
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
			if tt.talos.leaderCalls != tt.wantLeaderCalls {
				t.Errorf("leader calls = %d, want %d", tt.talos.leaderCalls, tt.wantLeaderCalls)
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
// on the old version. A change of etcd leader in that window must not drain or
// upgrade a second node.
func TestHandleUpdateNeverUpgradesTwoNodes(t *testing.T) {
	t.Parallel()

	talos := &fakeTalos{
		nodes: map[string]NodeInfo{
			cp0IP: running(cp0Node, oldTalosVersion),
			cp1IP: running(cp1Node, oldTalosVersion),
			cp2IP: running(cp2Node, oldTalosVersion),
		},
		leader: cp2IP,
	}
	workload := &fakeWorkload{}
	r := &KubernetesClusterReconciler{
		Client:   fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(controlPlanes()...).Build(),
		Talos:    talos,
		Workload: workload,
	}

	for _, leader := range []string{cp2IP, cp0IP} {
		talos.leader = leader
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
