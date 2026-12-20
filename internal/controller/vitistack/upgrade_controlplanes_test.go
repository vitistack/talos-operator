package vitistack

import (
	"cmp"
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
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestEnsureOSVersion(t *testing.T) {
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
				cp0IP: running(cp0Node, testTargetVersion),
				cp1IP: {State: NodeStateRebooting, OSVersion: oldTalosVersion},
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
				cp0IP: {State: NodeStateRunning, OSVersion: testTargetVersion},
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForNodes,
		},
		{
			name: "all nodes at desired version completes",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTargetVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
			}},
			objs:          controlPlanes()[:4],
			wantResult:    ctrl.Result{},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonUpgradeCompleted,
		},
		{
			name: "single pending control plane is installed and recorded",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTargetVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonUpgradingControlPlane,
			wantDrained:   []string{cp2Node},
			wantUpgraded:  []string{cp2IP},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp2, BootID: bootID(cp2Node), OSVersion: testTargetVersion},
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
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
		},
		{
			name: "installed control plane is rebooted",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonRebootingNode,
			wantForfeited: []string{cp0IP},
			wantRebooted:  []string{cp0IP},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
		},
		{
			name: "installed control plane waits while the other control planes are not ready",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: {State: NodeStateBooting, NodeName: cp1Node, BootID: bootID(cp1Node), OSVersion: oldTalosVersion},
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForNodes,
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
		},
		{
			name: "installed for another target version is installed again",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: earlierTalosVersion},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonUpgradingControlPlane,
			wantDrained:   []string{cp0Node},
			wantUpgraded:  []string{cp0IP},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
		},
		{
			name: "rebooting control plane on its old boot waits",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: {State: NodeStateRebooting, NodeName: cp0Node, BootID: bootID(cp0Node), OSVersion: oldTalosVersion, Ready: true},
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonRebootingNode,
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
		},
		{
			name: "rebooted control plane on the new version is uncordoned and its record cleared",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTargetVersion),
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			workload:       &fakeWorkload{cordoned: map[string]bool{cp0Node: true}},
			objs:           controlPlanes(),
			upgrade:        &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, OSVersion: testTargetVersion},
			wantResult:     ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:  conditionTalosUpgrading,
			wantReason:     reasonUpgradingControlPlane,
			wantUncordoned: []string{cp0Node},
		},
		{
			name: "rebooted control plane on the new version keeps the record until ready",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: {State: NodeStateRunning, NodeName: cp0Node, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, OSVersion: testTargetVersion},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForNodes,
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, OSVersion: testTargetVersion},
		},
		{
			name: "rebooted control plane back on the old version is fatal",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, OSVersion: testTargetVersion},
			wantErr:       reconcile.TerminalError(nil),
			wantCondition: conditionReady,
			wantReason:    conditionReadyReasonError,
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, OSVersion: testTargetVersion},
		},
		{
			name: "rebooted control plane still booting waits",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: {State: NodeStateBooting, NodeName: cp0Node, BootID: bootID(cp0Node), OSVersion: oldTalosVersion},
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, OSVersion: testTargetVersion},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForNodes,
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, OSVersion: testTargetVersion},
		},
		{
			name: "rebooted control plane with a record for another target version is uncordoned before it is installed again",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
			}},
			workload:       &fakeWorkload{cordoned: map[string]bool{cp0Node: true}},
			objs:           controlPlanes(),
			upgrade:        &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, OSVersion: earlierTalosVersion},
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
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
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
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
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
			name: "earlier node waiting wins over a later node's read error",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: {State: NodeStateBooting, NodeName: cp0Node, BootID: bootID(cp0Node), OSVersion: oldTalosVersion},
					cp2IP: running(cp2Node, oldTalosVersion),
				},
				nodeErrs: map[string]error{cp1IP: errBoom},
			},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWaitingForNodes,
		},
		{
			name: "kubeconfig missing from secret is an error",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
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
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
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
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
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
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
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
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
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
					cp1IP: running(cp1Node, testTargetVersion),
					cp2IP: running(cp2Node, testTargetVersion),
				},
				forfeitErr: &RetryError{Message: "etcd is not answering", RetryAfter: 7 * time.Second},
			},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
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
					cp1IP: running(cp1Node, testTargetVersion),
					cp2IP: running(cp2Node, testTargetVersion),
				},
				forfeitErr: &RejectedError{Message: "etcd is not configured"},
			},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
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
					cp1IP: running(cp1Node, testTargetVersion),
					cp2IP: running(cp2Node, testTargetVersion),
				},
				forfeitErr: errBoom,
			},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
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
					cp1IP: running(cp1Node, testTargetVersion),
					cp2IP: running(cp2Node, testTargetVersion),
				},
				rebootErr: &RetryError{Message: "Node is not answering", RetryAfter: 7 * time.Second},
			},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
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
					cp1IP: running(cp1Node, testTargetVersion),
					cp2IP: running(cp2Node, testTargetVersion),
				},
				rebootErr: &RejectedError{Message: "Reboot is not supported"},
			},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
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
					cp1IP: running(cp1Node, testTargetVersion),
					cp2IP: running(cp2Node, testTargetVersion),
				},
				rebootErr: errBoom,
			},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: bootID(cp0Node), OSVersion: testTargetVersion},
			wantErr:       errBoom,
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonTransientError,
			wantForfeited: []string{cp0IP},
			wantRebooted:  []string{cp0IP},
		},
		{
			name: "rebooted control plane someone else cordoned stays cordoned and its record is cleared",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTargetVersion),
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, OSVersion: testTargetVersion},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonUpgradingControlPlane,
		},
		{
			name: "upgraded control plane without a record is not uncordoned",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTargetVersion),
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
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp1, BootID: bootID(cp1Node), OSVersion: testTargetVersion},
		},
		{
			name: "last rebooted control plane is uncordoned before completing",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTargetVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
			}},
			workload:       &fakeWorkload{cordoned: map[string]bool{cp2Node: true}},
			objs:           controlPlanes(),
			upgrade:        &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp2, BootID: previousBootID, OSVersion: testTargetVersion},
			wantResult:     ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:  conditionTalosUpgrading,
			wantReason:     reasonUpgradingControlPlane,
			wantUncordoned: []string{cp2Node},
		},
		{
			name: "uncordon unreachable requeues after its delay",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTargetVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
			}},
			workload:      &fakeWorkload{uncordonErr: &RetryError{Message: "Kubernetes API is not answering", RetryAfter: 7 * time.Second}},
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, OSVersion: testTargetVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, OSVersion: testTargetVersion},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: 7 * time.Second},
			wantCondition: conditionTalosUpgrading,
			wantReason:    reasonWorkloadUnreachable,
		},
		{
			name: "uncordon rejected is fatal",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTargetVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
			}},
			workload:      &fakeWorkload{uncordonErr: &RejectedError{Message: "Node cp-0 does not exist"}},
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, OSVersion: testTargetVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, OSVersion: testTargetVersion},
			objs:          controlPlanes(),
			wantErr:       reconcile.TerminalError(nil),
			wantCondition: conditionReady,
			wantReason:    conditionReadyReasonError,
		},
		{
			name: "uncordon error is returned",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTargetVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
			}},
			workload:      &fakeWorkload{uncordonErr: errBoom},
			upgrade:       &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, OSVersion: testTargetVersion},
			wantUpgrade:   &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: previousBootID, OSVersion: testTargetVersion},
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
					cp1IP: running(cp1Node, testTargetVersion),
					cp2IP: running(cp2Node, testTargetVersion),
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
					cp1IP: running(cp1Node, testTargetVersion),
					cp2IP: running(cp2Node, testTargetVersion),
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
					cp1IP: running(cp1Node, testTargetVersion),
					cp2IP: running(cp2Node, testTargetVersion),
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
					WithMachine(u.Machine).WithBootID(u.BootID).WithOSVersion(u.OSVersion))
			}

			res, err := r.ensureOSVersion(testCtx(t), cluster, statusPatch, testTargetVersion)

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

type partialNodeTalos struct {
	*fakeTalos
	nodeIP string
	err    error
}

func (f *partialNodeTalos) Node(ctx context.Context, config []byte, ip string) (NodeInfo, error) {
	if ip == f.nodeIP && f.err != nil {
		return f.nodes[ip], f.err
	}
	return f.fakeTalos.Node(ctx, config, ip)
}

// A rollback while the spec still asks for the installed version is fatal and
// visible in the condition. Once the spec has moved on, the node is upgraded
// again, so the rollback would go unnoticed without a warning.
func TestEnsureOSVersionWarnsAboutRollbackOfEarlierTarget(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		running    string
		recordBoot string
		// cp0NotReady blocks the pass at a node before the recorded cp1.
		cp0NotReady bool
		cp1NotReady bool
		installed   string
		readErr     error
		wantWarn    bool
	}{
		{name: "rolled back", running: oldTalosVersion, recordBoot: previousBootID, wantWarn: true},
		{name: "rolled back while an earlier node is not ready", running: oldTalosVersion, recordBoot: previousBootID, cp0NotReady: true, wantWarn: true},
		{name: "booted the earlier target", running: earlierTalosVersion, recordBoot: previousBootID},
		// Talos may still fall back until the node is ready.
		{name: "rolled back, not ready yet", running: oldTalosVersion, recordBoot: previousBootID, cp1NotReady: true},
		// A rollback of the current target is fatal, not a warning.
		{name: "rolled back the current target", running: oldTalosVersion, recordBoot: previousBootID, installed: testTargetVersion},
		{
			name:       "failed read cannot establish rollback",
			running:    oldTalosVersion,
			recordBoot: previousBootID,
			readErr:    errors.New("could not complete node observation"),
		},
		// Right after Reboot the old boot still reports the old version.
		{name: "not rebooted yet", running: oldTalosVersion, recordBoot: bootID(cp1Node)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cp0Info := running(cp0Node, testTargetVersion)
			cp0Info.Ready = !tt.cp0NotReady
			cp1Info := running(cp1Node, tt.running)
			cp1Info.Ready = !tt.cp1NotReady
			installed := cmp.Or(tt.installed, earlierTalosVersion)
			talos := &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: cp0Info,
				cp1IP: cp1Info,
				cp2IP: running(cp2Node, testTargetVersion),
			}}
			r := &KubernetesClusterReconciler{
				Client:   fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(controlPlanes()...).Build(),
				Talos:    &partialNodeTalos{fakeTalos: talos, nodeIP: cp1IP, err: tt.readErr},
				Workload: &fakeWorkload{},
			}
			cluster := testCluster()
			cluster.Status.Upgrade = &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp1, BootID: tt.recordBoot, OSVersion: installed}
			statusPatch, err := vitistackv1alpha1ac.KubernetesClusterStatusUpdater(cluster, string(StatusFieldOwner))
			if err != nil {
				t.Fatal(err)
			}
			var records []slog.Record
			ctx := logr.NewContext(t.Context(), logr.FromSlogHandler(recordingHandler{records: &records}))

			_, err = r.ensureOSVersion(ctx, cluster, statusPatch, testTargetVersion)
			wantErr := tt.readErr
			if tt.installed == testTargetVersion {
				wantErr = reconcile.TerminalError(nil)
			}
			if !errors.Is(err, wantErr) {
				t.Fatalf("err = %v, want %v", err, wantErr)
			}

			warned := slices.ContainsFunc(records, func(r slog.Record) bool { return r.Level == slog.LevelWarn })
			if warned != tt.wantWarn {
				t.Errorf("warned = %v, want %v; records: %v", warned, tt.wantWarn, records)
			}
		})
	}
}

// The node keeps running the old version while it drains and while Talos
// installs the new one, so the next pass can still see it Running, Ready, and
// on the old version. The next pass must pick the same node: the target may not
// depend on which node leads etcd.
func TestEnsureOSVersionNeverUpgradesTwoNodes(t *testing.T) {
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
		if _, err := r.ensureOSVersion(testCtx(t), cluster, statusPatch, testTargetVersion); err != nil {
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
func TestEnsureOSVersionRebootsOnlyAfterRecordingTheInstall(t *testing.T) {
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
				WithMachine(u.Machine).WithBootID(u.BootID).WithOSVersion(u.OSVersion))
		}
		if _, err := r.ensureOSVersion(testCtx(t), &got, statusPatch, testTargetVersion); err != nil {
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

// nextControlPlaneStep gates every action on all control planes being up, in
// name order, so the first blocking node is what the condition reports.
func TestNextControlPlaneStep(t *testing.T) {
	t.Parallel()

	node := func(name, ip string, info NodeInfo) controlPlaneNode {
		return controlPlaneNode{name: name, ip: ip, info: info}
	}
	notReady := func(info NodeInfo) NodeInfo {
		info.Ready = false
		return info
	}
	rebooting := func(info NodeInfo) NodeInfo {
		info.State = NodeStateRebooting
		return info
	}
	errRead := &stepError{Reason: reasonNodeUnreachable, Message: "Could not read the state of control plane node " + cp1, Err: errors.New("unavailable")}
	unreadable := controlPlaneNode{name: cp1, ip: cp1IP, readErr: errRead}
	onTarget := []controlPlaneNode{
		node(cp0, cp0IP, running(cp0Node, testTargetVersion)),
		node(cp1, cp1IP, running(cp1Node, testTargetVersion)),
		node(cp2, cp2IP, running(cp2Node, testTargetVersion)),
	}
	rollback := &RejectedError{Message: "Control plane node " + cp0 + " booted Talos " + oldTalosVersion + " instead of " + testTargetVersion + "; Talos rolled back the upgrade"}
	installedOn := func(boot, version string) *vitistackv1alpha1.KubernetesClusterUpgradeStatus {
		return &vitistackv1alpha1.KubernetesClusterUpgradeStatus{Machine: cp0, BootID: boot, OSVersion: version}
	}

	tests := []struct {
		name      string
		nodes     []controlPlaneNode
		upgStatus *vitistackv1alpha1.KubernetesClusterUpgradeStatus

		wantAction controlPlaneAction
		wantNode   string
		wantReason string
		wantErr    error
	}{
		{
			name:       "no control plane machines",
			wantAction: waitForControlPlanes,
			wantReason: reasonWaitingForNodes,
		},
		{
			name:       "machine without IP",
			nodes:      []controlPlaneNode{{name: cp0}, onTarget[1], onTarget[2]},
			wantAction: waitForControlPlanes,
			wantReason: reasonWaitingForNodes,
		},
		{
			name:       "node not ready",
			nodes:      []controlPlaneNode{onTarget[0], node(cp1, cp1IP, notReady(running(cp1Node, testTargetVersion))), onTarget[2]},
			wantAction: waitForControlPlanes,
			wantReason: reasonWaitingForNodes,
		},
		{
			name:       "node unreadable",
			nodes:      []controlPlaneNode{onTarget[0], unreadable, onTarget[2]},
			wantAction: reportError,
			wantErr:    errRead,
		},
		{
			name:       "earlier node waits before a later unreadable node",
			nodes:      []controlPlaneNode{node(cp0, cp0IP, notReady(running(cp0Node, testTargetVersion))), unreadable, onTarget[2]},
			wantAction: waitForControlPlanes,
			wantReason: reasonWaitingForNodes,
		},
		{
			name:       "installed node leaving its recorded boot",
			nodes:      []controlPlaneNode{node(cp0, cp0IP, rebooting(running(cp0Node, oldTalosVersion))), onTarget[1], onTarget[2]},
			upgStatus:  installedOn(bootID(cp0Node), testTargetVersion),
			wantAction: waitForControlPlanes,
			wantReason: reasonRebootingNode,
		},
		{
			name:       "rolled back",
			nodes:      []controlPlaneNode{node(cp0, cp0IP, running(cp0Node, oldTalosVersion)), onTarget[1], onTarget[2]},
			upgStatus:  installedOn(previousBootID, testTargetVersion),
			wantAction: reportError,
			wantErr:    rollback,
		},
		{
			name:       "rolled back, running but not ready",
			nodes:      []controlPlaneNode{node(cp0, cp0IP, notReady(running(cp0Node, oldTalosVersion))), onTarget[1], onTarget[2]},
			upgStatus:  installedOn(previousBootID, testTargetVersion),
			wantAction: reportError,
			wantErr:    rollback,
		},
		{
			name:       "rollback before a later unreadable node",
			nodes:      []controlPlaneNode{node(cp0, cp0IP, running(cp0Node, oldTalosVersion)), unreadable, onTarget[2]},
			upgStatus:  installedOn(previousBootID, testTargetVersion),
			wantAction: reportError,
			wantErr:    rollback,
		},
		{
			name:       "rebooted node on a new boot not yet running",
			nodes:      []controlPlaneNode{node(cp0, cp0IP, rebooting(running(cp0Node, testTargetVersion))), onTarget[1], onTarget[2]},
			upgStatus:  installedOn(previousBootID, testTargetVersion),
			wantAction: waitForControlPlanes,
			wantReason: reasonWaitingForNodes,
		},
		{
			name:       "all on target",
			nodes:      onTarget,
			wantAction: reportUpgraded,
		},
		{
			name:       "rebooted into target",
			nodes:      onTarget,
			upgStatus:  installedOn(previousBootID, testTargetVersion),
			wantAction: uncordonUpgraded,
			wantNode:   cp0,
		},
		{
			name:       "rebooted while another node is not ready",
			nodes:      []controlPlaneNode{onTarget[0], onTarget[1], node(cp2, cp2IP, notReady(running(cp2Node, oldTalosVersion)))},
			upgStatus:  installedOn(previousBootID, testTargetVersion),
			wantAction: waitForControlPlanes,
			wantReason: reasonWaitingForNodes,
		},
		{
			name:       "installed, not rebooted",
			nodes:      []controlPlaneNode{node(cp0, cp0IP, running(cp0Node, oldTalosVersion)), onTarget[1], onTarget[2]},
			upgStatus:  installedOn(bootID(cp0Node), testTargetVersion),
			wantAction: rebootInstalled,
			wantNode:   cp0,
		},
		{
			name:       "installed another target",
			nodes:      []controlPlaneNode{node(cp0, cp0IP, running(cp0Node, oldTalosVersion)), onTarget[1], onTarget[2]},
			upgStatus:  installedOn(bootID(cp0Node), earlierTalosVersion),
			wantAction: installTargetVersion,
			wantNode:   cp0,
		},
		{
			name:       "installed another target on a node running the target",
			nodes:      onTarget,
			upgStatus:  installedOn(bootID(cp0Node), earlierTalosVersion),
			wantAction: reportUpgraded,
		},
		{
			name: "first outdated node in name order",
			nodes: []controlPlaneNode{
				onTarget[0],
				node(cp1, cp1IP, running(cp1Node, oldTalosVersion)),
				node(cp2, cp2IP, running(cp2Node, oldTalosVersion)),
			},
			wantAction: installTargetVersion,
			wantNode:   cp1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := nextControlPlaneStep(tt.nodes, tt.upgStatus, testTargetVersion)

			if got.action != tt.wantAction {
				t.Errorf("action = %d, want %d", got.action, tt.wantAction)
			}
			if got.node.name != tt.wantNode {
				t.Errorf("node = %q, want %q", got.node.name, tt.wantNode)
			}
			if got.reason != tt.wantReason {
				t.Errorf("reason = %q, want %q", got.reason, tt.wantReason)
			}
			if !reflect.DeepEqual(got.err, tt.wantErr) {
				t.Errorf("err = %v, want %v", got.err, tt.wantErr)
			}
		})
	}
}
