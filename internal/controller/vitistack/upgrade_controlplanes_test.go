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
	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"
	vitistackv1alpha3ac "github.com/vitistack/common/pkg/v1alpha3/applyconfiguration/pkg/v1alpha3"
	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
	"github.com/vitistack/talos-operator/internal/controller/outcome"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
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
		factory  *fakeImageFactory
		objs     []client.Object
		funcs    interceptor.Funcs

		wantResult ctrl.Result
		wantErr    error
		// wantTerminal is whether err stops retries (a refused spec).
		wantTerminal   bool
		wantCondition  string
		wantReason     string
		wantDrained    []string
		wantUpgraded   []string
		wantRebooted   []string
		wantUncordoned []string
		wantForfeited  []string
		// records are the installs recorded in TalosConfigs at the start.
		records     []installRecord
		wantRecords []installRecord
	}{
		{
			name:          "talosconfig secret missing waits",
			talos:         &fakeTalos{},
			objs:          without[*corev1.Secret](controlPlanes(), testClusterName+talosSecretsSuffix),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonWaitingForCredentials,
		},
		{
			name:          "kubeconfig secret missing waits",
			talos:         &fakeTalos{},
			objs:          without[*corev1.Secret](controlPlanes(), testClusterName+kubeconfigSecretSuffix),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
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
			wantCondition: conditionUpgrading,
			wantReason:    reasonTransientError,
		},
		{
			name:  "talosconfig secret without talosconfig is an error",
			talos: &fakeTalos{},
			objs: []client.Object{&corev1.Secret{
				Name: testClusterName + talosSecretsSuffix, Namespace: testNamespace,
			}, kubeconfigSecret()},
			wantErr:       errAny,
			wantCondition: conditionUpgrading,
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
			wantCondition: conditionUpgrading,
			wantReason:    reasonTransientError,
		},
		{
			name:          "no control plane machines waits",
			talos:         &fakeTalos{},
			objs:          []client.Object{talosSecrets(), kubeconfigSecret()},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonWaitingForNodes,
		},
		{
			name:  "control plane without IP waits",
			talos: &fakeTalos{},
			objs: []client.Object{
				talosSecrets(),
				kubeconfigSecret(),
				machine(cp0, vitistackv1alpha3.RoleControlPlane, ""),
				talosConfig(cp0),
			},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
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
			wantCondition: conditionUpgrading,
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
			wantCondition: conditionUpgrading,
			wantReason:    reasonWaitingForNodes,
		},
		{
			name: "all nodes at desired version completes",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTargetVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
			}},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{},
			wantCondition: conditionUpgrading,
			wantReason:    reasonUpgradeCompleted,
		},
		{
			// A drain left pods and the target moved back to what cp-1 runs.
			name: "control plane left cordoned on target is uncordoned before completing",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTargetVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
			}},
			workload:       &fakeWorkload{cordoned: map[string]bool{cp1Node: true, cp2Node: true}},
			objs:           controlPlanes(),
			wantResult:     ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:  conditionUpgrading,
			wantReason:     reasonUpgradingControlPlane,
			wantUncordoned: []string{cp1Node},
		},
		{
			// cp-0 got the earlier target, cp-1's drain for it left pods,
			// then the target moved back to what cp-1 runs.
			name: "control plane left cordoned is uncordoned before draining another",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, earlierTalosVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
			}},
			workload:       &fakeWorkload{cordoned: map[string]bool{cp1Node: true}},
			objs:           controlPlanes(),
			wantResult:     ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:  conditionUpgrading,
			wantReason:     reasonUpgradingControlPlane,
			wantUncordoned: []string{cp1Node},
		},
		{
			name: "uncordon error before draining is returned without draining",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
			}},
			workload:      &fakeWorkload{uncordonErr: errBoom},
			objs:          controlPlanes(),
			wantErr:       errBoom,
			wantCondition: conditionUpgrading,
			wantReason:    reasonTransientError,
		},
		{
			name: "control plane left cordoned is uncordoned before a refused upgrade is reported",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, testTargetVersion),
					cp2IP: running(cp2Node, testTargetVersion),
				},
				checkErrs: map[string]error{oldTalosVersion: &outcome.RejectedError{Message: testRejection}},
			},
			workload:       &fakeWorkload{cordoned: map[string]bool{cp1Node: true}},
			objs:           controlPlanes(),
			wantResult:     ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:  conditionUpgrading,
			wantReason:     reasonUpgradingControlPlane,
			wantUncordoned: []string{cp1Node},
		},
		{
			name: "control plane left cordoned is uncordoned while etcd is unhealthy",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, testTargetVersion),
					cp2IP: running(cp2Node, testTargetVersion),
				},
				etcdErr: errBoom,
			},
			workload:       &fakeWorkload{cordoned: map[string]bool{cp1Node: true}},
			objs:           controlPlanes(),
			wantResult:     ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:  conditionUpgrading,
			wantReason:     reasonUpgradingControlPlane,
			wantUncordoned: []string{cp1Node},
		},
		{
			// A node left cordoned (e.g. by an operator version before this
			// fix) must not stay cordoned while another one reboots.
			name: "control plane left cordoned is uncordoned before rebooting an installed one",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			workload:       &fakeWorkload{cordoned: map[string]bool{cp1Node: true, cp0Node: true}},
			objs:           controlPlanes(),
			records:        []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantResult:     ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:  conditionUpgrading,
			wantReason:     reasonUpgradingControlPlane,
			wantUncordoned: []string{cp1Node},
			wantRecords:    []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
		},
		{
			name: "uncordon error on target is returned",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTargetVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
			}},
			workload:      &fakeWorkload{uncordonErr: errBoom},
			objs:          controlPlanes(),
			wantErr:       errBoom,
			wantCondition: conditionUpgrading,
			wantReason:    reasonTransientError,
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
			wantCondition: conditionUpgrading,
			wantReason:    reasonUpgradingControlPlane,
			wantDrained:   []string{cp2Node},
			wantUpgraded:  []string{cp2IP},
			wantRecords:   []installRecord{{machine: cp2, bootID: bootID(cp2Node), osVersion: testTargetVersion}},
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
			wantCondition: conditionUpgrading,
			wantReason:    reasonUpgradingControlPlane,
			wantDrained:   []string{cp0Node},
			wantUpgraded:  []string{cp0IP},
			wantRecords:   []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
		},
		{
			name: "installed control plane is rebooted when Talos now refuses its upgrade",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, oldTalosVersion),
				},
				checkErrs: map[string]error{oldTalosVersion: &outcome.RejectedError{Message: testRejection}},
			},
			objs:          controlPlanes(),
			records:       []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonRebootingNode,
			wantForfeited: []string{cp0IP},
			wantRebooted:  []string{cp0IP},
			wantRecords:   []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
		},
		{
			name: "installed control plane is rebooted",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			records:       []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonRebootingNode,
			wantForfeited: []string{cp0IP},
			wantRebooted:  []string{cp0IP},
			wantRecords:   []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
		},
		{
			name: "installed control plane waits while the other control planes are not ready",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: {State: NodeStateBooting, NodeName: cp1Node, BootID: bootID(cp1Node), OSVersion: oldTalosVersion},
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			records:       []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonWaitingForNodes,
			wantRecords:   []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
		},
		{
			name: "installed for another target version is installed again",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			records:       []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: earlierTalosVersion}},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonUpgradingControlPlane,
			wantDrained:   []string{cp0Node},
			wantUpgraded:  []string{cp0IP},
			wantRecords:   []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
		},
		{
			name: "retargeting keeps the install on the already drained control plane",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, earlierTalosVersion),
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			workload: &fakeWorkload{
				cordoned: map[string]bool{cp1Node: true},
			},
			objs:          controlPlanes(),
			records:       []installRecord{{machine: cp1, bootID: bootID(cp1Node), osVersion: earlierTalosVersion}},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonUpgradingControlPlane,
			wantDrained:   []string{cp1Node},
			wantUpgraded:  []string{cp1IP},
			wantRecords:   []installRecord{{machine: cp1, bootID: bootID(cp1Node), osVersion: testTargetVersion}},
		},
		{
			name: "rebooting control plane on its old boot waits",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: {State: NodeStateRebooting, NodeName: cp0Node, BootID: bootID(cp0Node), OSVersion: oldTalosVersion, Ready: true},
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			records:       []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonRebootingNode,
			wantRecords:   []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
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
			records:        []installRecord{{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion}},
			wantResult:     ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:  conditionUpgrading,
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
			records:       []installRecord{{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion}},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonWaitingForNodes,
			wantRecords:   []installRecord{{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion}},
		},
		{
			name: "rebooted control plane back on the old version is fatal",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			records:       []installRecord{{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion}},
			wantErr:       errAny,
			wantTerminal:  true,
			wantCondition: conditionReady,
			wantReason:    reasonUpgradeRefused,
			wantRecords:   []installRecord{{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion}},
		},
		{
			name: "rebooted control plane still booting waits",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: {State: NodeStateBooting, NodeName: cp0Node, BootID: bootID(cp0Node), OSVersion: oldTalosVersion},
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			objs:          controlPlanes(),
			records:       []installRecord{{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion}},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonWaitingForNodes,
			wantRecords:   []installRecord{{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion}},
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
			records:        []installRecord{{machine: cp0, bootID: previousBootID, osVersion: earlierTalosVersion}},
			wantResult:     ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:  conditionUpgrading,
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
			wantCondition: conditionUpgrading,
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
			wantCondition: conditionUpgrading,
			wantReason:    reasonWaitingForEtcd,
		},
		{
			name: "duplicate etcd member name cannot mask a missing member",
			talos: &fakeTalos{nodes: onOldVersion(), etcd: map[string]EtcdHealth{
				cp0IP: etcdMembers(cp0Node, cp0Node, cp2Node),
			}},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonWaitingForEtcd,
		},
		{
			name: "duplicate control plane hostnames cannot satisfy the etcd gate",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp0Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}, etcd: map[string]EtcdHealth{
				cp0IP: etcdMembers(cp0Node, cp0Node, cp2Node),
				cp1IP: etcdMembers(cp0Node, cp0Node, cp2Node),
				cp2IP: etcdMembers(cp0Node, cp0Node, cp2Node),
			}},
			objs:          controlPlanes(),
			workload:      &fakeWorkload{cordoned: map[string]bool{cp0Node: true}},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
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
			wantCondition: conditionUpgrading,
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
			wantCondition: conditionUpgrading,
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
			wantCondition: conditionUpgrading,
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
			wantCondition: conditionUpgrading,
			wantReason:    reasonWaitingForEtcd,
			records:       []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantRecords:   []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
		},
		{
			name: "etcd unreachable requeues after its delay",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, oldTalosVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, oldTalosVersion),
				},
				etcdErr: &outcome.RetryError{Message: "etcd is not answering", RetryAfter: 7 * time.Second},
			},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: 7 * time.Second},
			wantCondition: conditionUpgrading,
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
			wantCondition: conditionUpgrading,
			wantReason:    reasonTransientError,
		},
		{
			name:  "single control plane is installed",
			talos: &fakeTalos{nodes: map[string]NodeInfo{cp0IP: running(cp0Node, oldTalosVersion)}},
			objs: []client.Object{
				talosSecrets(),
				kubeconfigSecret(),
				machine(cp0, vitistackv1alpha3.RoleControlPlane, cp0IP),
				talosConfig(cp0),
			},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonUpgradingControlPlane,
			wantDrained:   []string{cp0Node},
			wantUpgraded:  []string{cp0IP},
			wantRecords:   []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
		},
		{
			name:          "node unreachable requeues after its delay",
			talos:         &fakeTalos{nodeErr: &outcome.RetryError{Message: "Node is rebooting", RetryAfter: 7 * time.Second}},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: 7 * time.Second},
			wantCondition: conditionUpgrading,
			wantReason:    reasonNodeUnreachable,
		},
		{
			name:          "node rejected is fatal",
			talos:         &fakeTalos{nodeErr: &outcome.RejectedError{Message: "Unsupported Talos version"}},
			objs:          controlPlanes(),
			wantErr:       errAny,
			wantCondition: conditionReady,
			wantReason:    conditionReadyReasonError,
		},
		{
			name:          "node error is returned",
			talos:         &fakeTalos{nodeErr: errBoom},
			objs:          controlPlanes(),
			wantErr:       errBoom,
			wantCondition: conditionUpgrading,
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
			wantCondition: conditionUpgrading,
			wantReason:    reasonWaitingForNodes,
		},
		{
			name: "kubeconfig missing from secret is an error",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
			}},
			objs: append(without[*corev1.Secret](controlPlanes(), testClusterName+kubeconfigSecretSuffix), &corev1.Secret{
				Name: testClusterName + kubeconfigSecretSuffix, Namespace: testNamespace,
			}),
			wantErr:       errAny,
			wantCondition: conditionUpgrading,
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
			wantCondition: conditionUpgrading,
			wantReason:    reasonDrainingNode,
			wantDrained:   []string{cp0Node},
		},
		{
			name: "control plane being drained stays cordoned while its drain goes on",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
			}},
			workload:      &fakeWorkload{podsLeft: true, cordoned: map[string]bool{cp0Node: true}},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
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
			workload:      &fakeWorkload{drainErr: &outcome.RetryError{Message: "Kubernetes API is not answering", RetryAfter: 7 * time.Second}},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: 7 * time.Second},
			wantCondition: conditionUpgrading,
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
			workload:      &fakeWorkload{drainErr: &outcome.RejectedError{Message: "Node cp-0 does not exist"}},
			objs:          controlPlanes(),
			wantErr:       errAny,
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
			wantCondition: conditionUpgrading,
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
				forfeitErr: &outcome.RetryError{Message: "etcd is not answering", RetryAfter: 7 * time.Second},
			},
			objs:          controlPlanes(),
			records:       []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantRecords:   []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantResult:    ctrl.Result{RequeueAfter: 7 * time.Second},
			wantCondition: conditionUpgrading,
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
				forfeitErr: &outcome.RejectedError{Message: "etcd is not configured"},
			},
			objs:          controlPlanes(),
			records:       []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantRecords:   []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantErr:       errAny,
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
			records:       []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantRecords:   []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantErr:       errBoom,
			wantCondition: conditionUpgrading,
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
				rebootErr: &outcome.RetryError{Message: "Node is not answering", RetryAfter: 7 * time.Second},
			},
			objs:          controlPlanes(),
			records:       []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantRecords:   []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantResult:    ctrl.Result{RequeueAfter: 7 * time.Second},
			wantCondition: conditionUpgrading,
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
				rebootErr: &outcome.RejectedError{Message: "Reboot is not supported"},
			},
			objs:          controlPlanes(),
			records:       []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantRecords:   []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantErr:       errAny,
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
			records:       []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantRecords:   []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantErr:       errBoom,
			wantCondition: conditionUpgrading,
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
			records:       []installRecord{{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion}},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonUpgradingControlPlane,
		},
		{
			name: "upgraded control plane without a record is uncordoned before draining the next",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTargetVersion),
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			workload:       &fakeWorkload{cordoned: map[string]bool{cp0Node: true}},
			objs:           controlPlanes(),
			wantResult:     ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:  conditionUpgrading,
			wantReason:     reasonUpgradingControlPlane,
			wantUncordoned: []string{cp0Node},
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
			records:        []installRecord{{machine: cp2, bootID: previousBootID, osVersion: testTargetVersion}},
			wantResult:     ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:  conditionUpgrading,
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
			workload:      &fakeWorkload{uncordonErr: &outcome.RetryError{Message: "Kubernetes API is not answering", RetryAfter: 7 * time.Second}},
			records:       []installRecord{{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion}},
			wantRecords:   []installRecord{{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion}},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: 7 * time.Second},
			wantCondition: conditionUpgrading,
			wantReason:    reasonWorkloadUnreachable,
		},
		{
			name: "uncordon rejected is fatal",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTargetVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
			}},
			workload:      &fakeWorkload{uncordonErr: &outcome.RejectedError{Message: "Node cp-0 does not exist"}},
			records:       []installRecord{{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion}},
			wantRecords:   []installRecord{{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion}},
			objs:          controlPlanes(),
			wantErr:       errAny,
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
			records:       []installRecord{{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion}},
			wantRecords:   []installRecord{{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion}},
			objs:          controlPlanes(),
			wantErr:       errBoom,
			wantCondition: conditionUpgrading,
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
				upgradeErr: &outcome.RetryError{Message: "Node is not answering", RetryAfter: 7 * time.Second},
			},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: 7 * time.Second},
			wantCondition: conditionUpgrading,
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
				upgradeErr: &outcome.RejectedError{Message: "Talos is not installed"},
			},
			objs:          controlPlanes(),
			wantErr:       errAny,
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
			wantCondition: conditionUpgrading,
			wantReason:    reasonTransientError,
			wantDrained:   []string{cp0Node},
			wantUpgraded:  []string{cp0IP},
		},
		{
			name: "image factory unreachable requeues after its delay without installing",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
			}},
			factory:       &fakeImageFactory{err: &outcome.RetryError{Message: "Image factory is not answering", RetryAfter: 7 * time.Second}},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: 7 * time.Second},
			wantCondition: conditionUpgrading,
			wantReason:    reasonImageFactoryUnavailable,
			wantDrained:   []string{cp0Node},
		},
		{
			name: "image factory rejection is fatal",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
			}},
			factory:       &fakeImageFactory{err: &outcome.RejectedError{Message: "Image factory rejected the schematic"}},
			objs:          controlPlanes(),
			wantErr:       errAny,
			wantCondition: conditionReady,
			wantReason:    conditionReadyReasonError,
			wantDrained:   []string{cp0Node},
		},
		{
			name: "image factory error is returned",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, oldTalosVersion),
				cp1IP: running(cp1Node, testTargetVersion),
				cp2IP: running(cp2Node, testTargetVersion),
			}},
			factory:       &fakeImageFactory{err: errBoom},
			objs:          controlPlanes(),
			wantErr:       errBoom,
			wantCondition: conditionUpgrading,
			wantReason:    reasonTransientError,
			wantDrained:   []string{cp0Node},
		},
		{
			name:          "control plane without bootstrap config waits",
			talos:         &fakeTalos{nodes: onOldVersion()},
			objs:          withMachine(controlPlanes(), cp1, func(m *vitistackv1alpha3.Machine) { m.Spec.Bootstrap = nil }),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonWaitingForTalosConfig,
		},
		{
			name:  "control plane bootstrapped by another provider waits",
			talos: &fakeTalos{nodes: onOldVersion()},
			objs: withMachine(controlPlanes(), cp1, func(m *vitistackv1alpha3.Machine) {
				m.Spec.Bootstrap.ConfigRef.Group = "bootstrap.cluster.x-k8s.io"
			}),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonWaitingForTalosConfig,
		},
		{
			name:  "control plane bootstrapped by another kind of our group waits",
			talos: &fakeTalos{nodes: onOldVersion()},
			objs: withMachine(controlPlanes(), cp1, func(m *vitistackv1alpha3.Machine) {
				m.Spec.Bootstrap.ConfigRef.Kind = "TalosConfigTemplate"
			}),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonWaitingForTalosConfig,
		},
		{
			name:          "control plane whose TalosConfig is missing waits",
			talos:         &fakeTalos{nodes: onOldVersion()},
			objs:          without[*talosv1alpha3.TalosConfig](controlPlanes(), cp1),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonWaitingForTalosConfig,
		},
		{
			name:  "TalosConfig read error is returned",
			talos: &fakeTalos{nodes: onOldVersion()},
			objs:  controlPlanes(),
			funcs: interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*talosv1alpha3.TalosConfig); ok {
					return errBoom
				}
				return c.Get(ctx, key, obj, opts...)
			}},
			wantErr:       errBoom,
			wantCondition: conditionUpgrading,
			wantReason:    reasonTransientError,
		},
		{
			name:          "install record write error is returned",
			talos:         &fakeTalos{nodes: onOldVersion()},
			objs:          controlPlanes(),
			funcs:         interceptor.Funcs{SubResourceApply: failStatusApply(errBoom)},
			wantErr:       errBoom,
			wantCondition: conditionUpgrading,
			wantReason:    reasonTransientError,
			wantDrained:   []string{cp0Node},
			wantUpgraded:  []string{cp0IP},
		},
		{
			name: "install record clear error is returned",
			talos: &fakeTalos{nodes: map[string]NodeInfo{
				cp0IP: running(cp0Node, testTargetVersion),
				cp1IP: running(cp1Node, oldTalosVersion),
				cp2IP: running(cp2Node, oldTalosVersion),
			}},
			workload:       &fakeWorkload{cordoned: map[string]bool{cp0Node: true}},
			objs:           controlPlanes(),
			funcs:          interceptor.Funcs{SubResourceApply: failStatusApply(errBoom)},
			records:        []installRecord{{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion}},
			wantRecords:    []installRecord{{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion}},
			wantErr:        errBoom,
			wantCondition:  conditionUpgrading,
			wantReason:     reasonTransientError,
			wantUncordoned: []string{cp0Node},
		},
		{
			name:  "installs recorded on two control planes is fatal",
			talos: &fakeTalos{nodes: onOldVersion()},
			objs:  controlPlanes(),
			records: []installRecord{
				{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion},
				{machine: cp1, bootID: previousBootID, osVersion: testTargetVersion},
			},
			wantErr:       errAny,
			wantCondition: conditionReady,
			wantReason:    conditionReadyReasonError,
			wantRecords: []installRecord{
				{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion},
				{machine: cp1, bootID: previousBootID, osVersion: testTargetVersion},
			},
		},
		{
			// A drain for an earlier target cordoned cp-0 and left pods; the
			// new target is refused, so passes halt with cp-0 still cordoned.
			name: "control plane left cordoned on a refused target is uncordoned before the refusal",
			talos: &fakeTalos{
				nodes:     onOldVersion(),
				checkErrs: map[string]error{oldTalosVersion: &outcome.RejectedError{Message: testRejection}},
			},
			workload:       &fakeWorkload{cordoned: map[string]bool{cp0Node: true}},
			objs:           controlPlanes(),
			wantResult:     ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:  conditionUpgrading,
			wantReason:     reasonUpgradingControlPlane,
			wantUncordoned: []string{cp0Node},
		},
		{
			name:          "staged control plane that is itself cordoned is rebooted, not uncordoned",
			talos:         &fakeTalos{nodes: onOldVersion()},
			workload:      &fakeWorkload{cordoned: map[string]bool{cp0Node: true}},
			objs:          controlPlanes(),
			records:       []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonRebootingNode,
			wantForfeited: []string{cp0IP},
			wantRebooted:  []string{cp0IP},
			wantRecords:   []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
		},
		{
			name:          "uncordon error before rebooting is returned without rebooting",
			talos:         &fakeTalos{nodes: onOldVersion()},
			workload:      &fakeWorkload{uncordonErr: errBoom},
			objs:          controlPlanes(),
			records:       []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantErr:       errBoom,
			wantCondition: conditionUpgrading,
			wantReason:    reasonTransientError,
			wantRecords:   []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
		},
		{
			name: "upgrade Talos does not support is fatal before draining",
			talos: &fakeTalos{
				nodes:     onOldVersion(),
				checkErrs: map[string]error{oldTalosVersion: &outcome.RejectedError{Message: testRejection}},
			},
			objs:          controlPlanes(),
			wantErr:       errAny,
			wantTerminal:  true,
			wantCondition: conditionReady,
			wantReason:    reasonUpgradeRefused,
		},
		{
			// The guard keeps the rollout from going on, not from giving a
			// node it already upgraded its workloads back.
			name: "upgrade Talos refuses for the remaining control planes still uncordons the upgraded one",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, testTargetVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, oldTalosVersion),
				},
				checkErrs: map[string]error{oldTalosVersion: &outcome.RejectedError{Message: testRejection}},
			},
			workload:       &fakeWorkload{cordoned: map[string]bool{cp0Node: true}},
			objs:           controlPlanes(),
			records:        []installRecord{{machine: cp0, bootID: previousBootID, osVersion: testTargetVersion}},
			wantResult:     ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition:  conditionUpgrading,
			wantReason:     reasonUpgradingControlPlane,
			wantUncordoned: []string{cp0Node},
		},
		{
			name: "control plane on the target version is not checked",
			talos: &fakeTalos{
				nodes: map[string]NodeInfo{
					cp0IP: running(cp0Node, testTargetVersion),
					cp1IP: running(cp1Node, oldTalosVersion),
					cp2IP: running(cp2Node, oldTalosVersion),
				},
				checkErrs: map[string]error{testTargetVersion: &outcome.RejectedError{Message: testRejection}},
			},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantCondition: conditionUpgrading,
			wantReason:    reasonUpgradingControlPlane,
			wantDrained:   []string{cp1Node},
			wantUpgraded:  []string{cp1IP},
			wantRecords:   []installRecord{{machine: cp1, bootID: bootID(cp1Node), osVersion: testTargetVersion}},
		},
		{
			name: "unread control plane is not checked",
			talos: &fakeTalos{
				nodes:     onOldVersion(),
				nodeErrs:  map[string]error{cp1IP: &outcome.RetryError{Message: "unreachable", RetryAfter: time.Second}},
				checkErrs: map[string]error{"": &outcome.RejectedError{Message: testRejection}},
			},
			objs:          controlPlanes(),
			wantResult:    ctrl.Result{RequeueAfter: time.Second},
			wantCondition: conditionUpgrading,
			wantReason:    reasonNodeUnreachable,
		},
		{
			name: "upgrade check error is returned before draining",
			talos: &fakeTalos{
				nodes:     onOldVersion(),
				checkErrs: map[string]error{oldTalosVersion: errBoom},
			},
			objs:          controlPlanes(),
			wantErr:       errBoom,
			wantCondition: conditionUpgrading,
			wantReason:    reasonTransientError,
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
			factory := tt.factory
			if factory == nil {
				factory = &fakeImageFactory{schematicID: testSchematicID}
			}
			// Interceptors fail only the reconciler's calls, not the test's
			// own writes and reads.
			c := testClient(t, interceptor.Funcs{}, tt.objs...)
			for _, record := range tt.records {
				seedRecord(t, c, record)
			}
			r := &KubernetesClusterReconciler{
				Client:       interceptor.NewClient(c, tt.funcs),
				Talos:        tt.talos,
				ImageFactory: factory,
				Workload:     workload,
			}
			statusPatch, err := vitistackv1alpha3ac.KubernetesClusterStatusUpdater(cluster, string(StatusFieldOwner))
			if err != nil {
				t.Fatal(err)
			}

			res, err := r.ensureOSVersion(testCtx(t), cluster, statusPatch, testTargetVersion)

			if tt.wantErr == errAny {
				if err == nil {
					t.Error("err = nil, want an error")
				}
			} else if !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
			if terminal := errors.Is(err, reconcile.TerminalError(nil)); terminal != tt.wantTerminal {
				t.Errorf("err = %v, terminal %t, want %t", err, terminal, tt.wantTerminal)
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
			// Only a completed upgrade verifies every control plane on target.
			wantUpgraded := metav1.ConditionFalse
			wantUpgradedReason := reasonPending
			if tt.wantReason == reasonUpgradeCompleted {
				wantUpgraded, wantUpgradedReason = metav1.ConditionTrue, reasonUpToDate
			}
			if cond, ok := statusPatch.GetCondition(conditionControlPlaneUpgraded); !ok {
				t.Errorf("condition %s not set", conditionControlPlaneUpgraded)
			} else if cond.Status != wantUpgraded || cond.Reason != wantUpgradedReason {
				t.Errorf("condition %s = %s/%s, want %s/%s", conditionControlPlaneUpgraded, cond.Status, cond.Reason, wantUpgraded, wantUpgradedReason)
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
			if got := installRecords(t, c); !slices.Equal(got, tt.wantRecords) {
				t.Errorf("install records = %+v, want %+v", got, tt.wantRecords)
			}
			if !slices.Equal(tt.talos.forfeited, tt.wantForfeited) {
				t.Errorf("forfeited = %v, want %v", tt.talos.forfeited, tt.wantForfeited)
			}
		})
	}
}

// onOldVersion returns the three control planes running and ready on the old
// version.
func onOldVersion() map[string]NodeInfo {
	return map[string]NodeInfo{
		cp0IP: running(cp0Node, oldTalosVersion),
		cp1IP: running(cp1Node, oldTalosVersion),
		cp2IP: running(cp2Node, oldTalosVersion),
	}
}

// withMachine returns objs with the Machine name changed by edit.
func withMachine(objs []client.Object, name string, edit func(*vitistackv1alpha3.Machine)) []client.Object {
	objs = slices.Clone(objs)
	for i, o := range objs {
		if m, ok := o.(*vitistackv1alpha3.Machine); ok && m.Name == name {
			m = m.DeepCopy()
			edit(m)
			objs[i] = m
		}
	}
	return objs
}

// failStatusApply fails every server-side apply of a status.
func failStatusApply(err error) func(context.Context, client.Client, string, runtime.ApplyConfiguration, ...client.SubResourceApplyOption) error {
	return func(context.Context, client.Client, string, runtime.ApplyConfiguration, ...client.SubResourceApplyOption) error {
		return err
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
			c := testClient(t, interceptor.Funcs{}, controlPlanes()...)
			seedRecord(t, c, installRecord{machine: cp1, bootID: tt.recordBoot, osVersion: installed})
			r := &KubernetesClusterReconciler{
				Client:       c,
				Talos:        &partialNodeTalos{fakeTalos: talos, nodeIP: cp1IP, err: tt.readErr},
				ImageFactory: &fakeImageFactory{schematicID: testSchematicID},
				Workload:     &fakeWorkload{},
			}
			cluster := testCluster()
			statusPatch, err := vitistackv1alpha3ac.KubernetesClusterStatusUpdater(cluster, string(StatusFieldOwner))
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
		Client:       testClient(t, interceptor.Funcs{}, controlPlanes()...),
		Talos:        talos,
		ImageFactory: &fakeImageFactory{schematicID: testSchematicID},
		Workload:     workload,
	}

	for range 2 {
		cluster := testCluster()
		statusPatch, err := vitistackv1alpha3ac.KubernetesClusterStatusUpdater(cluster, string(StatusFieldOwner))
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

func TestEnsureOSVersionRetargetToRecordedNodesRunningVersionDoesNotDrainAnotherNode(t *testing.T) {
	t.Parallel()

	c := testClient(t, interceptor.Funcs{}, controlPlanes()...)
	seedRecord(t, c, installRecord{machine: cp1, bootID: bootID(cp1Node), osVersion: earlierTalosVersion})
	talos := &fakeTalos{nodes: onOldVersion()}
	talos.nodes[cp1IP] = running(cp1Node, testTargetVersion)
	workload := &fakeWorkload{cordoned: map[string]bool{cp1Node: true}}
	r := &KubernetesClusterReconciler{Client: c, Talos: talos, ImageFactory: &fakeImageFactory{schematicID: testSchematicID}, Workload: workload}
	cluster := testCluster()
	statusPatch, err := vitistackv1alpha3ac.KubernetesClusterStatusUpdater(cluster, string(StatusFieldOwner))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.ensureOSVersion(testCtx(t), cluster, statusPatch, testTargetVersion); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(workload.drained, cp0Node) || slices.Contains(workload.drained, cp2Node) {
		t.Errorf("drained = %v while %s has an unresolved install, want no other drain", workload.drained, cp1Node)
	}
	if got := installRecords(t, c); len(got) > 1 {
		t.Errorf("install records = %+v, want at most one", got)
	}
	if want := []string{cp1IP}; !slices.Equal(talos.upgraded, want) {
		t.Errorf("upgraded = %v, want %v: the drained node is installed over", talos.upgraded, want)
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
	r := &KubernetesClusterReconciler{
		Client:       testClient(t, interceptor.Funcs{}, controlPlanes()...),
		Talos:        talos,
		ImageFactory: &fakeImageFactory{schematicID: testSchematicID},
		Workload:     &fakeWorkload{},
	}

	pass := func() {
		t.Helper()
		statusPatch, err := vitistackv1alpha3ac.KubernetesClusterStatusUpdater(cluster, string(StatusFieldOwner))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.ensureOSVersion(testCtx(t), cluster, statusPatch, testTargetVersion); err != nil {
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

func TestFreeToUncordon(t *testing.T) {
	t.Parallel()

	node := func(name string) controlPlaneNode { return controlPlaneNode{info: NodeInfo{NodeName: name}} }
	staged := node(cp0Node)
	staged.install = &talosv1alpha3.InstallStatus{OSVersion: earlierTalosVersion}
	refusal := &refusedError{Message: testRejection}

	tests := []struct {
		name    string
		nodes   []controlPlaneNode
		next    controlPlaneNode
		refusal error
		want    []string
	}{
		{name: "next stays cordoned", nodes: []controlPlaneNode{node(cp0Node), node(cp1Node)}, next: node(cp0Node), want: []string{cp1Node}},
		{name: "refused next with nothing staged is freed", nodes: []controlPlaneNode{node(cp0Node), node(cp1Node)}, next: node(cp0Node), refusal: refusal, want: []string{cp0Node, cp1Node}},
		{name: "refused next with an install staged stays cordoned", nodes: []controlPlaneNode{staged, node(cp1Node)}, next: staged, refusal: refusal, want: []string{cp1Node}},
		{name: "node sharing next's hostname stays cordoned", nodes: []controlPlaneNode{node(cp0Node), node(cp0Node), node(cp1Node)}, next: node(cp0Node), want: []string{cp1Node}},
		{name: "unknown Node name is never skipped", nodes: []controlPlaneNode{node(""), node(cp1Node)}, next: node(""), want: []string{"", cp1Node}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var got []string
			for _, n := range freeToUncordon(tt.nodes, tt.next, tt.refusal) {
				got = append(got, n.info.NodeName)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

// nextControlPlaneStep gates every action on all control planes being up, in
// name order, so the first blocking node is what the condition reports.
func TestNextControlPlaneStep(t *testing.T) {
	t.Parallel()

	config := func(name string) client.ObjectKey {
		return client.ObjectKey{Namespace: testNamespace, Name: name}
	}
	node := func(name, ip string, info NodeInfo) controlPlaneNode {
		return controlPlaneNode{name: name, ip: ip, config: config(name), info: info}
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
	unreadable := controlPlaneNode{name: cp1, ip: cp1IP, config: config(cp1), readErr: errRead}
	onTarget := []controlPlaneNode{
		node(cp0, cp0IP, running(cp0Node, testTargetVersion)),
		node(cp1, cp1IP, running(cp1Node, testTargetVersion)),
		node(cp2, cp2IP, running(cp2Node, testTargetVersion)),
	}
	rollback := &refusedError{Message: "Control plane node " + cp0 + " booted Talos " + oldTalosVersion + " instead of " + testTargetVersion + "; Talos rolled back the upgrade"}
	// installedOn is the install recorded for the first node.
	installedOn := func(boot, version string) *talosv1alpha3.InstallStatus {
		return &talosv1alpha3.InstallStatus{BootID: boot, OSVersion: version}
	}
	twoRecorded := slices.Clone(onTarget)
	twoRecorded[0].install = installedOn(previousBootID, testTargetVersion)
	twoRecorded[1].install = installedOn(previousBootID, testTargetVersion)

	tests := []struct {
		name    string
		nodes   []controlPlaneNode
		install *talosv1alpha3.InstallStatus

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
			name:       "machine without TalosConfig",
			nodes:      []controlPlaneNode{onTarget[0], {name: cp1, ip: cp1IP, info: running(cp1Node, testTargetVersion)}, onTarget[2]},
			wantAction: waitForControlPlanes,
			wantReason: reasonWaitingForTalosConfig,
		},
		{
			// Only one node is ever upgraded at a time, so a second record
			// means someone else wrote one; acting on either is unsafe.
			name:       "installs recorded on two nodes",
			nodes:      twoRecorded,
			wantAction: reportError,
			wantErr:    &outcome.RejectedError{Message: "Control plane nodes " + cp0 + " and " + cp1 + " both have an install recorded; only one control plane may upgrade at a time"},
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
			install:    installedOn(bootID(cp0Node), testTargetVersion),
			wantAction: waitForControlPlanes,
			wantReason: reasonRebootingNode,
		},
		{
			name:       "rolled back",
			nodes:      []controlPlaneNode{node(cp0, cp0IP, running(cp0Node, oldTalosVersion)), onTarget[1], onTarget[2]},
			install:    installedOn(previousBootID, testTargetVersion),
			wantAction: reportError,
			wantErr:    rollback,
		},
		{
			name:       "rolled back, running but not ready",
			nodes:      []controlPlaneNode{node(cp0, cp0IP, notReady(running(cp0Node, oldTalosVersion))), onTarget[1], onTarget[2]},
			install:    installedOn(previousBootID, testTargetVersion),
			wantAction: reportError,
			wantErr:    rollback,
		},
		{
			name:       "rollback before a later unreadable node",
			nodes:      []controlPlaneNode{node(cp0, cp0IP, running(cp0Node, oldTalosVersion)), unreadable, onTarget[2]},
			install:    installedOn(previousBootID, testTargetVersion),
			wantAction: reportError,
			wantErr:    rollback,
		},
		{
			name:       "rebooted node on a new boot not yet running",
			nodes:      []controlPlaneNode{node(cp0, cp0IP, rebooting(running(cp0Node, testTargetVersion))), onTarget[1], onTarget[2]},
			install:    installedOn(previousBootID, testTargetVersion),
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
			install:    installedOn(previousBootID, testTargetVersion),
			wantAction: uncordonUpgraded,
			wantNode:   cp0,
		},
		{
			name:       "rebooted while another node is not ready",
			nodes:      []controlPlaneNode{onTarget[0], onTarget[1], node(cp2, cp2IP, notReady(running(cp2Node, oldTalosVersion)))},
			install:    installedOn(previousBootID, testTargetVersion),
			wantAction: waitForControlPlanes,
			wantReason: reasonWaitingForNodes,
		},
		{
			name:       "installed, not rebooted",
			nodes:      []controlPlaneNode{node(cp0, cp0IP, running(cp0Node, oldTalosVersion)), onTarget[1], onTarget[2]},
			install:    installedOn(bootID(cp0Node), testTargetVersion),
			wantAction: rebootInstalled,
			wantNode:   cp0,
		},
		{
			name:       "installed another target",
			nodes:      []controlPlaneNode{node(cp0, cp0IP, running(cp0Node, oldTalosVersion)), onTarget[1], onTarget[2]},
			install:    installedOn(bootID(cp0Node), earlierTalosVersion),
			wantAction: installTargetVersion,
			wantNode:   cp0,
		},
		{
			// The staged install boots on the next reboot; install over it.
			name:       "installed another target on a node running the target",
			nodes:      onTarget,
			install:    installedOn(bootID(cp0Node), earlierTalosVersion),
			wantAction: installTargetVersion,
			wantNode:   cp0,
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

			got := nextControlPlaneStep(recordedOnFirst(tt.nodes, tt.install), testTargetVersion)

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

// recordedOnFirst returns a copy of nodes with install recorded on the first
// node, or nodes unchanged when install is nil.
func recordedOnFirst(nodes []controlPlaneNode, install *talosv1alpha3.InstallStatus) []controlPlaneNode {
	if install == nil {
		return nodes
	}
	nodes = slices.Clone(nodes)
	nodes[0].install = install
	return nodes
}

// TestEnsureOSVersionInstallsDeclaredImage checks that a control plane is
// installed from the installer image its TalosConfig declares, built from
// the image's and the machine class's extensions, never from the node's.
func TestEnsureOSVersionInstallsDeclaredImage(t *testing.T) {
	t.Parallel()

	cluster := testCluster()
	c := testClient(t, interceptor.Funcs{}, controlPlanes()...)
	talos := &fakeTalos{nodes: map[string]NodeInfo{
		cp0IP: running(cp0Node, testTargetVersion),
		cp1IP: running(cp1Node, testTargetVersion),
		cp2IP: running(cp2Node, oldTalosVersion),
	}}
	factory := &fakeImageFactory{schematicID: testSchematicID}
	r := &KubernetesClusterReconciler{Client: c, Talos: talos, Workload: &fakeWorkload{}, ImageFactory: factory}
	statusPatch, err := vitistackv1alpha3ac.KubernetesClusterStatusUpdater(cluster, string(StatusFieldOwner))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := r.ensureOSVersion(testCtx(t), cluster, statusPatch, testTargetVersion); err != nil {
		t.Fatal(err)
	}

	wantRequests := []schematicRequest{{
		factory:    testFactory,
		extensions: []string{"siderolabs/iscsi-tools", "siderolabs/qemu-guest-agent"},
	}}
	if !slices.EqualFunc(factory.requests, wantRequests, func(a, b schematicRequest) bool {
		return a.factory == b.factory && slices.Equal(a.extensions, b.extensions)
	}) {
		t.Errorf("schematic requests = %+v, want %+v", factory.requests, wantRequests)
	}
	wantImages := []string{"factory.example/nocloud-installer/abc123:v1.14.7"}
	if !slices.Equal(talos.images, wantImages) {
		t.Errorf("installed images = %v, want %v", talos.images, wantImages)
	}
}

// TestEnsureOSVersionInstallsTargetsOwnImage checks that the node being
// installed gets the image its own TalosConfig declares for its own machine
// class, not another control plane's.
func TestEnsureOSVersionInstallsTargetsOwnImage(t *testing.T) {
	t.Parallel()

	objs := withMachine(controlPlanes(), cp2, func(m *vitistackv1alpha3.Machine) { m.Spec.ClassName = "big" })
	for i, o := range objs {
		if config, ok := o.(*talosv1alpha3.TalosConfig); ok && config.Name == cp2 {
			config = config.DeepCopy()
			config.Spec.Template.Image = talosv1alpha3.InstallerImage{Factory: "other.example", Platform: "metal"}
			config.Spec.Template.MachineClasses = map[string]talosv1alpha3.MachineClassIntent{"big": {Extensions: []string{"siderolabs/nvidia"}}}
			objs[i] = config
		}
	}
	c := testClient(t, interceptor.Funcs{}, objs...)
	talos := &fakeTalos{nodes: map[string]NodeInfo{
		cp0IP: running(cp0Node, testTargetVersion),
		cp1IP: running(cp1Node, testTargetVersion),
		cp2IP: running(cp2Node, oldTalosVersion),
	}}
	factory := &fakeImageFactory{schematicID: testSchematicID}
	r := &KubernetesClusterReconciler{Client: c, Talos: talos, Workload: &fakeWorkload{}, ImageFactory: factory}
	statusPatch, err := vitistackv1alpha3ac.KubernetesClusterStatusUpdater(testCluster(), string(StatusFieldOwner))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := r.ensureOSVersion(testCtx(t), testCluster(), statusPatch, testTargetVersion); err != nil {
		t.Fatal(err)
	}

	if len(factory.requests) != 1 || factory.requests[0].factory != "other.example" || !slices.Equal(factory.requests[0].extensions, []string{"siderolabs/nvidia"}) {
		t.Errorf("schematic requests = %+v, want one to other.example for siderolabs/nvidia", factory.requests)
	}
	if want := []string{"other.example/metal-installer/abc123:v1.14.7"}; !slices.Equal(talos.images, want) {
		t.Errorf("installed images = %v, want %v", talos.images, want)
	}
}

// TestEnsureOSVersionAsksFactoryOnlyWhenInstalling checks that passes that
// wait for a drain or reboot a node never ask the image factory.
func TestEnsureOSVersionAsksFactoryOnlyWhenInstalling(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		workload *fakeWorkload
		nodes    map[string]NodeInfo
		records  []installRecord

		wantRebooted []string
	}{
		{name: "drain with pods left", workload: &fakeWorkload{podsLeft: true}, nodes: onOldVersion()},
		{name: "reboot of the installed node", workload: &fakeWorkload{}, nodes: onOldVersion(),
			records:      []installRecord{{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion}},
			wantRebooted: []string{cp0IP}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := testClient(t, interceptor.Funcs{}, controlPlanes()...)
			for _, record := range tt.records {
				seedRecord(t, c, record)
			}
			talos := &fakeTalos{nodes: tt.nodes}
			// Asking the factory fails the pass.
			factory := &fakeImageFactory{err: errors.New("factory must not be asked")}
			r := &KubernetesClusterReconciler{Client: c, Talos: talos, Workload: tt.workload, ImageFactory: factory}
			statusPatch, err := vitistackv1alpha3ac.KubernetesClusterStatusUpdater(testCluster(), string(StatusFieldOwner))
			if err != nil {
				t.Fatal(err)
			}

			if _, err := r.ensureOSVersion(testCtx(t), testCluster(), statusPatch, testTargetVersion); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(talos.rebooted, tt.wantRebooted) {
				t.Errorf("rebooted = %v, want %v", talos.rebooted, tt.wantRebooted)
			}
		})
	}
}

func TestEnsureOSVersionChecksUpgradeWithDeclaredKubernetesVersion(t *testing.T) {
	t.Parallel()

	cluster := testCluster()
	cluster.Spec.Version = testKubernetesVersion
	talos := &fakeTalos{nodes: map[string]NodeInfo{
		cp0IP: running(cp0Node, testTargetVersion),
		cp1IP: running(cp1Node, oldTalosVersion),
		cp2IP: running(cp2Node, oldTalosVersion),
	}}
	r := &KubernetesClusterReconciler{
		Client:       testClient(t, interceptor.Funcs{}, controlPlanes()...),
		Talos:        talos,
		ImageFactory: &fakeImageFactory{schematicID: testSchematicID},
		Workload:     &fakeWorkload{},
	}
	statusPatch, err := vitistackv1alpha3ac.KubernetesClusterStatusUpdater(cluster, string(StatusFieldOwner))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := r.ensureOSVersion(testCtx(t), cluster, statusPatch, testTargetVersion); err != nil {
		t.Fatal(err)
	}

	want := []upgradeCheck{
		{nodeVersion: oldTalosVersion, targetVersion: testTargetVersion, kubernetesVersion: testKubernetesVersion},
		{nodeVersion: oldTalosVersion, targetVersion: testTargetVersion, kubernetesVersion: testKubernetesVersion},
	}
	if !slices.Equal(talos.checked, want) {
		t.Errorf("checked = %+v, want %+v", talos.checked, want)
	}
}

// A node drained and installed for an earlier target stays cordoned when Talos
// refuses the new target: nothing changes until a human fixes the spec.
func TestEnsureOSVersionRefusalKeepsNodeInstalledForEarlierTargetCordoned(t *testing.T) {
	t.Parallel()

	c := testClient(t, interceptor.Funcs{}, controlPlanes()...)
	seedRecord(t, c, installRecord{machine: cp0, bootID: bootID(cp0Node), osVersion: earlierTalosVersion})
	talos := &fakeTalos{
		nodes:     onOldVersion(),
		checkErrs: map[string]error{oldTalosVersion: &outcome.RejectedError{Message: testRejection}},
	}
	workload := &fakeWorkload{cordoned: map[string]bool{cp0Node: true}}
	r := &KubernetesClusterReconciler{Client: c, Talos: talos, ImageFactory: &fakeImageFactory{schematicID: testSchematicID}, Workload: workload}
	cluster := testCluster()
	statusPatch, err := vitistackv1alpha3ac.KubernetesClusterStatusUpdater(cluster, string(StatusFieldOwner))
	if err != nil {
		t.Fatal(err)
	}

	_, err = r.ensureOSVersion(testCtx(t), cluster, statusPatch, testTargetVersion)
	if !errors.Is(err, reconcile.TerminalError(nil)) {
		t.Fatalf("err = %v, want the refusal", err)
	}
	if len(talos.rebooted) != 0 || len(talos.upgraded) != 0 || len(workload.uncordoned) != 0 {
		t.Errorf("rebooted = %v, upgraded = %v, uncordoned = %v, want no node changed", talos.rebooted, talos.upgraded, workload.uncordoned)
	}
}

// ensureOSVersionPass runs one ensureOSVersion pass with a fresh status patch.
func ensureOSVersionPass(t *testing.T, r *KubernetesClusterReconciler) (*kcStatusPatch, ctrl.Result, error) {
	t.Helper()
	cluster := testCluster()
	statusPatch, err := vitistackv1alpha3ac.KubernetesClusterStatusUpdater(cluster, string(StatusFieldOwner))
	if err != nil {
		t.Fatal(err)
	}
	res, err := r.ensureOSVersion(testCtx(t), cluster, statusPatch, testTargetVersion)
	return statusPatch, res, err
}

func TestEnsureOSVersionRefusalUncordonsOnePerPassThenIsReported(t *testing.T) {
	t.Parallel()
	c := testClient(t, interceptor.Funcs{}, controlPlanes()...)
	talos := &fakeTalos{
		nodes:     onOldVersion(),
		checkErrs: map[string]error{oldTalosVersion: &outcome.RejectedError{Message: testRejection}},
	}
	workload := &fakeWorkload{cordoned: map[string]bool{cp0Node: true, cp2Node: true}}
	r := &KubernetesClusterReconciler{Client: c, Talos: talos, ImageFactory: &fakeImageFactory{schematicID: testSchematicID}, Workload: workload}

	for i, want := range []string{cp0Node, cp2Node} {
		_, res, err := ensureOSVersionPass(t, r)
		if err != nil || res.RequeueAfter != requeueUpgradeWait || len(workload.uncordoned) != i+1 || workload.uncordoned[i] != want {
			t.Fatalf("pass %d: res = %v, err = %v, uncordoned = %v", i, res, err, workload.uncordoned)
		}
	}
	statusPatch, _, err := ensureOSVersionPass(t, r)
	if !errors.Is(err, reconcile.TerminalError(nil)) {
		t.Fatalf("err = %v, want the refusal", err)
	}
	if cond, ok := statusPatch.GetCondition(conditionReady); !ok || cond.Reason != reasonUpgradeRefused {
		t.Errorf("Ready = %v, want UpgradeRefused", cond)
	}
}

func TestEnsureOSVersionRefusalUncordonsOthersButKeepsInstalledNode(t *testing.T) {
	t.Parallel()
	c := testClient(t, interceptor.Funcs{}, controlPlanes()...)
	seedRecord(t, c, installRecord{machine: cp0, bootID: bootID(cp0Node), osVersion: earlierTalosVersion})
	talos := &fakeTalos{
		nodes:     onOldVersion(),
		checkErrs: map[string]error{oldTalosVersion: &outcome.RejectedError{Message: testRejection}},
	}
	workload := &fakeWorkload{cordoned: map[string]bool{cp0Node: true, cp1Node: true}}
	r := &KubernetesClusterReconciler{Client: c, Talos: talos, ImageFactory: &fakeImageFactory{schematicID: testSchematicID}, Workload: workload}

	if _, _, err := ensureOSVersionPass(t, r); err != nil {
		t.Fatalf("pass 1 err = %v", err)
	}
	if _, _, err := ensureOSVersionPass(t, r); !errors.Is(err, reconcile.TerminalError(nil)) {
		t.Fatalf("pass 2 err = %v, want the refusal", err)
	}
	if !slices.Equal(workload.uncordoned, []string{cp1Node}) || len(talos.rebooted) != 0 || len(talos.upgraded) != 0 {
		t.Errorf("uncordoned = %v, rebooted = %v, upgraded = %v", workload.uncordoned, talos.rebooted, talos.upgraded)
	}
}

// A refusal waits for the uncordon of a node a drain left cordoned: the
// uncordon error is reported and retried, not the refusal.
func TestEnsureOSVersionRefusalWaitsForUncordonWhileWorkloadUnreachable(t *testing.T) {
	t.Parallel()
	c := testClient(t, interceptor.Funcs{}, controlPlanes()...)
	talos := &fakeTalos{
		nodes:     onOldVersion(),
		checkErrs: map[string]error{oldTalosVersion: &outcome.RejectedError{Message: testRejection}},
	}
	workload := &fakeWorkload{uncordonErr: &outcome.RejectedError{Message: "Workload cluster kubeconfig is invalid"}}
	r := &KubernetesClusterReconciler{Client: c, Talos: talos, ImageFactory: &fakeImageFactory{schematicID: testSchematicID}, Workload: workload}

	statusPatch, _, err := ensureOSVersionPass(t, r)
	if _, ok := errors.AsType[*refusedError](err); ok {
		t.Errorf("err = %v, want the uncordon error, not the refusal", err)
	}
	if _, ok := errors.AsType[*outcome.RejectedError](err); !ok {
		t.Errorf("err = %v, want the uncordon RejectedError", err)
	}
	if cond, ok := statusPatch.GetCondition(conditionReady); ok && cond.Reason == reasonUpgradeRefused {
		t.Errorf("Ready = %+v, want no UpgradeRefused before the uncordon succeeds", cond)
	}
}

// A check error that is no refusal leaves the node being drained cordoned.
func TestEnsureOSVersionCheckErrorKeepsNodeBeingDrainedCordoned(t *testing.T) {
	t.Parallel()
	errBoom := errors.New("boom")
	c := testClient(t, interceptor.Funcs{}, controlPlanes()...)
	talos := &fakeTalos{nodes: onOldVersion(), checkErrs: map[string]error{oldTalosVersion: errBoom}}
	workload := &fakeWorkload{podsLeft: true, cordoned: map[string]bool{cp0Node: true}}
	r := &KubernetesClusterReconciler{Client: c, Talos: talos, ImageFactory: &fakeImageFactory{schematicID: testSchematicID}, Workload: workload}

	_, _, err := ensureOSVersionPass(t, r)
	if !errors.Is(err, errBoom) {
		t.Errorf("err = %v, want errBoom", err)
	}
	if len(workload.uncordoned) != 0 {
		t.Errorf("uncordoned = %v, want the node being drained kept cordoned on a transient check error", workload.uncordoned)
	}
}

func TestEnsureOSVersionUnexpectedCheckErrorIsNotMaskedByUncordon(t *testing.T) {
	t.Parallel()
	checkErr := errors.New("compatibility check failed")
	c := testClient(t, interceptor.Funcs{}, controlPlanes()...)
	talos := &fakeTalos{nodes: onOldVersion(), checkErrs: map[string]error{oldTalosVersion: checkErr}}
	workload := &fakeWorkload{uncordonErr: &outcome.RetryError{Message: "Workload API unavailable", RetryAfter: time.Second}}
	r := &KubernetesClusterReconciler{Client: c, Talos: talos, Workload: workload}

	_, res, err := ensureOSVersionPass(t, r)
	if !errors.Is(err, checkErr) || res != (ctrl.Result{}) {
		t.Errorf("res = %v, err = %v, want empty result and compatibility check error", res, err)
	}
}

func TestEnsureOSVersionRefusalWaitsForTransientUncordonFailure(t *testing.T) {
	t.Parallel()
	c := testClient(t, interceptor.Funcs{}, controlPlanes()...)
	talos := &fakeTalos{
		nodes:     onOldVersion(),
		checkErrs: map[string]error{oldTalosVersion: &outcome.RejectedError{Message: testRejection}},
	}
	retry := &outcome.RetryError{Message: "Workload API unavailable", RetryAfter: time.Second}
	workload := &fakeWorkload{cordoned: map[string]bool{cp0Node: true}, uncordonErr: retry}
	r := &KubernetesClusterReconciler{Client: c, Talos: talos, Workload: workload}

	statusPatch, res, err := ensureOSVersionPass(t, r)
	if err != nil || res != (ctrl.Result{RequeueAfter: retry.RetryAfter}) {
		t.Fatalf("res = %v, err = %v, want retry after %v and no error", res, err, retry.RetryAfter)
	}
	if cond, ok := statusPatch.GetCondition(conditionUpgrading); !ok || cond.Reason != reasonWorkloadUnreachable {
		t.Errorf("Upgrading = %+v, want WorkloadUnreachable", cond)
	}
	workload.uncordonErr = nil
	if _, _, err := ensureOSVersionPass(t, r); err != nil || workload.cordoned[cp0Node] {
		t.Fatalf("after recovery: err = %v, cordoned = %v, want successful uncordon", err, workload.cordoned)
	}
	if _, _, err := ensureOSVersionPass(t, r); !errors.Is(err, reconcile.TerminalError(nil)) {
		t.Errorf("after uncordon: err = %v, want terminal refusal", err)
	}
}

// workloadWithNodeNameCheck rejects empty names, as the workload API client does.
type workloadWithNodeNameCheck struct {
	fakeWorkload
}

func (w *workloadWithNodeNameCheck) Uncordon(ctx context.Context, kubeconfig []byte, nodeName string) (bool, error) {
	if nodeName == "" {
		return false, errors.New("resource name may not be empty")
	}
	return w.fakeWorkload.Uncordon(ctx, kubeconfig, nodeName)
}

func TestEnsureOSVersionRefusalDoesNotSkipUnknownNodeName(t *testing.T) {
	t.Parallel()

	nodes := onOldVersion()
	nodes[cp0IP] = running("", oldTalosVersion)
	talos := &fakeTalos{
		nodes:     nodes,
		checkErrs: map[string]error{oldTalosVersion: &outcome.RejectedError{Message: testRejection}},
	}
	workload := &workloadWithNodeNameCheck{}
	workload.cordoned = map[string]bool{cp0Node: true}
	r := &KubernetesClusterReconciler{
		Client: testClient(t, interceptor.Funcs{}, controlPlanes()...), Talos: talos, Workload: workload,
	}

	statusPatch, res, err := ensureOSVersionPass(t, r)
	if errors.Is(err, reconcile.TerminalError(nil)) {
		t.Fatalf("got terminal refusal with unknown Node name and leftover cordon = %t, want retry", workload.cordoned[cp0Node])
	}
	if err == nil && res.RequeueAfter == 0 {
		t.Errorf("res = %v, err = %v, want retry while the Node name is unknown", res, err)
	}
	if cond, ok := statusPatch.GetCondition(conditionReady); ok && cond.Reason == reasonUpgradeRefused {
		t.Errorf("Ready = %+v, want no terminal refusal before the cordon can be checked", cond)
	}
}

func TestEnsureOSVersionStagedNodeWithSharedHostnameDoesNotReboot(t *testing.T) {
	t.Parallel()

	c := testClient(t, interceptor.Funcs{}, controlPlanes()...)
	seedRecord(t, c, installRecord{machine: cp0, bootID: bootID(cp0Node), osVersion: testTargetVersion})
	nodes := onOldVersion()
	nodes[cp1IP] = running(cp0Node, oldTalosVersion)
	talos := &fakeTalos{nodes: nodes}
	workload := &fakeWorkload{cordoned: map[string]bool{cp0Node: true}}
	r := &KubernetesClusterReconciler{Client: c, Talos: talos, Workload: workload}

	statusPatch, res, err := ensureOSVersionPass(t, r)
	if err != nil || res != (ctrl.Result{RequeueAfter: requeueUpgradeWait}) {
		t.Errorf("res = %v, err = %v, want wait for unique hostnames", res, err)
	}
	if cond, ok := statusPatch.GetCondition(conditionUpgrading); !ok || cond.Reason != reasonWaitingForEtcd {
		t.Errorf("Upgrading = %+v, want WaitingForEtcd", cond)
	}
	if len(workload.uncordoned)+len(workload.drained)+len(talos.rebooted)+len(talos.forfeited)+len(talos.upgraded) != 0 {
		t.Errorf("uncordoned = %v, drained = %v, forfeited = %v, rebooted = %v, upgraded = %v; want no mutations",
			workload.uncordoned, workload.drained, talos.forfeited, talos.rebooted, talos.upgraded)
	}
}
