/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package vitistack

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"github.com/vitistack/common/pkg/operator/finalizers/v2"
	"github.com/vitistack/common/pkg/operator/statusapply"
	vitistackv1alpha1 "github.com/vitistack/common/pkg/v1alpha1"
	vitistackv1alpha1ac "github.com/vitistack/common/pkg/v1alpha1/applyconfiguration/pkg/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	requeueStatusConflict = 1 * time.Second
	// requeueUpgradeWait is how long to wait before looking at nodes again
	// while an upgrade runs or nodes are not ready for one.
	requeueUpgradeWait = 15 * time.Second
)

const (
	controlPlaneRole = "control-plane"
	talosconfigKey   = "talosconfig"
	// kubeconfigKey is the workload cluster's kubeconfig in the same Secret,
	// under the key v1 writes.
	kubeconfigKey = "kube.config"

	conditionTalosUpgrading = "TalosUpgrading"

	reasonWaitingForCredentials = "WaitingForCredentials"
	reasonWaitingForNodes       = "WaitingForNodes"
	reasonUpgradingControlPlane = "UpgradingControlPlane"
	reasonNodeUnreachable       = "NodeUnreachable"
	reasonDrainingNode          = "DrainingNode"
	reasonWorkloadUnreachable   = "WorkloadUnreachable"
	reasonTransientError        = "TransientError"
	reasonUpgradeCompleted      = "Completed"
)

// TalosUpgrader is what the reconciler needs from Talos to roll a cluster to a
// new Talos version. Credentials and node IPs are passed per call so one
// implementation serves every cluster.
//
// Unreachable nodes (e.g. rebooting) return *RetryError; requests Talos
// refuses for good return *RejectedError.
type TalosUpgrader interface {
	// Node reports the node's lifecycle state, Talos version, and readiness.
	Node(ctx context.Context, talosconfig []byte, nodeIP string) (NodeInfo, error)

	// ApplyMaintenanceConfig applies a machine config to a node in maintenance
	// mode. The node then installs Talos from the config's install image and
	// reboots.
	ApplyMaintenanceConfig(ctx context.Context, nodeIP string, machineConfig []byte) error

	// Upgrade installs talosVersion into the node's inactive boot slot and
	// returns when the installer has finished. The node keeps running the old
	// version until Reboot. Talos neither checks etcd health nor drains the
	// node: the caller does.
	Upgrade(ctx context.Context, talosconfig []byte, nodeIP, talosVersion string) error

	// Reboot asks the node to reboot and returns once Talos has accepted it;
	// progress is observed through Node.
	Reboot(ctx context.Context, talosconfig []byte, nodeIP string) error

	// EtcdLeader returns the IP of the control plane node that leads etcd.
	EtcdLeader(ctx context.Context, talosconfig []byte, controlPlaneIPs []string) (string, error)
}

// WorkloadClient is what the reconciler needs from the workload cluster's
// Kubernetes API. The kubeconfig is passed per call so one implementation
// serves every cluster.
//
// An unreachable API returns *RetryError; requests that can never succeed
// return *RejectedError.
type WorkloadClient interface {
	// Drain cordons the node and evicts its pods through the Eviction API, so
	// PodDisruptionBudgets are respected. It never deletes pods directly and
	// never waits: it reports true once the node is cordoned and has no pods
	// left to evict, and false while evictions are pending or blocked. It marks
	// the nodes it cordons so Uncordon can tell them apart.
	Drain(ctx context.Context, kubeconfig []byte, nodeName string) (bool, error)

	// Uncordon makes a node that Drain cordoned schedulable again and removes
	// the mark. It reports false and changes nothing when the node has no mark,
	// so a node someone else cordoned stays cordoned.
	Uncordon(ctx context.Context, kubeconfig []byte, nodeName string) (bool, error)
}

// NodeInfo is the observed state of one Talos node.
type NodeInfo struct {
	State NodeState
	// TalosVersion is normalised by the implementation, e.g. "v1.14.7".
	TalosVersion string
	// Ready is true when all Talos services are healthy, etcd included on
	// control planes.
	Ready bool
}

// NodeState is the lifecycle stage of a Talos node.
type NodeState int

// Node states. NodeStateUnknown is the zero value.
const (
	NodeStateUnknown NodeState = iota
	NodeStateMaintenance
	NodeStateBooting
	NodeStateRunning
	NodeStateUpgrading
	NodeStateRebooting
)

// KubernetesClusterReconciler reconciles a KubernetesCluster object
type KubernetesClusterReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	Talos    TalosUpgrader
	Workload WorkloadClient

	// Config for poll interval
	Config ControllerConfig
}

// kcStatusPatch collects the status fields of a KubernetesCluster for patching. It is a type alias to avoid repeating the long type name.
type kcStatusPatch = statusapply.Patch[*vitistackv1alpha1ac.KubernetesClusterStatusApplyConfiguration]

// SetupWithManager sets up the controller with the Manager.
func (r *KubernetesClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&vitistackv1alpha1.KubernetesCluster{}).
		Named("kubernetescluster").
		Complete(r)
}

// +kubebuilder:rbac:groups=vitistack.io,resources=kubernetesclusters,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=vitistack.io,resources=kubernetesclusters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=vitistack.io,resources=kubernetesclusters/finalizers,verbs=update
// +kubebuilder:rbac:groups=vitistack.io,resources=machines,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the KubernetesCluster object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/reconcile
func (r *KubernetesClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (res ctrl.Result, err error) {
	_ = logf.FromContext(ctx)

	var kubernetesCluster vitistackv1alpha1.KubernetesCluster
	if err := r.Get(ctx, req.NamespacedName, &kubernetesCluster); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// todo better variable for "talos"
	if kubernetesCluster.Spec.Cluster.Provider != "talos" {
		return ctrl.Result{}, nil
	}

	statusPatch, err := vitistackv1alpha1ac.KubernetesClusterStatusUpdater(&kubernetesCluster, string(StatusFieldOwner))
	if err != nil {
		return ctrl.Result{}, err
	}
	defer func() {
		if uerr := statusPatch.Apply(ctx, r.Client, StatusFieldOwner, client.ForceOwnership); client.IgnoreNotFound(uerr) != nil {
			if apierrors.IsConflict(uerr) {
				res, err = ctrl.Result{RequeueAfter: requeueStatusConflict}, nil
				return
			}
			res, err = ctrl.Result{}, errors.Join(err, uerr)
		}
	}()

	if !kubernetesCluster.GetDeletionTimestamp().IsZero() {
		if !finalizers.Contains(&kubernetesCluster, finalizerName) {
			return ctrl.Result{}, nil
		}
		return r.handleDeletion(ctx, &kubernetesCluster)
	}

	if added, err := finalizers.Add(ctx, r, &kubernetesCluster, finalizerName); err != nil || added {
		return ctrl.Result{}, err
	}

	// TODO: read the desired version from spec.cluster.talosVersion once vitistack/common has the field.
	var talosVersion string
	if talosVersion == "" {
		return ctrl.Result{}, nil
	}
	return r.handleUpdate(ctx, &kubernetesCluster, statusPatch, talosVersion)
}

// handleUpdate rolls the cluster to talosVersion: control planes in place
// first, then workers.
func (r *KubernetesClusterReconciler) handleUpdate(ctx context.Context, kubernetesCluster *vitistackv1alpha1.KubernetesCluster, statusPatch *kcStatusPatch, talosVersion string) (ctrl.Result, error) {
	// get talosconfig from secret for communication with the talos cluster (upgrade, etc)
	// get kubeconfig from secret for communication with the k8s cluster (cordon/drain/uncordon)
	// TODO: set prefix as const or configurable via env
	var secret corev1.Secret
	key := client.ObjectKey{Namespace: kubernetesCluster.Namespace, Name: "talosconfig-" + kubernetesCluster.Spec.Cluster.ClusterId}
	err := r.Get(ctx, key, &secret)
	if apierrors.IsNotFound(err) {
		statusPatch.SetCondition(upgradingCondition(reasonWaitingForCredentials, "Waiting for the cluster's talosconfig Secret"))
		return ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
	}
	if err != nil {
		statusPatch.SetCondition(upgradingCondition(reasonTransientError, "Could not read the cluster's talosconfig Secret"))
		return ctrl.Result{}, fmt.Errorf("getting secret %s: %w", key.Name, err)
	}
	talosconfig, ok := secret.Data[talosconfigKey]
	if !ok {
		statusPatch.SetCondition(upgradingCondition(reasonTransientError, "The cluster's talosconfig Secret has no talosconfig"))
		return ctrl.Result{}, fmt.Errorf("secret %s has no %s key", key.Name, talosconfigKey)
	}
	kubeconfig, ok := secret.Data[kubeconfigKey]
	if !ok {
		statusPatch.SetCondition(upgradingCondition(reasonTransientError, "The cluster's talosconfig Secret has no kubeconfig"))
		return ctrl.Result{}, fmt.Errorf("secret %s has no %s key", key.Name, kubeconfigKey)
	}

	// upgrade control planes in place
	done, res, err := r.upgradeControlPlanes(ctx, kubernetesCluster, statusPatch, talosconfig, kubeconfig, talosVersion)
	if err != nil || !done {
		return res, err
	}

	// TODO: upgrade workers by surge-and-replace before reporting the upgrade as completed.

	statusPatch.SetCondition(&metav1.Condition{
		Type:    conditionTalosUpgrading,
		Status:  metav1.ConditionFalse,
		Reason:  reasonUpgradeCompleted,
		Message: "All control plane nodes run Talos " + talosVersion,
	})
	return ctrl.Result{}, nil
}

// controlPlaneNode is a control plane Machine and the IP its Talos API listens on.
// TODO: is cpvip the correct terminology here
type controlPlaneNode struct {
	name string
	ip   string
}

// upgradeControlPlanes upgrades one control plane node at a time, in place and
// in name order, with the etcd leader last. It waits until every control plane
// is running and ready, uncordons the nodes it upgraded, then drains, installs,
// and reboots the next one: since Talos 1.13 the upgrade API neither checks
// etcd nor drains or reboots. It reports done when every control plane runs
// talosVersion and is uncordoned.
func (r *KubernetesClusterReconciler) upgradeControlPlanes(ctx context.Context, kubernetesCluster *vitistackv1alpha1.KubernetesCluster, statusPatch *kcStatusPatch, talosconfig, kubeconfig []byte, talosVersion string) (bool, ctrl.Result, error) {
	log := logr.FromContextAsSlogLogger(ctx)

	// create a sorted list of control plane machines so we work through them in the same order every pass
	var machines vitistackv1alpha1.MachineList
	if err := r.List(ctx, &machines, client.InNamespace(kubernetesCluster.Namespace), client.MatchingLabels{
		vitistackv1alpha1.ClusterIdAnnotation: kubernetesCluster.Spec.Cluster.ClusterId,
		vitistackv1alpha1.NodeRoleAnnotation:  controlPlaneRole,
	}); err != nil {
		statusPatch.SetCondition(upgradingCondition(reasonTransientError, "Could not list control plane machines"))
		return false, ctrl.Result{}, fmt.Errorf("listing control plane machines: %w", err)
	}
	if len(machines.Items) == 0 {
		statusPatch.SetCondition(upgradingCondition(reasonWaitingForNodes, "Waiting for control plane machines"))
		return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
	}
	slices.SortFunc(machines.Items, func(a, b vitistackv1alpha1.Machine) int {
		return strings.Compare(a.Name, b.Name)
	})

	// ensure every machine has IP addresses and is ready
	// then take tally of what machines are done
	ips := make([]string, 0, len(machines.Items))
	var pending, upgraded []controlPlaneNode
	for i := range machines.Items {
		m := &machines.Items[i]
		ip := machineIP(m)
		if ip == "" {
			statusPatch.SetCondition(upgradingCondition(reasonWaitingForNodes, "Waiting for control plane machine "+m.Name+" to get an IP address"))
			return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
		}

		info, err := r.Talos.Node(ctx, talosconfig, ip)
		if e, ok := errors.AsType[*RetryError](err); ok {
			statusPatch.SetCondition(upgradingCondition(reasonNodeUnreachable, e.Message))
			return false, ctrl.Result{RequeueAfter: e.RetryAfter}, nil
		}
		if e, ok := errors.AsType[*RejectedError](err); ok {
			statusPatch.SetCondition(fatalCondition(e.Message))
			return false, ctrl.Result{}, reconcile.TerminalError(e)
		}
		if err != nil {
			statusPatch.SetCondition(upgradingCondition(reasonTransientError, "Could not read the state of control plane node "+m.Name))
			return false, ctrl.Result{}, fmt.Errorf("reading talos node %s: %w", m.Name, err)
		}
		if info.State != NodeStateRunning || !info.Ready {
			statusPatch.SetCondition(upgradingCondition(reasonWaitingForNodes, "Waiting for control plane node "+m.Name+" to be running and ready"))
			return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
		}

		ips = append(ips, ip)
		if info.TalosVersion == talosVersion {
			upgraded = append(upgraded, controlPlaneNode{name: m.Name, ip: ip})
		} else {
			pending = append(pending, controlPlaneNode{name: m.Name, ip: ip})
		}
	}

	// Upgraded nodes are back and ready; give them their workloads back before
	// draining the next one.
	// TODO: will the "upgraded" list ever have more than 1 machine?
	for _, n := range upgraded {
		uncordoned, err := r.Workload.Uncordon(ctx, kubeconfig, n.name)
		if e, ok := errors.AsType[*RetryError](err); ok {
			statusPatch.SetCondition(upgradingCondition(reasonWorkloadUnreachable, e.Message))
			return false, ctrl.Result{RequeueAfter: e.RetryAfter}, nil
		}
		if e, ok := errors.AsType[*RejectedError](err); ok {
			statusPatch.SetCondition(fatalCondition(e.Message))
			return false, ctrl.Result{}, reconcile.TerminalError(e)
		}
		if err != nil {
			statusPatch.SetCondition(upgradingCondition(reasonTransientError, "Could not uncordon control plane node "+n.name))
			return false, ctrl.Result{}, fmt.Errorf("uncordoning node %s: %w", n.name, err)
		}
		if uncordoned {
			log.Info("Uncordoned upgraded control plane node", "machine", n.name)
			statusPatch.SetCondition(upgradingCondition(reasonUpgradingControlPlane, "Uncordoned control plane node "+n.name+" after upgrading it"))
			return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
		}
	}

	// no more machines to upgrade; done
	if len(pending) == 0 {
		return true, ctrl.Result{}, nil
	}

	// TODO: require a recent completed EtcdBackup of the cluster before
	// upgrading control planes, once a controller takes etcd backups.

	// if we have more than one machine left to upgrade, ensure we do the leader last
	target := pending[0]
	if len(pending) > 1 {
		leader, err := r.Talos.EtcdLeader(ctx, talosconfig, ips)
		if e, ok := errors.AsType[*RetryError](err); ok {
			statusPatch.SetCondition(upgradingCondition(reasonNodeUnreachable, e.Message))
			return false, ctrl.Result{RequeueAfter: e.RetryAfter}, nil
		}
		if e, ok := errors.AsType[*RejectedError](err); ok {
			statusPatch.SetCondition(fatalCondition(e.Message))
			return false, ctrl.Result{}, reconcile.TerminalError(e)
		}
		if err != nil {
			statusPatch.SetCondition(upgradingCondition(reasonTransientError, "Could not find the etcd leader"))
			return false, ctrl.Result{}, fmt.Errorf("finding etcd leader: %w", err)
		}
		if target.ip == leader {
			target = pending[1]
		}
	}

	res, err := r.upgradeControlPlane(ctx, statusPatch, talosconfig, kubeconfig, target, talosVersion)
	return false, res, err
}

// upgradeControlPlane takes one control plane node through drain, install, and
// reboot. A pass that drains with pods left stops there and checks again later.
func (r *KubernetesClusterReconciler) upgradeControlPlane(ctx context.Context, statusPatch *kcStatusPatch, talosconfig, kubeconfig []byte, target controlPlaneNode, talosVersion string) (ctrl.Result, error) {
	log := logr.FromContextAsSlogLogger(ctx)

	// The Kubernetes Node is named after its Machine, as in v1.
	drained, err := r.Workload.Drain(ctx, kubeconfig, target.name)
	if e, ok := errors.AsType[*RetryError](err); ok {
		statusPatch.SetCondition(upgradingCondition(reasonWorkloadUnreachable, e.Message))
		return ctrl.Result{RequeueAfter: e.RetryAfter}, nil
	}
	if e, ok := errors.AsType[*RejectedError](err); ok {
		statusPatch.SetCondition(fatalCondition(e.Message))
		return ctrl.Result{}, reconcile.TerminalError(e)
	}
	if err != nil {
		statusPatch.SetCondition(upgradingCondition(reasonTransientError, "Could not drain control plane node "+target.name))
		return ctrl.Result{}, fmt.Errorf("draining node %s: %w", target.name, err)
	}
	if !drained {
		statusPatch.SetCondition(upgradingCondition(reasonDrainingNode, "Draining control plane node "+target.name+" before upgrading it"))
		return ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
	}

	// TODO: is this really blocking?
	err = r.Talos.Upgrade(ctx, talosconfig, target.ip, talosVersion)
	if e, ok := errors.AsType[*RetryError](err); ok {
		statusPatch.SetCondition(upgradingCondition(reasonNodeUnreachable, e.Message))
		return ctrl.Result{RequeueAfter: e.RetryAfter}, nil
	}
	if e, ok := errors.AsType[*RejectedError](err); ok {
		statusPatch.SetCondition(fatalCondition(e.Message))
		return ctrl.Result{}, reconcile.TerminalError(e)
	}
	if err != nil {
		statusPatch.SetCondition(upgradingCondition(reasonTransientError, "Could not install Talos on control plane node "+target.name))
		return ctrl.Result{}, fmt.Errorf("upgrading talos node %s: %w", target.name, err)
	}
	log.Info("Installed Talos on control plane node", "machine", target.name, "version", talosVersion)

	// Reboot in the same pass: Talos has no state that says a new version is
	// installed, so a later pass could not tell. If the reboot fails, the next
	// pass installs again and retries it.
	// TODO: check
	err = r.Talos.Reboot(ctx, talosconfig, target.ip)
	if e, ok := errors.AsType[*RetryError](err); ok {
		statusPatch.SetCondition(upgradingCondition(reasonNodeUnreachable, e.Message))
		return ctrl.Result{RequeueAfter: e.RetryAfter}, nil
	}
	if e, ok := errors.AsType[*RejectedError](err); ok {
		statusPatch.SetCondition(fatalCondition(e.Message))
		return ctrl.Result{}, reconcile.TerminalError(e)
	}
	if err != nil {
		statusPatch.SetCondition(upgradingCondition(reasonTransientError, "Could not reboot control plane node "+target.name))
		return ctrl.Result{}, fmt.Errorf("rebooting talos node %s: %w", target.name, err)
	}

	log.Info("Rebooted control plane node into new Talos version", "machine", target.name, "version", talosVersion)
	statusPatch.SetCondition(upgradingCondition(reasonUpgradingControlPlane, "Rebooting control plane node "+target.name+" into Talos "+talosVersion))
	return ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
}

// machineIP returns the address of the machine's Talos API, or "" if it has none yet.
// TODO: decide which Machine status address to use; v1 used the first public IP.
func machineIP(m *vitistackv1alpha1.Machine) string {
	if len(m.Status.PublicIPAddresses) == 0 {
		return ""
	}
	return m.Status.PublicIPAddresses[0]
}

// upgradingCondition reports a Talos upgrade that is running or waiting.
func upgradingCondition(reason, message string) *metav1.Condition {
	return &metav1.Condition{Type: conditionTalosUpgrading, Status: metav1.ConditionTrue, Reason: reason, Message: message}
}

// fatalCondition reports that reconciling stops until the spec changes.
func fatalCondition(message string) *metav1.Condition {
	return &metav1.Condition{Type: conditionReady, Status: metav1.ConditionFalse, Reason: conditionReadyReasonError, Message: message}
}

func (r *KubernetesClusterReconciler) handleDeletion(ctx context.Context, kubernetesCluster *vitistackv1alpha1.KubernetesCluster) (ctrl.Result, error) {
	// TODO: clean up resources v2 creates (e.g. surge Machines) before removing the finalizer.
	// v1 still owns cluster teardown, so v2 only releases its own finalizer.
	if _, err := finalizers.Remove(ctx, r, kubernetesCluster, finalizerName); err != nil {
		return ctrl.Result{}, fmt.Errorf("removing finalizer from %s: %w", kubernetesCluster.Name, err)
	}
	return ctrl.Result{}, nil
}
