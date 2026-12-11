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
	reasonRebootingNode         = "RebootingNode"
	reasonWaitingForEtcd        = "WaitingForEtcd"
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

	// ForfeitEtcdLeadership moves etcd leadership away from the node if it
	// leads, so its reboot does not force an election. It returns nil when the
	// node is not the leader or is the only member.
	ForfeitEtcdLeadership(ctx context.Context, talosconfig []byte, nodeIP string) error

	// EtcdHealth reports the etcd cluster's members and alarms as the node
	// sees them.
	EtcdHealth(ctx context.Context, talosconfig []byte, nodeIP string) (EtcdHealth, error)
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
	// NodeName is the node's hostname, which Talos registers as its
	// Kubernetes Node name.
	NodeName string
	// BootID changes every time the node boots.
	BootID string
	// TalosVersion is normalised by the implementation, e.g. "v1.14.7".
	TalosVersion string
	// Ready is true when all Talos services are healthy, etcd included on
	// control planes.
	Ready bool
}

// EtcdHealth is the etcd cluster as one control plane node sees it.
type EtcdHealth struct {
	Members []EtcdMember
	// Alarms are active etcd alarms, e.g. "NOSPACE"; empty when there are none.
	Alarms []string
}

// EtcdMember is one member of the etcd cluster.
type EtcdMember struct {
	// Hostname is the member's name, which Talos sets to the node's hostname.
	Hostname string
	// Learner is true until the member is promoted to a voting member.
	Learner bool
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
		return errorResult(statusPatch, &stepError{
			Message: "Could not read the cluster's talosconfig Secret",
			Err:     fmt.Errorf("getting secret %s: %w", key.Name, err),
		})
	}
	talosconfig, ok := secret.Data[talosconfigKey]
	if !ok {
		return errorResult(statusPatch, &stepError{
			Message: "The cluster's talosconfig Secret has no talosconfig",
			Err:     fmt.Errorf("secret %s has no %s key", key.Name, talosconfigKey),
		})
	}
	kubeconfig, ok := secret.Data[kubeconfigKey]
	if !ok {
		return errorResult(statusPatch, &stepError{
			Message: "The cluster's talosconfig Secret has no kubeconfig",
			Err:     fmt.Errorf("secret %s has no %s key", key.Name, kubeconfigKey),
		})
	}

	// upgrade control planes in place
	done, res, err := r.upgradeControlPlanes(ctx, kubernetesCluster, statusPatch, talosconfig, kubeconfig, talosVersion)
	if err != nil {
		return errorResult(statusPatch, err)
	}
	if !done {
		return res, nil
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

// controlPlaneNode is a control plane Machine, the IP its Talos API listens
// on, and the name of its Kubernetes Node.
// TODO: is cpvip the correct terminology here
type controlPlaneNode struct {
	name     string
	ip       string
	nodeName string
	bootID   string
}

// upgradeControlPlanes upgrades one control plane node at a time, in place and
// in name order. It waits until every control plane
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
		return false, ctrl.Result{}, &stepError{
			Message: "Could not list control plane machines",
			Err:     fmt.Errorf("listing control plane machines: %w", err),
		}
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
	var pending, upgraded []controlPlaneNode
	var installed, rebooted *controlPlaneNode
	for i := range machines.Items {
		m := &machines.Items[i]
		ip := machineIP(m)
		if ip == "" {
			statusPatch.SetCondition(upgradingCondition(reasonWaitingForNodes, "Waiting for control plane machine "+m.Name+" to get an IP address"))
			return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
		}

		info, err := r.Talos.Node(ctx, talosconfig, ip)
		if err != nil {
			return false, ctrl.Result{}, &stepError{
				Reason:  reasonNodeUnreachable,
				Message: "Could not read the state of control plane node " + m.Name,
				Err:     fmt.Errorf("reading talos node %s: %w", m.Name, err),
			}
		}
		// status.upgrade records an install that has not booted yet. A node
		// keeps reporting the old version as running and ready for a few
		// seconds after Reboot returns; only its boot ID tells.
		recorded, booted := false, false
		if u := kubernetesCluster.Status.Upgrade; u != nil && u.Machine == m.Name {
			switch {
			case info.BootID == u.BootID && info.State != NodeStateRunning:
				statusPatch.SetCondition(upgradingCondition(reasonRebootingNode, "Waiting for control plane node "+m.Name+" to reboot"))
				return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
			case info.BootID == u.BootID:
				// Installed but maybe not rebooted yet. Another target version
				// is installed over by treating the node as pending.
				recorded = u.TalosVersion == talosVersion
			case info.State == NodeStateRunning:
				if u.TalosVersion == talosVersion && info.TalosVersion != talosVersion {
					return false, ctrl.Result{}, &RejectedError{
						Message: "Control plane node " + m.Name + " booted Talos " + info.TalosVersion + " instead of " + talosVersion + "; Talos rolled back the upgrade",
					}
				}
				// Talos drops its fallback boot entry only once the node is
				// running and ready; until then it may still roll back.
				booted = info.Ready
				if booted && info.TalosVersion != u.TalosVersion {
					log.Warn("Talos rolled back the upgrade of control plane node", "machine", m.Name, "installed", u.TalosVersion, "running", info.TalosVersion, "target", talosVersion)
				}
			}
		}
		if info.State != NodeStateRunning || !info.Ready {
			statusPatch.SetCondition(upgradingCondition(reasonWaitingForNodes, "Waiting for control plane node "+m.Name+" to be running and ready"))
			return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
		}

		n := controlPlaneNode{name: m.Name, ip: ip, nodeName: info.NodeName, bootID: info.BootID}
		switch {
		case recorded:
			installed = &n
		case booted:
			rebooted = &n
		case info.TalosVersion == talosVersion:
			upgraded = append(upgraded, n)
		default:
			pending = append(pending, n)
		}
	}

	// The record stays until the rebooted node has its workloads back, so the
	// next node is drained only after the previous one is schedulable again.
	if rebooted != nil {
		res, err := r.finishControlPlane(ctx, statusPatch, kubeconfig, *rebooted)
		return false, res, err
	}

	// no more machines to upgrade; done
	if installed == nil && len(pending) == 0 {
		return true, ctrl.Result{}, nil
	}

	// Talos Ready already covers each node's etcd quorum. Stale members,
	// learners, and alarms only show in the cluster's view, which every node
	// must agree on.
	nodes := slices.Concat(upgraded, pending)
	if installed != nil {
		nodes = append(nodes, *installed)
	}
	for _, n := range nodes {
		health, err := r.Talos.EtcdHealth(ctx, talosconfig, n.ip)
		if err != nil {
			return false, ctrl.Result{}, &stepError{
				Reason:  reasonNodeUnreachable,
				Message: "Could not read etcd health from control plane node " + n.name,
				Err:     fmt.Errorf("reading etcd health from %s: %w", n.name, err),
			}
		}
		if problem := etcdProblem(health, nodes); problem != "" {
			statusPatch.SetCondition(upgradingCondition(reasonWaitingForEtcd, "Waiting for etcd as control plane node "+n.name+" sees it: "+problem))
			return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
		}
	}

	// Finish the node we installed before touching any other.
	if installed != nil {
		res, err := r.rebootControlPlane(ctx, statusPatch, talosconfig, *installed, talosVersion)
		return false, res, err
	}

	// TODO: require a recent completed EtcdBackup of the cluster before
	// upgrading control planes, once a controller takes etcd backups.

	// The target never depends on etcd leadership, so a pass that still sees
	// it on the old version after an install picks the same node again.
	res, err := r.upgradeControlPlane(ctx, statusPatch, talosconfig, kubeconfig, pending[0], talosVersion)
	return false, res, err
}

// etcdProblem describes why etcd as health reports it is not safe to take a
// control plane node down, or returns "" when it is: every member must be a
// voting member on one of nodes, every node a member, and no alarm raised.
func etcdProblem(health EtcdHealth, nodes []controlPlaneNode) string {
	if len(health.Alarms) > 0 {
		return "alarm " + strings.Join(health.Alarms, ", ")
	}
	names := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		names[n.nodeName] = true
	}
	for _, m := range health.Members {
		if !names[m.Hostname] {
			return "member " + m.Hostname + " is not a control plane node"
		}
		if m.Learner {
			return "member " + m.Hostname + " is a learner"
		}
	}
	if len(health.Members) != len(nodes) {
		return fmt.Sprintf("%d members for %d control plane nodes", len(health.Members), len(nodes))
	}
	return ""
}

// finishControlPlane gives a control plane node that is ready on its new boot
// its workloads back and drops the install record.
func (r *KubernetesClusterReconciler) finishControlPlane(ctx context.Context, statusPatch *kcStatusPatch, kubeconfig []byte, target controlPlaneNode) (ctrl.Result, error) {
	log := logr.FromContextAsSlogLogger(ctx)

	uncordoned, err := r.Workload.Uncordon(ctx, kubeconfig, target.nodeName)
	if err != nil {
		return ctrl.Result{}, &stepError{
			Reason:  reasonWorkloadUnreachable,
			Message: "Could not uncordon control plane node " + target.name,
			Err:     fmt.Errorf("uncordoning node %s: %w", target.nodeName, err),
		}
	}
	if uncordoned {
		log.Info("Uncordoned upgraded control plane node", "machine", target.name, "node", target.nodeName)
	}
	statusPatch.Status().Upgrade = nil
	statusPatch.SetCondition(upgradingCondition(reasonUpgradingControlPlane, "Upgraded control plane node "+target.name))
	return ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
}

// upgradeControlPlane drains one control plane node and installs talosVersion
// on it. It records the install in status.upgrade and leaves the reboot to a
// later pass, so the record is stored before the node goes down and a pass
// right after the reboot never installs again. A pass that drains with pods
// left stops there and checks again later.
func (r *KubernetesClusterReconciler) upgradeControlPlane(ctx context.Context, statusPatch *kcStatusPatch, talosconfig, kubeconfig []byte, target controlPlaneNode, talosVersion string) (ctrl.Result, error) {
	log := logr.FromContextAsSlogLogger(ctx)

	drained, err := r.Workload.Drain(ctx, kubeconfig, target.nodeName)
	if err != nil {
		return ctrl.Result{}, &stepError{
			Reason:  reasonWorkloadUnreachable,
			Message: "Could not drain control plane node " + target.name,
			Err:     fmt.Errorf("draining node %s: %w", target.nodeName, err),
		}
	}
	if !drained {
		statusPatch.SetCondition(upgradingCondition(reasonDrainingNode, "Draining control plane node "+target.name+" before upgrading it"))
		return ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
	}

	// TODO: is this really blocking?
	if err := r.Talos.Upgrade(ctx, talosconfig, target.ip, talosVersion); err != nil {
		return ctrl.Result{}, &stepError{
			Reason:  reasonNodeUnreachable,
			Message: "Could not install Talos on control plane node " + target.name,
			Err:     fmt.Errorf("upgrading talos node %s: %w", target.name, err),
		}
	}

	log.Info("Installed Talos on control plane node", "machine", target.name, "version", talosVersion)
	statusPatch.Status().WithUpgrade(vitistackv1alpha1ac.KubernetesClusterUpgradeStatus().
		WithMachine(target.name).
		WithBootID(target.bootID).
		WithTalosVersion(talosVersion))
	statusPatch.SetCondition(upgradingCondition(reasonUpgradingControlPlane, "Installed Talos "+talosVersion+" on control plane node "+target.name))
	return ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
}

// rebootControlPlane hands over etcd leadership and reboots a control plane
// node whose install is recorded in status.upgrade. Passes before the node
// leaves the running stage call it again; Talos ignores a reboot while one runs.
func (r *KubernetesClusterReconciler) rebootControlPlane(ctx context.Context, statusPatch *kcStatusPatch, talosconfig []byte, target controlPlaneNode, talosVersion string) (ctrl.Result, error) {
	log := logr.FromContextAsSlogLogger(ctx)

	// Hand over etcd leadership right before the reboot so it does not return
	// to this node in between.
	if err := r.Talos.ForfeitEtcdLeadership(ctx, talosconfig, target.ip); err != nil {
		return ctrl.Result{}, &stepError{
			Reason:  reasonNodeUnreachable,
			Message: "Could not move etcd leadership away from control plane node " + target.name,
			Err:     fmt.Errorf("forfeiting etcd leadership on %s: %w", target.name, err),
		}
	}
	if err := r.Talos.Reboot(ctx, talosconfig, target.ip); err != nil {
		return ctrl.Result{}, &stepError{
			Reason:  reasonNodeUnreachable,
			Message: "Could not reboot control plane node " + target.name,
			Err:     fmt.Errorf("rebooting talos node %s: %w", target.name, err),
		}
	}

	log.Info("Rebooted control plane node into new Talos version", "machine", target.name, "version", talosVersion)
	statusPatch.SetCondition(upgradingCondition(reasonRebootingNode, "Rebooting control plane node "+target.name+" into Talos "+talosVersion))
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

// errorResult sets the condition for an error from a reconcile step and
// returns what controller-runtime should do with it. It is the only place the
// upgrade phase checks for RetryError and RejectedError.
func errorResult(statusPatch *kcStatusPatch, err error) (ctrl.Result, error) {
	if e, ok := errors.AsType[*RejectedError](err); ok {
		statusPatch.SetCondition(fatalCondition(e.Message))
		return ctrl.Result{}, reconcile.TerminalError(err)
	}
	step, ok := errors.AsType[*stepError](err)
	if !ok {
		statusPatch.SetCondition(upgradingCondition(reasonTransientError, "Could not upgrade the cluster"))
		return ctrl.Result{}, err
	}
	if e, ok := errors.AsType[*RetryError](err); ok {
		statusPatch.SetCondition(upgradingCondition(step.Reason, e.Message))
		return ctrl.Result{RequeueAfter: e.RetryAfter}, nil
	}
	statusPatch.SetCondition(upgradingCondition(reasonTransientError, step.Message))
	return ctrl.Result{}, err
}

func (r *KubernetesClusterReconciler) handleDeletion(ctx context.Context, kubernetesCluster *vitistackv1alpha1.KubernetesCluster) (ctrl.Result, error) {
	// TODO: clean up resources v2 creates (e.g. surge Machines) before removing the finalizer.
	// v1 still owns cluster teardown, so v2 only releases its own finalizer.
	if _, err := finalizers.Remove(ctx, r, kubernetesCluster, finalizerName); err != nil {
		return ctrl.Result{}, fmt.Errorf("removing finalizer from %s: %w", kubernetesCluster.Name, err)
	}
	return ctrl.Result{}, nil
}
