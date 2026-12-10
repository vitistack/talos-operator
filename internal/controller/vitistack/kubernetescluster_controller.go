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
	"time"

	"github.com/vitistack/common/pkg/operator/finalizers/v2"
	"github.com/vitistack/common/pkg/operator/statusapply"
	vitistackv1alpha1 "github.com/vitistack/common/pkg/v1alpha1"
	vitistackv1alpha1ac "github.com/vitistack/common/pkg/v1alpha1/applyconfiguration/pkg/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	requeueStatusConflict = 1 * time.Second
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

	// Upgrade starts an in-place upgrade of the node to talosVersion and returns
	// once Talos has accepted it. Talos checks etcd health and cordons and
	// drains the node itself; progress is observed through Node.
	Upgrade(ctx context.Context, talosconfig []byte, nodeIP, talosVersion string) error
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

	Talos TalosUpgrader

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
		return r.handleDeletion(ctx, &kubernetesCluster, statusPatch)
	}

	if added, err := finalizers.Add(ctx, r, &kubernetesCluster, finalizerName); err != nil || added {
		return ctrl.Result{}, err
	}

	// TODO(user): your logic here

	// TODO: set talos version in CRD spec

	// TODO: some kind of check to see if we need to update
	// if wanted version != running version

	return ctrl.Result{}, nil
}

func (r *KubernetesClusterReconciler) handleUpdate(ctx context.Context, kubernetesCluster *vitistackv1alpha1.KubernetesCluster) (ctrl.Result, error) {
	// phase A: prereqs for updates and control-planes (in-place)
	// 0. check no update already in progress
	// 1. pick cp to update, leader goes last
	// 		x. etcd full quorum and healthy, all cps healthy/ready (TALOS HANDLES THIS)
	// 2. issue update command to talos
	// 3. requeue/recheck until updated and ready
	// 4. repeat until cps converged
	//
	// phase B: workers/node pools (surge-and-replace)
	// 0. phase A is done, cluster is healthy
	// 1. create a replacement machine with new spec, if no capacity: block and set "no capacity" condition
	// 2. boot new machine in maint mode, apply spec, join cluster, wait for ready
	// 3. cordon and drain first node to be upgraded, wait for pods to get evicted
	// 4. delete k8s node, talos node, delete machine
	// 5. repeat until workers converged
	//
	// phase A + B done:
	// set upgrading=false, ready=true

	return ctrl.Result{}, nil
}

func (r *KubernetesClusterReconciler) handleDeletion(ctx context.Context, kubernetesCluster *vitistackv1alpha1.KubernetesCluster, statusPatch *kcStatusPatch) (ctrl.Result, error) {
	// TODO(user): add deletion logic here
	return ctrl.Result{}, nil
}
