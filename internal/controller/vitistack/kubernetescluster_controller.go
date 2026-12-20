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
	"io"
	"time"

	logr "github.com/go-logr/logr"
	"github.com/vitistack/common/pkg/operator/finalizers/v2"
	"github.com/vitistack/common/pkg/operator/statusapply"
	"github.com/vitistack/common/pkg/operator/tracing"
	"github.com/vitistack/common/pkg/tracing/vititracer"
	vitistackv1alpha1 "github.com/vitistack/common/pkg/v1alpha1"
	vitistackv1alpha1ac "github.com/vitistack/common/pkg/v1alpha1/applyconfiguration/pkg/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	requeueStatusConflict = 1 * time.Second
	// requeueUpgradeWait is how long to wait before looking at nodes again
	// while an upgrade runs or nodes are not ready for one.
	requeueUpgradeWait = 15 * time.Second
)

const (
	finalizerName                      = "talos-operator.vitistack.io/talos-provisioning-finalizer"
	StatusFieldOwner client.FieldOwner = "talos-operator.vitistack.io/talos-provisioning-controller"

	controlPlaneRole = "control-plane"
	workerRole       = "worker"
	// managedByV2 on a KubernetesCluster's managed-by annotation hands the
	// cluster to this operator (ADR 0016).
	managedByV2    = "talos-operator-v2"
	talosconfigKey = "talosconfig"
	// kubeconfigKey is the workload cluster's kubeconfig in the same Secret,
	// under the key v1 writes.
	kubeconfigKey = "kube.config"

	conditionTalosUpgrading = "TalosUpgrading"

	reasonWaitingForCredentials = "WaitingForCredentials"
	reasonWaitingForNodes       = "WaitingForNodes"
	reasonNodeUnreachable       = "NodeUnreachable"
	reasonUpgradeCompleted      = "Completed"
)

// upgradingCondition reports a Talos upgrade that is running or waiting.
func upgradingCondition(reason, message string) *metav1.Condition {
	return &metav1.Condition{Type: conditionTalosUpgrading, Status: metav1.ConditionTrue, Reason: reason, Message: message}
}

// KubernetesClusterReconciler reconciles a KubernetesCluster object
type KubernetesClusterReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	Talos    TalosUpgrader
	Workload WorkloadClient
	// Rand supplies the random suffix of surge Machine names.
	Rand io.Reader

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
// +kubebuilder:rbac:groups=vitistack.io,resources=machines,verbs=get;list;watch;create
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
	ctx, span := tracing.Start(ctx, "KubernetesClusterReconciler", req)
	// Registered first so it runs last and also records status apply errors.
	defer func() {
		_ = vititracer.SpanError(span, err)
		span.End()
	}()
	logger := logr.FromContextAsSlogLogger(ctx)

	var kubernetesCluster vitistackv1alpha1.KubernetesCluster
	if err := r.Get(ctx, req.NamespacedName, &kubernetesCluster); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// TODO: better variable for "talos"
	if kubernetesCluster.Spec.Cluster.Provider != "talos" {
		return ctrl.Result{}, nil
	}

	// TODO: remove this restriction once v1 is trimmed or retired (ADR 0016).
	if kubernetesCluster.Annotations[vitistackv1alpha1.ManagedByAnnotation] != managedByV2 {
		// Taking the annotation away hands the cluster back to v1; release our
		// finalizer so deleting the cluster does not hang on v2.
		if _, err := finalizers.Remove(ctx, r, &kubernetesCluster, finalizerName); err != nil {
			return ctrl.Result{}, fmt.Errorf("removing finalizer from %s: %w", kubernetesCluster.Name, err)
		}
		logger.Debug("Skipped KubernetesCluster not managed by v2")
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

	// TODO: temporary check
	targetVersion := kubernetesCluster.Spec.Cluster.OSVersion
	if targetVersion == "" {
		return ctrl.Result{}, nil
	}
	return r.ensureOSVersion(ctx, &kubernetesCluster, statusPatch, targetVersion)
}

// ensureOSVersion rolls the cluster to targetVersion: control planes in place
// first, then workers.
func (r *KubernetesClusterReconciler) ensureOSVersion(ctx context.Context, kubernetesCluster *vitistackv1alpha1.KubernetesCluster, statusPatch *kcStatusPatch, targetVersion string) (ctrl.Result, error) {
	log := logr.FromContextAsSlogLogger(ctx)
	// get talosconfig from secret for communication with the talos cluster (upgrade, etc)
	// get kubeconfig from secret for communication with the k8s cluster (cordon/drain/uncordon)
	// TODO: change to clusterid-credentials when phasing out v1
	var secret corev1.Secret
	key := client.ObjectKey{Namespace: kubernetesCluster.Namespace, Name: r.Config.SecretPrefix + kubernetesCluster.Spec.Cluster.ClusterId}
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

	done, res, err := r.ensureControlPlaneOSVersion(ctx, kubernetesCluster, statusPatch, credentials{talosconfig: talosconfig, kubeconfig: kubeconfig}, targetVersion)
	if err != nil {
		return errorResult(statusPatch, err)
	}
	if !done {
		return res, nil
	}

	done, res, err = r.ensureWorkerOSVersion(ctx, kubernetesCluster, statusPatch, talosconfig, targetVersion)
	if err != nil {
		return errorResult(statusPatch, err)
	}
	if !done {
		return res, nil
	}

	log.Debug("finished upgrading cluster", "targetVersion", targetVersion)
	statusPatch.SetCondition(&metav1.Condition{
		Type:    conditionTalosUpgrading,
		Status:  metav1.ConditionFalse,
		Reason:  reasonUpgradeCompleted,
		Message: "All nodes run Talos " + targetVersion,
	})
	return ctrl.Result{}, nil
}

// machineIP returns the address of the machine's Talos API, or "" if it has none yet.
// TODO: decide which Machine status address to use; v1 used the first public IP.
func machineIP(m *vitistackv1alpha1.Machine) string {
	if len(m.Status.PublicIPAddresses) == 0 {
		return ""
	}
	return m.Status.PublicIPAddresses[0]
}

func (r *KubernetesClusterReconciler) handleDeletion(ctx context.Context, kubernetesCluster *vitistackv1alpha1.KubernetesCluster) (ctrl.Result, error) {
	// TODO: clean up resources v2 creates (e.g. surge Machines) before removing the finalizer.
	// v1 still owns cluster teardown, so v2 only releases its own finalizer.
	if _, err := finalizers.Remove(ctx, r, kubernetesCluster, finalizerName); err != nil {
		return ctrl.Result{}, fmt.Errorf("removing finalizer from %s: %w", kubernetesCluster.Name, err)
	}
	return ctrl.Result{}, nil
}
