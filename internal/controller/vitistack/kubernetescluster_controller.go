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
	"fmt"
	"time"

	logr "github.com/go-logr/logr"
	"github.com/vitistack/common/pkg/operator/finalizers/v2"
	"github.com/vitistack/common/pkg/operator/statusapply"
	"github.com/vitistack/common/pkg/operator/tracing"
	"github.com/vitistack/common/pkg/tracing/vititracer"
	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"
	vitistackv1alpha3ac "github.com/vitistack/common/pkg/v1alpha3/applyconfiguration/pkg/v1alpha3"
	"github.com/vitistack/talos-operator/internal/controller/outcome"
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

	// clusterProviderName is the controllerName a KubernetesClusterClass
	// names to have this operator reconcile its clusters.
	clusterProviderName = "talos.vitistack.io/cluster"

	// managedByAnnotation set to managedByV2 on a KubernetesCluster hands the
	// cluster to this operator (ADR 0016).
	managedByAnnotation = "vitistack.io/managed-by"
	managedByV2         = "talos-operator-v2"

	// The cluster's credentials Secrets are named after the KubernetesCluster
	// (ADR 0021).
	talosSecretsSuffix     = "-talos-secrets"
	talosconfigKey         = "talosconfig"
	kubeconfigSecretSuffix = "-kubeconfig"
	kubeconfigKey          = "kubeconfig"

	conditionUpgrading = "Upgrading"
	// conditionControlPlaneUpgraded is True once every control plane runs the
	// target OS version; NodePools roll only after it (proposal §11.2).
	// Kubernetes versions are not compared until Kubernetes upgrades exist.
	// TODO: move the type to vitistack/common when the NodePool controller reads it.
	conditionControlPlaneUpgraded = "ControlPlaneUpgraded"

	reasonWaitingForCredentials = "WaitingForCredentials"
	reasonWaitingForNodes       = "WaitingForNodes"
	reasonNodeUnreachable       = "NodeUnreachable"
	reasonUpgradeCompleted      = "Completed"
	reasonUpToDate              = "UpToDate"
	reasonPending               = "Pending"
)

// upgradingCondition reports an OS upgrade that is running or waiting.
func upgradingCondition(reason, message string) *metav1.Condition {
	return &metav1.Condition{Type: conditionUpgrading, Status: metav1.ConditionTrue, Reason: reason, Message: message}
}

// controlPlaneUpgradedCondition reports whether every control plane is
// verified on the target OS version.
func controlPlaneUpgradedCondition(status metav1.ConditionStatus, reason, message string) *metav1.Condition {
	return &metav1.Condition{Type: conditionControlPlaneUpgraded, Status: status, Reason: reason, Message: message}
}

// KubernetesClusterReconciler reconciles a KubernetesCluster object
type KubernetesClusterReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	Talos        TalosUpgrader
	Workload     WorkloadClient
	ImageFactory ImageFactory

	// Config for poll interval
	Config ControllerConfig
}

// kcStatusPatch collects the status fields of a KubernetesCluster for patching. It is a type alias to avoid repeating the long type name.
type kcStatusPatch = statusapply.Patch[*vitistackv1alpha3ac.KubernetesClusterStatusApplyConfiguration]

// SetupWithManager sets up the controller with the Manager.
func (r *KubernetesClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&vitistackv1alpha3.KubernetesCluster{}).
		Named("kubernetescluster").
		Complete(r)
}

// +kubebuilder:rbac:groups=vitistack.io,resources=kubernetesclusters,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=vitistack.io,resources=kubernetesclusters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=vitistack.io,resources=kubernetesclusters/finalizers,verbs=update
// +kubebuilder:rbac:groups=vitistack.io,resources=kubernetesclusterclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups=vitistack.io,resources=machines,verbs=get;list;watch
// +kubebuilder:rbac:groups=talos.vitistack.io,resources=talosconfigs,verbs=get;list;watch
// +kubebuilder:rbac:groups=talos.vitistack.io,resources=talosconfigs/status,verbs=get;patch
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

	var kubernetesCluster vitistackv1alpha3.KubernetesCluster
	if err := r.Get(ctx, req.NamespacedName, &kubernetesCluster); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	ours, err := r.managesCluster(ctx, &kubernetesCluster)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !ours {
		// The cluster is not, or no longer, ours: another provider's class, a
		// missing class, or the annotation taken away to hand it back to v1.
		// Release our finalizer so deleting the cluster does not hang on v2.
		if _, err := finalizers.Remove(ctx, r, &kubernetesCluster, finalizerName); err != nil {
			return ctrl.Result{}, fmt.Errorf("removing finalizer from %s: %w", kubernetesCluster.Name, err)
		}
		logger.Debug("Skipped KubernetesCluster not managed by v2")
		return ctrl.Result{}, nil
	}

	statusPatch, err := vitistackv1alpha3ac.KubernetesClusterStatusUpdater(&kubernetesCluster, string(StatusFieldOwner))
	if err != nil {
		return ctrl.Result{}, err
	}
	defer func() {
		if uerr := statusPatch.Apply(ctx, r.Client, StatusFieldOwner, client.ForceOwnership); client.IgnoreNotFound(uerr) != nil {
			res, err = statusApplyFailed(err, uerr)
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

	if halted(ctx, &kubernetesCluster, statusPatch) {
		return ctrl.Result{}, nil
	}

	// TODO: temporary check
	targetVersion := kubernetesCluster.Spec.OSVersion
	if targetVersion == "" {
		return ctrl.Result{}, nil
	}
	return r.ensureOSVersion(ctx, &kubernetesCluster, statusPatch, targetVersion)
}

// statusApplyFailed returns the result of a pass that returned err and whose
// deferred status apply then failed with uerr.
func statusApplyFailed(err, uerr error) (ctrl.Result, error) {
	if apierrors.IsConflict(uerr) {
		return ctrl.Result{RequeueAfter: requeueStatusConflict}, nil
	}
	if err == nil {
		return ctrl.Result{}, uerr
	}
	// %v keeps a terminal err's text but not its type: the pass must be
	// retried until its condition is written.
	return ctrl.Result{}, fmt.Errorf("%v; %w", err, uerr)
}

// halted reports whether the pass leaves the cluster alone: it is paused, or
// Talos refused the upgrade its current generation asks for. Deletion and handback
// run before this and are never halted.
func halted(ctx context.Context, kubernetesCluster *vitistackv1alpha3.KubernetesCluster, statusPatch *kcStatusPatch) bool {
	logger := logr.FromContextAsSlogLogger(ctx)
	if kubernetesCluster.Spec.Paused {
		logger.Debug("Skipped paused KubernetesCluster")
		return true
	}
	if stoppedByRefusal(statusPatch, kubernetesCluster.Generation) {
		logger.Debug("Skipped KubernetesCluster whose upgrade was refused at this generation")
		return true
	}
	return false
}

// managesCluster reports whether v2 acts on the cluster: it is annotated as
// managed by v2 and its class names this operator. The annotation is checked
// first so a cluster handed back to v1 is released even while its class
// cannot be read.
func (r *KubernetesClusterReconciler) managesCluster(ctx context.Context, kubernetesCluster *vitistackv1alpha3.KubernetesCluster) (bool, error) {
	// TODO: remove the annotation check once v1 is trimmed or retired (ADR 0016).
	if kubernetesCluster.Annotations[managedByAnnotation] != managedByV2 {
		return false, nil
	}
	return r.servesCluster(ctx, kubernetesCluster)
}

// servesCluster reports whether the cluster's KubernetesClusterClass names
// this operator as its cluster provider. A cluster whose class does not exist
// is not served.
func (r *KubernetesClusterReconciler) servesCluster(ctx context.Context, kubernetesCluster *vitistackv1alpha3.KubernetesCluster) (bool, error) {
	className := kubernetesCluster.Spec.ClassName
	if className == "" {
		logr.FromContextAsSlogLogger(ctx).Debug("Skipped KubernetesCluster without a class")
		return false, nil
	}
	var class vitistackv1alpha3.KubernetesClusterClass
	err := r.Get(ctx, client.ObjectKey{Name: className}, &class)
	if apierrors.IsNotFound(err) {
		logr.FromContextAsSlogLogger(ctx).Debug("Skipped KubernetesCluster whose KubernetesClusterClass does not exist", "class", className)
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("getting kubernetesclusterclass %s: %w", className, err)
	}
	return class.Spec.ClusterProvider.ControllerName == clusterProviderName, nil
}

// ensureOSVersion rolls the control planes to targetVersion in place. Workers
// are left to the NodePool controller.
func (r *KubernetesClusterReconciler) ensureOSVersion(ctx context.Context, kubernetesCluster *vitistackv1alpha3.KubernetesCluster, statusPatch *kcStatusPatch, targetVersion string) (ctrl.Result, error) {
	// Only a pass that verifies every control plane sets it True again.
	statusPatch.SetCondition(controlPlaneUpgradedCondition(metav1.ConditionFalse, reasonPending,
		"Control planes are not verified on Talos "+targetVersion))
	creds, err := r.readCredentials(ctx, kubernetesCluster)
	if err != nil {
		return errorResult(statusPatch, err)
	}

	done, res, err := r.ensureControlPlaneOSVersion(ctx, kubernetesCluster, statusPatch, creds, targetVersion)
	if err != nil {
		return errorResult(statusPatch, err)
	}
	if !done {
		return res, nil
	}

	logr.FromContextAsSlogLogger(ctx).Debug("Upgraded control planes", "targetVersion", targetVersion)
	statusPatch.SetCondition(&metav1.Condition{
		Type:    conditionUpgrading,
		Status:  metav1.ConditionFalse,
		Reason:  reasonUpgradeCompleted,
		Message: "All control plane nodes run Talos " + targetVersion,
	})
	statusPatch.SetCondition(controlPlaneUpgradedCondition(metav1.ConditionTrue, reasonUpToDate,
		"All control planes run Talos "+targetVersion))
	return ctrl.Result{}, nil
}

// readCredentials reads the cluster's talosconfig, for the Talos API, and
// kubeconfig, for cordon and drain, from their Secrets.
func (r *KubernetesClusterReconciler) readCredentials(ctx context.Context, kubernetesCluster *vitistackv1alpha3.KubernetesCluster) (credentials, error) {
	talosconfig, err := r.secretValue(ctx, kubernetesCluster.Namespace, kubernetesCluster.Name+talosSecretsSuffix, talosconfigKey)
	if err != nil {
		return credentials{}, err
	}
	kubeconfig, err := r.secretValue(ctx, kubernetesCluster.Namespace, kubernetesCluster.Name+kubeconfigSecretSuffix, kubeconfigKey)
	if err != nil {
		return credentials{}, err
	}
	return credentials{talosconfig: talosconfig, kubeconfig: kubeconfig}, nil
}

// secretValue returns one key of a Secret. A Secret that does not exist yet
// is waited for.
func (r *KubernetesClusterReconciler) secretValue(ctx context.Context, namespace, name, key string) ([]byte, error) {
	var secret corev1.Secret
	err := r.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &secret)
	if apierrors.IsNotFound(err) {
		return nil, &stepError{
			Reason: reasonWaitingForCredentials,
			Err:    &outcome.RetryError{Message: "Waiting for Secret " + name, RetryAfter: requeueUpgradeWait, Err: err},
		}
	}
	if err != nil {
		return nil, &stepError{
			Message: "Could not read Secret " + name,
			Err:     fmt.Errorf("getting secret %s: %w", name, err),
		}
	}
	value, ok := secret.Data[key]
	if !ok {
		return nil, &stepError{
			Message: "Secret " + name + " has no " + key,
			Err:     fmt.Errorf("secret %s has no %s key", name, key),
		}
	}
	return value, nil
}

// machineIP returns the machine's first internal address, where its Talos API
// listens, or "" if it has none yet.
func machineIP(m *vitistackv1alpha3.Machine) string {
	for _, a := range m.Status.Addresses {
		if a.Type == vitistackv1alpha3.MachineAddressInternalIP {
			return a.Address
		}
	}
	return ""
}

func (r *KubernetesClusterReconciler) handleDeletion(ctx context.Context, kubernetesCluster *vitistackv1alpha3.KubernetesCluster) (ctrl.Result, error) {
	// v1 still owns cluster teardown, so v2 only releases its own finalizer.
	if _, err := finalizers.Remove(ctx, r, kubernetesCluster, finalizerName); err != nil {
		return ctrl.Result{}, fmt.Errorf("removing finalizer from %s: %w", kubernetesCluster.Name, err)
	}
	return ctrl.Result{}, nil
}
