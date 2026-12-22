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

package talos

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	logr "github.com/go-logr/logr"
	"github.com/vitistack/common/pkg/operator/statusapply"
	"github.com/vitistack/common/pkg/operator/tracing"
	"github.com/vitistack/common/pkg/tracing/vititracer"
	vitistackv1alpha1 "github.com/vitistack/common/pkg/v1alpha1"
	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
	talosv1alpha3ac "github.com/vitistack/talos-operator/api/talos/v1alpha3/applyconfiguration/talos/v1alpha3"
)

const (
	// fieldOwner owns what the bootstrap provider writes. The cluster
	// provider writes status.install of the same TalosConfigs under its own.
	fieldOwner client.FieldOwner = "talos-operator.vitistack.io/bootstrap-controller"

	requeueStatusConflict = 1 * time.Second
	// requeueInputWait is how long to wait for an input that isn't there yet
	// and isn't watched.
	requeueInputWait = 15 * time.Second

	// The bootstrap data Secret holds the rendered config in value and the
	// platform it is for in format (proposal §8.2).
	bootstrapSecretSuffix = "-bootstrap"
	bootstrapValueKey     = "value"
	bootstrapFormatKey    = "format"

	conditionAccepted       = "Accepted"
	conditionBootstrapReady = "BootstrapReady"

	reasonAccepted    = "Accepted"
	reasonDataWritten = "DataWritten"
)

// TalosConfigReconciler is the Talos bootstrap provider: it renders a worker
// Machine's TalosConfig into the bootstrap data Secret the machine provider
// boots the Machine with.
type TalosConfigReconciler struct {
	client.Client
	Scheme  *runtime.Scheme
	Builder ConfigBuilder
}

// tcStatusPatch collects the TalosConfig status fields we own.
type tcStatusPatch = statusapply.Patch[*talosv1alpha3ac.TalosConfigStatusApplyConfiguration]

// +kubebuilder:rbac:groups=talos.vitistack.io,resources=talosconfigs,verbs=get;list;watch
// +kubebuilder:rbac:groups=talos.vitistack.io,resources=talosconfigs/status,verbs=get;patch
// +kubebuilder:rbac:groups=talos.vitistack.io,resources=talosconfigs/finalizers,verbs=update
// +kubebuilder:rbac:groups=talos.vitistack.io,resources=talosclusterconfigs,verbs=get;list;watch
// +kubebuilder:rbac:groups=vitistack.io,resources=machines,verbs=get;list;watch
// +kubebuilder:rbac:groups=vitistack.io,resources=kubernetesclusters,verbs=get;list;watch
// +kubebuilder:rbac:groups=vitistack.io,resources=kubernetesclusterclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups=vitistack.io,resources=networkconfigurations,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;create;patch

// Reconcile renders a worker's bootstrap data once per TalosConfig
// generation, and again if its Secret is gone. The config is rendered from the
// TalosConfig's own copy of the template, so template edits roll nothing out.
func (r *TalosConfigReconciler) Reconcile(ctx context.Context, req ctrl.Request) (res ctrl.Result, err error) {
	ctx, span := tracing.Start(ctx, "TalosConfigReconciler", req)
	// Registered first so it runs last and also records status apply errors.
	defer func() {
		_ = vititracer.SpanError(span, err)
		span.End()
	}()
	logger := logr.FromContextAsSlogLogger(ctx)

	var config talosv1alpha3.TalosConfig
	if err := r.Get(ctx, req.NamespacedName, &config); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	// TODO: render control plane configs once the cluster provider bootstraps clusters.
	if config.Spec.Role != talosv1alpha3.RoleWorker || !config.DeletionTimestamp.IsZero() {
		logger.Debug("Skipped TalosConfig", "role", config.Spec.Role, "deleting", !config.DeletionTimestamp.IsZero())
		return ctrl.Result{}, nil
	}
	current, err := r.renderedAtGeneration(ctx, &config)
	if err != nil || current {
		return ctrl.Result{}, err
	}

	owned, err := talosv1alpha3ac.ExtractTalosConfigStatus(&config, string(fieldOwner))
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("extracting status of talosconfig %s: %w", config.Name, err)
	}
	if owned.Status == nil {
		owned.Status = talosv1alpha3ac.TalosConfigStatus()
	}
	statusPatch := statusapply.For(&config, owned.Status)
	defer func() {
		if uerr := statusPatch.Apply(ctx, r.Client, fieldOwner, client.ForceOwnership); client.IgnoreNotFound(uerr) != nil {
			if apierrors.IsConflict(uerr) {
				res, err = ctrl.Result{RequeueAfter: requeueStatusConflict}, nil
				return
			}
			res, err = ctrl.Result{}, errors.Join(err, uerr)
		}
	}()

	if err := r.writeBootstrapData(ctx, &config, statusPatch); err != nil {
		return errorResult(statusPatch, config.Generation, err)
	}
	logger.Info("Wrote bootstrap data Secret", "name", config.Name+bootstrapSecretSuffix)
	return ctrl.Result{}, nil
}

// renderedAtGeneration reports whether the TalosConfig's current generation
// was already handled: rejected, or rendered into a Secret that still exists.
func (r *TalosConfigReconciler) renderedAtGeneration(ctx context.Context, config *talosv1alpha3.TalosConfig) (bool, error) {
	if config.Status.ObservedGeneration != config.Generation {
		return false, nil
	}
	if meta.IsStatusConditionFalse(config.Status.Conditions, conditionAccepted) {
		return true, nil
	}
	if config.Status.DataSecretName == "" {
		return false, nil
	}
	var secret corev1.Secret
	err := r.Get(ctx, client.ObjectKey{Namespace: config.Namespace, Name: config.Status.DataSecretName}, &secret)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("getting secret %s: %w", config.Status.DataSecretName, err)
	}
	return true, nil
}

// writeBootstrapData renders the worker's config from its inputs, writes it
// to the bootstrap data Secret, and records what was rendered.
func (r *TalosConfigReconciler) writeBootstrapData(ctx context.Context, config *talosv1alpha3.TalosConfig, statusPatch *tcStatusPatch) error {
	in, err := r.readInputs(ctx, config)
	if err != nil {
		return err
	}
	intent := machineIntent(config, in)
	image := config.Spec.Template.Image
	schematicID, err := r.Builder.SchematicID(ctx, image.Factory, config.Spec.Template.InstallerExtensions(in.machine.Spec.ClassName))
	if err != nil {
		return &stepError{
			Reason:  reasonImageFactoryUnavailable,
			Message: "Could not get the installer schematic from image factory " + image.Factory,
			Err:     fmt.Errorf("getting schematic from %s: %w", image.Factory, err),
		}
	}
	intent.InstallImage = image.Ref(schematicID, config.Spec.OSVersion)

	rendered, err := r.Builder.Render(in.secretsBundle, intent)
	if err != nil {
		return &stepError{Message: "Could not render the Talos config", Err: fmt.Errorf("rendering talosconfig %s: %w", config.Name, err)}
	}
	secretName := config.Name + bootstrapSecretSuffix
	if err := r.Apply(ctx, bootstrapDataSecret(config, secretName, rendered.Data), fieldOwner, client.ForceOwnership); err != nil {
		return &stepError{Message: "Could not write Secret " + secretName, Err: fmt.Errorf("applying secret %s: %w", secretName, err)}
	}

	statusPatch.Status().
		WithObservedGeneration(config.Generation).
		WithDataSecretName(secretName).
		WithDataFormat(image.Platform).
		WithImage(intent.InstallImage).
		WithVersions(talosv1alpha3ac.Versions().WithKubernetes(config.Spec.Version).WithOS(config.Spec.OSVersion)).
		WithRenderedContract(rendered.Contract).
		WithSchematicID(schematicID).
		WithConfigHash(fmt.Sprintf("sha256:%x", sha256.Sum256(rendered.Data)))
	statusPatch.SetCondition(&metav1.Condition{Type: conditionAccepted, Status: metav1.ConditionTrue, Reason: reasonAccepted, Message: "Rendered for Talos contract " + rendered.Contract})
	statusPatch.SetCondition(&metav1.Condition{Type: conditionBootstrapReady, Status: metav1.ConditionTrue, Reason: reasonDataWritten, Message: "Bootstrap data is in Secret " + secretName})
	return nil
}

// bootstrapDataSecret is the bootstrap data Secret, owned by the TalosConfig so
// it is deleted with it.
func bootstrapDataSecret(config *talosv1alpha3.TalosConfig, name string, data []byte) *corev1ac.SecretApplyConfiguration {
	return corev1ac.Secret(name, config.Namespace).
		WithOwnerReferences(metav1ac.OwnerReference().
			WithAPIVersion(talosv1alpha3.GroupVersion.String()).
			WithKind(talosConfigKind).
			WithName(config.Name).
			WithUID(config.UID).
			WithController(true).
			WithBlockOwnerDeletion(true)).
		WithData(map[string][]byte{
			bootstrapValueKey:  data,
			bootstrapFormatKey: []byte(config.Spec.Template.Image.Platform),
		})
}

// SetupWithManager sets up the controller with the Manager. A TalosConfig is
// reconciled when its Machine, the Machine's NetworkConfiguration, or its
// KubernetesCluster changes. The class, TalosClusterConfig and Secrets are
// polled while a TalosConfig waits for them; Secrets are not cached by the
// manager, so a deleted bootstrap Secret is noticed on the next pass.
func (r *TalosConfigReconciler) SetupWithManager(mgr ctrl.Manager) error {
	indexer := mgr.GetFieldIndexer()
	ctx := context.Background()
	if err := indexer.IndexField(ctx, &talosv1alpha3.TalosConfig{}, machineOwnerIndex, controllingMachineName); err != nil {
		return fmt.Errorf("indexing talosconfigs by machine: %w", err)
	}
	if err := indexer.IndexField(ctx, &talosv1alpha3.TalosConfig{}, clusterNameIndex, clusterName); err != nil {
		return fmt.Errorf("indexing talosconfigs by cluster: %w", err)
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&talosv1alpha3.TalosConfig{}).
		Watches(&vitistackv1alpha3.Machine{}, handler.EnqueueRequestsFromMapFunc(r.configsIndexedBy(machineOwnerIndex))).
		Watches(&vitistackv1alpha1.NetworkConfiguration{}, handler.EnqueueRequestsFromMapFunc(r.configsIndexedBy(machineOwnerIndex))).
		Watches(&vitistackv1alpha3.KubernetesCluster{}, handler.EnqueueRequestsFromMapFunc(r.configsIndexedBy(clusterNameIndex))).
		Named("talos-talosconfig").
		Complete(r)
}
