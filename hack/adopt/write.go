package main

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"maps"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/go-logr/logr"

	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
)

// objectID names an object of a kind adoption creates.
type objectID struct {
	kind string
	key  client.ObjectKey
}

// pass is one run of the writes: the dry run, or the real one after it.
type pass struct {
	dryRun bool
	// existed holds the objects the dry run found in place. The real pass
	// never creates one of them, as that Create was never dry-run.
	existed map[objectID]bool
}

// write creates and patches what preflight planned, handing the cluster to v2
// last, so v2 never acts on a half adopted cluster. It verifies the cluster
// first and before the handover, and doesn't change ad, so it can run twice.
func (a *adopter) write(ctx context.Context, ad *adoption, p *pass) error {
	if err := a.recheck(ctx, ad); err != nil {
		return err
	}
	for _, want := range ad.credentials.secrets(ad.cluster) {
		if err := a.ensure(ctx, plannedSecret(want), p); err != nil {
			return err
		}
	}
	for i := range ad.controlPlanes {
		m := &ad.controlPlanes[i]
		if err := a.ensure(ctx, ad.plannedTalosConfig(m), p); err != nil {
			return err
		}
		if err := a.bootstrapMachine(ctx, m, ad.cluster.Name, p.dryRun); err != nil {
			return err
		}
	}
	if err := a.verify(ctx, ad, p); err != nil {
		return err
	}
	return a.handOver(ctx, ad.cluster, p.dryRun)
}

// ensure creates o's object unless one exists; an existing one, also one
// created by someone else meanwhile, must pass o's check.
func (a *adopter) ensure(ctx context.Context, o planned, p *pass) error {
	key := client.ObjectKeyFromObject(o.want)
	found, err := a.existing(ctx, o)
	if err != nil {
		return err
	}
	if !found {
		if p.existed[objectID{o.kind, key}] {
			return fmt.Errorf("%s %s was deleted after the dry run; run again", o.kind, key.Name)
		}
		if found, err = a.create(ctx, o, p.dryRun); err != nil || !found {
			return err
		}
	}
	if err := o.check(); err != nil {
		return err
	}
	if p.dryRun {
		p.existed[objectID{o.kind, key}] = true
	}
	a.log(ctx).Info("Exists", "kind", o.kind, "name", key.Name)
	return nil
}

// create creates o's object and reports whether one was created meanwhile
// instead, read into o.got.
func (a *adopter) create(ctx context.Context, o planned, dryRun bool) (bool, error) {
	err := a.client.Create(ctx, o.want.DeepCopyObject().(client.Object), createOptions(dryRun)...)
	if err == nil {
		a.log(ctx).Info("Created", "kind", o.kind, "name", o.want.GetName(), "dryRun", dryRun)
		return false, nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return false, fmt.Errorf("creating %s %s: %w", o.kind, o.want.GetName(), err)
	}
	found, err := a.existing(ctx, o)
	if err != nil {
		return false, err
	}
	if !found {
		return false, fmt.Errorf("%s %s was created and deleted while adopting; run again", o.kind, o.want.GetName())
	}
	return true, nil
}

// bootstrapMachine adds v2's labels to a copy of m and points it at its
// TalosConfig. The Machine's spec is immutable except for setting
// spec.bootstrap once. The optimistic lock fails the patch when m changed
// since preflight read it.
func (a *adopter) bootstrapMachine(
	ctx context.Context,
	m *vitistackv1alpha3.Machine,
	cluster string,
	dryRun bool,
) error {
	patched := m.DeepCopy()
	if patched.Labels == nil {
		patched.Labels = map[string]string{}
	}
	patched.Labels[vitistackv1alpha3.ClusterLabel] = cluster
	patched.Labels[vitistackv1alpha3.RoleLabel] = vitistackv1alpha3.RoleControlPlane
	patched.Spec.Bootstrap = &vitistackv1alpha3.Bootstrap{ConfigRef: configRef(m)}
	patch := client.MergeFromWithOptions(m, client.MergeFromWithOptimisticLock{})
	if err := a.client.Patch(ctx, patched, patch, patchOptions(dryRun)...); err != nil {
		return fmt.Errorf("patching Machine %s: %w", m.Name, err)
	}
	a.log(ctx).Info("Patched", "kind", "Machine", "name", m.Name, "dryRun", dryRun)
	return nil
}

// handOver sets the class and the annotation that hands the cluster to v2.
func (a *adopter) handOver(ctx context.Context, kc *vitistackv1alpha3.KubernetesCluster, dryRun bool) error {
	patched := kc.DeepCopy()
	if patched.Annotations == nil {
		patched.Annotations = map[string]string{}
	}
	patched.Annotations[managedByAnnotation] = managedByV2
	patched.Spec.ClassName = a.className
	patch := client.MergeFromWithOptions(kc, client.MergeFromWithOptimisticLock{})
	if err := a.client.Patch(ctx, patched, patch, patchOptions(dryRun)...); err != nil {
		return fmt.Errorf("handing KubernetesCluster %s to v2: %w", kc.Name, err)
	}
	a.log(ctx).Info("Handed over", "kind", "KubernetesCluster", "name", kc.Name, "dryRun", dryRun)
	return nil
}

func createOptions(dryRun bool) []client.CreateOption {
	if dryRun {
		return []client.CreateOption{client.DryRunAll}
	}
	return nil
}

func patchOptions(dryRun bool) []client.PatchOption {
	if dryRun {
		return []client.PatchOption{client.DryRunAll}
	}
	return nil
}

func (a *adopter) log(ctx context.Context) *slog.Logger {
	return logr.FromContextAsSlogLogger(ctx)
}

// secrets are v2's Secrets for the credentials, owned by the cluster
// (ADR 0021).
func (c credentials) secrets(kc *vitistackv1alpha3.KubernetesCluster) []*corev1.Secret {
	owner := []metav1.OwnerReference{
		*metav1.NewControllerRef(kc, vitistackv1alpha3.GroupVersion.WithKind("KubernetesCluster")),
	}
	return []*corev1.Secret{
		{
			Name:            kc.Name + talosSecretsSuffix,
			Namespace:       kc.Namespace,
			OwnerReferences: owner,
			Data:            map[string][]byte{talosconfigKey: c.talosconfig, secretsBundleKey: c.secretsBundle},
		},
		{
			Name:            kc.Name + kubeconfigSecretSuffix,
			Namespace:       kc.Namespace,
			OwnerReferences: owner,
			Data:            map[string][]byte{kubeconfigKey: c.kubeconfig},
		},
	}
}

// talosConfig is the control plane TalosConfig of m: the running version and
// a copy of the class's template, owned by m.
func (ad *adoption) talosConfig(m *vitistackv1alpha3.Machine) *talosv1alpha3.TalosConfig {
	return &talosv1alpha3.TalosConfig{
		Name:      m.Name,
		Namespace: m.Namespace,
		OwnerReferences: []metav1.OwnerReference{
			*metav1.NewControllerRef(m, vitistackv1alpha3.GroupVersion.WithKind("Machine")),
		},
		Spec: talosv1alpha3.TalosConfigSpec{
			ClusterName: ad.cluster.Name,
			Role:        talosv1alpha3.RoleControlPlane,
			Version:     ad.cluster.Spec.Version,
			OSVersion:   ad.osVersion,
			TemplateRef: &talosv1alpha3.TemplateReference{
				Group: ad.templateRef.Group,
				Kind:  ad.templateRef.Kind,
				Name:  ad.templateRef.Name,
			},
			Template: *ad.template.DeepCopy(),
		},
	}
}

// configRef is the bootstrap reference from m to its TalosConfig.
func configRef(m *vitistackv1alpha3.Machine) vitistackv1alpha3.ObjectReference {
	return vitistackv1alpha3.ObjectReference{
		Group: talosv1alpha3.GroupVersion.Group,
		Kind:  talosConfigKind,
		Name:  m.Name,
	}
}

func sameData(x, y map[string][]byte) bool {
	return maps.EqualFunc(x, y, bytes.Equal)
}

func sameSpec(x, y talosv1alpha3.TalosConfigSpec) bool {
	return equality.Semantic.DeepEqual(x, y)
}
