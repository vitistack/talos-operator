package main

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
)

// preflight reads the cluster and returns what adoption writes, or why it
// refuses. It writes nothing. Objects adoption creates that exist already
// are checked as the writes run (ensure), first in the dry run.
func (a *adopter) preflight(ctx context.Context, key client.ObjectKey) (*adoption, error) {
	cluster, err := a.readCluster(ctx, key)
	if err != nil {
		return nil, err
	}
	ad := &adoption{cluster: cluster}
	if ad.templateRef, ad.template, err = a.readTemplate(ctx); err != nil {
		return nil, err
	}
	clusterID, err := a.readControlPlanes(ctx, ad)
	if err != nil {
		return nil, err
	}
	if ad.credentials, err = a.readCredentials(ctx, cluster, clusterID); err != nil {
		return nil, err
	}
	if ad.osVersion, err = a.checkNodes(ctx, ad); err != nil {
		return nil, err
	}
	return ad, nil
}

func (a *adopter) readCluster(ctx context.Context, key client.ObjectKey) (*vitistackv1alpha3.KubernetesCluster, error) {
	var kc vitistackv1alpha3.KubernetesCluster
	if err := get(ctx, a.client, key, &kc, "KubernetesCluster "+key.String()); err != nil {
		return nil, err
	}
	if managedBy, ok := kc.Annotations[managedByAnnotation]; ok {
		if managedBy == managedByV2 {
			return nil, fmt.Errorf("KubernetesCluster %s is already managed by %s", key, managedByV2)
		}
		return nil, fmt.Errorf("KubernetesCluster %s is managed by %q", key, managedBy)
	}
	switch {
	case kc.DeletionTimestamp != nil:
		return nil, fmt.Errorf("KubernetesCluster %s is being deleted", key)
	case kc.Spec.Version == "":
		return nil, fmt.Errorf("KubernetesCluster %s has no spec.version", key)
	case kc.Spec.ClassName != "" && kc.Spec.ClassName != a.className:
		return nil, fmt.Errorf("KubernetesCluster %s has class %q; className is immutable", key, kc.Spec.ClassName)
	}
	return &kc, nil
}

// readTemplate returns the control plane template of the class.
func (a *adopter) readTemplate(
	ctx context.Context,
) (vitistackv1alpha3.ObjectReference, talosv1alpha3.TalosConfigTemplateSpec, error) {
	var none talosv1alpha3.TalosConfigTemplateSpec
	var class vitistackv1alpha3.KubernetesClusterClass
	classKey := client.ObjectKey{Name: a.className}
	if err := get(ctx, a.client, classKey, &class, "KubernetesClusterClass "+a.className); err != nil {
		return vitistackv1alpha3.ObjectReference{}, none, err
	}
	if class.DeletionTimestamp != nil {
		return vitistackv1alpha3.ObjectReference{}, none, fmt.Errorf(
			"KubernetesClusterClass %s is being deleted", a.className)
	}
	if got := class.Spec.ClusterProvider.ControllerName; got != clusterProviderName {
		return vitistackv1alpha3.ObjectReference{}, none, fmt.Errorf(
			"KubernetesClusterClass %s names cluster provider %q, not %s",
			a.className,
			got,
			clusterProviderName,
		)
	}
	if class.Spec.Bootstrap == nil || class.Spec.Bootstrap.ControlPlane == nil {
		return vitistackv1alpha3.ObjectReference{}, none, fmt.Errorf(
			"KubernetesClusterClass %s has no control plane bootstrap template",
			a.className,
		)
	}
	ref := class.Spec.Bootstrap.ControlPlane.TemplateRef
	if ref.Group != talosv1alpha3.GroupVersion.Group || ref.Kind != talosConfigTemplateKind {
		return vitistackv1alpha3.ObjectReference{}, none, fmt.Errorf(
			"KubernetesClusterClass %s control plane template %s/%s is not a TalosConfigTemplate",
			a.className,
			ref.Group,
			ref.Kind,
		)
	}
	var template talosv1alpha3.TalosConfigTemplate
	templateKey := client.ObjectKey{Name: ref.Name}
	if err := get(ctx, a.client, templateKey, &template, "TalosConfigTemplate "+ref.Name); err != nil {
		return vitistackv1alpha3.ObjectReference{}, none, err
	}
	if template.DeletionTimestamp != nil {
		return vitistackv1alpha3.ObjectReference{}, none, fmt.Errorf("TalosConfigTemplate %s is being deleted", ref.Name)
	}
	return ref, template.Spec, nil
}

// readControlPlanes finds the control plane Machines v1 created for the
// cluster and returns v1's cluster ID. No other Machine may carry that ID or
// v2's control plane labels for the cluster, so a wrong ID can't pull in
// another cluster's Machines or credentials, and v2 selects exactly the
// adopted Machines.
func (a *adopter) readControlPlanes(ctx context.Context, ad *adoption) (string, error) {
	machines, err := a.listMachines(ctx, ad.cluster.Namespace, client.MatchingLabels{v1RoleLabel: v1RoleControlPlane})
	if err != nil {
		return "", err
	}
	var ids []string
	for _, m := range machines {
		if metav1.IsControlledBy(&m, ad.cluster) {
			ad.controlPlanes = append(ad.controlPlanes, m)
			ids = append(ids, m.Labels[v1ClusterIDLabel])
		}
	}
	if len(ad.controlPlanes) == 0 {
		return "", fmt.Errorf("KubernetesCluster %s has no control plane Machines", ad.cluster.Name)
	}
	ids = slices.Compact(slices.Sorted(slices.Values(ids)))
	if len(ids) != 1 || ids[0] == "" {
		return "", fmt.Errorf(
			"control plane Machines of KubernetesCluster %s have cluster IDs %q, want one",
			ad.cluster.Name,
			ids,
		)
	}
	if err := a.checkClusterIDOwners(ctx, ad.cluster, ids[0]); err != nil {
		return "", err
	}
	if err := a.checkV2Selection(ctx, ad.cluster, ad.controlPlanes); err != nil {
		return "", err
	}
	slices.SortFunc(ad.controlPlanes, func(x, y vitistackv1alpha3.Machine) int { return cmp.Compare(x.Name, y.Name) })
	for i := range ad.controlPlanes {
		if err := checkMachine(&ad.controlPlanes[i], ad.cluster.Name); err != nil {
			return "", err
		}
	}
	return ids[0], nil
}

// checkClusterIDOwners refuses when a Machine of any role carries v1's
// cluster ID but belongs to another cluster.
func (a *adopter) checkClusterIDOwners(ctx context.Context, kc *vitistackv1alpha3.KubernetesCluster, id string) error {
	machines, err := a.listMachines(ctx, kc.Namespace, client.MatchingLabels{v1ClusterIDLabel: id})
	if err != nil {
		return err
	}
	for _, m := range machines {
		if !metav1.IsControlledBy(&m, kc) {
			return fmt.Errorf(
				"v1 Machine %s has cluster ID %s but is not controlled by KubernetesCluster %s", m.Name, id, kc.Name)
		}
	}
	return nil
}

// checkV2Selection refuses when v2 would select a Machine as a control plane
// of the cluster that is not one of controlPlanes.
func (a *adopter) checkV2Selection(
	ctx context.Context,
	kc *vitistackv1alpha3.KubernetesCluster,
	controlPlanes []vitistackv1alpha3.Machine,
) error {
	_, err := a.v2ControlPlanes(ctx, kc, controlPlanes)
	return err
}

// v2ControlPlanes returns the Machines v2 selects as control planes of kc,
// refusing one that is not among controlPlanes or that kc does not control.
func (a *adopter) v2ControlPlanes(
	ctx context.Context,
	kc *vitistackv1alpha3.KubernetesCluster,
	controlPlanes []vitistackv1alpha3.Machine,
) ([]vitistackv1alpha3.Machine, error) {
	selector := client.MatchingLabels{
		vitistackv1alpha3.ClusterLabel: kc.Name,
		vitistackv1alpha3.RoleLabel:    vitistackv1alpha3.RoleControlPlane,
	}
	machines, err := a.listMachines(ctx, kc.Namespace, selector)
	if err != nil {
		return nil, err
	}
	for _, m := range machines {
		if !metav1.IsControlledBy(&m, kc) {
			return nil, fmt.Errorf(
				"v2 would select Machine %s as a control plane of %s, but it is not controlled by it", m.Name, kc.Name)
		}
		if !slices.ContainsFunc(controlPlanes, func(cp vitistackv1alpha3.Machine) bool { return cp.UID == m.UID }) {
			return nil, fmt.Errorf(
				"v2 would select Machine %s as a control plane of %s, but it is not one of its v1 control planes",
				m.Name, kc.Name)
		}
	}
	return machines, nil
}

func (a *adopter) listMachines(
	ctx context.Context,
	namespace string,
	labels client.MatchingLabels,
) ([]vitistackv1alpha3.Machine, error) {
	var machines vitistackv1alpha3.MachineList
	if err := a.client.List(ctx, &machines, client.InNamespace(namespace), labels); err != nil {
		return nil, fmt.Errorf("listing Machines labelled %v: %w", labels, err)
	}
	return machines.Items, nil
}

// checkMachine refuses a Machine adoption can't take over as it is.
func checkMachine(m *vitistackv1alpha3.Machine, cluster string) error {
	switch {
	case m.DeletionTimestamp != nil:
		return fmt.Errorf("control plane Machine %s is being deleted", m.Name)
	case machineIP(m) == "":
		return fmt.Errorf("control plane Machine %s has no internal IP", m.Name)
	case m.Spec.Bootstrap != nil && m.Spec.Bootstrap.ConfigRef != configRef(m):
		return fmt.Errorf("control plane Machine %s already has a bootstrap config %+v", m.Name, m.Spec.Bootstrap.ConfigRef)
	}
	v2Labels := map[string]string{
		vitistackv1alpha3.ClusterLabel: cluster,
		vitistackv1alpha3.RoleLabel:    vitistackv1alpha3.RoleControlPlane,
	}
	for key, want := range v2Labels {
		if got, ok := m.Labels[key]; ok && got != want {
			return fmt.Errorf("control plane Machine %s is labelled %s=%s, want %s", m.Name, key, got, want)
		}
	}
	return nil
}

// get reads obj and names it in errors; what reads it as "not found".
func get(ctx context.Context, c client.Client, key client.ObjectKey, obj client.Object, what string) error {
	err := c.Get(ctx, key, obj)
	if apierrors.IsNotFound(err) {
		return fmt.Errorf("%s not found", what)
	}
	if err != nil {
		return fmt.Errorf("getting %s: %w", what, err)
	}
	return nil
}

// machineIP is the Machine's first internal address, where v2 reaches its
// Talos API.
func machineIP(m *vitistackv1alpha3.Machine) string {
	for _, a := range m.Status.Addresses {
		if a.Type == vitistackv1alpha3.MachineAddressInternalIP {
			return a.Address
		}
	}
	return ""
}
