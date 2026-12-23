package main

import (
	"context"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/client"

	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"
)

// recheck reads the cluster, its class, its control planes, and v1's
// credentials again, and refuses when they are not the ones preflight checked.
func (a *adopter) recheck(ctx context.Context, ad *adoption) error {
	kc, err := a.readCluster(ctx, client.ObjectKeyFromObject(ad.cluster))
	if err != nil {
		return fmt.Errorf("rereading the cluster: %w", err)
	}
	if kc.UID != ad.cluster.UID {
		return fmt.Errorf("KubernetesCluster %s was replaced while adopting; run again", ad.cluster.Name)
	}
	if !equality.Semantic.DeepEqual(kc.Spec, ad.cluster.Spec) {
		return fmt.Errorf("spec of KubernetesCluster %s changed while adopting; run again", ad.cluster.Name)
	}
	ref, template, err := a.readTemplate(ctx)
	if err != nil {
		return fmt.Errorf("rereading the class: %w", err)
	}
	if ref != ad.templateRef || !equality.Semantic.DeepEqual(template, ad.template) {
		return fmt.Errorf("control plane template of class %s changed while adopting; run again", a.className)
	}
	now := &adoption{cluster: ad.cluster}
	clusterID, err := a.readControlPlanes(ctx, now)
	if err != nil {
		return fmt.Errorf("rereading the control planes: %w", err)
	}
	if !sameMachines(now.controlPlanes, ad.controlPlanes) {
		return fmt.Errorf("control plane Machines of %s changed while adopting; run again", ad.cluster.Name)
	}
	creds, err := a.readCredentials(ctx, ad.cluster, clusterID)
	if err != nil {
		return fmt.Errorf("rereading the v1 credentials: %w", err)
	}
	if !creds.equal(ad.credentials) {
		return fmt.Errorf("v1 credentials of %s changed while adopting; run again", ad.cluster.Name)
	}
	return nil
}

// verify refuses the handover when the cluster is not as adoption checked it
// or, after the real writes, any of them is no longer in place. It reads the
// written objects first, then the inputs (recheck), and last what v2 will
// select, which must be exactly the adopted control planes. These are
// separate reads, so an object can still change after it was read and before
// the handover patch; nothing can close that window.
func (a *adopter) verify(ctx context.Context, ad *adoption, p *pass) error {
	if p.dryRun {
		return a.recheck(ctx, ad)
	}
	for _, want := range ad.credentials.secrets(ad.cluster) {
		if err := a.verifyWritten(ctx, plannedSecret(want)); err != nil {
			return err
		}
	}
	for i := range ad.controlPlanes {
		if err := a.verifyWritten(ctx, ad.plannedTalosConfig(&ad.controlPlanes[i])); err != nil {
			return err
		}
	}
	if err := a.recheck(ctx, ad); err != nil {
		return err
	}
	return a.verifySelection(ctx, ad)
}

// verifyWritten refuses when o's object is missing or fails o's check.
func (a *adopter) verifyWritten(ctx context.Context, o planned) error {
	found, err := a.existing(ctx, o)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%s %s is missing before the handover; run again", o.kind, o.want.GetName())
	}
	return o.check()
}

// verifySelection refuses unless v2 selects exactly the adopted control
// planes, unchanged, each with its bootstrap config.
func (a *adopter) verifySelection(ctx context.Context, ad *adoption) error {
	selected, err := a.v2ControlPlanes(ctx, ad.cluster, ad.controlPlanes)
	if err != nil {
		return err
	}
	for i := range ad.controlPlanes {
		want := &ad.controlPlanes[i]
		j := slices.IndexFunc(selected, func(m vitistackv1alpha3.Machine) bool { return m.UID == want.UID })
		if j < 0 || selected[j].Spec.Bootstrap == nil {
			return fmt.Errorf("control plane Machine %s lost its v2 labels or bootstrap config; run again", want.Name)
		}
		if err := checkMachine(&selected[j], ad.cluster.Name); err != nil {
			return err
		}
		if machineIP(&selected[j]) != machineIP(want) {
			return fmt.Errorf("control plane Machine %s changed its address while adopting; run again", want.Name)
		}
	}
	return nil
}

// sameMachines reports whether x and y are the same Machines at the same
// addresses, in the same order.
func sameMachines(x, y []vitistackv1alpha3.Machine) bool {
	if len(x) != len(y) {
		return false
	}
	for i := range x {
		if x[i].Name != y[i].Name || x[i].UID != y[i].UID || machineIP(&x[i]) != machineIP(&y[i]) {
			return false
		}
	}
	return true
}
