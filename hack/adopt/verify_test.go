package main

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
)

// Objects that change after the real writes, before the handover.

const v2Selector = vitistackv1alpha3.ClusterLabel + "=" + testCluster + "," +
	vitistackv1alpha3.RoleLabel + "=" + vitistackv1alpha3.RoleControlPlane

func TestAdoptRefusesControlPlaneChangedAfterRealPatch(t *testing.T) {
	t.Parallel()
	const changed = "control plane Machines of prod changed while adopting"
	const lost = "control plane Machine d-abc-ctp0 lost its v2 labels or bootstrap config"
	tests := map[string]struct {
		change  func(context.Context, client.Client, *vitistackv1alpha3.Machine) error
		wantErr string
	}{
		"same-name replacement":    {replacePatchedControlPlane, changed},
		"changed address":          {changeControlPlaneAddress, changed},
		"removed v2 cluster":       {removeLabel(vitistackv1alpha3.ClusterLabel), lost},
		"removed v2 role":          {removeLabel(vitistackv1alpha3.RoleLabel), lost},
		"cleared bootstrap config": {clearBootstrap, lost},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := newV1Cluster()
			a, cl := newAdopter(t, c.objects()...)
			ctx := testCtx(t)
			a.client = interceptor.NewClient(cl.(client.WithWatch), afterPatch(func(obj client.Object, persisted bool) {
				machine, ok := obj.(*vitistackv1alpha3.Machine)
				if ok && machine.Name == c.machines[0].Name && persisted {
					if err := tt.change(ctx, cl, machine); err != nil {
						t.Fatal(err)
					}
				}
			}))
			err := a.adopt(ctx, clusterKey)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("adopt() error = %v, want %q", err, tt.wantErr)
			}
			assertNotHandedOver(t, cl)
		})
	}
}

func replacePatchedControlPlane(ctx context.Context, cl client.Client, machine *vitistackv1alpha3.Machine) error {
	if err := cl.Delete(ctx, machine); err != nil {
		return err
	}
	replacement := machine.DeepCopy()
	replacement.UID = "replacement-uid"
	replacement.ResourceVersion = ""
	return cl.Create(ctx, replacement)
}

func removeLabel(key string) func(context.Context, client.Client, *vitistackv1alpha3.Machine) error {
	return func(ctx context.Context, cl client.Client, machine *vitistackv1alpha3.Machine) error {
		delete(machine.Labels, key)
		return cl.Update(ctx, machine)
	}
}

// clearBootstrap does what the Machine CRD forbids, to show adoption does
// not rely on it.
func clearBootstrap(ctx context.Context, cl client.Client, machine *vitistackv1alpha3.Machine) error {
	machine.Spec.Bootstrap = nil
	return cl.Update(ctx, machine)
}

func changeControlPlaneAddress(ctx context.Context, cl client.Client, machine *vitistackv1alpha3.Machine) error {
	machine.Status.Addresses[0].Address = testIPs[1]
	return cl.Status().Update(ctx, machine)
}

func TestAdoptRefusesV2SecretChangedBeforeHandover(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		change  func(context.Context, client.Client, *corev1.Secret) error
		wantErr string
	}{
		"deleted": {
			func(ctx context.Context, cl client.Client, s *corev1.Secret) error { return cl.Delete(ctx, s) },
			"Secret prod-kubeconfig is missing before the handover",
		},
		"other content": {
			func(ctx context.Context, cl client.Client, s *corev1.Secret) error {
				s.Data[kubeconfigKey] = []byte("different kubeconfig")
				return cl.Update(ctx, s)
			},
			"v2 Secret prod-kubeconfig exists with other content",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := newV1Cluster()
			a, cl := newAdopter(t, c.objects()...)
			ctx := testCtx(t)
			a.client = interceptor.NewClient(cl.(client.WithWatch), afterPatch(func(obj client.Object, persisted bool) {
				if machine, ok := obj.(*vitistackv1alpha3.Machine); ok && machine.Name == c.machines[0].Name && persisted {
					changeKubeconfigSecret(t, cl, tt.change)
				}
			}))
			err := a.adopt(ctx, clusterKey)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("adopt() error = %v, want %q", err, tt.wantErr)
			}
			assertNotHandedOver(t, cl)
		})
	}
}

func changeKubeconfigSecret(
	t *testing.T, cl client.Client, change func(context.Context, client.Client, *corev1.Secret) error,
) {
	t.Helper()
	ctx := testCtx(t)
	var s corev1.Secret
	key := client.ObjectKey{Namespace: testNamespace, Name: testCluster + kubeconfigSecretSuffix}
	if err := cl.Get(ctx, key, &s); err != nil {
		t.Fatal(err)
	}
	if err := change(ctx, cl, &s); err != nil {
		t.Fatal(err)
	}
}

func TestAdoptRefusesControlPlaneMissingFromFinalV2Selection(t *testing.T) {
	t.Parallel()
	testAdoptRefusesChangeAfterFinalV1List(t, removeLabel(vitistackv1alpha3.RoleLabel))
}

func TestAdoptRefusesAddressChangedBeforeFinalV2Selection(t *testing.T) {
	t.Parallel()
	testAdoptRefusesChangeAfterFinalV1List(t, changeControlPlaneAddress)
}

func TestAdoptRefusesControlPlaneDeletingBeforeFinalV2Selection(t *testing.T) {
	t.Parallel()
	startDeletion := func(ctx context.Context, cl client.Client, machine *vitistackv1alpha3.Machine) error {
		return cl.Delete(ctx, machine)
	}
	testAdoptRefusesChangeAfterFinalV1List(t, startDeletion)
}

func testAdoptRefusesChangeAfterFinalV1List(
	t *testing.T, change func(context.Context, client.Client, *vitistackv1alpha3.Machine) error,
) {
	t.Helper()
	c := newV1Cluster()
	c.machines[0].Finalizers = []string{holdFinalizer}
	a, cl := newAdopter(t, c.objects()...)
	ctx := testCtx(t)
	realMachinePatched, changed := false, false
	funcs := afterPatch(func(obj client.Object, persisted bool) {
		if _, ok := obj.(*vitistackv1alpha3.Machine); ok && persisted {
			realMachinePatched = true
		}
	})
	funcs.List = func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if err := cl.List(ctx, list, opts...); err != nil {
			return err
		}
		var options client.ListOptions
		options.ApplyOptions(opts)
		if !realMachinePatched || changed || options.LabelSelector == nil ||
			options.LabelSelector.String() != v1RoleLabel+"="+v1RoleControlPlane {
			return nil
		}
		var machine vitistackv1alpha3.Machine
		if err := cl.Get(ctx, client.ObjectKeyFromObject(c.machines[0]), &machine); err != nil {
			t.Fatal(err)
		}
		if err := change(ctx, cl, &machine); err != nil {
			t.Fatal(err)
		}
		changed = true
		return nil
	}
	a.client = interceptor.NewClient(cl.(client.WithWatch), funcs)
	err := a.adopt(ctx, clusterKey)
	if !changed {
		t.Fatal("did not change the Machine before the final v2 list")
	}
	if err == nil {
		t.Error("adopt() succeeded after the control plane changed before the final v2 list")
	}
	assertNotHandedOver(t, cl)
}

func TestAdoptRefusesClassDeletedDuringWrites(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	a, cl := newAdopter(t, c.objects()...)
	ctx := testCtx(t)
	classDeleted := false
	a.client = interceptor.NewClient(cl.(client.WithWatch), afterPatch(func(obj client.Object, persisted bool) {
		if _, ok := obj.(*vitistackv1alpha3.Machine); ok && persisted && !classDeleted {
			if err := cl.Delete(ctx, c.class); err != nil {
				t.Fatal(err)
			}
			classDeleted = true
		}
	}))
	err := a.adopt(ctx, clusterKey)
	if !classDeleted {
		t.Fatal("did not delete the class during the real writes")
	}
	if err == nil || !strings.Contains(err.Error(), "rereading the class: KubernetesClusterClass talos not found") {
		t.Errorf("adopt() error = %v, want the deleted class refused", err)
	}
	assertNotHandedOver(t, cl)
}

func TestAdoptRefusesDeletingTemplateInputsBeforeFinalSelection(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		remove  func(context.Context, client.Client, *v1Cluster) error
		wantErr string
	}{
		"class": {
			startDeleting(&vitistackv1alpha3.KubernetesClusterClass{}, testClass),
			"KubernetesClusterClass talos is being deleted",
		},
		"template": {
			startDeleting(&talosv1alpha3.TalosConfigTemplate{}, testTemplate),
			"TalosConfigTemplate " + testTemplate + " is being deleted",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := newV1Cluster()
			a, cl := newAdopter(t, c.objects()...)
			deleting := false
			a.client = interceptor.NewClient(cl.(client.WithWatch), onKubeconfigVerification(func(ctx context.Context) {
				if err := tt.remove(ctx, cl, c); err != nil {
					t.Fatal(err)
				}
				deleting = true
			}))
			err := a.adopt(testCtx(t), clusterKey)
			if !deleting {
				t.Fatal("did not start deletion before final selection")
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("adopt() error = %v, want %q", err, tt.wantErr)
			}
			assertNotHandedOver(t, cl)
		})
	}
}

func TestAdoptRetryRefusesWritesFromChangedTemplate(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	a, cl := newAdopter(t, c.objects()...)
	ctx := testCtx(t)
	a.client = interceptor.NewClient(cl.(client.WithWatch), onKubeconfigVerification(func(ctx context.Context) {
		template := c.template.DeepCopy()
		if err := cl.Get(ctx, client.ObjectKeyFromObject(template), template); err != nil {
			t.Fatal(err)
		}
		// Change the template without changing the nodes' installer image.
		template.Spec.Network.Nameservers = []string{"192.0.2.53"}
		if err := cl.Update(ctx, template); err != nil {
			t.Fatal(err)
		}
	}))
	err := a.adopt(ctx, clusterKey)
	if err == nil || !strings.Contains(err.Error(), "control plane template of class talos changed while adopting") {
		t.Fatalf("first adopt() error = %v, want refusal for the changed template", err)
	}
	assertNotHandedOver(t, cl)

	a.client = cl
	err = a.adopt(ctx, clusterKey)
	if err == nil || !strings.Contains(err.Error(), "TalosConfig d-abc-ctp0 exists and is not the one adoption creates") {
		t.Errorf("retry adopt() error = %v, want the stale TalosConfig refused", err)
	}
	assertNotHandedOver(t, cl)
}

// onKubeconfigVerification runs change when verify reads the written
// kubeconfig Secret, before its recheck and the final Machine list.
func onKubeconfigVerification(change func(context.Context)) interceptor.Funcs {
	patched, changed := false, false
	funcs := afterPatch(func(obj client.Object, persisted bool) {
		if _, ok := obj.(*vitistackv1alpha3.Machine); ok && persisted {
			patched = true
		}
	})
	funcs.Get = func(
		ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption,
	) error {
		if _, ok := obj.(*corev1.Secret); ok && patched && !changed && key.Name == testCluster+kubeconfigSecretSuffix {
			change(ctx)
			changed = true
		}
		return cl.Get(ctx, key, obj, opts...)
	}
	return funcs
}

func TestAdoptRefusesUnexpectedFinalV2Selection(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		change  func(*vitistackv1alpha3.MachineList)
		wantErr string
	}{
		"other bootstrap config": {
			func(l *vitistackv1alpha3.MachineList) { l.Items[0].Spec.Bootstrap.ConfigRef.Name = "other" },
			"control plane Machine d-abc-ctp0 already has a bootstrap config",
		},
		"extra Machine": {
			func(l *vitistackv1alpha3.MachineList) {
				l.Items = append(l.Items, *additionalControlPlane(&l.Items[0]))
			},
			"v2 would select Machine d-abc-ctp3 as a control plane of prod, but it is not one of its v1 control planes",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := newV1Cluster()
			a, cl := newAdopter(t, c.objects()...)
			a.client = interceptor.NewClient(cl.(client.WithWatch), onFinalV2List(tt.change))
			err := a.adopt(testCtx(t), clusterKey)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("adopt() error = %v, want %q", err, tt.wantErr)
			}
			assertNotHandedOver(t, cl)
		})
	}
}

// onFinalV2List changes what the last list of v2's control plane selection
// returns: the second after the first real Machine patch, which verify's
// recheck precedes.
func onFinalV2List(change func(*vitistackv1alpha3.MachineList)) interceptor.Funcs {
	patched, lists := false, 0
	funcs := afterPatch(func(obj client.Object, persisted bool) {
		if _, ok := obj.(*vitistackv1alpha3.Machine); ok && persisted {
			patched = true
		}
	})
	funcs.List = func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if err := cl.List(ctx, list, opts...); err != nil {
			return err
		}
		var o client.ListOptions
		o.ApplyOptions(opts)
		if !patched || o.LabelSelector == nil || o.LabelSelector.String() != v2Selector {
			return nil
		}
		if lists++; lists == 2 {
			change(list.(*vitistackv1alpha3.MachineList))
		}
		return nil
	}
	return funcs
}
