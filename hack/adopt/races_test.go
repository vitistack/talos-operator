package main

import (
	"context"
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
)

// Objects that change between preflight and the writes.

func TestAdoptRefusesCredentialsCreatedAfterPreflight(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	a, cl := newAdopter(t, c.objects()...)
	ctx := testCtx(t)
	a.client = interceptor.NewClient(cl.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			secret, ok := obj.(*corev1.Secret)
			if ok && secret.Name == testCluster+kubeconfigSecretSuffix && !isDryRun(opts) {
				replacement := secret.DeepCopy()
				replacement.Data[kubeconfigKey] = []byte("different kubeconfig")
				if err := cl.Create(ctx, replacement); err != nil {
					return err
				}
			}
			return cl.Create(ctx, obj, opts...)
		},
	})
	err := a.adopt(ctx, clusterKey)
	if err == nil || !strings.Contains(err.Error(), "v2 Secret prod-kubeconfig exists with other content") {
		t.Errorf("adopt() error = %v, want the different Secret refused", err)
	}
	assertUnchanged(t, cl, c)
}

// isDryRun reports whether opts make a Create a dry run, so a test can race
// the write that lands rather than its dry run.
func isDryRun(opts []client.CreateOption) bool {
	var o client.CreateOptions
	o.ApplyOptions(opts)
	return len(o.DryRun) > 0
}

func isDryRunPatch(opts []client.PatchOption) bool {
	var o client.PatchOptions
	o.ApplyOptions(opts)
	return len(o.DryRun) > 0
}

// afterPatch runs change after an accepted patch, reporting whether it was persisted.
func afterPatch(change func(client.Object, bool)) interceptor.Funcs {
	return interceptor.Funcs{
		Patch: func(
			ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption,
		) error {
			if err := cl.Patch(ctx, obj, patch, opts...); err != nil {
				return err
			}
			change(obj, !isDryRunPatch(opts))
			return nil
		},
	}
}

func TestAdoptRefusesInstallRecordAddedAfterEnsure(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	c.cluster.Spec.OSVersion = testVersion
	a, cl := newAdopter(t, c.objects()...)
	ctx := testCtx(t)
	a.client = interceptor.NewClient(cl.(client.WithWatch), interceptor.Funcs{
		Patch: func(
			ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption,
		) error {
			machine, ok := obj.(*vitistackv1alpha3.Machine)
			if ok && machine.Name == c.machines[0].Name && !isDryRunPatch(opts) {
				var config talosv1alpha3.TalosConfig
				if err := cl.Get(ctx, client.ObjectKeyFromObject(machine), &config); err != nil {
					t.Fatal(err)
				}
				node := a.talos.(*fakeTalos).nodes[testIPs[0]]
				config.Status.Install = &talosv1alpha3.InstallStatus{OSVersion: node.OSVersion, BootID: node.BootID}
				if err := cl.Status().Update(ctx, &config); err != nil {
					t.Fatal(err)
				}
			}
			return cl.Patch(ctx, obj, patch, opts...)
		},
	})
	if err := a.adopt(ctx, clusterKey); err == nil {
		t.Error("adopt() succeeded after an install record was added")
	}
	assertNotHandedOver(t, cl)
}

func additionalControlPlane(machine *vitistackv1alpha3.Machine) *vitistackv1alpha3.Machine {
	added := machine.DeepCopy()
	added.Name, added.UID = "d-abc-ctp3", "new-control-plane-uid"
	added.ResourceVersion = ""
	return added
}

func TestAdoptRefusesNewControlPlaneAlreadyVisibleToV2(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	a, cl := newAdopter(t, c.objects()...)
	ctx := testCtx(t)
	realMachinePatched := false
	addedControlPlane := false
	funcs := afterPatch(func(obj client.Object, persisted bool) {
		if _, ok := obj.(*vitistackv1alpha3.Machine); ok && persisted {
			realMachinePatched = true
		}
	})
	funcs.List = func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if err := cl.List(ctx, list, opts...); err != nil {
			return err
		}
		var o client.ListOptions
		o.ApplyOptions(opts)
		if !realMachinePatched || addedControlPlane || o.LabelSelector == nil ||
			o.LabelSelector.String() != v1RoleLabel+"="+v1RoleControlPlane {
			return nil
		}
		added := additionalControlPlane(c.machines[0])
		added.Labels[vitistackv1alpha3.ClusterLabel] = testCluster
		added.Labels[vitistackv1alpha3.RoleLabel] = vitistackv1alpha3.RoleControlPlane
		if err := cl.Create(ctx, added); err != nil {
			t.Fatal(err)
		}
		addedControlPlane = true
		return nil
	}
	a.client = interceptor.NewClient(cl.(client.WithWatch), funcs)
	if err := a.adopt(ctx, clusterKey); err == nil {
		t.Error("adopt() succeeded with an unchecked control plane visible to the v2 selector")
	}
	assertNotHandedOver(t, cl)
}

func TestAdoptDoesNotCreateSecretSkippedByDryRun(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	existing := &corev1.Secret{
		Name:            testCluster + kubeconfigSecretSuffix,
		Namespace:       testNamespace,
		OwnerReferences: []metav1.OwnerReference{controllerRef(c.cluster)},
		Data:            map[string][]byte{kubeconfigKey: c.secret.Data[v1KubeconfigKey]},
	}
	c.extra = append(c.extra, existing)
	a, cl := newAdopter(t, c.objects()...)
	ctx := testCtx(t)
	dryRunCreated := false
	funcs := afterPatch(func(obj client.Object, persisted bool) {
		if _, ok := obj.(*vitistackv1alpha3.KubernetesCluster); ok && !persisted {
			if err := cl.Delete(ctx, existing); err != nil {
				t.Fatal(err)
			}
		}
	})
	funcs.Create = func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if _, ok := obj.(*corev1.Secret); ok && obj.GetName() == existing.Name {
			if isDryRun(opts) {
				dryRunCreated = true
			} else if !dryRunCreated {
				t.Error("real Create of prod-kubeconfig was not dry-run")
			}
		}
		return cl.Create(ctx, obj, opts...)
	}
	a.client = interceptor.NewClient(cl.(client.WithWatch), funcs)
	// Either refusal or a new dry run is safe; an unvalidated real Create is not.
	_ = a.adopt(ctx, clusterKey)
}

func TestAdoptTracksDryRunExistenceSeparatelyByKind(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	c.machines[0].Name = testCluster + kubeconfigSecretSuffix
	c.extra = append(c.extra, &corev1.Secret{
		Name:            c.machines[0].Name,
		Namespace:       testNamespace,
		OwnerReferences: []metav1.OwnerReference{controllerRef(c.cluster)},
		Data:            map[string][]byte{kubeconfigKey: c.secret.Data[v1KubeconfigKey]},
	})
	a, _ := newAdopter(t, c.objects()...)
	if err := a.adopt(testCtx(t), clusterKey); err != nil {
		t.Fatalf("adopt() with an existing Secret and a new TalosConfig of the same name: %v", err)
	}
}

func TestAdoptRefusesControlPlaneAddedDuringWrite(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	a, cl := newAdopter(t, c.objects()...)
	ctx := testCtx(t)
	a.client = interceptor.NewClient(cl.(client.WithWatch), interceptor.Funcs{
		Patch: func(
			ctx context.Context,
			cl client.WithWatch,
			obj client.Object,
			patch client.Patch,
			opts ...client.PatchOption,
		) error {
			if machine, ok := obj.(*vitistackv1alpha3.Machine); ok && machine.Name == c.machines[0].Name {
				added := additionalControlPlane(c.machines[0])
				if err := cl.Create(ctx, added); err != nil {
					t.Fatalf("adding a new control plane during adoption: %v", err)
				}
			}
			return cl.Patch(ctx, obj, patch, opts...)
		},
	})
	if err := a.adopt(ctx, clusterKey); err == nil {
		t.Error("adopt() succeeded after a new control plane joined during writes")
	}
	assertNotHandedOver(t, cl)
}

func TestAdoptConflictsOnChangedSnapshotObjects(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{kindMachine, kindCluster} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			c := newV1Cluster()
			a, cl := newAdopter(t, c.objects()...)
			ctx := testCtx(t)
			ad, err := a.preflight(ctx, clusterKey)
			if err != nil {
				t.Fatal(err)
			}
			var obj client.Object = ad.cluster.DeepCopy()
			if kind == kindMachine {
				obj = ad.controlPlanes[0].DeepCopy()
			}
			obj.SetAnnotations(map[string]string{"test.example/concurrent-update": "true"})
			if err := cl.Update(ctx, obj); err != nil {
				t.Fatal(err)
			}
			if err := a.write(ctx, ad, &pass{}); !apierrors.IsConflict(err) {
				t.Errorf("write() error = %v, want Conflict for changed %s", err, kind)
			}
			assertNotHandedOver(t, cl)
		})
	}
}

func TestAdoptRefusesSecretThatVanishesAfterAlreadyExists(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	a, cl := newAdopter(t, c.objects()...)
	a.client = interceptor.NewClient(cl.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if secret, ok := obj.(*corev1.Secret); ok && secret.Name == testCluster+kubeconfigSecretSuffix {
				return apierrors.NewAlreadyExists(corev1.Resource("secrets"), secret.Name)
			}
			return cl.Create(ctx, obj, opts...)
		},
	})
	err := a.adopt(testCtx(t), clusterKey)
	if err == nil || !strings.Contains(err.Error(), "Secret prod-kubeconfig was created and deleted") {
		t.Errorf("adopt() error = %v, want the Secret reported as vanished", err)
	}
	assertNothingWritten(t, cl, c)
}

func TestAdoptRefusesUnreadableV2Secret(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	a, cl := newAdopter(t, c.objects()...)
	wantErr := errors.New("cannot read Secret")
	name := testCluster + kubeconfigSecretSuffix
	a.client = interceptor.NewClient(cl.(client.WithWatch), interceptor.Funcs{
		Get: func(
			ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption,
		) error {
			if _, ok := obj.(*corev1.Secret); ok && key.Name == name {
				return wantErr
			}
			return cl.Get(ctx, key, obj, opts...)
		},
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*corev1.Secret); ok && obj.GetName() == name {
				t.Error("attempted Create after a read error")
			}
			return cl.Create(ctx, obj, opts...)
		},
	})
	if err := a.adopt(testCtx(t), clusterKey); !errors.Is(err, wantErr) {
		t.Errorf("adopt() error = %v, want %v", err, wantErr)
	}
	assertNothingWritten(t, cl, c)
}

func TestAdoptSkipsCreateForExistingMatchingSecret(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	c.extra = append(c.extra, &corev1.Secret{
		Name:            testCluster + kubeconfigSecretSuffix,
		Namespace:       testNamespace,
		OwnerReferences: []metav1.OwnerReference{controllerRef(c.cluster)},
		Data:            map[string][]byte{kubeconfigKey: c.secret.Data[v1KubeconfigKey]},
	})
	a, cl := newAdopter(t, c.objects()...)
	a.client = interceptor.NewClient(cl.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if secret, ok := obj.(*corev1.Secret); ok && secret.Name == testCluster+kubeconfigSecretSuffix {
				return errors.New("unexpected Create for an existing Secret")
			}
			return cl.Create(ctx, obj, opts...)
		},
	})
	if err := a.adopt(testCtx(t), clusterKey); err != nil {
		t.Errorf("adopt() error = %v, want nil", err)
	}
}

// assertNotHandedOver fails when the cluster was handed to v2.
func assertNotHandedOver(t *testing.T, cl client.Client) {
	t.Helper()
	var kc vitistackv1alpha3.KubernetesCluster
	if err := cl.Get(testCtx(t), clusterKey, &kc); err != nil {
		t.Fatal(err)
	}
	if got, ok := kc.Annotations[managedByAnnotation]; ok {
		t.Errorf("managed-by = %q, want unset", got)
	}
}
