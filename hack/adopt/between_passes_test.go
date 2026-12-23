package main

import (
	"context"
	"strings"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
)

// Objects that change between the dry run and the real pass. The real pass
// rechecks before its first write, so nothing is written.

// betweenPasses runs change after the dry run, before the real pass.
func betweenPasses(t *testing.T, change func()) interceptor.Funcs {
	t.Helper()
	return afterPatch(func(obj client.Object, persisted bool) {
		if _, ok := obj.(*vitistackv1alpha3.KubernetesCluster); ok && !persisted {
			change()
		}
	})
}

func TestAdoptDoesNotWriteWhenChangedBetweenPasses(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		change  func(context.Context, client.Client, *v1Cluster) error
		wantErr string
	}{
		"cluster replaced":      {replaceCluster, "KubernetesCluster prod was replaced while adopting"},
		"template ref changed":  {retargetTemplate, "control plane template of class talos changed while adopting"},
		"template spec changed": {changeTemplate, "control plane template of class talos changed while adopting"},
		"class starts deleting": {
			startDeleting(&vitistackv1alpha3.KubernetesClusterClass{}, testClass),
			"KubernetesClusterClass talos is being deleted",
		},
		"template starts deleting": {
			startDeleting(&talosv1alpha3.TalosConfigTemplate{}, testTemplate),
			"TalosConfigTemplate " + testTemplate + " is being deleted",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := newV1Cluster()
			a, cl := newAdopter(t, c.objects()...)
			ctx := testCtx(t)
			a.client = interceptor.NewClient(cl.(client.WithWatch), betweenPasses(t, func() {
				if err := tt.change(ctx, cl, c); err != nil {
					t.Fatal(err)
				}
			}))
			err := a.adopt(ctx, clusterKey)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("adopt() error = %v, want %q", err, tt.wantErr)
			}
			assertNothingWritten(t, cl, c)
		})
	}
}

func TestAdoptDoesNotWriteStaleVersionBetweenPasses(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	a, cl := newAdopter(t, c.objects()...)
	ctx := testCtx(t)
	a.client = interceptor.NewClient(cl.(client.WithWatch), betweenPasses(t, func() {
		var kc vitistackv1alpha3.KubernetesCluster
		if err := cl.Get(ctx, clusterKey, &kc); err != nil {
			t.Fatal(err)
		}
		kc.Spec.Version = "1.33.3"
		if err := cl.Update(ctx, &kc); err != nil {
			t.Fatal(err)
		}
	}))
	err := a.adopt(ctx, clusterKey)
	if err == nil || !strings.Contains(err.Error(), "spec of KubernetesCluster prod changed while adopting") {
		t.Errorf("adopt() error = %v, want the changed spec refused", err)
	}
	assertNothingWritten(t, cl, c)
	a.client = cl
	if err := a.adopt(ctx, clusterKey); err != nil {
		t.Errorf("retry with the updated Kubernetes version: %v", err)
	}
}

// startDeleting holds the cluster-scoped object name with a finalizer and
// deletes it.
func startDeleting(obj client.Object, name string) func(context.Context, client.Client, *v1Cluster) error {
	return func(ctx context.Context, cl client.Client, _ *v1Cluster) error {
		if err := cl.Get(ctx, client.ObjectKey{Name: name}, obj); err != nil {
			return err
		}
		obj.SetFinalizers([]string{holdFinalizer})
		if err := cl.Update(ctx, obj); err != nil {
			return err
		}
		return cl.Delete(ctx, obj)
	}
}

func replaceCluster(ctx context.Context, cl client.Client, c *v1Cluster) error {
	if err := cl.Delete(ctx, c.cluster.DeepCopy()); err != nil {
		return err
	}
	replacement := c.cluster.DeepCopy()
	replacement.UID, replacement.ResourceVersion = "replacement-kc-uid", ""
	return cl.Create(ctx, replacement)
}

func retargetTemplate(ctx context.Context, cl client.Client, c *v1Cluster) error {
	other := c.template.DeepCopy()
	other.Name, other.ResourceVersion = "other", ""
	if err := cl.Create(ctx, other); err != nil {
		return err
	}
	var class vitistackv1alpha3.KubernetesClusterClass
	if err := cl.Get(ctx, client.ObjectKeyFromObject(c.class), &class); err != nil {
		return err
	}
	class.Spec.Bootstrap.ControlPlane.TemplateRef.Name = other.Name
	return cl.Update(ctx, &class)
}

func changeTemplate(ctx context.Context, cl client.Client, c *v1Cluster) error {
	var template talosv1alpha3.TalosConfigTemplate
	if err := cl.Get(ctx, client.ObjectKeyFromObject(c.template), &template); err != nil {
		return err
	}
	template.Spec.Image.Extensions = append(template.Spec.Image.Extensions, "siderolabs/gvisor")
	return cl.Update(ctx, &template)
}

func TestAdoptDoesNotWriteWhenClusterStartsDeletingBetweenPasses(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	c.cluster.Finalizers = []string{holdFinalizer}
	a, cl := newAdopter(t, c.objects()...)
	ctx := testCtx(t)
	deleting := false
	a.client = interceptor.NewClient(cl.(client.WithWatch), afterPatch(func(obj client.Object, persisted bool) {
		if _, ok := obj.(*vitistackv1alpha3.KubernetesCluster); ok && !persisted {
			if err := cl.Delete(ctx, c.cluster); err != nil {
				t.Fatal(err)
			}
			deleting = true
		}
	}))
	err := a.adopt(ctx, clusterKey)
	if !deleting {
		t.Fatal("did not start deleting the cluster between passes")
	}
	if err == nil {
		t.Error("adopt() succeeded after the cluster started deleting")
	}
	assertNothingWritten(t, cl, c)
}

func TestAdoptDoesNotWriteWhenControlPlaneAddedBetweenPasses(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	a, cl := newAdopter(t, c.objects()...)
	ctx := testCtx(t)
	a.client = interceptor.NewClient(cl.(client.WithWatch), afterPatch(func(obj client.Object, persisted bool) {
		if _, ok := obj.(*vitistackv1alpha3.KubernetesCluster); ok && !persisted {
			added := additionalControlPlane(c.machines[0])
			if err := cl.Create(ctx, added); err != nil {
				t.Fatal(err)
			}
		}
	}))
	if err := a.adopt(ctx, clusterKey); err == nil {
		t.Error("adopt() succeeded after a new control plane joined between passes")
	}
	assertNothingWritten(t, cl, c)
}

func TestAdoptRefusesV1SecretDeletedBetweenPasses(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	c.secret.Finalizers = []string{holdFinalizer}
	a, cl := newAdopter(t, c.objects()...)
	ctx := testCtx(t)
	a.client = interceptor.NewClient(cl.(client.WithWatch), afterPatch(func(obj client.Object, persisted bool) {
		if _, ok := obj.(*vitistackv1alpha3.KubernetesCluster); ok && !persisted {
			if err := cl.Delete(ctx, c.secret); err != nil {
				t.Fatal(err)
			}
		}
	}))
	if err := a.adopt(ctx, clusterKey); err == nil {
		t.Error("adopt() succeeded after v1 credentials started deleting between passes")
	}
	assertNothingWritten(t, cl, c)
}

func TestAdoptRefusesV1CredentialsChangedBetweenPasses(t *testing.T) {
	t.Parallel()
	c := newV1Cluster()
	a, cl := newAdopter(t, c.objects()...)
	ctx := testCtx(t)
	a.client = interceptor.NewClient(cl.(client.WithWatch), afterPatch(func(obj client.Object, persisted bool) {
		if _, ok := obj.(*vitistackv1alpha3.KubernetesCluster); ok && !persisted {
			secret := c.secret.DeepCopy()
			if err := cl.Get(ctx, client.ObjectKeyFromObject(secret), secret); err != nil {
				t.Fatal(err)
			}
			secret.Data[v1KubeconfigKey] = []byte("rotated kubeconfig")
			if err := cl.Update(ctx, secret); err != nil {
				t.Fatal(err)
			}
		}
	}))
	err := a.adopt(ctx, clusterKey)
	if err == nil || !strings.Contains(err.Error(), "v1 credentials of prod changed while adopting") {
		t.Errorf("adopt() error = %v, want the changed credentials refused", err)
	}
	assertNothingWritten(t, cl, c)
}
