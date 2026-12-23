package main

import (
	"os"
	"path/filepath"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"
)

// The fake client runs no CRD validation. Against a real API server, a dry
// run and an adoption pass the CRDs' rules, and a Machine's bootstrap config
// can't be changed once adoption has set it.
func TestAdoptPassesCRDValidation(t *testing.T) {
	cl := startEnvtest(t)
	ctx := testCtx(t)
	c := newV1Cluster()
	createV1Cluster(t, cl, c)
	a := &adopter{client: cl, talos: newFakeTalos(), workload: newFakeWorkload(), className: testClass, dryRun: true}

	if err := a.adopt(ctx, clusterKey); err != nil {
		t.Fatalf("dry run: %v", err)
	}
	assertNothingWritten(t, cl, c)

	a.dryRun = false
	if err := a.adopt(ctx, clusterKey); err != nil {
		t.Fatalf("adopt: %v", err)
	}
	var kc vitistackv1alpha3.KubernetesCluster
	if err := cl.Get(ctx, clusterKey, &kc); err != nil {
		t.Fatal(err)
	}
	if kc.Annotations[managedByAnnotation] != managedByV2 || kc.Spec.ClassName != testClass {
		t.Errorf("KubernetesCluster annotations %v, class %q; want handed over", kc.Annotations, kc.Spec.ClassName)
	}

	var m vitistackv1alpha3.Machine
	if err := cl.Get(ctx, client.ObjectKeyFromObject(c.machines[0]), &m); err != nil {
		t.Fatal(err)
	}
	if m.Spec.Bootstrap == nil || m.Spec.Bootstrap.ConfigRef != configRef(&m) {
		t.Fatalf("Machine %s bootstrap = %+v, want %+v", m.Name, m.Spec.Bootstrap, configRef(&m))
	}
	m.Spec.Bootstrap.ConfigRef.Name = otherName
	if err := cl.Update(ctx, &m); !apierrors.IsInvalid(err) {
		t.Errorf("changing the bootstrap config of Machine %s: error = %v, want Invalid", m.Name, err)
	}
}

func TestAdoptedMachineSpecCannotBeCleared(t *testing.T) {
	cl := startEnvtest(t)
	ctx := testCtx(t)
	c := newV1Cluster()
	createV1Cluster(t, cl, c)
	a := &adopter{client: cl, talos: newFakeTalos(), workload: newFakeWorkload(), className: testClass}
	if err := a.adopt(ctx, clusterKey); err != nil {
		t.Fatal(err)
	}

	for _, tt := range []struct {
		name  string
		patch string
	}{
		{name: "change class", patch: `{"spec":{"className":"another"}}`},
		{name: "clear class", patch: `{"spec":{"className":null}}`},
		{name: "clear bootstrap", patch: `{"spec":{"bootstrap":null}}`},
		{name: "clear spec", patch: `{"spec":null}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// A dry run still exercises the API server's CEL validation.
			machine := c.machines[0].DeepCopy()
			patch := client.RawPatch(types.MergePatchType, []byte(tt.patch))
			err := cl.Patch(ctx, machine, patch, client.DryRunAll)
			if !apierrors.IsInvalid(err) {
				t.Errorf("patch %s: error = %v, want Invalid", tt.patch, err)
			}
		})
	}
}

func TestAdoptRefusesExplicitEmptyClusterClassBeforeWrites(t *testing.T) {
	cl := startEnvtest(t)
	ctx := testCtx(t)
	c := newV1Cluster()
	createV1Cluster(t, cl, c)
	patch := client.RawPatch(types.MergePatchType, []byte(`{"spec":{"className":""}}`))
	if err := cl.Patch(ctx, c.cluster, patch); err != nil {
		t.Fatalf("setting an explicit empty className: %v", err)
	}

	a := &adopter{client: cl, talos: newFakeTalos(), workload: newFakeWorkload(), className: testClass}
	if err := a.adopt(ctx, clusterKey); err == nil {
		t.Error("adopt() succeeded with explicitly empty immutable className")
	} else {
		t.Logf("adopt() error: %v", err)
	}
	assertNothingWritten(t, cl, c)
}

// startEnvtest starts an API server with the vitistack and talos CRDs, or
// skips the test when make setup-envtest and make common-crds haven't run.
func startEnvtest(t *testing.T) client.Client {
	t.Helper()
	crdDir := os.Getenv("COMMON_CRDS_DIR")
	if os.Getenv("KUBEBUILDER_ASSETS") == "" || crdDir == "" {
		t.Skip("no envtest: set KUBEBUILDER_ASSETS and COMMON_CRDS_DIR, or run make test")
	}
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{crdDir, filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("starting envtest: %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	cl, err := client.New(cfg, client.Options{Scheme: testScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	return cl
}

// createV1Cluster creates c on the API server, pointing the Machines at the
// cluster's server-assigned UID.
func createV1Cluster(t *testing.T, cl client.Client, c *v1Cluster) {
	t.Helper()
	ctx := testCtx(t)
	if err := cl.Create(ctx, &corev1.Namespace{Name: testNamespace}); err != nil {
		t.Fatal(err)
	}
	c.cluster.UID = ""
	for _, obj := range []client.Object{c.cluster, c.class, c.template, c.secret} {
		if err := cl.Create(ctx, obj); err != nil {
			t.Fatalf("creating %s: %v", obj.GetName(), err)
		}
	}
	for _, m := range c.machines {
		status := m.Status
		m.UID = ""
		m.OwnerReferences = []metav1.OwnerReference{controllerRef(c.cluster)}
		if err := cl.Create(ctx, m); err != nil {
			t.Fatalf("creating Machine %s: %v", m.Name, err)
		}
		m.Status = status
		if err := cl.Status().Update(ctx, m); err != nil {
			t.Fatalf("writing the status of Machine %s: %v", m.Name, err)
		}
	}
}
