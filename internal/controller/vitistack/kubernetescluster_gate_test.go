package vitistack

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"
	"github.com/vitistack/talos-operator/internal/controller/outcome"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestReconcileSkipsClustersOfOtherProviders(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		class      client.Object
		finalizers []string
	}{
		{name: "class of another provider", class: testClass(testClassName, "kubevirt.vitistack.io/cluster")},
		{name: "class does not exist"},
		// Releasing the finalizer keeps deletion from hanging on us.
		{name: "class gone after we took the cluster", finalizers: []string{finalizerName}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cluster := testCluster()
			cluster.Finalizers = tt.finalizers
			cluster.Spec.OSVersion = testTargetVersion
			objs := append(without[*vitistackv1alpha3.KubernetesClusterClass](controlPlanes(), testClassName), cluster)
			if tt.class != nil {
				objs = append(objs, tt.class)
			}
			c := testClient(t, interceptor.Funcs{}, objs...)
			got := reconcileHandsOff(t, c, cluster)
			if len(got.Finalizers) != 0 || len(got.Status.Conditions) != 0 {
				t.Errorf("finalizers = %v, conditions = %v, want none", got.Finalizers, got.Status.Conditions)
			}
		})
	}
}

func TestServesCluster(t *testing.T) {
	t.Parallel()

	errBoom := errors.New("boom")
	tests := []struct {
		name      string
		className string
		objs      []client.Object
		funcs     interceptor.Funcs
		want      bool
		wantErr   error
	}{
		{name: "class names us", className: testClassName, objs: []client.Object{testClass(testClassName, clusterProviderName)}, want: true},
		{name: "class names another provider", className: testClassName, objs: []client.Object{testClass(testClassName, "capi.vitistack.io/cluster")}},
		{name: "class does not exist", className: testClassName},
		{name: "no class", objs: []client.Object{testClass("", clusterProviderName)}},
		{
			name: "class read error", className: testClassName,
			funcs: interceptor.Funcs{Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
				return errBoom
			}},
			wantErr: errBoom,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cluster := testCluster()
			cluster.Spec.ClassName = tt.className
			r := &KubernetesClusterReconciler{Client: testClient(t, tt.funcs, tt.objs...)}

			got, err := r.servesCluster(testCtx(t), cluster)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Errorf("servesCluster = %v, want %v", got, tt.want)
			}
		})
	}
}

// reconcileHandsOff runs one pass over a cluster whose control planes are all
// behind, checks that the pass neither requeued nor upgraded a node, and
// returns the stored cluster.
func reconcileHandsOff(t *testing.T, c client.Client, cluster *vitistackv1alpha3.KubernetesCluster) vitistackv1alpha3.KubernetesCluster {
	t.Helper()
	talos := &fakeTalos{nodes: map[string]NodeInfo{
		cp0IP: running(cp0Node, oldTalosVersion),
		cp1IP: running(cp1Node, oldTalosVersion),
		cp2IP: running(cp2Node, oldTalosVersion),
	}}
	r := &KubernetesClusterReconciler{Client: c, Talos: talos, ImageFactory: &fakeImageFactory{schematicID: testSchematicID}, Workload: &fakeWorkload{}}

	res, err := r.Reconcile(testCtx(t), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	if err != nil {
		t.Fatal(err)
	}
	if res != (ctrl.Result{}) {
		t.Errorf("result = %+v, want none", res)
	}
	if len(talos.upgraded) != 0 {
		t.Errorf("upgraded = %v, want none", talos.upgraded)
	}
	var got vitistackv1alpha3.KubernetesCluster
	if err := c.Get(testCtx(t), client.ObjectKeyFromObject(cluster), &got); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestReconcileActsOnlyOnClustersManagedByV2(t *testing.T) {
	t.Parallel()

	const v1Finalizer = "kubernetescluster.vitistack.io/finalizer"
	tests := []struct {
		name           string
		managedBy      string
		finalizers     []string
		deleting       bool
		paused         bool
		wantFinalizers []string
	}{
		{name: "unannotated cluster gets no finalizer", finalizers: []string{v1Finalizer}, wantFinalizers: []string{v1Finalizer}},
		{name: "cluster managed by another operator gets no finalizer", managedBy: "talos-operator", wantFinalizers: nil},
		{name: "unannotated cluster loses our finalizer", finalizers: []string{v1Finalizer, finalizerName}, wantFinalizers: []string{v1Finalizer}},
		{name: "unannotated deleting cluster loses our finalizer", finalizers: []string{v1Finalizer, finalizerName}, deleting: true, wantFinalizers: []string{v1Finalizer}},
		{name: "paused cluster handed back to v1 loses our finalizer", finalizers: []string{v1Finalizer, finalizerName}, paused: true, wantFinalizers: []string{v1Finalizer}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cluster := testCluster()
			cluster.Annotations = nil
			if tt.managedBy != "" {
				cluster.Annotations = map[string]string{managedByAnnotation: tt.managedBy}
			}
			cluster.Finalizers = tt.finalizers
			cluster.Spec.Paused = tt.paused
			if tt.deleting {
				cluster.DeletionTimestamp = &metav1.Time{Time: time.Unix(1, 0)}
			}
			cluster.Spec.OSVersion = testTargetVersion
			c := testClient(t, interceptor.Funcs{}, append(controlPlanes(), cluster)...)
			got := reconcileHandsOff(t, c, cluster)
			if !slices.Equal(got.Finalizers, tt.wantFinalizers) {
				t.Errorf("finalizers = %v, want %v", got.Finalizers, tt.wantFinalizers)
			}
		})
	}
}

func TestReconcileDoesNotUpgradePausedCluster(t *testing.T) {
	t.Parallel()

	cluster := testCluster()
	cluster.Spec.OSVersion = testTargetVersion
	cluster.Spec.Paused = true
	c := testClient(t, interceptor.Funcs{}, append(controlPlanes(), cluster)...)
	talos := &fakeTalos{nodes: onOldVersion()}
	workload := &fakeWorkload{}
	r := &KubernetesClusterReconciler{Client: c, Talos: talos, ImageFactory: &fakeImageFactory{schematicID: testSchematicID}, Workload: workload}

	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)}
	for range 2 {
		if res, err := r.Reconcile(testCtx(t), req); err != nil || res != (ctrl.Result{}) {
			t.Fatalf("paused cluster result = %+v, err = %v, want no requeue or error", res, err)
		}
		var got vitistackv1alpha3.KubernetesCluster
		if err := c.Get(testCtx(t), req.NamespacedName, &got); err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(got.Finalizers, finalizerName) {
			t.Errorf("paused cluster finalizers = %v, want our finalizer", got.Finalizers)
		}
	}
	if len(workload.drained) != 0 || len(talos.upgraded) != 0 {
		t.Errorf("paused cluster drained %v and installed on %v, want neither", workload.drained, talos.upgraded)
	}
}

func TestReconcileReleasesUnmanagedClusterWhenClassReadFails(t *testing.T) {
	t.Parallel()

	cluster := testCluster()
	cluster.Annotations = nil
	cluster.Finalizers = []string{finalizerName, "kubernetescluster.vitistack.io/finalizer"}
	cluster.DeletionTimestamp = &metav1.Time{Time: time.Unix(1, 0)}
	errClassRead := errors.New("class read unavailable")
	c := testClient(t, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*vitistackv1alpha3.KubernetesClusterClass); ok {
			return errClassRead
		}
		return c.Get(ctx, key, obj, opts...)
	}}, cluster)

	r := &KubernetesClusterReconciler{Client: c}
	if _, err := r.Reconcile(testCtx(t), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)}); err != nil {
		t.Errorf("unmanaged cluster reconciliation error = %v, want nil", err)
	}
	var got vitistackv1alpha3.KubernetesCluster
	if err := c.Get(testCtx(t), client.ObjectKeyFromObject(cluster), &got); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(got.Finalizers, finalizerName) {
		t.Errorf("unmanaged cluster retained finalizers %v, want our finalizer released", got.Finalizers)
	}
}

func TestReconcileDeletionRemovesOnlyOurFinalizer(t *testing.T) {
	t.Parallel()

	const v1Finalizer = "kubernetescluster.vitistack.io/finalizer"
	cluster := testCluster()
	cluster.Spec.Paused = true
	cluster.Finalizers = []string{v1Finalizer, finalizerName}
	cluster.DeletionTimestamp = &metav1.Time{Time: time.Unix(1, 0)}
	c := testClient(t, interceptor.Funcs{}, cluster, testClass(testClassName, clusterProviderName))
	r := &KubernetesClusterReconciler{Client: c, Talos: &fakeTalos{}, ImageFactory: &fakeImageFactory{schematicID: testSchematicID}}

	if _, err := r.Reconcile(testCtx(t), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)}); err != nil {
		t.Fatal(err)
	}

	var got vitistackv1alpha3.KubernetesCluster
	if err := c.Get(testCtx(t), client.ObjectKeyFromObject(cluster), &got); err != nil {
		t.Fatal(err)
	}
	if want := []string{v1Finalizer}; !slices.Equal(got.Finalizers, want) {
		t.Errorf("finalizers = %v, want %v", got.Finalizers, want)
	}
}

func TestReconcileStopsAfterRefusalUntilSpecChanges(t *testing.T) {
	t.Parallel()

	cluster := testCluster()
	cluster.Finalizers = []string{finalizerName}
	cluster.Spec.OSVersion = testTargetVersion
	c := testClient(t, interceptor.Funcs{}, append(controlPlanes(), cluster)...)
	talos := &fakeTalos{
		nodes:     onOldVersion(),
		checkErrs: map[string]error{oldTalosVersion: &outcome.RejectedError{Message: testRejection}},
	}
	r := &KubernetesClusterReconciler{Client: c, Talos: talos, ImageFactory: &fakeImageFactory{schematicID: testSchematicID}, Workload: &fakeWorkload{}}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)}

	if _, err := r.Reconcile(testCtx(t), req); !errors.Is(err, reconcile.TerminalError(nil)) {
		t.Fatalf("first pass err = %v, want a terminal error", err)
	}
	if res, err := r.Reconcile(testCtx(t), req); err != nil || res != (ctrl.Result{}) {
		t.Fatalf("pass at the same generation result = %+v, err = %v, want no requeue or error", res, err)
	}
	if len(talos.checked) != 1 {
		t.Fatalf("checked %d upgrades, want 1: a pass at the fatal generation must not look at nodes", len(talos.checked))
	}

	// The user fixes the spec; the API server bumps the generation.
	talos.checkErrs = nil
	var got vitistackv1alpha3.KubernetesCluster
	if err := c.Get(testCtx(t), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	got.Generation++
	if err := c.Update(testCtx(t), &got); err != nil {
		t.Fatal(err)
	}

	if _, err := r.Reconcile(testCtx(t), req); err != nil {
		t.Fatalf("pass at a new generation err = %v, want nil", err)
	}
	if want := []string{cp0IP}; !slices.Equal(talos.upgraded, want) {
		t.Errorf("upgraded = %v, want %v", talos.upgraded, want)
	}
	if err := c.Get(testCtx(t), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if cond := meta.FindStatusCondition(got.Status.Conditions, conditionReady); cond != nil {
		t.Errorf("condition %s = %+v, want it removed at the new generation", conditionReady, cond)
	}
}

// A rejection that a fix outside the spec can clear, such as rotated
// credentials, is retried at the same generation, and the next pass that
// gets past it drops the fatal condition.
func TestReconcileRetriesRejectionAtTheSameGeneration(t *testing.T) {
	t.Parallel()

	cluster := testCluster()
	cluster.Finalizers = []string{finalizerName}
	cluster.Spec.OSVersion = testTargetVersion
	c := testClient(t, interceptor.Funcs{}, append(controlPlanes(), cluster)...)
	talos := &fakeTalos{nodes: onOldVersion(), nodeErr: &outcome.RejectedError{Message: "Talos node rejected the credentials"}}
	r := &KubernetesClusterReconciler{Client: c, Talos: talos, ImageFactory: &fakeImageFactory{schematicID: testSchematicID}, Workload: &fakeWorkload{}}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)}

	_, err := r.Reconcile(testCtx(t), req)
	if err == nil || errors.Is(err, reconcile.TerminalError(nil)) {
		t.Fatalf("first pass err = %v, want a non-terminal error so it is retried with backoff", err)
	}
	var got vitistackv1alpha3.KubernetesCluster
	if err := c.Get(testCtx(t), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if cond := meta.FindStatusCondition(got.Status.Conditions, conditionReady); cond == nil || cond.Reason != conditionReadyReasonError {
		t.Fatalf("condition %s = %+v, want reason %s", conditionReady, cond, conditionReadyReasonError)
	}

	// The credentials are fixed; the spec is not touched.
	talos.nodeErr = nil

	if _, err := r.Reconcile(testCtx(t), req); err != nil {
		t.Fatalf("pass after the fix err = %v, want nil", err)
	}
	if want := []string{cp0IP}; !slices.Equal(talos.upgraded, want) {
		t.Errorf("upgraded = %v, want %v", talos.upgraded, want)
	}
	if err := c.Get(testCtx(t), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if cond := meta.FindStatusCondition(got.Status.Conditions, conditionReady); cond != nil {
		t.Errorf("condition %s = %+v, want it removed once a pass gets past the rejection", conditionReady, cond)
	}
}

// A refusal whose status could not be written must be retried: otherwise the
// terminal error stops all requeues and the refusal never reaches status.
func TestReconcileRetriesRefusalWhoseStatusWasNotWritten(t *testing.T) {
	t.Parallel()

	cluster := testCluster()
	cluster.Finalizers = []string{finalizerName}
	cluster.Spec.OSVersion = testTargetVersion
	errStatus := errors.New("status write failed")
	c := testClient(t, interceptor.Funcs{SubResourceApply: func(context.Context, client.Client, string, runtime.ApplyConfiguration, ...client.SubResourceApplyOption) error {
		return errStatus
	}}, append(controlPlanes(), cluster)...)
	talos := &fakeTalos{
		nodes:     onOldVersion(),
		checkErrs: map[string]error{oldTalosVersion: &outcome.RejectedError{Message: testRejection}},
	}
	r := &KubernetesClusterReconciler{Client: c, Talos: talos, ImageFactory: &fakeImageFactory{schematicID: testSchematicID}, Workload: &fakeWorkload{}}

	_, err := r.Reconcile(testCtx(t), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	if !errors.Is(err, errStatus) {
		t.Fatalf("err = %v, want the status write error", err)
	}
	if errors.Is(err, reconcile.TerminalError(nil)) {
		t.Errorf("err = %v is terminal: the refusal is never written to status and the pass is never retried", err)
	}
}
