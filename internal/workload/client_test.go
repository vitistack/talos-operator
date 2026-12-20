package workload

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/vitistack/talos-operator/internal/controller/outcome"
	"github.com/vitistack/talos-operator/internal/controller/vitistack"
)

var _ vitistack.WorkloadClient = (*Client)(nil)

const (
	testOperator   = "talos-operator"
	testRetryAfter = 7 * time.Second
	appLabel       = "app"
	guarded        = "guarded"
)

func testClient() *Client {
	return NewClient(Config{Timeout: 10 * time.Second, RetryAfter: testRetryAfter, CordonedBy: testOperator})
}

// testName turns the test name into a valid, unique object name.
func testName(t *testing.T) string {
	t.Helper()
	return strings.ToLower(strings.NewReplacer("/", "-", "_", "-").Replace(t.Name()))
}

func createNode(t *testing.T, name string, mutate func(*corev1.Node)) {
	t.Helper()
	n := &corev1.Node{Name: name}
	if mutate != nil {
		mutate(n)
	}
	if _, err := testClientset.CoreV1().Nodes().Create(t.Context(), n, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func getNode(t *testing.T, name string) *corev1.Node {
	t.Helper()
	n, err := testClientset.CoreV1().Nodes().Get(t.Context(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func createNamespace(t *testing.T, name string) {
	t.Helper()
	ns := &corev1.Namespace{Name: name}
	if _, err := testClientset.CoreV1().Namespaces().Create(t.Context(), ns, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func createPod(t *testing.T, ns, name, node string, mutate func(*corev1.Pod)) {
	t.Helper()
	p := &corev1.Pod{
		Name:      name,
		Namespace: ns,
		Spec: corev1.PodSpec{
			NodeName:   node,
			Containers: []corev1.Container{{Name: "c", Image: "registry.k8s.io/pause"}},
		},
	}
	if mutate != nil {
		mutate(p)
	}
	if _, err := testClientset.CoreV1().Pods(ns).Create(t.Context(), p, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

// terminating returns the names of the pods in ns that are being deleted.
func terminating(t *testing.T, ns string) []string {
	t.Helper()
	pods, err := testClientset.CoreV1().Pods(ns).List(t.Context(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, p := range pods.Items {
		if p.DeletionTimestamp != nil {
			names = append(names, p.Name)
		}
	}
	slices.Sort(names)
	return names
}

// removeTerminating does the kubelet's part of a graceful deletion.
func removeTerminating(t *testing.T, ns string) {
	t.Helper()
	for _, name := range terminating(t, ns) {
		err := testClientset.CoreV1().Pods(ns).Delete(t.Context(), name, metav1.DeleteOptions{GracePeriodSeconds: new(int64)})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Fatal(err)
		}
	}
}

func drainNode(t *testing.T, node string) bool {
	t.Helper()
	drained, err := testClient().Drain(t.Context(), testKubeconfig, node)
	if err != nil {
		t.Fatalf("Drain() error = %v", err)
	}
	return drained
}

func TestDrainEvictsPodsAcrossPasses(t *testing.T) {
	t.Parallel()
	name := testName(t)
	createNamespace(t, name)
	createNode(t, name, nil)
	createNode(t, name+"-other", nil)

	ds := &appsv1.DaemonSet{
		Name:      "ds",
		Namespace: name,
		Spec: appsv1.DaemonSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{appLabel: "ds"}},
			Template: corev1.PodTemplateSpec{
				Labels: map[string]string{appLabel: "ds"},
				Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "registry.k8s.io/pause"}}},
			},
		},
	}
	ds, err := testClientset.AppsV1().DaemonSets(name).Create(t.Context(), ds, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}

	createPod(t, name, "unmanaged", name, nil)
	createPod(t, name, "replicated", name, func(p *corev1.Pod) {
		p.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "rs", UID: "rs-uid", Controller: new(true)}}
	})
	createPod(t, name, "emptydir", name, func(p *corev1.Pod) {
		p.Spec.Volumes = []corev1.Volume{{Name: "scratch", EmptyDir: &corev1.EmptyDirVolumeSource{}}}
	})
	createPod(t, name, "daemon", name, func(p *corev1.Pod) {
		p.Labels = map[string]string{appLabel: "ds"}
		p.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "DaemonSet", Name: ds.Name, UID: ds.UID, Controller: new(true)}}
	})
	createPod(t, name, "mirror", name, func(p *corev1.Pod) {
		p.Annotations = map[string]string{corev1.MirrorPodAnnotationKey: "hash"}
	})
	createPod(t, name, "elsewhere", name+"-other", nil)

	if drainNode(t, name) {
		t.Fatal("first pass: drained = true, want false while pods are evicted")
	}
	n := getNode(t, name)
	if !n.Spec.Unschedulable || n.Annotations[CordonedByAnnotation] != testOperator {
		t.Fatalf("node unschedulable = %v, annotations = %v, want cordoned with marker", n.Spec.Unschedulable, n.Annotations)
	}
	want := []string{"emptydir", "replicated", "unmanaged"}
	if got := terminating(t, name); !slices.Equal(got, want) {
		t.Fatalf("terminating pods = %v, want %v", got, want)
	}

	if drainNode(t, name) {
		t.Fatal("second pass: drained = true, want false while pods terminate")
	}

	removeTerminating(t, name)
	if !drainNode(t, name) {
		t.Fatal("third pass: drained = false, want true")
	}
}

func TestDrainWaitsForPodDisruptionBudget(t *testing.T) {
	t.Parallel()
	name := testName(t)
	createNamespace(t, name)
	createNode(t, name, nil)
	createPod(t, name, guarded, name, func(p *corev1.Pod) { p.Labels = map[string]string{appLabel: guarded} })
	// Budgets only guard running pods; without a kubelet, mark it running.
	pod, err := testClientset.CoreV1().Pods(name).Get(t.Context(), guarded, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pod.Status.Phase = corev1.PodRunning
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	if _, err := testClientset.CoreV1().Pods(name).UpdateStatus(t.Context(), pod, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	minAvailable := intstr.FromInt32(1)
	pdb := &policyv1.PodDisruptionBudget{
		Name:      guarded,
		Namespace: name,
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable: &minAvailable,
			Selector:     &metav1.LabelSelector{MatchLabels: map[string]string{appLabel: guarded}},
		},
	}
	if _, err := testClientset.PolicyV1().PodDisruptionBudgets(name).Create(t.Context(), pdb, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	for pass := range 2 {
		if drainNode(t, name) {
			t.Fatalf("pass %d: drained = true, want false while the budget blocks eviction", pass)
		}
	}
	if got := terminating(t, name); len(got) != 0 {
		t.Fatalf("terminating pods = %v, want none", got)
	}
}

func TestDrainEmptyNode(t *testing.T) {
	t.Parallel()
	name := testName(t)
	createNode(t, name, nil)

	if !drainNode(t, name) {
		t.Fatal("drained = false, want true")
	}
	if n := getNode(t, name); !n.Spec.Unschedulable || n.Annotations[CordonedByAnnotation] != testOperator {
		t.Fatalf("node unschedulable = %v, annotations = %v, want cordoned with marker", n.Spec.Unschedulable, n.Annotations)
	}
}

func TestDrainLeavesForeignCordonUnmarked(t *testing.T) {
	t.Parallel()
	name := testName(t)
	createNode(t, name, func(n *corev1.Node) { n.Spec.Unschedulable = true })

	if !drainNode(t, name) {
		t.Fatal("drained = false, want true")
	}
	if _, ok := getNode(t, name).Annotations[CordonedByAnnotation]; ok {
		t.Fatal("node got the marker, want a cordon by someone else left unmarked")
	}

	uncordoned, err := testClient().Uncordon(t.Context(), testKubeconfig, name)
	if err != nil {
		t.Fatal(err)
	}
	if uncordoned || !getNode(t, name).Spec.Unschedulable {
		t.Fatalf("uncordoned = %v, want the node left cordoned", uncordoned)
	}
}

func TestUncordon(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name            string
		marker          string
		wantUncordoned  bool
		wantSchedulable bool
	}{
		{"cordoned by us", testOperator, true, true},
		{"cordoned by another operator", "other-operator", false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			name := testName(t)
			createNode(t, name, func(n *corev1.Node) {
				n.Spec.Unschedulable = true
				n.Annotations = map[string]string{CordonedByAnnotation: tt.marker}
			})

			uncordoned, err := testClient().Uncordon(t.Context(), testKubeconfig, name)
			if err != nil {
				t.Fatal(err)
			}
			if uncordoned != tt.wantUncordoned {
				t.Errorf("uncordoned = %v, want %v", uncordoned, tt.wantUncordoned)
			}
			n := getNode(t, name)
			if n.Spec.Unschedulable == tt.wantSchedulable {
				t.Errorf("unschedulable = %v, want %v", n.Spec.Unschedulable, !tt.wantSchedulable)
			}
			_, marked := n.Annotations[CordonedByAnnotation]
			if marked == tt.wantUncordoned {
				t.Errorf("marker present = %v, want %v", marked, !tt.wantUncordoned)
			}
		})
	}
}

func TestUncordonMissingNode(t *testing.T) {
	t.Parallel()
	uncordoned, err := testClient().Uncordon(t.Context(), testKubeconfig, testName(t))
	if err != nil || uncordoned {
		t.Fatalf("Uncordon() = %v, %v, want false, nil", uncordoned, err)
	}
}

func TestDrainErrors(t *testing.T) {
	t.Parallel()
	unreachable := unreachableKubeconfig(t)
	tests := []struct {
		name         string
		kubeconfig   []byte
		wantRetry    bool
		wantRejected bool
	}{
		{"missing node", testKubeconfig, false, false},
		{"invalid kubeconfig", []byte("clusters: [nope"), false, true},
		{"unreachable API", unreachable, true, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := testClient().Drain(t.Context(), tt.kubeconfig, testName(t))
			if err == nil {
				t.Fatal("want error, got nil")
			}
			retry, isRetry := errors.AsType[*outcome.RetryError](err)
			_, isRejected := errors.AsType[*outcome.RejectedError](err)
			if isRetry != tt.wantRetry || isRejected != tt.wantRejected {
				t.Fatalf("err = %v (retry %v, rejected %v), want retry %v, rejected %v", err, isRetry, isRejected, tt.wantRetry, tt.wantRejected)
			}
			if isRetry && retry.RetryAfter != testRetryAfter {
				t.Errorf("RetryAfter = %v, want %v", retry.RetryAfter, testRetryAfter)
			}
		})
	}
}

// unreachableKubeconfig points the test kubeconfig at a closed port.
func unreachableKubeconfig(t *testing.T) []byte {
	t.Helper()
	cfg, err := clientcmd.Load(testKubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cfg.Clusters {
		c.Server = "https://127.0.0.1:1"
	}
	b, err := clientcmd.Write(*cfg)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
