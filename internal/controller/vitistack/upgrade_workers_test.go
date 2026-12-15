package vitistack

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	vitistackv1alpha1 "github.com/vitistack/common/pkg/v1alpha1"
	vitistackv1alpha1ac "github.com/vitistack/common/pkg/v1alpha1/applyconfiguration/pkg/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// Worker machine IPs used by TestEnsureWorkerOSVersion.
const (
	wrk0IP = "10.0.1.0"
	wrk1IP = "10.0.1.1"
	wrk2IP = "10.0.1.2"
)

// worker returns a worker Machine in pool, created minutes after a fixed time
// so tests can order workers by age.
func worker(name, pool, ip string, minutes int) *vitistackv1alpha1.Machine {
	m := machine(name, workerRole, ip)
	m.Annotations = map[string]string{vitistackv1alpha1.NodePoolAnnotation: pool}
	m.CreationTimestamp = metav1.NewTime(time.Date(2026, 1, 1, 0, minutes, 0, 0, time.UTC))
	return m
}

// managedCluster returns a cluster with the given node pools in spec order.
func managedCluster(pools ...string) *vitistackv1alpha1.KubernetesCluster {
	c := testCluster()
	for _, p := range pools {
		c.Spec.Topology.Workers.NodePools = append(c.Spec.Topology.Workers.NodePools, vitistackv1alpha1.KubernetesClusterNodePool{Name: p})
	}
	return c
}

// convergedTalos returns a fake whose control planes run testTargetVersion,
// plus the given worker nodes by IP.
func convergedTalos(workers map[string]NodeInfo) *fakeTalos {
	nodes := map[string]NodeInfo{
		cp0IP: running(cp0Node, testTargetVersion),
		cp1IP: running(cp1Node, testTargetVersion),
		cp2IP: running(cp2Node, testTargetVersion),
	}
	maps.Copy(nodes, workers)
	return &fakeTalos{nodes: nodes}
}

// failWorkerList fails listing the cluster's worker Machines with err and
// lets every other List through.
func failWorkerList(err error) interceptor.Funcs {
	workers := labels.Set{vitistackv1alpha1.ClusterIdAnnotation: testClusterID, vitistackv1alpha1.NodeRoleAnnotation: workerRole}
	return interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		o := (&client.ListOptions{}).ApplyOptions(opts)
		if o.LabelSelector != nil && o.LabelSelector.Matches(workers) {
			return err
		}
		return c.List(ctx, list, opts...)
	}}
}

func TestEnsureWorkerOSVersion(t *testing.T) {
	t.Parallel()

	errBoom := errors.New("boom")
	retry := &RetryError{Message: "worker is unreachable", RetryAfter: 7 * time.Second}

	deleting := markDeleting(worker("wrk-deleting", "a", "", 0))
	failedSurge := surge("wrk-0")
	failedSurge.Status.Phase = vitistackv1alpha1.MachinePhaseFailed
	failedSurge.Status.FailureReason = new("FailedScheduling")
	// outdatedWrk0 would fail the scan if the reconciler scanned while a
	// replacement is in flight.
	outdatedWrk0 := func() *fakeTalos {
		f := convergedTalos(nil)
		f.nodeErrs = map[string]error{wrk0IP: errBoom}
		return f
	}

	tests := []struct {
		name    string
		cluster *vitistackv1alpha1.KubernetesCluster
		talos   *fakeTalos
		workers []client.Object
		funcs   interceptor.Funcs

		wantResult ctrl.Result
		// wantReplaces is the worker the one new surge Machine must replace;
		// empty means no Machine is created.
		wantReplaces string
		wantErr      error
		wantStatus   metav1.ConditionStatus
		wantReason   string
		// wantMachine is the worker the condition message must name.
		wantMachine string
	}{
		{
			name:       "no workers completes",
			cluster:    managedCluster("a"),
			talos:      convergedTalos(nil),
			wantStatus: metav1.ConditionFalse,
			wantReason: reasonUpgradeCompleted,
		},
		{
			name:    "all workers at desired version completes",
			cluster: managedCluster("a"),
			talos: convergedTalos(map[string]NodeInfo{
				wrk0IP: running("wrk-0", testTargetVersion),
				wrk1IP: running("wrk-1", testTargetVersion),
			}),
			workers:    []client.Object{worker("wrk-0", "a", wrk0IP, 0), worker("wrk-1", "a", wrk1IP, 1)},
			wantStatus: metav1.ConditionFalse,
			wantReason: reasonUpgradeCompleted,
		},
		{
			name:       "worker list error is returned",
			cluster:    managedCluster("a"),
			talos:      convergedTalos(nil),
			funcs:      failWorkerList(errBoom),
			wantErr:    errBoom,
			wantStatus: metav1.ConditionTrue,
			wantReason: reasonTransientError,
		},
		{
			name:        "worker without IP waits",
			cluster:     managedCluster("a"),
			talos:       convergedTalos(nil),
			workers:     []client.Object{worker("wrk-0", "a", "", 0)},
			wantResult:  ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  reasonWaitingForNodes,
			wantMachine: "wrk-0",
		},
		{
			name:    "unreachable worker blocks even after an outdated one",
			cluster: managedCluster("a"),
			talos: func() *fakeTalos {
				f := convergedTalos(map[string]NodeInfo{wrk0IP: running("wrk-0", oldTalosVersion)})
				f.nodeErrs = map[string]error{wrk1IP: retry}
				return f
			}(),
			workers:    []client.Object{worker("wrk-0", "a", wrk0IP, 0), worker("wrk-1", "a", wrk1IP, 1)},
			wantResult: ctrl.Result{RequeueAfter: retry.RetryAfter},
			wantStatus: metav1.ConditionTrue,
			wantReason: reasonNodeUnreachable,
		},
		{
			name:    "worker not ready waits",
			cluster: managedCluster("a"),
			talos: convergedTalos(map[string]NodeInfo{
				wrk0IP: running("wrk-0", oldTalosVersion),
				wrk1IP: {State: NodeStateRunning, NodeName: "wrk-1", TalosVersion: testTargetVersion},
			}),
			workers:     []client.Object{worker("wrk-0", "a", wrk0IP, 0), worker("wrk-1", "a", wrk1IP, 1)},
			wantResult:  ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  reasonWaitingForNodes,
			wantMachine: "wrk-1",
		},
		{
			name:    "outdated worker in the first pool in spec order, oldest first, is next",
			cluster: managedCluster("b", "a"),
			talos: convergedTalos(map[string]NodeInfo{
				wrk0IP:     running("wrk-a-old", oldTalosVersion),
				wrk1IP:     running("wrk-b-new", oldTalosVersion),
				wrk2IP:     running("wrk-b-old", oldTalosVersion),
				"10.0.1.3": running("wrk-b-oldest", testTargetVersion),
			}),
			workers: []client.Object{
				worker("wrk-a-old", "a", wrk0IP, 0),
				worker("wrk-b-new", "b", wrk1IP, 3),
				worker("wrk-b-old", "b", wrk2IP, 2),
				worker("wrk-b-oldest", "b", "10.0.1.3", 1),
			},
			wantResult:   ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantStatus:   metav1.ConditionTrue,
			wantReason:   reasonReplacingWorker,
			wantMachine:  "wrk-b-old",
			wantReplaces: "wrk-b-old",
		},
		{
			name:    "worker in a pool missing from the spec blocks",
			cluster: managedCluster("a"),
			talos: convergedTalos(map[string]NodeInfo{
				wrk0IP: running("wrk-a", oldTalosVersion),
				wrk1IP: running("wrk-gone", testTargetVersion),
			}),
			workers:     []client.Object{worker("wrk-a", "a", wrk0IP, 0), worker("wrk-gone", "gone", wrk1IP, 1)},
			wantResult:  ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  reasonUnlistedNodePool,
			wantMachine: "wrk-gone",
		},
		{
			name:        "worker without a node pool blocks",
			cluster:     managedCluster("a"),
			talos:       convergedTalos(map[string]NodeInfo{wrk0IP: running("wrk-none", testTargetVersion)}),
			workers:     []client.Object{worker("wrk-none", "", wrk0IP, 0)},
			wantResult:  ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  reasonUnlistedNodePool,
			wantMachine: "wrk-none",
		},
		{
			name:    "worker being deleted is not scanned",
			cluster: managedCluster("a"),
			talos: convergedTalos(map[string]NodeInfo{
				wrk0IP: running("wrk-0", testTargetVersion),
			}),
			workers:    []client.Object{deleting, worker("wrk-0", "a", wrk0IP, 0)},
			wantStatus: metav1.ConditionFalse,
			wantReason: reasonUpgradeCompleted,
		},
		{
			name:       "surge machine create error is returned",
			cluster:    managedCluster("a"),
			talos:      convergedTalos(map[string]NodeInfo{wrk0IP: running("wrk-0", oldTalosVersion)}),
			workers:    []client.Object{worker("wrk-0", "a", wrk0IP, 0)},
			funcs:      failCreate(errBoom),
			wantErr:    errBoom,
			wantStatus: metav1.ConditionTrue,
			wantReason: reasonTransientError,
		},
		{
			name:        "replacement in flight waits for the surge node without scanning",
			cluster:     managedCluster("a"),
			talos:       outdatedWrk0(),
			workers:     []client.Object{worker("wrk-0", "a", wrk0IP, 0), surge("wrk-0")},
			wantResult:  ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  reasonWaitingForSurgeNode,
			wantMachine: testSurge,
		},
		{
			name:        "failed surge machine keeps waiting and says why",
			cluster:     managedCluster("a"),
			talos:       outdatedWrk0(),
			workers:     []client.Object{worker("wrk-0", "a", wrk0IP, 0), failedSurge},
			wantResult:  ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  reasonWaitingForSurgeNode,
			wantMachine: "FailedScheduling",
		},
		{
			// A hanging deletion is left to the provider or a human.
			name:    "replaced worker being deleted ends the replacement",
			cluster: managedCluster("a"),
			talos:   convergedTalos(map[string]NodeInfo{wrk1IP: running(testSurge, testTargetVersion)}),
			workers: []client.Object{markDeleting(worker("wrk-0", "a", wrk0IP, 0)), func() *vitistackv1alpha1.Machine {
				m := surge("wrk-0")
				m.Status.PublicIPAddresses = []string{wrk1IP}
				return m
			}()},
			wantStatus: metav1.ConditionFalse,
			wantReason: reasonUpgradeCompleted,
		},
		{
			name:        "replaced worker deleted before its surge node is up waits for the surge node",
			cluster:     managedCluster("a"),
			talos:       outdatedWrk0(),
			workers:     []client.Object{markDeleting(worker("wrk-0", "a", wrk0IP, 0)), surge("wrk-0")},
			wantResult:  ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  reasonWaitingForNodes,
			wantMachine: testSurge,
		},
		{
			name:        "surge machine being deleted waits until it is gone",
			cluster:     managedCluster("a"),
			talos:       outdatedWrk0(),
			workers:     []client.Object{worker("wrk-0", "a", wrk0IP, 0), markDeleting(surge("wrk-0"))},
			wantResult:  ctrl.Result{RequeueAfter: requeueUpgradeWait},
			wantStatus:  metav1.ConditionTrue,
			wantReason:  reasonDeletingMachine,
			wantMachine: testSurge,
		},
		{
			name:    "surge machine whose worker is gone is a normal worker",
			cluster: managedCluster("a"),
			talos:   convergedTalos(map[string]NodeInfo{wrk0IP: running(testSurge, testTargetVersion)}),
			workers: []client.Object{func() *vitistackv1alpha1.Machine {
				m := surge("wrk-gone")
				m.Status.PublicIPAddresses = []string{wrk0IP}
				return m
			}()},
			wantStatus: metav1.ConditionFalse,
			wantReason: reasonUpgradeCompleted,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			objs := append(controlPlanes()[:4], tt.workers...)
			r := &KubernetesClusterReconciler{
				Client: fake.NewClientBuilder().
					WithScheme(testScheme(t)).
					WithObjects(objs...).
					WithInterceptorFuncs(tt.funcs).
					Build(),
				Talos:    tt.talos,
				Workload: &fakeWorkload{},
				Rand:     bytes.NewReader([]byte{0xd3, 0x4d}),
			}
			statusPatch, err := vitistackv1alpha1ac.KubernetesClusterStatusUpdater(tt.cluster, string(StatusFieldOwner))
			if err != nil {
				t.Fatal(err)
			}

			res, err := r.ensureOSVersion(testCtx(t), tt.cluster, statusPatch, testTargetVersion)

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
			if res != tt.wantResult {
				t.Errorf("result = %+v, want %+v", res, tt.wantResult)
			}
			cond, ok := statusPatch.GetCondition(conditionTalosUpgrading)
			if !ok {
				t.Fatalf("condition %s not set", conditionTalosUpgrading)
			}
			if cond.Status != tt.wantStatus || cond.Reason != tt.wantReason {
				t.Errorf("condition = %s/%s, want %s/%s", cond.Status, cond.Reason, tt.wantStatus, tt.wantReason)
			}
			if tt.wantMachine != "" && !strings.Contains(cond.Message, tt.wantMachine) {
				t.Errorf("condition message %q does not name %s", cond.Message, tt.wantMachine)
			}
			if len(tt.talos.upgraded)+len(tt.talos.rebooted) > 0 {
				t.Errorf("upgraded %v, rebooted %v; want no Talos changes", tt.talos.upgraded, tt.talos.rebooted)
			}

			var machines vitistackv1alpha1.MachineList
			if err := r.List(testCtx(t), &machines); err != nil {
				t.Fatal(err)
			}
			var replaces []string
			for _, m := range machines.Items {
				if !slices.ContainsFunc(objs, func(o client.Object) bool { return o.GetName() == m.Name }) {
					replaces = append(replaces, m.Annotations[replacesAnnotation])
				}
			}
			var want []string
			if tt.wantReplaces != "" {
				want = []string{tt.wantReplaces}
			}
			if !slices.Equal(replaces, want) {
				t.Errorf("created surge machines replacing %v, want %v", replaces, want)
			}
		})
	}
}

// testSurge is the name of the surge Machine surge returns.
const testSurge = "c1-a-0001"

// surge returns a surge Machine in pool "a" that replaces the worker old,
// with no IP yet.
func surge(old string) *vitistackv1alpha1.Machine {
	m := worker(testSurge, "a", "", 10)
	m.Annotations[replacesAnnotation] = old
	return m
}

// markDeleting gives m a deletion timestamp; the fake client needs a
// finalizer to accept it.
func markDeleting(m *vitistackv1alpha1.Machine) *vitistackv1alpha1.Machine {
	m.DeletionTimestamp = &metav1.Time{Time: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)}
	m.Finalizers = []string{"test"}
	return m
}

// failCreate fails every Create with err.
func failCreate(err error) interceptor.Funcs {
	return interceptor.Funcs{Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
		return err
	}}
}

func TestSurgeName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		clusterID string
		pool      string
		random    []byte
		want      string
		wantErr   bool
	}{
		{name: "short name is kept whole", clusterID: "c1", pool: "a", random: []byte{0xd3, 0x4d}, want: "c1-a-d34d"},
		{name: "long pool is cut to fit 32 bytes", clusterID: "d-sfm-001-ijpj", pool: "highmem-workers", random: []byte{0xd3, 0x4d}, want: "d-sfm-001-ijpj-highmem-work-d34d"},
		{name: "cut ending in a dash drops the dash", clusterID: "d-sfm-001-ijpj", pool: "abcdefghijk-lmnop", random: []byte{0x00, 0x0f}, want: "d-sfm-001-ijpj-abcdefghijk-000f"},
		{name: "worker without pool", clusterID: "c1", random: []byte{0xab, 0xcd}, want: "c1-abcd"},
		{name: "no randomness is an error", clusterID: "c1", pool: "a", random: []byte{0x01}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := newWorkerNodeName(tt.clusterID, tt.pool, bytes.NewReader(tt.random))
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, want error %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Errorf("name = %q, want %q", got, tt.want)
			}
			if len(got) > maxMachineName {
				t.Errorf("name %q is %d bytes, want at most %d", got, len(got), maxMachineName)
			}
		})
	}
}

func TestSurgeMachineClonesOnlyTheAllowlist(t *testing.T) {
	t.Parallel()

	const (
		oldName = "c1-wrk0"
		disk    = "root"
		dropped = "dropped"
	)
	cluster := managedCluster("a")
	cluster.UID = "cluster-uid"
	userData := &vitistackv1alpha1.CloudInitSecretRef{Name: "user-data"}
	old := &vitistackv1alpha1.Machine{
		Name:            oldName,
		Namespace:       testNamespace,
		UID:             "old-uid",
		ResourceVersion: "42",
		Finalizers:      []string{"vitistack.io/machine"},
		OwnerReferences: []metav1.OwnerReference{{Kind: "Something", Name: "else"}},
		Labels: map[string]string{
			vitistackv1alpha1.ClusterIdAnnotation: testClusterID,
			vitistackv1alpha1.NodeRoleAnnotation:  workerRole,
			"other":                               dropped,
		},
		Annotations: map[string]string{
			vitistackv1alpha1.NodePoolAnnotation:               "a",
			bootSourceAnnotation:                               "talos-iso",
			bootSourceTypeAnnotation:                           "pvc",
			kubevirtConfigAnnotation:                           "kv1",
			replacesAnnotation:                                 "c1-wrk-older",
			"kubectl.kubernetes.io/last-applied-configuration": "{}",
		},
		Spec: vitistackv1alpha1.MachineSpec{
			Name:         oldName,
			MachineClass: "large",
			MachineType:  dropped,
			CPU:          vitistackv1alpha1.MachineCPU{Cores: 4},
			Memory:       8192,
			Disks:        []vitistackv1alpha1.MachineSpecDisk{{Name: disk, SizeGB: 50, Boot: true}},
			Network: vitistackv1alpha1.MachineNetwork{
				NetworkNamespaceName: "nn",
				PrivateIP:            "10.0.0.9",
				Interfaces:           []vitistackv1alpha1.NetworkInterface{{Name: "eth0"}},
			},
			OS:             vitistackv1alpha1.MachineOS{Family: "linux", Distribution: "talos"},
			Provider:       vitistackv1alpha1.MachineProviderTypeKubevirt,
			ProviderConfig: vitistackv1alpha1.CloudProviderConfig{Name: dropped},
			SSHKeys:        []string{dropped},
			UserData:       dropped,
			Tags:           map[string]string{"team": "x"},
			CloudInit: &vitistackv1alpha1.CloudInitConfig{
				Type:                    vitistackv1alpha1.CloudInitTypeNoCloud,
				UserData:                "#cloud-config",
				UserDataSecretRef:       userData,
				NetworkData:             dropped,
				NetworkDataBase64:       dropped,
				NetworkDataSecretRef:    &vitistackv1alpha1.CloudInitSecretRef{Name: dropped},
				NetworkDataConfigMapRef: &vitistackv1alpha1.CloudInitConfigMapRef{Name: dropped},
			},
		},
		Status: vitistackv1alpha1.MachineStatus{Phase: "Running", PublicIPAddresses: []string{wrk0IP}},
	}

	got := surgeMachine(cluster, old, "c1-a-d34d")

	want := &vitistackv1alpha1.Machine{
		Name:      "c1-a-d34d",
		Namespace: testNamespace,
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion:         "vitistack.io/v1alpha1",
			Kind:               "KubernetesCluster",
			Name:               cluster.Name,
			UID:                "cluster-uid",
			Controller:         new(true),
			BlockOwnerDeletion: new(true),
		}},
		Labels: map[string]string{
			vitistackv1alpha1.ClusterIdAnnotation: testClusterID,
			vitistackv1alpha1.NodeRoleAnnotation:  workerRole,
		},
		Annotations: map[string]string{
			vitistackv1alpha1.NodePoolAnnotation: "a",
			bootSourceAnnotation:                 "talos-iso",
			bootSourceTypeAnnotation:             "pvc",
			kubevirtConfigAnnotation:             "kv1",
			replacesAnnotation:                   oldName,
		},
		Spec: vitistackv1alpha1.MachineSpec{
			MachineClass: "large",
			Disks:        []vitistackv1alpha1.MachineSpecDisk{{Name: disk, SizeGB: 50, Boot: true}},
			Network:      vitistackv1alpha1.MachineNetwork{NetworkNamespaceName: "nn"},
			OS:           vitistackv1alpha1.MachineOS{Family: "linux", Distribution: "talos"},
			Provider:     vitistackv1alpha1.MachineProviderTypeKubevirt,
			Tags:         map[string]string{"team": "x"},
			CloudInit: &vitistackv1alpha1.CloudInitConfig{
				Type:              vitistackv1alpha1.CloudInitTypeNoCloud,
				UserData:          "#cloud-config",
				UserDataSecretRef: userData,
			},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("surge machine =\n%+v\nwant\n%+v", got, want)
	}

	got.Spec.Disks[0].Name = "changed"
	got.Spec.Tags["team"] = "changed"
	if old.Spec.Disks[0].Name != disk || old.Spec.Tags["team"] != "x" {
		t.Error("surge machine shares disks or tags with the old machine")
	}
}

func TestDroppedSizing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		spec vitistackv1alpha1.MachineSpec
		want []string
	}{
		{name: "machine class only drops nothing", spec: vitistackv1alpha1.MachineSpec{MachineClass: "small"}},
		{
			name: "every sizing field is named",
			spec: vitistackv1alpha1.MachineSpec{MachineType: "t", CPU: vitistackv1alpha1.MachineCPU{Sockets: 1}, Memory: 1},
			want: []string{"machineType", "cpu", "memory"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := droppedSizing(&vitistackv1alpha1.Machine{Spec: tt.spec})
			if !slices.Equal(got, tt.want) {
				t.Errorf("dropped = %v, want %v", got, tt.want)
			}
		})
	}
}
