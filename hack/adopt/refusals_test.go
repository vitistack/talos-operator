package main

import (
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
	"github.com/vitistack/talos-operator/internal/controller/vitistack"
	"github.com/vitistack/talos-operator/internal/talos"
)

func TestAdoptRefuses(t *testing.T) {
	t.Parallel()
	const workerRole = "worker"
	tests := []struct {
		name    string
		mutate  func(c *v1Cluster, tal *fakeTalos, w *fakeWorkload)
		wantErr string
	}{
		{
			name: "empty managed-by annotation is still present",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.cluster.Annotations = map[string]string{managedByAnnotation: ""}
			},
			wantErr: `is managed by ""`,
		},
		{
			name: "foreign worker with the same v1 cluster ID",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				other := c.machines[0].DeepCopy()
				other.Name, other.UID = otherName, "other-machine-uid"
				other.Labels[v1RoleLabel] = workerRole
				other.OwnerReferences[0].Name, other.OwnerReferences[0].UID = otherName, "other-cluster-uid"
				c.extra = append(c.extra, other)
			},
			wantErr: "has cluster ID d-abc but is not controlled by",
		},
		{
			name: "another cluster's Machine already selected by v2",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				other := c.machines[0].DeepCopy()
				other.Name, other.UID = otherName, "other-machine-uid"
				other.Labels[v1ClusterIDLabel] = otherClusterID
				other.Labels[vitistackv1alpha3.ClusterLabel] = testCluster
				other.Labels[vitistackv1alpha3.RoleLabel] = vitistackv1alpha3.RoleControlPlane
				other.OwnerReferences[0].Name, other.OwnerReferences[0].UID = otherName, "other-cluster-uid"
				c.extra = append(c.extra, other)
			},
			wantErr: "v2 would select Machine other as a control plane of prod, but it is not controlled by it",
		},
		{
			name: "v1 worker of the cluster already selected by v2 as a control plane",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				worker := c.machines[0].DeepCopy()
				worker.Name, worker.UID = otherName, "worker-uid"
				worker.Labels[v1RoleLabel] = workerRole
				worker.Labels[vitistackv1alpha3.ClusterLabel] = testCluster
				worker.Labels[vitistackv1alpha3.RoleLabel] = vitistackv1alpha3.RoleControlPlane
				c.extra = append(c.extra, worker)
			},
			wantErr: "v2 would select Machine other as a control plane of prod, but it is not one of its v1 control planes",
		},
		{
			name: "first v2 selection mismatch precedes a later ownership mismatch",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				worker := c.machines[0].DeepCopy()
				worker.Name, worker.UID = "a-worker", "worker-uid"
				worker.Labels[v1RoleLabel] = workerRole
				worker.Labels[vitistackv1alpha3.ClusterLabel] = testCluster
				worker.Labels[vitistackv1alpha3.RoleLabel] = vitistackv1alpha3.RoleControlPlane
				foreign := worker.DeepCopy()
				foreign.Name, foreign.UID = "z-foreign", "foreign-uid"
				foreign.Labels[v1ClusterIDLabel] = otherClusterID
				foreign.OwnerReferences[0].Name, foreign.OwnerReferences[0].UID = "foreign-cluster", "foreign-cluster-uid"
				c.extra = append(c.extra, worker, foreign)
			},
			wantErr: "v2 would select Machine a-worker as a control plane of prod, but it is not one of its v1 control planes",
		},
		{
			name: "control plane Machines point to the same node",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.machines[1].Status.Addresses[0].Address = testIPs[0]
			},
			wantErr: "same node",
		},
		{
			name: "matching TalosConfig has an outstanding install record",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.cluster.Spec.OSVersion = testVersion
				machine := c.machines[0]
				c.extra = append(c.extra, &talosv1alpha3.TalosConfig{
					Name:            machine.Name,
					Namespace:       machine.Namespace,
					OwnerReferences: machineOwner(machine),
					Spec:            wantTalosConfigSpec(c),
					Status: talosv1alpha3.TalosConfigStatus{
						Install: &talosv1alpha3.InstallStatus{OSVersion: testVersion, BootID: "boot"},
					},
				})
			},
			wantErr: "TalosConfig d-abc-ctp0 has an install record",
		},
		{
			name: "matching v2 credentials are being deleted",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				now := metav1.Now()
				c.extra = append(c.extra, &corev1.Secret{
					Name:              testCluster + kubeconfigSecretSuffix,
					Namespace:         testNamespace,
					OwnerReferences:   []metav1.OwnerReference{controllerRef(c.cluster)},
					DeletionTimestamp: &now,
					Finalizers:        []string{holdFinalizer},
					Data:              map[string][]byte{kubeconfigKey: c.secret.Data[v1KubeconfigKey]},
				})
			},
			wantErr: "v2 Secret prod-kubeconfig is being deleted",
		},
		{
			name: "matching TalosConfig being deleted",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.cluster.Spec.OSVersion = testVersion
				machine := c.machines[0]
				c.extra = append(c.extra, &talosv1alpha3.TalosConfig{
					Name:              machine.Name,
					Namespace:         machine.Namespace,
					OwnerReferences:   machineOwner(machine),
					DeletionTimestamp: new(metav1.Now()),
					Finalizers:        []string{holdFinalizer},
					Spec:              wantTalosConfigSpec(c),
				})
			},
			wantErr: "TalosConfig d-abc-ctp0 is being deleted",
		},
		{
			name: "v1 credentials being deleted",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.secret.DeletionTimestamp = new(metav1.Now())
				c.secret.Finalizers = []string{holdFinalizer}
			},
			wantErr: "v1 Secret d-abc is being deleted",
		},
		{
			name: "v1 credentials labelled for another cluster ID",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.secret.Labels = map[string]string{v1ClusterIDLabel: otherClusterID}
			},
			wantErr: "v1 Secret d-abc is labelled with cluster ID d-other, want d-abc",
		},
		{
			name: "first control plane has no running version",
			mutate: func(_ *v1Cluster, tal *fakeTalos, _ *fakeWorkload) {
				node := tal.nodes[testIPs[0]]
				node.OSVersion = ""
				tal.nodes[testIPs[0]] = node
			},
			wantErr: "control plane Machine d-abc-ctp0 reports no Talos version",
		},
		{
			name:    "cluster missing",
			mutate:  func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) { c.cluster.Name = otherName },
			wantErr: "KubernetesCluster tenant/prod not found",
		},
		{
			name: "already adopted",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.cluster.Annotations = map[string]string{managedByAnnotation: managedByV2}
			},
			wantErr: "already managed by talos-operator-v2",
		},
		{
			name: "managed by someone else",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.cluster.Annotations = map[string]string{managedByAnnotation: "capi"}
			},
			wantErr: `managed by "capi"`,
		},
		{
			name: "cluster being deleted",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.cluster.Finalizers = []string{"v1"}
				c.cluster.DeletionTimestamp = new(metav1.Now())
			},
			wantErr: "being deleted",
		},
		{
			name:    "no Kubernetes version",
			mutate:  func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) { c.cluster.Spec.Version = "" },
			wantErr: "no spec.version",
		},
		{
			name:    "another class",
			mutate:  func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) { c.cluster.Spec.ClassName = "v1-default" },
			wantErr: `class "v1-default"`,
		},
		{
			name:    "class missing",
			mutate:  func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) { c.class.Name = otherName },
			wantErr: "KubernetesClusterClass talos not found",
		},
		{
			name: "class of another cluster provider",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.class.Spec.ClusterProvider.ControllerName = "capi"
			},
			wantErr: "not talos.vitistack.io/cluster",
		},
		{
			name:    "class without control plane template",
			mutate:  func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) { c.class.Spec.Bootstrap = nil },
			wantErr: "no control plane bootstrap template",
		},
		{
			name: "control plane template of another kind",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.class.Spec.Bootstrap.ControlPlane.TemplateRef.Kind = "KubeadmConfigTemplate"
			},
			wantErr: "not a TalosConfigTemplate",
		},
		{
			name:    "template missing",
			mutate:  func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) { c.template.Name = otherName },
			wantErr: "TalosConfigTemplate talos-cp not found",
		},
		{
			name:    "no control planes",
			mutate:  func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) { c.machines = nil },
			wantErr: "no control plane Machines",
		},
		{
			name: "control planes of two cluster IDs",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.machines[1].Labels[v1ClusterIDLabel] = otherClusterID
			},
			wantErr: "cluster IDs",
		},
		{
			name: "control plane with the cluster ID not owned by the cluster",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.machines[2].OwnerReferences = nil
			},
			wantErr: "not controlled by KubernetesCluster prod",
		},
		{
			name: "control plane being deleted",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.machines[0].Finalizers = []string{"kubevirt"}
				c.machines[0].DeletionTimestamp = new(metav1.Now())
			},
			wantErr: "Machine d-abc-ctp0 is being deleted",
		},
		{
			name: "control plane without an IP",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.machines[0].Status.Addresses = nil
			},
			wantErr: "Machine d-abc-ctp0 has no internal IP",
		},
		{
			name: "control plane bootstrapped by another config",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.machines[0].Spec.Bootstrap = &vitistackv1alpha3.Bootstrap{
					ConfigRef: vitistackv1alpha3.ObjectReference{Group: "x", Kind: "Y", Name: "z"},
				}
			},
			wantErr: "Machine d-abc-ctp0 already has a bootstrap config",
		},
		{
			name: "control plane labelled for another cluster",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.machines[0].Labels[vitistackv1alpha3.ClusterLabel] = otherName
			},
			wantErr: "Machine d-abc-ctp0 is labelled",
		},
		{
			name:    "v1 Secret missing",
			mutate:  func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) { c.secret.Name = otherName },
			wantErr: "Secret d-abc not found",
		},
		{
			name:    "v1 Secret without the secrets bundle",
			mutate:  func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) { delete(c.secret.Data, v1SecretsBundleKey) },
			wantErr: `Secret d-abc has no "secrets.bundle"`,
		},
		{
			name: "v2 Secret with other content",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.extra = append(c.extra, &corev1.Secret{
					Name: testCluster + kubeconfigSecretSuffix, Namespace: testNamespace,
					Data: map[string][]byte{kubeconfigKey: []byte("another cluster")},
				})
			},
			wantErr: "Secret prod-kubeconfig exists with other content",
		},
		{
			name:    "node unreachable",
			mutate:  func(_ *v1Cluster, tal *fakeTalos, _ *fakeWorkload) { tal.err = errors.New("unreachable") },
			wantErr: "unreachable",
		},
		{
			name: "node not running",
			mutate: func(_ *v1Cluster, tal *fakeTalos, _ *fakeWorkload) {
				n := tal.nodes[testIPs[1]]
				n.State = vitistack.NodeStateRebooting
				tal.nodes[testIPs[1]] = n
			},
			wantErr: "Machine d-abc-ctp1 is not running",
		},
		{
			name: "nodes on different versions",
			mutate: func(_ *v1Cluster, tal *fakeTalos, _ *fakeWorkload) {
				n := tal.nodes[testIPs[2]]
				n.OSVersion = "v1.13.5"
				tal.nodes[testIPs[2]] = n
			},
			wantErr: "Talos versions differ",
		},
		{
			name:    "target version set to another version",
			mutate:  func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) { c.cluster.Spec.OSVersion = "v1.13.5" },
			wantErr: `spec.osVersion "v1.13.5"`,
		},
		{
			name: "node on another platform",
			mutate: func(_ *v1Cluster, tal *fakeTalos, _ *fakeWorkload) {
				tal.images[testIPs[0]] = talos.InstalledImage{SchematicID: testSchematic, Platform: "metal"}
			},
			wantErr: `Machine d-abc-ctp0 runs platform "metal"`,
		},
		{
			name: "node with other extensions",
			mutate: func(_ *v1Cluster, tal *fakeTalos, _ *fakeWorkload) {
				tal.images[testIPs[0]] = talos.InstalledImage{SchematicID: "vanilla", Platform: testPlatform}
			},
			wantErr: `Machine d-abc-ctp0 runs schematic "vanilla"`,
		},
		{
			name: "node not installed from an image factory",
			mutate: func(_ *v1Cluster, tal *fakeTalos, _ *fakeWorkload) {
				tal.images[testIPs[0]] = talos.InstalledImage{Platform: testPlatform}
			},
			wantErr: `Machine d-abc-ctp0 runs schematic ""`,
		},
		{
			name:    "node missing from the workload cluster",
			mutate:  func(_ *v1Cluster, _ *fakeTalos, w *fakeWorkload) { w.nodes = w.nodes[:2] },
			wantErr: "no Node cp-2",
		},
		{
			name: "TalosConfig with the right spec not owned by the Machine",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				c.extra = append(c.extra, &talosv1alpha3.TalosConfig{
					Name: "d-abc-ctp0", Namespace: testNamespace,
					Spec: wantTalosConfigSpec(c),
				})
			},
			wantErr: "TalosConfig d-abc-ctp0 exists",
		},
		{
			name: "TalosConfig owned by the Machine with another spec",
			mutate: func(c *v1Cluster, _ *fakeTalos, _ *fakeWorkload) {
				spec := wantTalosConfigSpec(c)
				spec.Version = "1.32.0"
				c.extra = append(c.extra, &talosv1alpha3.TalosConfig{
					Name:            "d-abc-ctp0",
					Namespace:       testNamespace,
					OwnerReferences: machineOwner(c.machines[0]),
					Spec:            spec,
				})
			},
			wantErr: "TalosConfig d-abc-ctp0 exists",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := newV1Cluster()
			tal, w := newFakeTalos(), newFakeWorkload()
			tt.mutate(c, tal, w)
			a, cl := newAdopter(t, c.objects()...)
			a.talos, a.workload = tal, w

			err := a.adopt(testCtx(t), clusterKey)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("adopt() error = %v, want it to contain %q", err, tt.wantErr)
			}
			assertNothingWritten(t, cl, c)
		})
	}
}
