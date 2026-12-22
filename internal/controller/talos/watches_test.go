package talos

import (
	"slices"
	"strings"
	"testing"

	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
)

func TestConfigsIndexedBy(t *testing.T) {
	t.Parallel()
	// configs are fresh per subtest: the fake client writes to them.
	configs := func() []client.Object {
		otherNamespace := talosConfig()
		otherNamespace.Name, otherNamespace.Namespace = "elsewhere", "tenant-b"
		otherMachine := talosConfig()
		otherMachine.Name = "other-machine"
		otherMachine.OwnerReferences[0].Name = "m2"
		otherMachine.Spec.ClusterName = "c2"
		ownedBySet := talosConfig()
		ownedBySet.Name = "owned-by-set"
		ownedBySet.OwnerReferences[0].Kind = "MachineSet"
		notController := talosConfig()
		notController.Name = "not-controller"
		notController.OwnerReferences[0].Controller = nil
		return []client.Object{talosConfig(), otherNamespace, otherMachine, ownedBySet, notController}
	}

	for _, tc := range []struct {
		name  string
		index string
		event client.Object
		want  []string
	}{
		{name: machineKind, index: machineOwnerIndex, event: machine(), want: []string{testConfig}},
		{name: "NetworkConfiguration of the Machine", index: machineOwnerIndex, event: networkConfiguration(), want: []string{testConfig}},
		{name: "KubernetesCluster", index: clusterNameIndex, event: kubernetesCluster(),
			want: []string{testConfig, "not-controller", "owned-by-set"}},
		{name: "Machine without TalosConfigs", index: machineOwnerIndex,
			event: &vitistackv1alpha3.Machine{Name: "m3", Namespace: testNamespace}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := fake.NewClientBuilder().WithScheme(testScheme(t)).
				WithObjects(configs()...).
				WithIndex(&talosv1alpha3.TalosConfig{}, machineOwnerIndex, controllingMachineName).
				WithIndex(&talosv1alpha3.TalosConfig{}, clusterNameIndex, clusterName).
				Build()
			r := &TalosConfigReconciler{Client: c}

			reqs := r.configsIndexedBy(tc.index)(testCtx(t), tc.event)
			got := make([]string, 0, len(reqs))
			for _, req := range reqs {
				if req.Namespace != testNamespace {
					t.Errorf("request %s in namespace %s, want %s", req.Name, req.Namespace, testNamespace)
				}
				got = append(got, req.Name)
			}
			slices.Sort(got)
			if !slices.Equal(got, tc.want) {
				t.Errorf("requests = [%s], want [%s]", strings.Join(got, " "), strings.Join(tc.want, " "))
			}
		})
	}
}
