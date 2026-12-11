/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package vitistack

import (
	"github.com/go-logr/logr"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	vitistackv1alpha1 "github.com/vitistack/common/pkg/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var _ = Describe("KubernetesCluster Controller", func() {
	It("writes the upgrade condition to the status on a real API server", func() {
		ns := &corev1.Namespace{GenerateName: "kc-"}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())

		cluster := &vitistackv1alpha1.KubernetesCluster{
			Name: "cluster", Namespace: ns.Name, Finalizers: []string{finalizerName},
			Spec: vitistackv1alpha1.KubernetesClusterSpec{
				Cluster: vitistackv1alpha1.KubernetesClusterSpecData{
					ClusterUID: "00000000-0000-0000-0000-000000000001", ClusterId: testClusterID,
					Provider: testProvider, Datacenter: "dc", Region: "r", Zone: "z", Project: "p",
					Workspace: "w", Workorder: "wo", Environment: "dev", NetworkNamespaceName: "nn",
					OSVersion: testTalosVersion,
				},
				Topology: vitistackv1alpha1.KubernetesClusterSpecTopology{
					Version: "1.36.3",
					ControlPlane: vitistackv1alpha1.KubernetesClusterSpecControlPlane{
						Replicas: 1, Version: "1.36.3", Provider: testProvider, MachineClass: "local",
						Metadata: vitistackv1alpha1.KubernetesClusterSpecMetadataDetails{Labels: map[string]string{}, Annotations: map[string]string{}},
						Storage:  []vitistackv1alpha1.KubernetesClusterStorage{},
					},
					Workers: vitistackv1alpha1.KubernetesClusterWorkers{NodePools: []vitistackv1alpha1.KubernetesClusterNodePool{}},
				},
			},
		}
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())

		r := &KubernetesClusterReconciler{Client: k8sClient, Scheme: scheme.Scheme, Talos: &fakeTalos{}, Workload: &fakeWorkload{}}
		res, err := r.Reconcile(logr.NewContext(ctx, logr.Discard()), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeueUpgradeWait}))

		var got vitistackv1alpha1.KubernetesCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cluster), &got)).To(Succeed())
		Expect(got.Status.Conditions).To(ContainElement(HaveField("Reason", reasonWaitingForCredentials)))
	})
})
