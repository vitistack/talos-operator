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
	"bytes"
	"slices"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	vitistackv1alpha1 "github.com/vitistack/common/pkg/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// testNamespacePrefix names the namespace each spec creates.
const testNamespacePrefix = "kc-"

var _ = Describe("KubernetesCluster Controller", func() {
	It("writes the upgrade condition to the status on a real API server", func() {
		ns := &corev1.Namespace{GenerateName: testNamespacePrefix}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())

		cluster := envtestCluster(ns.Name)
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())

		r := &KubernetesClusterReconciler{Client: k8sClient, Scheme: scheme.Scheme, Talos: &fakeTalos{}, Workload: &fakeWorkload{}}
		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeueUpgradeWait}))

		var got vitistackv1alpha1.KubernetesCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cluster), &got)).To(Succeed())
		Expect(got.Status.Conditions).To(ContainElement(HaveField("Reason", reasonWaitingForCredentials)))
	})

	It("lets a cluster handed back to v1 be deleted", func() {
		ns := &corev1.Namespace{GenerateName: testNamespacePrefix}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())

		cluster := envtestCluster(ns.Name)
		cluster.Annotations = nil
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		Expect(k8sClient.Delete(ctx, cluster)).To(Succeed())

		talos := &fakeTalos{}
		r := &KubernetesClusterReconciler{Client: k8sClient, Scheme: scheme.Scheme, Talos: talos, Workload: &fakeWorkload{}}
		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))
		Expect(talos.upgraded).To(BeEmpty())

		err = k8sClient.Get(ctx, client.ObjectKeyFromObject(cluster), &vitistackv1alpha1.KubernetesCluster{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "cluster still exists: %v", err)
	})

	It("creates one surge machine for the outdated worker of a managed cluster and waits for it", func() {
		ns := &corev1.Namespace{GenerateName: testNamespacePrefix}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1.Secret{
			Name: testClusterID, Namespace: ns.Name,
			Data: map[string][]byte{talosconfigKey: []byte("talosconfig"), kubeconfigKey: []byte("kubeconfig")},
		})).To(Succeed())

		cluster := envtestCluster(ns.Name)
		cluster.Spec.Topology.Workers.NodePools = []vitistackv1alpha1.KubernetesClusterNodePool{{
			Name: "a", MachineClass: "local", Provider: testProvider, Version: testK8sVersion, Replicas: 2,
			Autoscaling: vitistackv1alpha1.KubernetesClusterAutoscalingSpec{ScalingRules: []string{}},
			Metadata:    vitistackv1alpha1.KubernetesClusterSpecMetadataDetails{Labels: map[string]string{}, Annotations: map[string]string{}},
			Taint:       []vitistackv1alpha1.KubernetesClusterTaint{},
			Storage:     []vitistackv1alpha1.KubernetesClusterStorage{},
		}}
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())

		for _, m := range []*vitistackv1alpha1.Machine{
			machine(cp0, controlPlaneRole, cp0IP),
			worker("wrk-current", "a", wrk0IP, 0),
			worker("wrk-outdated", "a", wrk1IP, 0),
		} {
			m.Namespace = ns.Name
			m.Spec.Provider = vitistackv1alpha1.MachineProviderTypeKubevirt
			status := m.Status
			Expect(k8sClient.Create(ctx, m)).To(Succeed())
			m.Status = status
			Expect(k8sClient.Status().Update(ctx, m)).To(Succeed())
		}

		talos := &fakeTalos{nodes: map[string]NodeInfo{
			cp0IP:  running(cp0Node, testTargetVersion),
			wrk0IP: running("wrk-current", testTargetVersion),
			wrk1IP: running("wrk-outdated", oldTalosVersion),
		}}
		r := &KubernetesClusterReconciler{
			Client: k8sClient, Scheme: scheme.Scheme, Talos: talos, Workload: &fakeWorkload{},
			Rand: bytes.NewReader([]byte{0xd3, 0x4d, 0xbe, 0xef}),
		}
		reconcile := func() ctrl.Result {
			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
			Expect(err).NotTo(HaveOccurred())
			return res
		}
		reason := func() string {
			var got vitistackv1alpha1.KubernetesCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cluster), &got)).To(Succeed())
			for _, c := range got.Status.Conditions {
				if c.Type == conditionTalosUpgrading {
					return c.Reason
				}
			}
			return ""
		}

		Expect(reconcile()).To(Equal(ctrl.Result{RequeueAfter: requeueUpgradeWait}))
		Expect(reason()).To(Equal(reasonReplacingWorker))

		var surge vitistackv1alpha1.Machine
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: testClusterID + "-a-d34d"}, &surge)).To(Succeed())
		Expect(surge.Annotations).To(HaveKeyWithValue(replacesAnnotation, "wrk-outdated"))
		Expect(metav1.IsControlledBy(&surge, cluster)).To(BeTrue())

		Expect(reconcile()).To(Equal(ctrl.Result{RequeueAfter: requeueUpgradeWait}))
		Expect(reason()).To(Equal(reasonWaitingForSurgeNode))
		var machines vitistackv1alpha1.MachineList
		Expect(k8sClient.List(ctx, &machines, client.InNamespace(ns.Name))).To(Succeed())
		Expect(machines.Items).To(HaveLen(4))
		Expect(talos.upgraded).To(BeEmpty())
	})

	It("rolls the control planes one at a time and owns status.upgrade only while a node upgrades", func() {
		ns := &corev1.Namespace{GenerateName: testNamespacePrefix}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1.Secret{
			Name: testClusterID, Namespace: ns.Name,
			Data: map[string][]byte{talosconfigKey: []byte("talosconfig"), kubeconfigKey: []byte("kubeconfig")},
		})).To(Succeed())

		cluster := envtestCluster(ns.Name)
		cluster.Spec.Topology.ControlPlane.Replicas = 3
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())

		nodeNames := map[string]string{cp0IP: cp0Node, cp1IP: cp1Node, cp2IP: cp2Node}
		for _, m := range []*vitistackv1alpha1.Machine{
			machine(cp2, controlPlaneRole, cp2IP),
			machine(cp0, controlPlaneRole, cp0IP),
			machine(cp1, controlPlaneRole, cp1IP),
		} {
			m.Namespace = ns.Name
			m.Spec.Provider = vitistackv1alpha1.MachineProviderTypeKubevirt
			status := m.Status
			Expect(k8sClient.Create(ctx, m)).To(Succeed())
			m.Status = status
			Expect(k8sClient.Status().Update(ctx, m)).To(Succeed())
		}

		talos := &fakeTalos{nodes: map[string]NodeInfo{}}
		for ip, name := range nodeNames {
			talos.nodes[ip] = running(name, oldTalosVersion)
		}
		workload := &fakeWorkload{cordoned: map[string]bool{}}
		r := &KubernetesClusterReconciler{Client: k8sClient, Scheme: scheme.Scheme, Talos: talos, Workload: workload}

		// pass is what one Reconcile left behind.
		type pass struct {
			reason   string
			upgrade  string
			cordoned string
		}
		var passes []pass
		for range 20 {
			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
			Expect(err).NotTo(HaveOccurred())

			// Play the nodes: a drained node stays cordoned until uncordoned,
			// and a rebooted node comes back on a new boot running what was
			// installed.
			for _, n := range workload.drained {
				if !slices.Contains(workload.uncordoned, n) {
					workload.cordoned[n] = true
				}
			}
			for _, ip := range talos.rebooted {
				if talos.nodes[ip].BootID == bootID(nodeNames[ip]) {
					n := running(nodeNames[ip], testTargetVersion)
					n.BootID += "-new"
					talos.nodes[ip] = n
				}
			}

			var got vitistackv1alpha1.KubernetesCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cluster), &got)).To(Succeed())
			Expect(got.Status.Conditions).To(HaveLen(1))
			p := pass{reason: got.Status.Conditions[0].Reason}
			if u := got.Status.Upgrade; u != nil {
				p.upgrade = u.Machine
				Expect(u.TalosVersion).To(Equal(testTargetVersion))
			}
			Expect(ownsStatusUpgrade(&got)).To(Equal(p.upgrade != ""), "field manager owns status.upgrade")
			for n, cordoned := range workload.cordoned {
				if cordoned {
					Expect(p.cordoned).To(BeEmpty(), "more than one node cordoned")
					p.cordoned = n
				}
			}
			passes = append(passes, p)

			if p.reason == reasonUpgradeCompleted {
				Expect(res).To(Equal(ctrl.Result{}))
				break
			}
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeueUpgradeWait}))
		}

		Expect(passes).To(Equal([]pass{
			{reasonUpgradingControlPlane, cp0, cp0Node},
			{reasonRebootingNode, cp0, cp0Node},
			{reasonUpgradingControlPlane, "", ""},
			{reasonUpgradingControlPlane, cp1, cp1Node},
			{reasonRebootingNode, cp1, cp1Node},
			{reasonUpgradingControlPlane, "", ""},
			{reasonUpgradingControlPlane, cp2, cp2Node},
			{reasonRebootingNode, cp2, cp2Node},
			{reasonUpgradingControlPlane, "", ""},
			{reasonUpgradeCompleted, "", ""},
		}))
		Expect(talos.upgraded).To(Equal([]string{cp0IP, cp1IP, cp2IP}))
		Expect(talos.forfeited).To(Equal([]string{cp0IP, cp1IP, cp2IP}))
		Expect(talos.rebooted).To(Equal([]string{cp0IP, cp1IP, cp2IP}))
		Expect(workload.uncordoned).To(Equal([]string{cp0Node, cp1Node, cp2Node}))
	})
})

// ownsStatusUpgrade reports whether the reconciler's field manager owns
// status.upgrade, which it must to be able to drop the field again.
func ownsStatusUpgrade(cluster *vitistackv1alpha1.KubernetesCluster) bool {
	for _, f := range cluster.ManagedFields {
		if f.Manager == string(StatusFieldOwner) && f.Subresource == "status" && f.FieldsV1 != nil &&
			strings.Contains(f.FieldsV1.GetRawString(), `"f:upgrade"`) {
			return true
		}
	}
	return false
}

// envtestCluster returns a KubernetesCluster that passes CRD validation, with
// our finalizer, one control plane, and no worker pools.
func envtestCluster(namespace string) *vitistackv1alpha1.KubernetesCluster {
	return &vitistackv1alpha1.KubernetesCluster{
		Name: "cluster", Namespace: namespace, Finalizers: []string{finalizerName},
		Annotations: map[string]string{vitistackv1alpha1.ManagedByAnnotation: managedByV2},
		Spec: vitistackv1alpha1.KubernetesClusterSpec{
			Cluster: vitistackv1alpha1.KubernetesClusterSpecData{
				ClusterUID: "00000000-0000-0000-0000-000000000001", ClusterId: testClusterID,
				Provider: testProvider, Datacenter: "dc", Region: "r", Zone: "z", Project: "p",
				Workspace: "w", Workorder: "wo", Environment: "dev", NetworkNamespaceName: "nn",
				OSVersion: testTargetVersion,
			},
			Topology: vitistackv1alpha1.KubernetesClusterSpecTopology{
				Version: testK8sVersion,
				ControlPlane: vitistackv1alpha1.KubernetesClusterSpecControlPlane{
					Replicas: 1, Version: testK8sVersion, Provider: testProvider, MachineClass: "local",
					Metadata: vitistackv1alpha1.KubernetesClusterSpecMetadataDetails{Labels: map[string]string{}, Annotations: map[string]string{}},
					Storage:  []vitistackv1alpha1.KubernetesClusterStorage{},
				},
				Workers: vitistackv1alpha1.KubernetesClusterWorkers{NodePools: []vitistackv1alpha1.KubernetesClusterNodePool{}},
			},
		},
	}
}
