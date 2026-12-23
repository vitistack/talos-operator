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
	"errors"
	"slices"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"
	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
	"github.com/vitistack/talos-operator/internal/controller/outcome"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// testNamespacePrefix names the namespace each spec creates.
const testNamespacePrefix = "kc-"

var _ = Describe("KubernetesCluster Controller", func() {
	It("writes the upgrade condition to the status on a real API server", func() {
		ns := envtestNamespace()
		cluster := envtestCluster(ns.Name)
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())

		r := &KubernetesClusterReconciler{Client: k8sClient, Scheme: scheme.Scheme, Talos: &fakeTalos{}, ImageFactory: &fakeImageFactory{schematicID: testSchematicID}, Workload: &fakeWorkload{}}
		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeueUpgradeWait}))

		var got vitistackv1alpha3.KubernetesCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cluster), &got)).To(Succeed())
		Expect(got.Status.Conditions).To(ContainElement(HaveField("Reason", reasonWaitingForCredentials)))
	})

	It("lets a cluster handed back to v1 be deleted", func() {
		ns := envtestNamespace()
		cluster := envtestCluster(ns.Name)
		cluster.Annotations = nil
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		Expect(k8sClient.Delete(ctx, cluster)).To(Succeed())

		talos := &fakeTalos{}
		r := &KubernetesClusterReconciler{Client: k8sClient, Scheme: scheme.Scheme, Talos: talos, ImageFactory: &fakeImageFactory{schematicID: testSchematicID}, Workload: &fakeWorkload{}}
		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))
		Expect(talos.upgraded).To(BeEmpty())

		err = k8sClient.Get(ctx, client.ObjectKeyFromObject(cluster), &vitistackv1alpha3.KubernetesCluster{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "cluster still exists: %v", err)
	})

	It("rolls the control planes one at a time and owns status.install only while a node upgrades", func() {
		ns := envtestNamespace()
		cluster := envtestCluster(ns.Name)
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		envtestControlPlanes(cluster)

		nodeNames := map[string]string{cp0IP: cp0Node, cp1IP: cp1Node, cp2IP: cp2Node}
		talos := &fakeTalos{nodes: map[string]NodeInfo{}}
		for ip, name := range nodeNames {
			talos.nodes[ip] = running(name, oldTalosVersion)
		}
		workload := &fakeWorkload{cordoned: map[string]bool{}}
		r := &KubernetesClusterReconciler{Client: k8sClient, Scheme: scheme.Scheme, Talos: talos, ImageFactory: &fakeImageFactory{schematicID: testSchematicID}, Workload: workload}

		// pass is what one Reconcile left behind.
		type pass struct {
			reason   string
			upgraded metav1.ConditionStatus
			install  string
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

			var got vitistackv1alpha3.KubernetesCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cluster), &got)).To(Succeed())
			Expect(got.Status.Conditions).To(HaveLen(2))
			p := pass{
				reason:   meta.FindStatusCondition(got.Status.Conditions, conditionUpgrading).Reason,
				upgraded: meta.FindStatusCondition(got.Status.Conditions, conditionControlPlaneUpgraded).Status,
			}

			var configs talosv1alpha3.TalosConfigList
			Expect(k8sClient.List(ctx, &configs, client.InNamespace(ns.Name))).To(Succeed())
			for _, c := range configs.Items {
				Expect(ownsStatusInstall(&c)).To(Equal(c.Status.Install != nil), "field manager owns status.install of %s", c.Name)
				if c.Status.Install == nil {
					continue
				}
				Expect(p.install).To(BeEmpty(), "more than one install recorded")
				Expect(c.Status.Install.OSVersion).To(Equal(testTargetVersion))
				p.install = c.Name
			}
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
			{reasonUpgradingControlPlane, metav1.ConditionFalse, cp0, cp0Node},
			{reasonRebootingNode, metav1.ConditionFalse, cp0, cp0Node},
			{reasonUpgradingControlPlane, metav1.ConditionFalse, "", ""},
			{reasonUpgradingControlPlane, metav1.ConditionFalse, cp1, cp1Node},
			{reasonRebootingNode, metav1.ConditionFalse, cp1, cp1Node},
			{reasonUpgradingControlPlane, metav1.ConditionFalse, "", ""},
			{reasonUpgradingControlPlane, metav1.ConditionFalse, cp2, cp2Node},
			{reasonRebootingNode, metav1.ConditionFalse, cp2, cp2Node},
			{reasonUpgradingControlPlane, metav1.ConditionFalse, "", ""},
			{reasonUpgradeCompleted, metav1.ConditionTrue, "", ""},
		}))
		Expect(talos.upgraded).To(Equal([]string{cp0IP, cp1IP, cp2IP}))
		declared := "factory.example/nocloud-installer/abc123:" + testTargetVersion
		Expect(talos.images).To(Equal([]string{declared, declared, declared}))
		Expect(talos.forfeited).To(Equal([]string{cp0IP, cp1IP, cp2IP}))
		Expect(talos.rebooted).To(Equal([]string{cp0IP, cp1IP, cp2IP}))
		Expect(workload.uncordoned).To(Equal([]string{cp0Node, cp1Node, cp2Node}))
	})

	It("stops after a refused upgrade until the cluster is paused and unpaused", func() {
		ns := envtestNamespace()
		cluster := envtestCluster(ns.Name)
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		envtestControlPlanes(cluster)

		talos := &fakeTalos{
			nodes:     onOldVersion(),
			checkErrs: map[string]error{oldTalosVersion: &outcome.RejectedError{Message: testRejection}},
		}
		r := &KubernetesClusterReconciler{Client: k8sClient, Scheme: scheme.Scheme, Talos: talos, ImageFactory: &fakeImageFactory{schematicID: testSchematicID}, Workload: &fakeWorkload{}}
		req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)}

		_, err := r.Reconcile(ctx, req)
		Expect(errors.Is(err, reconcile.TerminalError(nil))).To(BeTrue(), "err = %v", err)
		res, err := r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))
		Expect(talos.checked).To(HaveLen(1))

		talos.checkErrs = nil
		for _, paused := range []bool{true, false} {
			var got vitistackv1alpha3.KubernetesCluster
			Expect(k8sClient.Get(ctx, req.NamespacedName, &got)).To(Succeed())
			got.Spec.Paused = paused
			Expect(k8sClient.Update(ctx, &got)).To(Succeed())
			_, err := r.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())
		}

		Expect(talos.upgraded).To(Equal([]string{cp0IP}))
		var got vitistackv1alpha3.KubernetesCluster
		Expect(k8sClient.Get(ctx, req.NamespacedName, &got)).To(Succeed())
		Expect(meta.FindStatusCondition(got.Status.Conditions, conditionReady)).To(BeNil())
	})

	It("retries a rejection at the same generation and clears it once past", func() {
		ns := envtestNamespace()
		cluster := envtestCluster(ns.Name)
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		envtestControlPlanes(cluster)

		talos := &fakeTalos{nodes: onOldVersion(), nodeErr: &outcome.RejectedError{Message: "Talos node rejected the credentials"}}
		r := &KubernetesClusterReconciler{Client: k8sClient, Scheme: scheme.Scheme, Talos: talos, ImageFactory: &fakeImageFactory{schematicID: testSchematicID}, Workload: &fakeWorkload{}}
		req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)}

		_, err := r.Reconcile(ctx, req)
		Expect(err).To(HaveOccurred())
		Expect(errors.Is(err, reconcile.TerminalError(nil))).To(BeFalse(), "err = %v", err)
		var got vitistackv1alpha3.KubernetesCluster
		Expect(k8sClient.Get(ctx, req.NamespacedName, &got)).To(Succeed())
		generation := got.Generation
		Expect(meta.FindStatusCondition(got.Status.Conditions, conditionReady)).To(HaveField("Reason", conditionReadyReasonError))

		// The credentials are fixed outside the spec.
		talos.nodeErr = nil
		_, err = r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(talos.upgraded).To(Equal([]string{cp0IP}))
		Expect(k8sClient.Get(ctx, req.NamespacedName, &got)).To(Succeed())
		Expect(got.Generation).To(Equal(generation))
		Expect(meta.FindStatusCondition(got.Status.Conditions, conditionReady)).To(BeNil())
	})
})

// ownsStatusInstall reports whether the reconciler's field manager owns
// status.install, which it must to be able to drop the field again.
func ownsStatusInstall(config *talosv1alpha3.TalosConfig) bool {
	for _, f := range config.ManagedFields {
		if f.Manager == string(StatusFieldOwner) && f.Subresource == "status" && f.FieldsV1 != nil &&
			strings.Contains(f.FieldsV1.GetRawString(), `"f:install"`) {
			return true
		}
	}
	return false
}

// envtestControlPlanes creates the cluster's credentials Secrets and three
// control plane Machines with addresses and TalosConfigs.
func envtestControlPlanes(cluster *vitistackv1alpha3.KubernetesCluster) {
	for _, s := range []*corev1.Secret{talosSecrets(), kubeconfigSecret()} {
		s.Namespace = cluster.Namespace
		Expect(k8sClient.Create(ctx, s)).To(Succeed())
	}
	for _, m := range []*vitistackv1alpha3.Machine{
		machine(cp2, vitistackv1alpha3.RoleControlPlane, cp2IP),
		machine(cp0, vitistackv1alpha3.RoleControlPlane, cp0IP),
		machine(cp1, vitistackv1alpha3.RoleControlPlane, cp1IP),
	} {
		m.Namespace = cluster.Namespace
		m.Labels[vitistackv1alpha3.ClusterLabel] = cluster.Name
		status := m.Status
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		m.Status = status
		Expect(k8sClient.Status().Update(ctx, m)).To(Succeed())

		config := talosConfig(m.Name)
		config.Namespace = cluster.Namespace
		config.Spec.ClusterName = cluster.Name
		Expect(k8sClient.Create(ctx, config)).To(Succeed())
	}
}

// envtestNamespace creates a namespace for one spec.
func envtestNamespace() *corev1.Namespace {
	ns := &corev1.Namespace{GenerateName: testNamespacePrefix}
	Expect(k8sClient.Create(ctx, ns)).To(Succeed())
	return ns
}

// envtestCluster creates a KubernetesClusterClass served by us, named after
// the namespace because classes are cluster-scoped, and returns a
// KubernetesCluster of that class with our finalizer.
func envtestCluster(namespace string) *vitistackv1alpha3.KubernetesCluster {
	Expect(k8sClient.Create(ctx, testClass(namespace, clusterProviderName))).To(Succeed())
	cluster := testCluster()
	cluster.Namespace = namespace
	cluster.Generation = 0
	cluster.Finalizers = []string{finalizerName}
	cluster.Spec.ClassName = namespace
	cluster.Spec.OSVersion = testTargetVersion
	return cluster
}
