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

package talos

import (
	"os"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
	talosv1alpha3ac "github.com/vitistack/talos-operator/api/talos/v1alpha3/applyconfiguration/talos/v1alpha3"
)

// clusterProviderOwner is the field owner the cluster provider writes
// status.install under (ADR 0022).
const clusterProviderOwner client.FieldOwner = "talos-operator.vitistack.io/talos-provisioning-controller"

var _ = Describe("TalosConfig Controller", func() {
	var (
		namespace string
		builder   *fakeBuilder
		r         *TalosConfigReconciler
		config    *talosv1alpha3.TalosConfig
		// withHardware is the Machine as its provider reports it later.
		withHardware *vitistackv1alpha3.Machine
	)

	// reconcile runs one pass and returns its result and the TalosConfig as
	// the API server has it afterwards.
	reconcile := func() (ctrl.Result, talosv1alpha3.TalosConfig) {
		GinkgoHelper()
		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(config)})
		Expect(err).NotTo(HaveOccurred())
		var got talosv1alpha3.TalosConfig
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(config), &got)).To(Succeed())
		return res, got
	}
	// expectWaiting runs a pass that waits with reason. Watched inputs don't
	// requeue; polled ones do.
	expectWaiting := func(reason string, want ctrl.Result) {
		GinkgoHelper()
		res, got := reconcile()
		Expect(res).To(Equal(want))
		ready := meta.FindStatusCondition(got.Status.Conditions, conditionBootstrapReady)
		Expect(ready).NotTo(BeNil())
		Expect(ready.Reason).To(Equal(reason))
		Expect(builder.intent).To(BeNil())
	}

	BeforeEach(func() {
		ns := &corev1.Namespace{GenerateName: "tc-"}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		namespace = ns.Name
		builder = newFakeBuilder()
		r = &TalosConfigReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), Builder: builder}

		m := machine()
		m.Namespace = namespace
		hw := m.Status.Hardware
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		config = talosConfig()
		config.Namespace = namespace
		config.Generation, config.UID = 0, ""
		config.OwnerReferences[0].UID = m.UID
		Expect(k8sClient.Create(ctx, config)).To(Succeed())
		DeferCleanup(func() {
			// Classes and TalosClusterConfigs are cluster-scoped.
			_ = k8sClient.Delete(ctx, &vitistackv1alpha3.KubernetesClusterClass{Name: namespace})
			_ = k8sClient.Delete(ctx, &talosv1alpha3.TalosClusterConfig{Name: namespace})
		})
		m.Status.Hardware = hw
		withHardware = m
	})

	It("waits for each input, then writes the bootstrap data once", func() {
		By("waiting for the Machine's hardware")
		expectWaiting(reasonWaitingForMachine, ctrl.Result{})
		Expect(k8sClient.Status().Update(ctx, withHardware)).To(Succeed())

		By("waiting for the KubernetesCluster's endpoint")
		cluster := kubernetesCluster()
		cluster.Namespace = namespace
		cluster.Spec.ClassName = namespace
		endpoint := cluster.Status.Endpoint
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		expectWaiting(reasonWaitingForCluster, ctrl.Result{})
		cluster.Status.Endpoint = endpoint
		Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())

		By("waiting for the class's TalosClusterConfig")
		class := clusterClass()
		class.Name = namespace
		class.Spec.ClusterProvider.ParametersRef.Name = namespace
		Expect(k8sClient.Create(ctx, class)).To(Succeed())
		expectWaiting(reasonWaitingForClusterConfig, ctrl.Result{RequeueAfter: requeueInputWait})
		params := clusterConfig()
		params.Name = namespace
		Expect(k8sClient.Create(ctx, params)).To(Succeed())

		By("waiting for the Machine's address")
		nc := networkConfiguration()
		nc.Namespace = namespace
		ncStatus := nc.Status
		Expect(k8sClient.Create(ctx, nc)).To(Succeed())
		expectWaiting(reasonWaitingForAddress, ctrl.Result{})
		nc.Status = ncStatus
		Expect(k8sClient.Status().Update(ctx, nc)).To(Succeed())

		By("waiting for the cluster's secrets")
		expectWaiting(reasonWaitingForSecrets, ctrl.Result{RequeueAfter: requeueInputWait})
		secrets := clusterSecrets()
		secrets.Namespace = namespace
		Expect(k8sClient.Create(ctx, secrets)).To(Succeed())

		By("writing the bootstrap data")
		res, got := reconcile()
		Expect(res).To(Equal(ctrl.Result{}))
		checkIntent(GinkgoT(), builder.intent)
		Expect(got.Status.ObservedGeneration).To(Equal(got.Generation))
		Expect(got.Status.DataSecretName).To(Equal(config.Name + "-bootstrap"))
		Expect(got.Status.Image).To(Equal(testImage))
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, conditionBootstrapReady)).To(BeTrue())
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, conditionAccepted)).To(BeTrue())
		var data corev1.Secret
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: got.Status.DataSecretName}, &data)).To(Succeed())
		Expect(data.Data).To(Equal(map[string][]byte{"value": []byte("rendered"), "format": []byte("nocloud")}))
		owner := metav1.GetControllerOf(&data)
		Expect(owner).NotTo(BeNil())
		Expect(owner.UID).To(Equal(got.UID))
		Expect(*owner.BlockOwnerDeletion).To(BeTrue())

		By("not rendering again at the same generation")
		builder.intent = nil
		res, _ = reconcile()
		Expect(res).To(Equal(ctrl.Result{}))
		Expect(builder.intent).To(BeNil())

		By("not rendering again when the template it was copied from changes")
		tmpl := &talosv1alpha3.TalosConfigTemplate{Name: namespace, Spec: config.Spec.Template}
		Expect(k8sClient.Create(ctx, tmpl)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, tmpl) })
		got.Spec.TemplateRef = &talosv1alpha3.TemplateReference{Group: talosv1alpha3.GroupVersion.Group, Kind: "TalosConfigTemplate", Name: tmpl.Name}
		Expect(k8sClient.Update(ctx, &got)).To(Succeed())
		_, _ = reconcile()
		builder.intent = nil
		tmpl.Spec.Network.Nameservers = []string{"192.0.2.53"}
		Expect(k8sClient.Update(ctx, tmpl)).To(Succeed())
		res, _ = reconcile()
		Expect(res).To(Equal(ctrl.Result{}))
		Expect(builder.intent).To(BeNil())

		By("rendering again when the bootstrap data Secret is gone")
		Expect(k8sClient.Delete(ctx, &data)).To(Succeed())
		_, _ = reconcile()
		Expect(builder.intent).NotTo(BeNil())
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&data), &data)).To(Succeed())

		By("keeping status.install, which the cluster provider owns")
		install := talosv1alpha3ac.TalosConfig(config.Name, namespace).
			WithStatus(talosv1alpha3ac.TalosConfigStatus().WithInstall(talosv1alpha3ac.InstallStatus().WithOSVersion(testOSVersion).WithBootID("boot-1")))
		Expect(k8sClient.Status().Apply(ctx, install, clusterProviderOwner, client.ForceOwnership)).To(Succeed())
		Expect(k8sClient.Delete(ctx, &data)).To(Succeed())
		_, got = reconcile()
		Expect(got.Status.Install).To(Equal(&talosv1alpha3.InstallStatus{OSVersion: testOSVersion, BootID: "boot-1"}))
		Expect(ownsStatus(&got, string(fieldOwner), `"f:dataSecretName"`)).To(BeTrue())
		Expect(ownsStatus(&got, string(fieldOwner), `"f:install"`)).To(BeFalse())

		By("keeping our fields when the cluster provider drops status.install")
		Expect(k8sClient.Status().Apply(ctx, talosv1alpha3ac.TalosConfig(config.Name, namespace), clusterProviderOwner, client.ForceOwnership)).To(Succeed())
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(config), &got)).To(Succeed())
		Expect(got.Status.Install).To(BeNil())
		Expect(got.Status.DataSecretName).To(Equal(config.Name + "-bootstrap"))
	})
})

var _ = Describe("TalosConfig Controller in a manager", func() {
	// watchTimeout is well below requeueInputWait, so only a watch can start
	// the pass in time.
	const watchTimeout = 5 * time.Second

	It("renders as soon as a watched input is ready", func() {
		ns := &corev1.Namespace{GenerateName: "tc-mgr-"}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		namespace := ns.Name
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, &vitistackv1alpha3.KubernetesClusterClass{Name: namespace})
			_ = k8sClient.Delete(ctx, &talosv1alpha3.TalosClusterConfig{Name: namespace})
		})

		By("creating every input, the watched ones not ready yet")
		class := clusterClass()
		class.Name = namespace
		class.Spec.ClusterProvider.ParametersRef.Name = namespace
		params := clusterConfig()
		params.Name = namespace
		secrets := clusterSecrets()
		secrets.Namespace = namespace
		cluster := kubernetesCluster()
		cluster.Namespace, cluster.Spec.ClassName = namespace, namespace
		endpoint := cluster.Status.Endpoint
		nc := networkConfiguration()
		nc.Namespace = namespace
		ncStatus := nc.Status
		m := machine()
		m.Namespace = namespace
		hw := m.Status.Hardware
		for _, obj := range []client.Object{class, params, secrets, cluster, nc, m} {
			Expect(k8sClient.Create(ctx, obj)).To(Succeed())
		}
		config := talosConfig()
		config.Namespace = namespace
		config.Generation, config.UID = 0, ""
		config.OwnerReferences[0].UID = m.UID
		Expect(k8sClient.Create(ctx, config)).To(Succeed())

		startManager(&TalosConfigReconciler{Builder: &syncBuilder{builder: newFakeBuilder()}})
		readyReason := func() string {
			var got talosv1alpha3.TalosConfig
			if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(config), &got); err != nil {
				return err.Error()
			}
			if c := meta.FindStatusCondition(got.Status.Conditions, conditionBootstrapReady); c != nil {
				return c.Reason
			}
			return ""
		}
		Eventually(readyReason, watchTimeout).Should(Equal(reasonWaitingForMachine))

		By("starting a pass when the Machine reports its hardware")
		m.Status.Hardware = hw
		Expect(k8sClient.Status().Update(ctx, m)).To(Succeed())
		Eventually(readyReason, watchTimeout).Should(Equal(reasonWaitingForCluster))

		By("starting a pass when the KubernetesCluster reports its endpoint")
		cluster.Status.Endpoint = endpoint
		Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())
		Eventually(readyReason, watchTimeout).Should(Equal(reasonWaitingForAddress))

		By("starting a pass when the NetworkConfiguration reports the address")
		nc.Status = ncStatus
		Expect(k8sClient.Status().Update(ctx, nc)).To(Succeed())
		Eventually(readyReason, watchTimeout).Should(Equal(reasonDataWritten))
		var data corev1.Secret
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: config.Name + bootstrapSecretSuffix}, &data)).To(Succeed())
	})
})

var _ = Describe("Samples", func() {
	It("are accepted by the API server", func() {
		ns := &corev1.Namespace{GenerateName: "samples-"}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		for file, obj := range map[string]client.Object{
			"talos_v1alpha3_talosconfigtemplate.yaml": &talosv1alpha3.TalosConfigTemplate{},
			"talos_v1alpha3_talosclusterconfig.yaml":  &talosv1alpha3.TalosClusterConfig{},
			"talos_v1alpha3_talosconfig.yaml":         &talosv1alpha3.TalosConfig{},
		} {
			b, err := os.ReadFile(filepath.Join("..", "..", "..", "config", "samples", file))
			Expect(err).NotTo(HaveOccurred())
			Expect(yaml.UnmarshalStrict(b, obj)).To(Succeed(), file)
			if _, namespaced := obj.(*talosv1alpha3.TalosConfig); namespaced {
				obj.SetNamespace(ns.Name)
			}
			Expect(k8sClient.Create(ctx, obj)).To(Succeed(), file)
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, obj) })
		}
	})
})

// ownsStatus reports whether manager owns field in the status of config.
func ownsStatus(config *talosv1alpha3.TalosConfig, manager, field string) bool {
	for _, f := range config.ManagedFields {
		if f.Manager == manager && f.Subresource == "status" && f.FieldsV1 != nil && strings.Contains(f.FieldsV1.GetRawString(), field) {
			return true
		}
	}
	return false
}
