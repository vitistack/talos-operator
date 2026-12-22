package talos

import (
	"context"
	"log/slog"

	logr "github.com/go-logr/logr"
	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
)

// Field indexes on TalosConfig, so an event on an input finds the
// TalosConfigs rendered from it.
const (
	// machineOwnerIndex is the name of the Machine that controls a
	// TalosConfig. Its NetworkConfiguration has the same name.
	machineOwnerIndex = "talos.vitistack.io/controlling-machine"
	// clusterNameIndex is a TalosConfig's spec.clusterName.
	clusterNameIndex = "spec.clusterName"
)

// controllingMachine is the owner reference of the v1alpha3 Machine that
// controls obj, or nil if no Machine does.
func controllingMachine(obj metav1.Object) *metav1.OwnerReference {
	owner := metav1.GetControllerOfNoCopy(obj)
	if owner == nil || owner.Kind != machineKind || owner.APIVersion != vitistackv1alpha3.GroupVersion.String() {
		return nil
	}
	return owner
}

// controllingMachineName is the machineOwnerIndex value of a TalosConfig.
func controllingMachineName(obj client.Object) []string {
	owner := controllingMachine(obj)
	if owner == nil {
		return nil
	}
	return []string{owner.Name}
}

// clusterName is the clusterNameIndex value of a TalosConfig.
func clusterName(obj client.Object) []string {
	config, ok := obj.(*talosv1alpha3.TalosConfig)
	if !ok {
		return nil
	}
	return []string{config.Spec.ClusterName}
}

// configsIndexedBy maps an event on an input to the TalosConfigs in its
// namespace whose index value is the input's name.
func (r *TalosConfigReconciler) configsIndexedBy(index string) handler.MapFunc {
	return func(ctx context.Context, obj client.Object) []reconcile.Request {
		var configs talosv1alpha3.TalosConfigList
		err := r.List(ctx, &configs, client.InNamespace(obj.GetNamespace()), client.MatchingFields{index: obj.GetName()})
		if err != nil {
			// A map func can't return an error; the cache only fails here
			// when the index is missing, which is a wiring bug. The context
			// carries no logger here, so take the manager's.
			slog.New(logr.ToSlogHandler(ctrl.LoggerFrom(ctx))).Error("Could not list TalosConfigs", "index", index, "value", obj.GetName(), "err", err)
			return nil
		}
		requests := make([]reconcile.Request, 0, len(configs.Items))
		for i := range configs.Items {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&configs.Items[i])})
		}
		return requests
	}
}
