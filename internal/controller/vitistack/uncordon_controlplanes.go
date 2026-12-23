package vitistack

import (
	"context"
	"fmt"

	"github.com/go-logr/logr"
	ctrl "sigs.k8s.io/controller-runtime"
)

// finishControlPlane gives a control plane node that is ready on its new boot
// its workloads back and drops the install record from its TalosConfig.
func (r *KubernetesClusterReconciler) finishControlPlane(ctx context.Context, statusPatch *kcStatusPatch, kubeconfig []byte, target controlPlaneNode) (ctrl.Result, error) {
	log := logr.FromContextAsSlogLogger(ctx)

	uncordoned, err := r.uncordonControlPlane(ctx, kubeconfig, target)
	if err != nil {
		return ctrl.Result{}, err
	}
	if uncordoned {
		log.Info("Uncordoned upgraded control plane node", "machine", target.name, "node", target.info.NodeName)
	}
	if err := r.applyInstall(ctx, target.config, nil); err != nil {
		return ctrl.Result{}, &stepError{
			Message: "Could not clear the install record of control plane node " + target.name,
			Err:     fmt.Errorf("clearing install record of %s: %w", target.name, err),
		}
	}
	statusPatch.SetCondition(upgradingCondition(reasonUpgradingControlPlane, "Upgraded control plane node "+target.name))
	return ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
}

// uncordonControlPlanes uncordons the first of nodes, in name order, that a
// drain left cordoned without an install, e.g. when the target moved away
// before the drain finished. It reports done once none was left.
func (r *KubernetesClusterReconciler) uncordonControlPlanes(ctx context.Context, statusPatch *kcStatusPatch, kubeconfig []byte, nodes []controlPlaneNode) (bool, ctrl.Result, error) {
	for _, n := range nodes {
		uncordoned, err := r.uncordonControlPlane(ctx, kubeconfig, n)
		if err != nil {
			return false, ctrl.Result{}, err
		}
		if uncordoned {
			logr.FromContextAsSlogLogger(ctx).Info("Uncordoned control plane node left cordoned", "machine", n.name, "node", n.info.NodeName)
			statusPatch.SetCondition(upgradingCondition(reasonUpgradingControlPlane, "Uncordoned control plane node "+n.name))
			return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
		}
	}
	return true, ctrl.Result{}, nil
}

// uncordonControlPlane makes control plane node n schedulable again if a
// drain cordoned it, and reports whether it did.
func (r *KubernetesClusterReconciler) uncordonControlPlane(ctx context.Context, kubeconfig []byte, n controlPlaneNode) (bool, error) {
	uncordoned, err := r.Workload.Uncordon(ctx, kubeconfig, n.info.NodeName)
	if err != nil {
		return false, &stepError{
			Reason:  reasonWorkloadUnreachable,
			Message: "Could not uncordon control plane node " + n.name,
			Err:     fmt.Errorf("uncordoning node %s: %w", n.info.NodeName, err),
		}
	}
	return uncordoned, nil
}
