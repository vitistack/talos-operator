package vitistack

import (
	"errors"
	"fmt"

	"github.com/vitistack/talos-operator/internal/controller/outcome"
)

// checkUpgrades asks Talos whether every control plane running another
// version than targetVersion can move to it, with the cluster's declared
// Kubernetes version. A refusal halts the cluster before any node is drained, so a
// rollout never starts that cannot finish. Nodes Talos could not be read from
// are not checked; nextControlPlaneStep waits for them.
func (r *KubernetesClusterReconciler) checkUpgrades(nodes []controlPlaneNode, targetVersion, kubernetesVersion string) error {
	for _, n := range nodes {
		if n.info.OSVersion == "" || n.info.OSVersion == targetVersion {
			continue
		}
		err := r.Talos.CheckUpgrade(n.info.OSVersion, targetVersion, kubernetesVersion)
		if err == nil {
			continue
		}
		err = fmt.Errorf("checking upgrade of %s from %s to %s: %w", n.name, n.info.OSVersion, targetVersion, err)
		if rejected, ok := errors.AsType[*outcome.RejectedError](err); ok {
			return &refusedError{Message: rejected.Message, Err: err}
		}
		return &stepError{Message: "Could not check the upgrade of control plane node " + n.name, Err: err}
	}
	return nil
}
