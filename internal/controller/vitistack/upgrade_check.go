package vitistack

import "fmt"

// checkUpgrades asks Talos whether every control plane running another
// version than targetVersion can move to it, with the cluster's declared
// Kubernetes version. A refusal is fatal before any node is drained, so a
// rollout never starts that cannot finish. Nodes Talos could not be read from
// are not checked; nextControlPlaneStep waits for them.
func (r *KubernetesClusterReconciler) checkUpgrades(nodes []controlPlaneNode, targetVersion, kubernetesVersion string) error {
	for _, n := range nodes {
		if n.info.OSVersion == "" || n.info.OSVersion == targetVersion {
			continue
		}
		if err := r.Talos.CheckUpgrade(n.info.OSVersion, targetVersion, kubernetesVersion); err != nil {
			return &stepError{
				Message: "Could not check the upgrade of control plane node " + n.name,
				Err:     fmt.Errorf("checking upgrade of %s from %s to %s: %w", n.name, n.info.OSVersion, targetVersion, err),
			}
		}
	}
	return nil
}
