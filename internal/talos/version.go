package talos

import (
	"fmt"

	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/compatibility"

	"github.com/vitistack/talos-operator/internal/controller/outcome"
)

// CheckUpgrade implements vitistack.TalosUpgrader. It applies the support
// matrix of the Talos machinery this operator is built with, the same rules
// talosctl and Talos itself use: a target newer than machinery knows is
// refused, and downgrades are allowed only where Talos allows them.
func (c *Client) CheckUpgrade(nodeVersion, targetVersion, kubernetesVersion string) error {
	node, err := compatibility.ParseTalosVersion(&machine.VersionInfo{Tag: nodeVersion})
	if err != nil {
		return &outcome.RejectedError{Message: "Talos version " + nodeVersion + " of the node is not a version", Err: err}
	}
	target, err := compatibility.ParseTalosVersion(&machine.VersionInfo{Tag: targetVersion})
	if err != nil {
		return &outcome.RejectedError{Message: "Target Talos version " + targetVersion + " is not a version", Err: err}
	}
	if err := target.UpgradeableFrom(node); err != nil {
		return &outcome.RejectedError{
			Message: "Talos does not support going from " + nodeVersion + " to " + targetVersion,
			Err:     fmt.Errorf("checking upgrade from %s to %s: %w", nodeVersion, targetVersion, err),
		}
	}

	if kubernetesVersion == "" {
		return nil
	}
	kubernetes, err := compatibility.ParseKubernetesVersion(kubernetesVersion)
	if err != nil {
		return &outcome.RejectedError{Message: "Kubernetes version " + kubernetesVersion + " is not a version", Err: err}
	}
	if err := kubernetes.SupportedWith(target); err != nil {
		return &outcome.RejectedError{
			Message: "Talos " + targetVersion + " does not support Kubernetes " + kubernetesVersion,
			Err:     fmt.Errorf("checking kubernetes %s with talos %s: %w", kubernetesVersion, targetVersion, err),
		}
	}
	return nil
}
