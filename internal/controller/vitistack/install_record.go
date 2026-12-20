package vitistack

import (
	"context"
	"fmt"
	"strings"

	"github.com/go-logr/logr"
	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"
	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
	talosv1alpha3ac "github.com/vitistack/talos-operator/api/talos/v1alpha3/applyconfiguration/talos/v1alpha3"
	"github.com/vitistack/talos-operator/internal/controller/outcome"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// readTalosConfig returns the TalosConfig the Machine's bootstrap names, or
// nil while it names none or the TalosConfig does not exist yet. The read is
// cached: a pass that runs before the cache has seen a fresh install record
// installs the same image on the same drained node again, which is harmless.
func (r *KubernetesClusterReconciler) readTalosConfig(ctx context.Context, machine *vitistackv1alpha3.Machine) (*talosv1alpha3.TalosConfig, error) {
	if machine.Spec.Bootstrap == nil {
		return nil, nil
	}
	ref := machine.Spec.Bootstrap.ConfigRef
	if ref.Group != talosv1alpha3.GroupVersion.Group || ref.Kind != talosConfigKind {
		return nil, nil
	}
	var config talosv1alpha3.TalosConfig
	err := r.Get(ctx, client.ObjectKey{Namespace: machine.Namespace, Name: ref.Name}, &config)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, &stepError{
			Message: "Could not read the TalosConfig of control plane machine " + machine.Name,
			Err:     fmt.Errorf("getting talosconfig %s: %w", ref.Name, err),
		}
	}
	return &config, nil
}

// installConflict returns the step that reports a second install record, if
// there is one. Only one control plane is upgraded at a time, so a second
// record was not written by this flow and acting on either is unsafe.
func installConflict(nodes []controlPlaneNode) (controlPlaneStep, bool) {
	var recorded []string
	for _, n := range nodes {
		if n.install != nil {
			recorded = append(recorded, n.name)
		}
	}
	if len(recorded) < 2 {
		return controlPlaneStep{}, false
	}
	return controlPlaneStep{action: reportError, err: &outcome.RejectedError{
		Message: "Control plane nodes " + strings.Join(recorded[:len(recorded)-1], ", ") + " and " + recorded[len(recorded)-1] +
			" both have an install recorded; only one control plane may upgrade at a time",
	}}, true
}

// installedNotBooted reports whether targetVersion is installed on node n and
// n still runs the boot the install was recorded on. A node keeps reporting
// the old version as running and ready for a few seconds after Reboot
// returns; only its boot ID tells. An install of another target does not
// count: that node is installed over.
func installedNotBooted(n controlPlaneNode, targetVersion string) bool {
	return n.install != nil && n.info.BootID == n.install.BootID && n.install.OSVersion == targetVersion
}

// rebooted reports whether node n, whose install is recorded, is running and
// ready on a later boot. Talos drops its fallback boot entry only then; until
// then it may still roll back.
func rebooted(n controlPlaneNode) bool {
	return n.install != nil && n.info.BootID != n.install.BootID &&
		n.info.State == NodeStateRunning && n.info.Ready
}

// rolledBack reports whether node n booted again on another version than the
// targetVersion installed on it, i.e. Talos fell back to its old boot entry.
func rolledBack(n controlPlaneNode, targetVersion string) bool {
	return n.install != nil && n.info.BootID != n.install.BootID && n.info.State == NodeStateRunning &&
		n.install.OSVersion == targetVersion && n.info.OSVersion != targetVersion
}

// warnIfRolledBack logs when Talos rolled back the install of an earlier
// target. That is not fatal, as the spec has moved on and the node is
// upgraded again, but would otherwise go unnoticed.
func warnIfRolledBack(ctx context.Context, nodes []controlPlaneNode, targetVersion string) {
	for _, n := range nodes {
		if rebooted(n) && n.install.OSVersion != targetVersion && n.info.OSVersion != n.install.OSVersion {
			logr.FromContextAsSlogLogger(ctx).Warn("Talos rolled back the upgrade of control plane node",
				"machine", n.name, "installed", n.install.OSVersion, "running", n.info.OSVersion, "target", targetVersion)
		}
	}
}

// applyInstall sets status.install of a TalosConfig to install, or drops it
// when install is nil, under our field owner.
func (r *KubernetesClusterReconciler) applyInstall(ctx context.Context, config client.ObjectKey, install *talosv1alpha3ac.InstallStatusApplyConfiguration) error {
	apply := talosv1alpha3ac.TalosConfig(config.Name, config.Namespace)
	// Clearing sends no status at all: an empty status makes the API server
	// reject the apply with "status: null" once SSA drops our only field.
	if install != nil {
		apply.WithStatus(talosv1alpha3ac.TalosConfigStatus().WithInstall(install))
	}
	return r.Status().Apply(ctx, apply, StatusFieldOwner, client.ForceOwnership)
}
