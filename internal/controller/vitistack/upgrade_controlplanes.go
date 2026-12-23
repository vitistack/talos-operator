package vitistack

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/go-logr/logr"
	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"
	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
	talosv1alpha3ac "github.com/vitistack/talos-operator/api/talos/v1alpha3/applyconfiguration/talos/v1alpha3"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	reasonUpgradingControlPlane   = "UpgradingControlPlane"
	reasonDrainingNode            = "DrainingNode"
	reasonRebootingNode           = "RebootingNode"
	reasonWaitingForEtcd          = "WaitingForEtcd"
	reasonWorkloadUnreachable     = "WorkloadUnreachable"
	reasonWaitingForTalosConfig   = "WaitingForTalosConfig"
	reasonImageFactoryUnavailable = "ImageFactoryUnavailable"

	talosConfigKind = "TalosConfig"
)

// controlPlaneNode is a control plane Machine, the IP its Talos API listens
// on, its TalosConfig with the install record kept there (ADR 0022) and the
// installer image and extensions it declares for the Machine (ADR 0019), and
// what Talos reports about its node. ip is "" while the Machine has no
// address and config is zero while it has no TalosConfig; info is zero then,
// and when readErr says why Talos could not be read.
type controlPlaneNode struct {
	name       string
	ip         string
	config     client.ObjectKey
	install    *talosv1alpha3.InstallStatus
	image      talosv1alpha3.InstallerImage
	extensions []string
	info       NodeInfo
	readErr    error
}

// credentials are the cluster's Talos and Kubernetes API client configs, read
// from the `<cluster>-talos-secrets` and `<cluster>-kubeconfig` Secrets.
type credentials struct {
	talosconfig []byte
	kubeconfig  []byte
}

// controlPlaneAction is what the control plane upgrade does next.
type controlPlaneAction int

const (
	controlPlaneActionUnknown controlPlaneAction = iota
	waitForControlPlanes
	reportError
	uncordonUpgraded
	rebootInstalled
	installTargetVersion
	reportUpgraded
)

// controlPlaneStep is the next step of the control plane upgrade: the node it
// acts on, the condition reason and message of a wait, or the error to report.
type controlPlaneStep struct {
	action  controlPlaneAction
	node    controlPlaneNode
	reason  string
	message string
	err     error
}

// ensureControlPlaneOSVersion checks if all control plane nodes are on
// target Talos version. If not, it upgrades one control plane node at a time,
// in place and in name order.
// It waits until every control plane is running and ready, uncordons the nodes
// it upgraded, then drains, installs, and reboots the next one:
// since Talos 1.13, the upgrade API neither checks etcd nor drains or reboots.
// It reports done when every control plane runs "targetVersion" and is uncordoned.
func (r *KubernetesClusterReconciler) ensureControlPlaneOSVersion(ctx context.Context, kubernetesCluster *vitistackv1alpha3.KubernetesCluster, statusPatch *kcStatusPatch, creds credentials, targetVersion string) (bool, ctrl.Result, error) {
	nodes, err := r.observeControlPlanes(ctx, kubernetesCluster, creds.talosconfig)
	if err != nil {
		return false, ctrl.Result{}, err
	}
	warnIfRolledBack(ctx, nodes, targetVersion)

	step := nextControlPlaneStep(nodes, targetVersion)
	switch step.action {
	case waitForControlPlanes:
		statusPatch.SetCondition(upgradingCondition(step.reason, step.message))
		return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
	case reportError:
		return false, ctrl.Result{}, step.err
	case uncordonUpgraded:
		res, err := r.finishControlPlane(ctx, statusPatch, creds.kubeconfig, step.node)
		return false, res, err
	case reportUpgraded:
		return r.uncordonControlPlanes(ctx, statusPatch, creds.kubeconfig, nodes)
	case rebootInstalled, installTargetVersion:
		// Refuse before draining another node, so a rollout that cannot
		// finish never starts. A staged install is finished whatever Talos
		// would allow now.
		var refusal error
		if step.action == installTargetVersion {
			if refusal = r.checkUpgrades(nodes, targetVersion, kubernetesCluster.Spec.Version); refusal != nil && !isRefusal(refusal) {
				return false, ctrl.Result{}, refusal
			}
		}
		// Never take a node down, nor halt on a refusal, while a drain left
		// another node cordoned.
		if done, res, err := r.uncordonControlPlanes(ctx, statusPatch, creds.kubeconfig, freeToUncordon(nodes, step.node, refusal)); !done {
			return false, res, err
		}
		if refusal != nil {
			return false, ctrl.Result{}, refusal
		}
	default:
		return false, ctrl.Result{}, fmt.Errorf("unknown control plane action %d", step.action)
	}

	// Both remaining actions take a node down, so etcd decides first.
	problem, err := r.etcdBlocker(ctx, creds.talosconfig, nodes)
	if err != nil {
		return false, ctrl.Result{}, err
	}
	if problem != "" {
		statusPatch.SetCondition(upgradingCondition(reasonWaitingForEtcd, problem))
		return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
	}

	// Finish the node we installed before touching any other.
	if step.action == rebootInstalled {
		res, err := r.rebootControlPlane(ctx, statusPatch, creds.talosconfig, step.node, targetVersion)
		return false, res, err
	}

	// TODO: require a recent completed EtcdBackup of the cluster before
	// upgrading control planes, once a controller takes etcd backups.

	res, err := r.drainAndUpgradeControlPlane(ctx, statusPatch, creds, step.node, targetVersion)
	return false, res, err
}

// observeControlPlanes lists the cluster's control plane Machines in name
// order and reads each one's TalosConfig and node. A Machine without an IP is
// not read from Talos; a node that could not be read carries the error to
// report.
func (r *KubernetesClusterReconciler) observeControlPlanes(ctx context.Context, kubernetesCluster *vitistackv1alpha3.KubernetesCluster, talosconfig []byte) ([]controlPlaneNode, error) {
	var cpMachines vitistackv1alpha3.MachineList
	if err := r.List(ctx, &cpMachines, client.InNamespace(kubernetesCluster.Namespace), client.MatchingLabels{
		vitistackv1alpha3.ClusterLabel: kubernetesCluster.Name,
		vitistackv1alpha3.RoleLabel:    vitistackv1alpha3.RoleControlPlane,
	}); err != nil {
		return nil, &stepError{
			Message: "Could not list control plane machines",
			Err:     fmt.Errorf("listing control plane machines: %w", err),
		}
	}
	// Work through them in the same order every pass.
	slices.SortFunc(cpMachines.Items, func(a, b vitistackv1alpha3.Machine) int {
		return strings.Compare(a.Name, b.Name)
	})

	nodes := make([]controlPlaneNode, 0, len(cpMachines.Items))
	for i := range cpMachines.Items {
		machine := &cpMachines.Items[i]
		n := controlPlaneNode{name: machine.Name, ip: machineIP(machine)}
		config, err := r.readTalosConfig(ctx, machine)
		if err != nil {
			return nil, err
		}
		if config != nil {
			n.config = client.ObjectKeyFromObject(config)
			n.install = config.Status.Install
			n.image = config.Spec.Template.Image
			n.extensions = config.Spec.Template.InstallerExtensions(machine.Spec.ClassName)
		}
		if n.ip != "" {
			n.info, n.readErr = r.readNode(ctx, talosconfig, n)
		}
		nodes = append(nodes, n)
	}
	return nodes, nil
}

// readNode reads what Talos reports about control plane node n.
func (r *KubernetesClusterReconciler) readNode(ctx context.Context, talosconfig []byte, n controlPlaneNode) (NodeInfo, error) {
	info, err := r.Talos.Node(ctx, talosconfig, n.ip)
	if err != nil {
		return NodeInfo{}, &stepError{
			Reason:  reasonNodeUnreachable,
			Message: "Could not read the state of control plane node " + n.name,
			Err:     fmt.Errorf("reading talos node %s: %w", n.name, err),
		}
	}
	return info, nil
}

// nextControlPlaneStep decides what the control plane upgrade does next from
// the observed nodes in name order, their install records, and the target
// version.
func nextControlPlaneStep(nodes []controlPlaneNode, targetVersion string) controlPlaneStep {
	if len(nodes) == 0 {
		return controlPlaneStep{action: waitForControlPlanes, reason: reasonWaitingForNodes, message: "Waiting for control plane machines"}
	}
	if step, conflict := installConflict(nodes); conflict {
		return step
	}
	// Nothing happens until every control plane is running and ready.
	for _, n := range nodes {
		if step, blocked := controlPlaneBlocker(n, targetVersion); blocked {
			return step
		}
	}

	// The record stays until the rebooted node has its workloads back, so the
	// next node is drained only after the previous one is schedulable again.
	for _, n := range nodes {
		if rebooted(n) {
			return controlPlaneStep{action: uncordonUpgraded, node: n}
		}
	}
	for _, n := range nodes {
		if installedNotBooted(n, targetVersion) {
			return controlPlaneStep{action: rebootInstalled, node: n}
		}
	}
	if n, ok := nextToInstall(nodes, targetVersion); ok {
		return controlPlaneStep{action: installTargetVersion, node: n}
	}

	/*
	   ⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⢀⡖⠙⡢⠀⠀⠀⠀⠀⠀⠀
	   ⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⣠⣿⡏⠀⠀⠀⠀⠀⠀⠀⠀
	   ⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⢀⣼⣿⡿⣿⠀⠀⠀⠀⠀⠀⠀⠀
	   ⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⣀⣤⠶⠞⠛⠿⣿⣿⡿⣿⣇⡀⠀⠀⠀⠀⠀⠀
	   ⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⡾⠋⢠⠄⠀⠀⠀⠀⠈⠉⡉⠈⠛⢦⡀⠀⠀⠀⠀
	   ⠀⠀⠀⠀⠀⣤⠀⠀⠀⠀⠀⠻⢦⣴⣀⣀⠀⠀⠀⠀⢈⠁⣀⡄⠀⠹⣆⠀⠀⠀
	   ⠀⠀⠀⠀⢰⠓⡄⠀⠀⠀⠀⠀⢸⡇⠉⠉⠙⠛⠛⠛⠛⠛⠉⠀⠀⠀⠹⣆⠀⠀
	   ⢠⣒⣊⢍⣩⢙⣩⣍⡩⡇⠀⠀⢸⠃⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⢻⡀⠀
	   ⣸⣀⣈⣁⣀⣉⣀⣀⣠⣇⠀⠀⢸⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⢠⡆⠘⣇⠀
	   ⠉⠉⠉⠛⠿⠻⣯⠉⠉⠉⠀⢀⣾⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⢸⡇⠀⢿⠀
	   ⠀⠀⠀⠀⠀⠀⠈⢳⣄⠀⢠⡞⣿⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⢸⡇⠀⢸⡇
	   ⠀⠀⠀⠀⠀⠀⠀⠀⠉⠛⠋⠀⢸⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⣸⠁⠀⠘⣇
	   ⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⢸⡀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⢀⣿⠀⠀⠀⣿
	   ⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⢸⠄⠀⠀⠀⠀⠀⠀⠀⠀⠀⠀⠙⠟⠁⠀⠀⢻
	*/
	// no more machines to upgrade; done
	return controlPlaneStep{action: reportUpgraded}
}

// nextToInstall returns the node to install targetVersion on next, if any is
// not on it. A node with the install of another target recorded is still
// drained and boots that install on its next reboot, even when it already
// runs targetVersion, so it comes before any other. Otherwise it is the first node in
// name order; the target never depends on etcd leadership, so a pass that
// still sees a node on the old version after an install picks it again.
func nextToInstall(nodes []controlPlaneNode, targetVersion string) (controlPlaneNode, bool) {
	for _, n := range nodes {
		if n.install != nil && n.install.OSVersion != targetVersion {
			return n, true
		}
	}
	for _, n := range nodes {
		if n.info.OSVersion != targetVersion {
			return n, true
		}
	}
	return controlPlaneNode{}, false
}

// controlPlaneBlocker returns the step that reports why node n stops the
// upgrade, if it does: it has no IP or TalosConfig to record an install in,
// could not be read, is rebooting into an install, rolled one back, or is not
// running and ready.
func controlPlaneBlocker(n controlPlaneNode, targetVersion string) (controlPlaneStep, bool) {
	switch {
	case n.ip == "":
		return controlPlaneStep{action: waitForControlPlanes, reason: reasonWaitingForNodes, message: "Waiting for control plane machine " + n.name + " to get an IP address"}, true
	case n.config == (client.ObjectKey{}):
		return controlPlaneStep{action: waitForControlPlanes, reason: reasonWaitingForTalosConfig, message: "Waiting for control plane machine " + n.name + " to get a TalosConfig"}, true
	case n.readErr != nil:
		return controlPlaneStep{action: reportError, err: n.readErr}, true
	case n.install != nil && n.info.BootID == n.install.BootID && n.info.State != NodeStateRunning:
		return controlPlaneStep{action: waitForControlPlanes, reason: reasonRebootingNode, message: "Waiting for control plane node " + n.name + " to reboot"}, true
	case rolledBack(n, targetVersion):
		return controlPlaneStep{action: reportError, err: &refusedError{
			Message: "Control plane node " + n.name + " booted Talos " + n.info.OSVersion + " instead of " + targetVersion + "; Talos rolled back the upgrade",
		}}, true
	case n.info.State != NodeStateRunning || !n.info.Ready:
		return controlPlaneStep{action: waitForControlPlanes, reason: reasonWaitingForNodes, message: "Waiting for control plane node " + n.name + " to be running and ready"}, true
	}
	return controlPlaneStep{}, false
}

// drainAndUpgradeControlPlane drains one control plane node and installs targetVersion
// on it. It records the install in the node's TalosConfig and leaves the reboot to a
// later pass, so the record is stored before the node goes down and a pass
// right after the reboot never installs again. A pass that drains with pods
// left stops there and checks again later.
func (r *KubernetesClusterReconciler) drainAndUpgradeControlPlane(ctx context.Context, statusPatch *kcStatusPatch, creds credentials, target controlPlaneNode, targetVersion string) (ctrl.Result, error) {
	log := logr.FromContextAsSlogLogger(ctx)

	drained, err := r.Workload.Drain(ctx, creds.kubeconfig, target.info.NodeName)
	if err != nil {
		return ctrl.Result{}, &stepError{
			Reason:  reasonWorkloadUnreachable,
			Message: "Could not drain control plane node " + target.name,
			Err:     fmt.Errorf("draining node %s: %w", target.info.NodeName, err),
		}
	}
	if !drained {
		statusPatch.SetCondition(upgradingCondition(reasonDrainingNode, "Draining control plane node "+target.name+" before upgrading it"))
		return ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
	}

	imageRef, err := r.installerImage(ctx, target, targetVersion)
	if err != nil {
		return ctrl.Result{}, err
	}
	log.Debug("Upgrading control plane in-place", "name", target.name, "nodename", target.info.NodeName, "ip", target.ip, "image", imageRef)
	if err := r.Talos.Upgrade(ctx, creds.talosconfig, target.ip, imageRef); err != nil {
		return ctrl.Result{}, &stepError{
			Reason:  reasonNodeUnreachable,
			Message: "Could not install Talos on control plane node " + target.name,
			Err:     fmt.Errorf("upgrading talos node %s: %w", target.name, err),
		}
	}

	log.Info("Installed Talos on control plane node", "machine", target.name, "version", targetVersion)
	if err := r.applyInstall(ctx, target.config, talosv1alpha3ac.InstallStatus().
		WithOSVersion(targetVersion).
		WithBootID(target.info.BootID)); err != nil {
		return ctrl.Result{}, &stepError{
			Message: "Could not record the install on control plane node " + target.name,
			Err:     fmt.Errorf("recording install on %s: %w", target.name, err),
		}
	}
	statusPatch.SetCondition(upgradingCondition(reasonUpgradingControlPlane, "Installed Talos "+targetVersion+" on control plane node "+target.name))
	return ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
}

// installerImage is the installer the control plane's TalosConfig declares,
// at the target version. The image factory is asked only when installing, so
// a factory outage never blocks observing the cluster.
func (r *KubernetesClusterReconciler) installerImage(ctx context.Context, target controlPlaneNode, targetVersion string) (string, error) {
	schematicID, err := r.ImageFactory.SchematicID(ctx, target.image.Factory, target.extensions)
	if err != nil {
		return "", &stepError{
			Reason:  reasonImageFactoryUnavailable,
			Message: "Could not get the installer schematic from image factory " + target.image.Factory,
			Err:     fmt.Errorf("getting schematic from %s for %s: %w", target.image.Factory, target.name, err),
		}
	}
	return target.image.Ref(schematicID, targetVersion), nil
}

// rebootControlPlane hands over etcd leadership and reboots a control plane
// node whose install is recorded in its TalosConfig. Passes before the node
// leaves the running stage call it again; Talos ignores a reboot while one runs.
func (r *KubernetesClusterReconciler) rebootControlPlane(ctx context.Context, statusPatch *kcStatusPatch, talosconfig []byte, target controlPlaneNode, targetVersion string) (ctrl.Result, error) {
	log := logr.FromContextAsSlogLogger(ctx)

	// Hand over etcd leadership right before the reboot so it does not return
	// to this node in between.
	if err := r.Talos.ForfeitEtcdLeadership(ctx, talosconfig, target.ip); err != nil {
		return ctrl.Result{}, &stepError{
			Reason:  reasonNodeUnreachable,
			Message: "Could not move etcd leadership away from control plane node " + target.name,
			Err:     fmt.Errorf("forfeiting etcd leadership on %s: %w", target.name, err),
		}
	}
	if err := r.Talos.Reboot(ctx, talosconfig, target.ip); err != nil {
		return ctrl.Result{}, &stepError{
			Reason:  reasonNodeUnreachable,
			Message: "Could not reboot control plane node " + target.name,
			Err:     fmt.Errorf("rebooting talos node %s: %w", target.name, err),
		}
	}

	log.Info("Rebooted control plane node into new Talos version", "machine", target.name, "version", targetVersion)
	statusPatch.SetCondition(upgradingCondition(reasonRebootingNode, "Rebooting control plane node "+target.name+" into Talos "+targetVersion))
	return ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
}

// freeToUncordon returns the nodes a leftover cordon may be cleared from when
// next is due to go down: all but next, or all when refusal stops next before
// anything was staged on it. A node with an install staged stays cordoned
// (ADR 0027). Nodes are matched by Node name, the name Uncordon acts on; one
// whose name is unknown is always included, so its cordon is never assumed.
func freeToUncordon(nodes []controlPlaneNode, next controlPlaneNode, refusal error) []controlPlaneNode {
	if refusal != nil && next.install == nil {
		return nodes
	}
	var free []controlPlaneNode
	for _, n := range nodes {
		if n.info.NodeName == "" || n.info.NodeName != next.info.NodeName {
			free = append(free, n)
		}
	}
	return free
}

// isRefusal reports whether err refuses the target; other errors are
// returned before any leftover cordon is cleared.
func isRefusal(err error) bool {
	_, refused := errors.AsType[*refusedError](err)
	return refused
}
