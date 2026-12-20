package vitistack

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/go-logr/logr"
	vitistackv1alpha1 "github.com/vitistack/common/pkg/v1alpha1"
	vitistackv1alpha1ac "github.com/vitistack/common/pkg/v1alpha1/applyconfiguration/pkg/v1alpha1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	reasonUpgradingControlPlane = "UpgradingControlPlane"
	reasonDrainingNode          = "DrainingNode"
	reasonRebootingNode         = "RebootingNode"
	reasonWaitingForEtcd        = "WaitingForEtcd"
	reasonWorkloadUnreachable   = "WorkloadUnreachable"
)

// controlPlaneNode is a control plane Machine, the IP its Talos API listens
// on, and what Talos reports about its node. ip is "" while the Machine has no
// address; info is zero then, and when readErr says why Talos could not be read.
type controlPlaneNode struct {
	name    string
	ip      string
	info    NodeInfo
	readErr error
}

// credentials are the cluster's Talos and Kubernetes API client configs,
// read together from one Secret.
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
func (r *KubernetesClusterReconciler) ensureControlPlaneOSVersion(ctx context.Context, kubernetesCluster *vitistackv1alpha1.KubernetesCluster, statusPatch *kcStatusPatch, creds credentials, targetVersion string) (bool, ctrl.Result, error) {
	nodes, err := r.observeControlPlanes(ctx, kubernetesCluster, creds.talosconfig)
	if err != nil {
		return false, ctrl.Result{}, err
	}
	upgStatus := kubernetesCluster.Status.Upgrade
	warnIfRolledBack(ctx, nodes, upgStatus, targetVersion)

	step := nextControlPlaneStep(nodes, upgStatus, targetVersion)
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
		return true, ctrl.Result{}, nil
	case rebootInstalled, installTargetVersion:
		// Both take a node down, so etcd decides first.
	default:
		return false, ctrl.Result{}, fmt.Errorf("unknown control plane action %d", step.action)
	}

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
// order and reads each one's node from Talos. A Machine without an IP is not
// read; a node that could not be read carries the error to report.
func (r *KubernetesClusterReconciler) observeControlPlanes(ctx context.Context, kubernetesCluster *vitistackv1alpha1.KubernetesCluster, talosconfig []byte) ([]controlPlaneNode, error) {
	var cpMachines vitistackv1alpha1.MachineList
	if err := r.List(ctx, &cpMachines, client.InNamespace(kubernetesCluster.Namespace), client.MatchingLabels{
		vitistackv1alpha1.ClusterIdAnnotation: kubernetesCluster.Spec.Cluster.ClusterId,
		vitistackv1alpha1.NodeRoleAnnotation:  controlPlaneRole,
	}); err != nil {
		return nil, &stepError{
			Message: "Could not list control plane machines",
			Err:     fmt.Errorf("listing control plane machines: %w", err),
		}
	}
	// Work through them in the same order every pass.
	slices.SortFunc(cpMachines.Items, func(a, b vitistackv1alpha1.Machine) int {
		return strings.Compare(a.Name, b.Name)
	})

	nodes := make([]controlPlaneNode, 0, len(cpMachines.Items))
	for i := range cpMachines.Items {
		machine := &cpMachines.Items[i]
		n := controlPlaneNode{name: machine.Name, ip: machineIP(machine)}
		if n.ip != "" {
			info, err := r.Talos.Node(ctx, talosconfig, n.ip)
			if err != nil {
				n.readErr = &stepError{
					Reason:  reasonNodeUnreachable,
					Message: "Could not read the state of control plane node " + machine.Name,
					Err:     fmt.Errorf("reading talos node %s: %w", machine.Name, err),
				}
			} else {
				n.info = info
			}
		}
		nodes = append(nodes, n)
	}
	return nodes, nil
}

// nextControlPlaneStep decides what the control plane upgrade does next from
// the observed nodes in name order, the install record, and the target version.
func nextControlPlaneStep(nodes []controlPlaneNode, upgStatus *vitistackv1alpha1.KubernetesClusterUpgradeStatus, targetVersion string) controlPlaneStep {
	if len(nodes) == 0 {
		return controlPlaneStep{action: waitForControlPlanes, reason: reasonWaitingForNodes, message: "Waiting for control plane machines"}
	}
	// Nothing happens until every control plane is running and ready.
	for _, n := range nodes {
		if step, blocked := controlPlaneBlocker(n, upgStatus, targetVersion); blocked {
			return step
		}
	}

	// The record stays until the rebooted node has its workloads back, so the
	// next node is drained only after the previous one is schedulable again.
	for _, n := range nodes {
		if rebooted(n, upgStatus) {
			return controlPlaneStep{action: uncordonUpgraded, node: n}
		}
	}
	for _, n := range nodes {
		if installedNotBooted(n, upgStatus, targetVersion) {
			return controlPlaneStep{action: rebootInstalled, node: n}
		}
	}
	// The target never depends on etcd leadership, so a pass that still sees
	// it on the old version after an install picks the same node again.
	for _, n := range nodes {
		if n.info.OSVersion != targetVersion {
			return controlPlaneStep{action: installTargetVersion, node: n}
		}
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

// controlPlaneBlocker returns the step that reports why node n stops the
// upgrade, if it does: it has no IP, could not be read, is rebooting into an
// install, rolled one back, or is not running and ready.
func controlPlaneBlocker(n controlPlaneNode, upgStatus *vitistackv1alpha1.KubernetesClusterUpgradeStatus, targetVersion string) (controlPlaneStep, bool) {
	switch {
	case n.ip == "":
		return controlPlaneStep{action: waitForControlPlanes, reason: reasonWaitingForNodes, message: "Waiting for control plane machine " + n.name + " to get an IP address"}, true
	case n.readErr != nil:
		return controlPlaneStep{action: reportError, err: n.readErr}, true
	case recordedOn(n, upgStatus) && n.info.BootID == upgStatus.BootID && n.info.State != NodeStateRunning:
		return controlPlaneStep{action: waitForControlPlanes, reason: reasonRebootingNode, message: "Waiting for control plane node " + n.name + " to reboot"}, true
	case rolledBack(n, upgStatus, targetVersion):
		return controlPlaneStep{action: reportError, err: &RejectedError{
			Message: "Control plane node " + n.name + " booted Talos " + n.info.OSVersion + " instead of " + targetVersion + "; Talos rolled back the upgrade",
		}}, true
	case n.info.State != NodeStateRunning || !n.info.Ready:
		return controlPlaneStep{action: waitForControlPlanes, reason: reasonWaitingForNodes, message: "Waiting for control plane node " + n.name + " to be running and ready"}, true
	}
	return controlPlaneStep{}, false
}

// recordedOn reports whether the install record names node n.
func recordedOn(n controlPlaneNode, upgStatus *vitistackv1alpha1.KubernetesClusterUpgradeStatus) bool {
	return upgStatus != nil && upgStatus.Machine == n.name
}

// installedNotBooted reports whether targetVersion is installed on node n and
// n still runs the boot the install was recorded on. A node keeps reporting
// the old version as running and ready for a few seconds after Reboot
// returns; only its boot ID tells. An install of another target does not
// count: that node is installed over.
func installedNotBooted(n controlPlaneNode, upgStatus *vitistackv1alpha1.KubernetesClusterUpgradeStatus, targetVersion string) bool {
	return recordedOn(n, upgStatus) && n.info.BootID == upgStatus.BootID && upgStatus.OSVersion == targetVersion
}

// rebooted reports whether node n, whose install is recorded, is running and
// ready on a later boot. Talos drops its fallback boot entry only then; until
// then it may still roll back.
func rebooted(n controlPlaneNode, upgStatus *vitistackv1alpha1.KubernetesClusterUpgradeStatus) bool {
	return recordedOn(n, upgStatus) && n.info.BootID != upgStatus.BootID &&
		n.info.State == NodeStateRunning && n.info.Ready
}

// rolledBack reports whether node n booted again on another version than the
// targetVersion installed on it, i.e. Talos fell back to its old boot entry.
func rolledBack(n controlPlaneNode, upgStatus *vitistackv1alpha1.KubernetesClusterUpgradeStatus, targetVersion string) bool {
	return recordedOn(n, upgStatus) && n.info.BootID != upgStatus.BootID && n.info.State == NodeStateRunning &&
		upgStatus.OSVersion == targetVersion && n.info.OSVersion != targetVersion
}

// warnIfRolledBack logs when Talos rolled back the install of an earlier
// target. That is not fatal, as the spec has moved on and the node is
// upgraded again, but would otherwise go unnoticed.
func warnIfRolledBack(ctx context.Context, nodes []controlPlaneNode, upgStatus *vitistackv1alpha1.KubernetesClusterUpgradeStatus, targetVersion string) {
	for _, n := range nodes {
		if rebooted(n, upgStatus) && upgStatus.OSVersion != targetVersion && n.info.OSVersion != upgStatus.OSVersion {
			logr.FromContextAsSlogLogger(ctx).Warn("Talos rolled back the upgrade of control plane node",
				"machine", n.name, "installed", upgStatus.OSVersion, "running", n.info.OSVersion, "target", targetVersion)
		}
	}
}

// etcdBlocker reads etcd as each control plane node sees it, in name order,
// and returns why it is not safe to take one down, or "" when it is. Talos
// Ready already covers each node's etcd quorum; stale members, learners, and
// alarms only show in the cluster's view, which every node must agree on.
func (r *KubernetesClusterReconciler) etcdBlocker(ctx context.Context, talosconfig []byte, nodes []controlPlaneNode) (string, error) {
	for _, n := range nodes {
		health, err := r.Talos.EtcdHealth(ctx, talosconfig, n.ip)
		if err != nil {
			return "", &stepError{
				Reason:  reasonNodeUnreachable,
				Message: "Could not read etcd health from control plane node " + n.name,
				Err:     fmt.Errorf("reading etcd health from %s: %w", n.name, err),
			}
		}
		if problem := etcdProblem(health, nodes); problem != "" {
			return "Waiting for etcd as control plane node " + n.name + " sees it: " + problem, nil
		}
	}
	return "", nil
}

// etcdProblem describes why etcd as health reports it is not safe to take a
// control plane node down, or returns "" when it is: every member must be a
// voting member on one of nodes, every node a member, and no alarm raised.
func etcdProblem(health EtcdHealth, nodes []controlPlaneNode) string {
	if len(health.Alarms) > 0 {
		return "alarm " + strings.Join(health.Alarms, ", ")
	}
	names := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		names[n.info.NodeName] = true
	}
	for _, m := range health.Members {
		if !names[m.Hostname] {
			return "member " + m.Hostname + " is not a control plane node"
		}
		if m.Learner {
			return "member " + m.Hostname + " is a learner"
		}
	}
	if len(health.Members) != len(nodes) {
		return fmt.Sprintf("%d members for %d control plane nodes", len(health.Members), len(nodes))
	}
	return ""
}

// drainAndUpgradeControlPlane drains one control plane node and installs targetVersion
// on it. It records the install in status.upgrade and leaves the reboot to a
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

	log.Debug("Upgrading control plane in-place", "name", target.name, "nodename", target.info.NodeName, "ip", target.ip)
	if err := r.Talos.Upgrade(ctx, creds.talosconfig, target.ip, targetVersion); err != nil {
		return ctrl.Result{}, &stepError{
			Reason:  reasonNodeUnreachable,
			Message: "Could not install Talos on control plane node " + target.name,
			Err:     fmt.Errorf("upgrading talos node %s: %w", target.name, err),
		}
	}

	log.Info("Installed Talos on control plane node", "machine", target.name, "version", targetVersion)
	statusPatch.Status().WithUpgrade(vitistackv1alpha1ac.KubernetesClusterUpgradeStatus().
		WithMachine(target.name).
		WithBootID(target.info.BootID).
		WithOSVersion(targetVersion))
	statusPatch.SetCondition(upgradingCondition(reasonUpgradingControlPlane, "Installed Talos "+targetVersion+" on control plane node "+target.name))
	return ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
}

// rebootControlPlane hands over etcd leadership and reboots a control plane
// node whose install is recorded in status.upgrade. Passes before the node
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

// finishControlPlane gives a control plane node that is ready on its new boot
// its workloads back and drops the install record. (i.e. .status.upgrade)
func (r *KubernetesClusterReconciler) finishControlPlane(ctx context.Context, statusPatch *kcStatusPatch, kubeconfig []byte, target controlPlaneNode) (ctrl.Result, error) {
	log := logr.FromContextAsSlogLogger(ctx)

	uncordoned, err := r.Workload.Uncordon(ctx, kubeconfig, target.info.NodeName)
	if err != nil {
		return ctrl.Result{}, &stepError{
			Reason:  reasonWorkloadUnreachable,
			Message: "Could not uncordon control plane node " + target.name,
			Err:     fmt.Errorf("uncordoning node %s: %w", target.info.NodeName, err),
		}
	}
	if uncordoned {
		log.Info("Uncordoned upgraded control plane node", "machine", target.name, "node", target.info.NodeName)
	}
	statusPatch.Status().Upgrade = nil
	statusPatch.SetCondition(upgradingCondition(reasonUpgradingControlPlane, "Upgraded control plane node "+target.name))
	return ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
}
