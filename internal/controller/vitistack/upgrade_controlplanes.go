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
// on, and the name of its Kubernetes Node.
// TODO: is cpvip the correct terminology here
type controlPlaneNode struct {
	name     string
	ip       string
	nodeName string
	bootID   string
}

// ensureControlPlaneOSVersion checks if all control plane nodes are on
// target Talos version. If not, it upgrades one control plane node at a time,
// in place and in name order.
// It waits until every control plane is running and ready, uncordons the nodes
// it upgraded, then drains, installs, and reboots the next one:
// since Talos 1.13, the upgrade API neither checks etcd nor drains or reboots.
// It reports done when every control plane runs "targetVersion" and is uncordoned.
func (r *KubernetesClusterReconciler) ensureControlPlaneOSVersion(ctx context.Context, kubernetesCluster *vitistackv1alpha1.KubernetesCluster, statusPatch *kcStatusPatch, talosconfig, kubeconfig []byte, targetVersion string) (bool, ctrl.Result, error) {
	log := logr.FromContextAsSlogLogger(ctx)

	// create a sorted list of control plane cpMachines so we work through them
	// in the same order every pass
	var cpMachines vitistackv1alpha1.MachineList
	if err := r.List(ctx, &cpMachines, client.InNamespace(kubernetesCluster.Namespace), client.MatchingLabels{
		vitistackv1alpha1.ClusterIdAnnotation: kubernetesCluster.Spec.Cluster.ClusterId,
		vitistackv1alpha1.NodeRoleAnnotation:  controlPlaneRole,
	}); err != nil {
		return false, ctrl.Result{}, &stepError{
			Message: "Could not list control plane machines",
			Err:     fmt.Errorf("listing control plane machines: %w", err),
		}
	}
	if len(cpMachines.Items) == 0 {
		statusPatch.SetCondition(upgradingCondition(reasonWaitingForNodes, "Waiting for control plane machines"))
		return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
	}
	slices.SortFunc(cpMachines.Items, func(a, b vitistackv1alpha1.Machine) int {
		return strings.Compare(a.Name, b.Name)
	})

	// ensure every machine has IP addresses and is ready
	// then calculate what machines need upgrades,
	// i.e. check if the nodes are on the target version (yet/already)
	var pending, onTargetVersion []controlPlaneNode
	var installed, rebooted *controlPlaneNode
	for i := range cpMachines.Items {
		machine := &cpMachines.Items[i]
		ip := machineIP(machine)
		if ip == "" {
			statusPatch.SetCondition(upgradingCondition(reasonWaitingForNodes, "Waiting for control plane machine "+machine.Name+" to get an IP address"))
			return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
		}

		info, err := r.Talos.Node(ctx, talosconfig, ip)
		if err != nil {
			return false, ctrl.Result{}, &stepError{
				Reason:  reasonNodeUnreachable,
				Message: "Could not read the state of control plane node " + machine.Name,
				Err:     fmt.Errorf("reading talos node %s: %w", machine.Name, err),
			}
		}

		// status.upgrade records an install that has not booted yet. A node
		// keeps reporting the old version as running and ready for a few
		// seconds after Reboot returns; only its boot ID tells.
		recorded, booted := false, false
		if upgStatus := kubernetesCluster.Status.Upgrade; upgStatus != nil && upgStatus.Machine == machine.Name {
			switch {
			case info.BootID == upgStatus.BootID && info.State != NodeStateRunning:
				statusPatch.SetCondition(upgradingCondition(reasonRebootingNode, "Waiting for control plane node "+machine.Name+" to reboot"))
				return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
			case info.BootID == upgStatus.BootID:
				// Installed but maybe not rebooted yet. Another target version
				// is installed over by treating the node as pending.
				recorded = upgStatus.OSVersion == targetVersion
			case info.State == NodeStateRunning:
				if upgStatus.OSVersion == targetVersion && info.OSVersion != targetVersion {
					return false, ctrl.Result{}, &RejectedError{
						Message: "Control plane node " + machine.Name + " booted Talos " + info.OSVersion + " instead of " + targetVersion + "; Talos rolled back the upgrade",
					}
				}
				// Talos drops its fallback boot entry only once the node is
				// running and ready; until then it may still roll back.
				booted = info.Ready
				if booted && info.OSVersion != upgStatus.OSVersion {
					log.Warn("Talos rolled back the upgrade of control plane node", "machine", machine.Name, "installed", upgStatus.OSVersion, "running", info.OSVersion, "target", targetVersion)
				}
			}
		}
		if info.State != NodeStateRunning || !info.Ready {
			statusPatch.SetCondition(upgradingCondition(reasonWaitingForNodes, "Waiting for control plane node "+machine.Name+" to be running and ready"))
			return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
		}

		n := controlPlaneNode{name: machine.Name, ip: ip, nodeName: info.NodeName, bootID: info.BootID}
		switch {
		case recorded:
			installed = &n
		case booted:
			rebooted = &n
		case info.OSVersion == targetVersion:
			onTargetVersion = append(onTargetVersion, n)
		default:
			pending = append(pending, n)
		}
	}

	// The record stays until the rebooted node has its workloads back, so the
	// next node is drained only after the previous one is schedulable again.
	if rebooted != nil {
		res, err := r.finishControlPlane(ctx, statusPatch, kubeconfig, *rebooted)
		return false, res, err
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
	if installed == nil && len(pending) == 0 {
		return true, ctrl.Result{}, nil
	}

	// Talos Ready already covers each node's etcd quorum. Stale members,
	// learners, and alarms only show in the cluster's view, which every node
	// must agree on.
	nodes := slices.Concat(onTargetVersion, pending)
	if installed != nil {
		nodes = append(nodes, *installed)
	}
	for _, n := range nodes {
		health, err := r.Talos.EtcdHealth(ctx, talosconfig, n.ip)
		if err != nil {
			return false, ctrl.Result{}, &stepError{
				Reason:  reasonNodeUnreachable,
				Message: "Could not read etcd health from control plane node " + n.name,
				Err:     fmt.Errorf("reading etcd health from %s: %w", n.name, err),
			}
		}
		if problem := etcdProblem(health, nodes); problem != "" {
			statusPatch.SetCondition(upgradingCondition(reasonWaitingForEtcd, "Waiting for etcd as control plane node "+n.name+" sees it: "+problem))
			return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
		}
	}

	// Finish the node we installed before touching any other.
	if installed != nil {
		res, err := r.rebootControlPlane(ctx, statusPatch, talosconfig, *installed, targetVersion)
		return false, res, err
	}

	// TODO: require a recent completed EtcdBackup of the cluster before
	// upgrading control planes, once a controller takes etcd backups.

	// The target never depends on etcd leadership, so a pass that still sees
	// it on the old version after an install picks the same node again.
	res, err := r.drainAndUpgradeControlPlane(ctx, statusPatch, talosconfig, kubeconfig, pending[0], targetVersion)
	return false, res, err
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
		names[n.nodeName] = true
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
func (r *KubernetesClusterReconciler) drainAndUpgradeControlPlane(ctx context.Context, statusPatch *kcStatusPatch, talosconfig, kubeconfig []byte, target controlPlaneNode, targetVersion string) (ctrl.Result, error) {
	log := logr.FromContextAsSlogLogger(ctx)

	drained, err := r.Workload.Drain(ctx, kubeconfig, target.nodeName)
	if err != nil {
		return ctrl.Result{}, &stepError{
			Reason:  reasonWorkloadUnreachable,
			Message: "Could not drain control plane node " + target.name,
			Err:     fmt.Errorf("draining node %s: %w", target.nodeName, err),
		}
	}
	if !drained {
		statusPatch.SetCondition(upgradingCondition(reasonDrainingNode, "Draining control plane node "+target.name+" before upgrading it"))
		return ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
	}

	log.Debug("Upgrading control plane in-place", "name", target.name, "nodename", target.nodeName, "ip", target.ip)
	if err := r.Talos.Upgrade(ctx, talosconfig, target.ip, targetVersion); err != nil {
		return ctrl.Result{}, &stepError{
			Reason:  reasonNodeUnreachable,
			Message: "Could not install Talos on control plane node " + target.name,
			Err:     fmt.Errorf("upgrading talos node %s: %w", target.name, err),
		}
	}

	log.Info("Installed Talos on control plane node", "machine", target.name, "version", targetVersion)
	statusPatch.Status().WithUpgrade(vitistackv1alpha1ac.KubernetesClusterUpgradeStatus().
		WithMachine(target.name).
		WithBootID(target.bootID).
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

	uncordoned, err := r.Workload.Uncordon(ctx, kubeconfig, target.nodeName)
	if err != nil {
		return ctrl.Result{}, &stepError{
			Reason:  reasonWorkloadUnreachable,
			Message: "Could not uncordon control plane node " + target.name,
			Err:     fmt.Errorf("uncordoning node %s: %w", target.nodeName, err),
		}
	}
	if uncordoned {
		log.Info("Uncordoned upgraded control plane node", "machine", target.name, "node", target.nodeName)
	}
	statusPatch.Status().Upgrade = nil
	statusPatch.SetCondition(upgradingCondition(reasonUpgradingControlPlane, "Upgraded control plane node "+target.name))
	return ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
}
