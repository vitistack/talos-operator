package vitistack

import (
	"context"
	"fmt"
	"strings"
)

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
	// Members are matched by hostname, so two nodes with one name are
	// indistinguishable, and so are their drains.
	if len(names) != len(nodes) {
		return "control plane nodes share a hostname"
	}
	members := make(map[string]bool, len(health.Members))
	for _, m := range health.Members {
		if !names[m.Hostname] {
			return "member " + m.Hostname + " is not a control plane node"
		}
		if m.Learner {
			return "member " + m.Hostname + " is a learner"
		}
		members[m.Hostname] = true
	}
	// Counting members alone lets a duplicate name stand in for a missing node.
	for _, n := range nodes {
		if !members[n.info.NodeName] {
			return "control plane node " + n.name + " is not a member"
		}
	}
	if len(health.Members) != len(nodes) {
		return fmt.Sprintf("%d members for %d control plane nodes", len(health.Members), len(nodes))
	}
	return ""
}
