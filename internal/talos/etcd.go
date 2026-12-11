package talos

import (
	"context"

	"github.com/siderolabs/talos/pkg/machinery/api/machine"

	"github.com/vitistack/talos-operator/internal/controller/vitistack"
)

// EtcdHealth implements vitistack.TalosUpgrader. It reports the node's own
// view of the etcd cluster (QueryLocal), so every control plane is asked.
func (c *Client) EtcdHealth(ctx context.Context, talosconfig []byte, nodeIP string) (vitistack.EtcdHealth, error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.RPCTimeout)
	defer cancel()

	tc, err := connect(ctx, talosconfig, nodeIP)
	if err != nil {
		return vitistack.EtcdHealth{}, err
	}
	defer func() { _ = tc.Close() }()

	members, err := tc.EtcdMemberList(ctx, &machine.EtcdMemberListRequest{QueryLocal: true})
	if err != nil {
		return vitistack.EtcdHealth{}, c.mapError(err, "listing etcd members on "+nodeIP)
	}
	alarms, err := tc.EtcdAlarmList(ctx)
	if err != nil {
		return vitistack.EtcdHealth{}, c.mapError(err, "listing etcd alarms on "+nodeIP)
	}

	var health vitistack.EtcdHealth
	for _, msg := range members.GetMessages() {
		for _, m := range msg.GetMembers() {
			health.Members = append(health.Members, vitistack.EtcdMember{Hostname: m.GetHostname(), Learner: m.GetIsLearner()})
		}
	}
	for _, msg := range alarms.GetMessages() {
		for _, a := range msg.GetMemberAlarms() {
			if a.GetAlarm() == machine.EtcdMemberAlarm_NONE {
				continue
			}
			health.Alarms = append(health.Alarms, a.GetAlarm().String())
		}
	}
	return health, nil
}

// ForfeitEtcdLeadership implements vitistack.TalosUpgrader. A single member
// has nobody to hand leadership to; Talos answers that with an untyped error,
// so the member list is checked first.
func (c *Client) ForfeitEtcdLeadership(ctx context.Context, talosconfig []byte, nodeIP string) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.RPCTimeout)
	defer cancel()

	tc, err := connect(ctx, talosconfig, nodeIP)
	if err != nil {
		return err
	}
	defer func() { _ = tc.Close() }()

	members, err := tc.EtcdMemberList(ctx, &machine.EtcdMemberListRequest{QueryLocal: true})
	if err != nil {
		return c.mapError(err, "listing etcd members on "+nodeIP)
	}
	count := 0
	for _, msg := range members.GetMessages() {
		count += len(msg.GetMembers())
	}
	if count <= 1 {
		return nil
	}

	if _, err := tc.EtcdForfeitLeadership(ctx, &machine.EtcdForfeitLeadershipRequest{}); err != nil {
		return c.mapError(err, "forfeiting etcd leadership on "+nodeIP)
	}
	return nil
}
