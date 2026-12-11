# 0008: Forfeit etcd leadership instead of upgrading the leader last

Accepted, 2026-12.

**Context:** Upgrading the etcd leader last made the target depend on who
leads. The leader can move while the target still runs the old version, so the
next pass drained a second node. KCP and CACPPT move leadership away from the
node they are about to remove ([comparison](../cp-upgrade-strategies.md)).

**Decision:** Upgrade control planes in name order. Right before the reboot,
call Talos `EtcdForfeitLeadership` on the target. Talos makes it a no-op when
the node is not the leader. The adapter treats a single member as a no-op too.

**Consequences:** The target is deterministic, and no status field is needed to
pin it. One extra RPC per node.
