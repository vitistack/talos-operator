# 0010: Gate each control plane step on etcd as every node sees it

Accepted, 2026-12.

**Context:** Talos `Ready` on a control plane already covers each node's
services, static pods, and the etcd quorum check. It does not cover stale
members, learners, alarms, or nodes that disagree on the member list
([comparison](../cp-upgrade-strategies.md)).

**Decision:** Before a drain or a reboot, read the etcd member and alarm lists
on every control plane node. Proceed only when each view lists exactly the
control plane nodes as voting members and has no alarms. Otherwise wait
(`WaitingForEtcd`) and requeue; never fatal. A single control plane is
allowed: dev, test, and QA clusters accept the downtime.

**Consequences:** Two extra RPCs per control plane node per pass during an
upgrade. A stuck member blocks the upgrade until someone fixes etcd.
