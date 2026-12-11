# 0001: Control planes in place, workers surge-and-replace

Accepted, 2026-12.

**Context:** Some hosted applications need a node replaced rather than
rebooted. Spare capacity for control planes is not guaranteed. CAPI
providers replace control planes; Omni upgrades Talos in place
([comparison](../cp-upgrade-strategies.md)).

**Decision:** Upgrade control planes in place, one node per pass. Upgrade
workers by surge-and-replace: add a new node, drain the old one, delete it.
Blocked drains (PDBs) wait and are never forced. No surge capacity blocks.

**Consequences:** Control plane upgrades need no spare capacity but keep etcd
members through a reboot, so quorum must survive one node down. A single
control plane has downtime during its reboot.
