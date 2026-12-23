# Architecture decision records

An architecture decision record (ADR) captures one significant design choice:
the problem we faced, what we decided, and what follows from it. Read them to
learn why talos-operator v2 works the way it does; read
[ARCHITECTURE.md](../ARCHITECTURE.md) for how it fits together.

Each file holds one decision with a status line (e.g. `Accepted, 2026-12`)
and three parts: **Context**, **Decision**, and **Consequences**. Write a new
ADR when a choice is hard to reverse or would surprise a newcomer; the
[`adr` skill](../../.github/skills/adr/SKILL.md) describes the format. Supersede a
decision with a new ADR; don't rewrite an accepted one.

| ADR | Decision |
|---|---|
| [0001](0001-upgrade-strategy.md) | Control planes in place, workers surge-and-replace |
| [0002](0002-talos-lifecycle-upgrade-api.md) | Talos LifecycleService upgrade; operator drains and reboots |
| [0003](0003-package-boundaries.md) | Consumer-owned interfaces; one operator per provider |
| [0004](0004-error-handling-once-per-phase.md) | Errors handled once per phase |
| [0005](0005-installer-image-schematic.md) | Version upgrades keep each node's schematic (superseded by 0019) |
| [0006](0006-node-identity-and-cordon.md) | Drain by Talos hostname; own cordon marker |
| [0007](0007-state-in-status-not-secrets.md) | Secrets hold credentials only |
| [0008](0008-forfeit-etcd-leadership.md) | Forfeit etcd leadership; name-order targets |
| [0009](0009-boot-id-after-reboot.md) | Boot ID in status tells a rebooted node from one going down |
| [0010](0010-etcd-health-gate.md) | Gate control plane steps on etcd as every node sees it |
| [0011](0011-non-blocking-drain.md) | Drain control planes too, one eviction request per pod per pass |
| [0012](0012-v2-owns-worker-machines.md) | v2 owns worker Machines on annotated clusters (superseded by 0016) |
| [0013](0013-worker-surge-machine.md) | Surge Machine is a sanitized clone, paired by annotation (superseded by 0023) |
| [0014](0014-worker-replace-flow.md) | Replace one worker at a time, after the control planes (superseded by 0017) |
| [0015](0015-worker-node-config.md) | New workers get v1's per-node config, endpoint from worker.yaml (superseded by 0018) |
| [0016](0016-v2-acts-only-on-annotated-clusters.md) | v2 acts only on annotated clusters; others lose its finalizer |
| [0017](0017-worker-replacement-never-below-n.md) | Never fewer workers than before; a deleting old worker ends its replacement (superseded by 0023) |
| [0018](0018-worker-links-by-alias.md) | New workers select links by alias, not kernel name |
| [0019](0019-declared-installer-image.md) | The installer image comes from the declared image, not the node |
| [0020](0020-automated-fleet-migration.md) | The operator migrates existing clusters, not a manual cleanup |
| [0021](0021-standard-secret-names.md) | Cluster Secrets use the proposal's standard names |
| [0022](0022-install-record-on-talosconfig.md) | The install record lives on the Machine's TalosConfig, written by the cluster provider |
| [0023](0023-nodepool-rollout-strategy.md) | Workers roll out through NodePool and MachineSet, by the pool's strategy |
| [0024](0024-template-edits-apply-on-upgrade.md) | Bootstrap template edits apply with the next upgrade |
| [0025](0025-worker-bootstrap-rendering.md) | Worker bootstrap data is rendered from the TalosConfig and observed inputs |
| [0026](0026-worker-node-annotations.md) | Worker Nodes carry four vitistack annotations under the v1 keys |
| [0027](0027-upgrade-guards.md) | Talos machinery decides upgrade paths; only a refused spec halts |
| [0028](0028-leftover-cordons-cleared-first.md) | Leftover cordons are cleared before a control plane goes down |
| [0029](0029-control-plane-adoption-tool.md) | A one-shot tool hands v1 control planes to v2 |
