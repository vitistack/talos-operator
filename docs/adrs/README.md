# Architecture decision records

One file per decision: context, decision, consequences. Supersede a decision
with a new ADR; don't rewrite an accepted one.

| ADR | Decision |
|---|---|
| [0001](0001-upgrade-strategy.md) | Control planes in place, workers surge-and-replace |
| [0002](0002-talos-lifecycle-upgrade-api.md) | Talos LifecycleService upgrade; operator drains and reboots |
| [0003](0003-package-boundaries.md) | Consumer-owned interfaces; one operator per provider |
| [0004](0004-error-handling-once-per-phase.md) | Errors handled once per phase |
| [0005](0005-installer-image-schematic.md) | Version upgrades keep each node's schematic |
| [0006](0006-node-identity-and-cordon.md) | Drain by Talos hostname; own cordon marker |
| [0007](0007-state-in-status-not-secrets.md) | Secrets hold credentials only |
| [0008](0008-forfeit-etcd-leadership.md) | Forfeit etcd leadership; name-order targets |
| [0009](0009-boot-id-after-reboot.md) | Boot ID in status tells a rebooted node from one going down |
| [0010](0010-etcd-health-gate.md) | Gate control plane steps on etcd as every node sees it |
| [0011](0011-non-blocking-drain.md) | Drain control planes too, one eviction request per pod per pass |
| [0012](0012-v2-owns-worker-machines.md) | v2 owns worker Machines on annotated clusters |
| [0013](0013-worker-surge-machine.md) | Surge Machine is a sanitized clone, paired by annotation |
| [0014](0014-worker-replace-flow.md) | Replace one worker at a time, after the control planes |
| [0015](0015-worker-node-config.md) | New workers get v1's per-node config, endpoint from worker.yaml |
