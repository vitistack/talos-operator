# 0022: The install record lives on the Machine's TalosConfig

Accepted, 2026-12.

**Context:** ADR [0009](0009-boot-id-after-reboot.md) keeps the install record
in `KubernetesCluster.status.upgrade`; v1alpha3 has no such field, and common's
generic types shouldn't carry Talos state. Only in-place upgrades need it: a
replaced Machine boots the target image and is never installed over. The
proposal gives in-place changes to the bootstrap provider (§7), but the control
plane upgrade and drain to the cluster provider (§8.4, §9).

**Decision:** The cluster provider runs the whole in-place flow, as today, and
records each install in that Machine's `TalosConfig.status.install{osVersion,
bootID}` under its own field manager. At most one TalosConfig per cluster has
a record.

**Consequences:** The record goes away with its Machine. The cluster provider
reads every control plane's TalosConfig and writes a second status object when
it installs or finishes a node. `status.upgrade` goes with the v1alpha3 port.
