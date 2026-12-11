# 0002: Talos LifecycleService upgrade; operator drains and reboots

Accepted, 2026-12.

**Context:** Talos 1.13 added `LifecycleService.Upgrade`, which only installs
into the inactive slot. The legacy `MachineService.Upgrade` drains, reboots,
and takes an etcd lock itself; it is deprecated and removed in Talos 1.18.

**Decision:** Use `LifecycleService.Upgrade`. The operator gates on control
plane health, drains, installs, reboots, and uncordons. No fallback to the
legacy API: nodes older than Talos 1.13 get `RejectedError`.

**Consequences:** The operator owns drain, reboot, and the etcd gate. The
adapter holds the install stream until it finishes (cancelling it cancels the
install). Clusters on 1.12 (9 of 282 in December 2026) are moved to 1.13 by
hand or by v1 first.
