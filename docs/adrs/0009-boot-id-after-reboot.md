# 0009: Record the install in status before rebooting

Accepted, 2026-12.

**Context:** After `Reboot` returns, a node reports the old version as running
and ready for ~4 s ([talos-local.md](../talos-local.md)). A pass in that window,
e.g. one triggered by our own status write, would install again while the node
shuts down. If the new version fails to boot, Talos rolls back and the node
returns Ready on the old version, which would loop forever.

**Decision:** The install pass drains, installs, and records the machine, its
boot ID, and the installed version in `status.upgrade`; it does not reboot.
Later passes on the same boot ID forfeit etcd leadership and call `Reboot`
while the node is running (Talos ignores a second reboot), otherwise wait. New
boot on the installed version: clear the record once ready,
as Talos drops its fallback then. New boot on another version
while the spec still asks for the installed one: `FatalError`, node stays
cordoned.

**Consequences:** Needs `status.upgrade` in `vitistack/common`. The adapter
reads the boot ID as talosctl does. Rebooting takes one extra pass. A failed
status write only repeats the install before any reboot. After a rollback,
changing `talosVersion` is the way out.
