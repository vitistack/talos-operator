# 0009: Boot ID in status after an upgrade reboot

Accepted, 2026-12.

**Context:** After `Reboot` returns, a node reports the old version as running
and ready for ~4 s ([talos-local.md](../talos-local.md)). A pass in that window,
e.g. one triggered by our own status write, would upgrade the node again. If
the new version fails to boot, Talos rolls back and the node returns Ready on
the old version, which would loop forever.

**Decision:** After a successful `Reboot`, record the machine, its pre-reboot
boot ID, and the installed version in `status.upgrade`. Same boot ID: wait. New
boot, running the installed version: clear the record. New boot, running
another version while the spec still asks for the installed one: `FatalError`.

**Consequences:** Needs `status.upgrade` in `vitistack/common`. The adapter
reads the boot ID as talosctl does. A failed status write loses the record and
reopens the window for one pass. After a rollback, changing `talosVersion` is
the way out.
