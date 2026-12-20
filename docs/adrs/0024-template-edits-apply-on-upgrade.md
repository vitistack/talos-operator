# 0024: Bootstrap template edits apply with the next upgrade

Accepted, 2026-12.

**Context:** One bootstrap template serves every cluster of a class. Rolling
out each edit would turn a small tweak into a change across the whole fleet.

**Decision:** Editing a template changes no existing Machine. A bootstrap
config is made from the current template when its Machine is created, or
re-made when its pool or control plane is upgraded. The NodePool hash covers
the template reference, not its generation.

**Consequences:** Between upgrades, a Machine added by a scale-up gets the
edited template while the pool's older Machines keep their config (see
[for-discussion](../for-discussion.md)). Provider-parameter changes still
roll out at once.
