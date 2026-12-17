# 0020: The operator migrates existing clusters, not a manual cleanup

Accepted, 2026-12.

**Context:** [0005](0005-installer-image-schematic.md) assumed the fleet is
cleaned up by hand before v2 acts. The drift spans 288 clusters and 1,654
nodes: stale templates, hand-applied settings, wrong images and network config
([common#84](https://github.com/vitistack/common/pull/84),
`docs/proposals/migration-talos.md` §1.3).

**Decision:** Migration follows the proposal's steps 5 and 6: a one-time
import of observed versions and settings from each node's running config, with
hand-applied settings kept as version-bound `configPatches`. The first
re-render is a dry run per node (`ApplyConfiguration` with `DryRun`) with a
report per cluster, then rolls out per class with approval for production.

**Consequences:** One-shot migration code lands in the operator and is removed
once the fleet is migrated.
