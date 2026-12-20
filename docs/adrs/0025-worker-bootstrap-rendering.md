# 0025: Worker bootstrap data is rendered from the TalosConfig and observed inputs

Accepted, 2026-12.

**Context:** The bootstrap provider must turn a worker's `TalosConfig` into
data its Machine boots with (proposal §8.2), from the first-principles
config of [ADR 0018](0018-worker-links-by-alias.md), the declared image of
[ADR 0019](0019-declared-installer-image.md), and the template copy of
[ADR 0024](0024-template-edits-apply-on-upgrade.md).

**Decision:** `TalosConfigReconciler` (`internal/controller/talos`) renders
workers only, once per generation, from: the `TalosConfig` spec and its
template copy; the owning Machine's first interface (MAC) and first disk
(install disk); the address in the v1alpha1 `NetworkConfiguration` of the same
name; the cluster's API endpoint; discovery from the class's
`TalosClusterConfig`; and `<cluster>-talos-secrets`. Missing inputs are
waits. The installer comes from the image factory schematic of the template's
and machine class's extensions. The data goes to `<name>-bootstrap`, owned by
the `TalosConfig`.

**Consequences:** One link per Machine; more are rejected. Nothing watches the
inputs or the Secret, so waits poll every 15 s.
