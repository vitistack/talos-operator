# 0029: A one-shot tool hands v1 control planes to v2

Accepted, 2026-12.

**Context:** v2 acts only on clusters annotated as managed by it (ADR 0016),
with standard Secrets (ADR 0021) and a TalosConfig per Machine (ADR 0022).
v1-built clusters have none of these. Upgrades are urgent; the import and
re-render of ADR 0020 are not built yet.

**Decision:** `hack/adopt`, run per cluster, copies v1's Secret, creates a
TalosConfig per control plane from the class template, sets the v1alpha3
labels and `spec.bootstrap` on each Machine, then the className and
`managed-by`. It refuses on anything unexpected instead of fixing it (image
or version drift, foreign or extra Machines, existing objects that differ).
Every write is dry-run first; inputs are re-read before the first real write
and before the handover. Workers are not adopted.

**Consequences:** The Machine CRD allows setting `spec.bootstrap` once
(vitistack/common). Drifted clusters must be fixed by hand before adoption.
