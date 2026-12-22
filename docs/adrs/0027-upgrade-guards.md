# 0027: Talos machinery decides upgrade paths; a fatal error holds until the spec changes

Accepted, 2026-12.

**Context:** A target the operator cannot finish (skipped minors, a version
newer than our machinery, a Kubernetes version the target does not support)
used to be found only by Talos, after the first control plane was drained.
After a `FatalError` every watch event re-ran the pass.

**Decision:** Before the next control plane is drained, every control plane
not on the target is checked with `TalosUpgrader.CheckUpgrade`, which applies machinery's
`compatibility` rules (`UpgradeableFrom`, `SupportedWith` for `spec.version`).
Downgrades are allowed exactly where Talos allows them. A refusal is
`FatalError`; a node already installed is still rebooted and uncordoned. A pass stops while `Ready=False/Error` carries
the current generation; a newer generation removes it.

**Consequences:** New Talos minors need a machinery bump first. Retrying
without a spec change means pausing and unpausing the cluster.
