# 0027: Talos machinery decides upgrade paths; only a refused spec halts

Accepted, 2026-12.

**Context:** A target the operator cannot finish (skipped minors, a version
newer than our machinery, a Kubernetes version the target does not support)
used to be found only by Talos, after the first control plane was drained.
Other fatal errors (credentials, a node's state) are fixed outside the spec.

**Decision:** Before the next control plane is drained, every control plane
not on the target is checked with `TalosUpgrader.CheckUpgrade` (machinery's
`UpgradeableFrom`, and `SupportedWith` for `spec.version`). Downgrades are
allowed where Talos allows them. A refusal or a rollback sets
`Ready=False/UpgradeRefused`, is terminal, and halts passes at that
generation; only a node installed for the current target is still rebooted
and uncordoned. Other `RejectedError`s set `Ready=False/Error`, retried with
backoff; each pass removes a stale one.

**Consequences:** New Talos minors need a machinery bump first. Retrying a
refusal without a spec change means pausing and unpausing.
