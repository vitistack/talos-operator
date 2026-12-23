# 0028: Leftover cordons are cleared before a control plane goes down

Accepted, 2026-12.

**Context:** A drain that left pods cordons a control plane without an
install record. If the target then moves, or an older operator left a
cordon, another node could be drained or rebooted while that one stays
cordoned, and a rollout could report done or halt on a refusal with it.

**Decision:** Before draining, rebooting, reporting a refusal, or setting
`ControlPlaneUpgraded=True`, the reconciler calls `WorkloadClient.Uncordon`
on every other control plane (`freeToUncordon`), one uncordon per pass. A
node with an install staged stays cordoned (ADR 0027). A failed uncordon is
reported and retried instead of the refusal.

**Consequences:** Every such pass, including converged ones, reads each
control plane's Node from the workload API. While it is unreachable, a
staged reboot waits, a refusal shows as an error, and
`ControlPlaneUpgraded` stays False, holding NodePools back.
