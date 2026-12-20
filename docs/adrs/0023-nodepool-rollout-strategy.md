# 0023: Workers roll out through NodePool and MachineSet, by the pool's strategy

Accepted, 2026-12.

**Context:** [0013](0013-worker-surge-machine.md) cloned the old worker and
paired it by annotation; [0017](0017-worker-replacement-never-below-n.md)
replaced one worker at a time and never went below n. The v1alpha3 proposal,
amended with NodePool, gives each pool a spec to build Machines from and a
count.

**Decision:** Each pool is a `NodePool` that rolls out through `MachineSet`s,
as a Deployment does through ReplicaSets. Its `strategy` (`type`, `maxSurge`,
`maxUnavailable`) is the only limit on how many workers change at once. The
pool's `strategy` in the cluster spec wins, then the class's
`defaults.nodePoolStrategy`, then `Replace` with 1 and 1. `InPlace` is a
per-pool choice, allowed only when the class reports `InPlaceUpdates=True`.
Control planes stay in place, one at a time.

**Consequences:** No clone allowlist or `vitistack.io/replaces` annotation.
Never fewer than n is `maxUnavailable: 0`, Replace only. The webhook enforces
`InPlace`.
