# 0017: Never fewer workers than before; a deleting old worker ends its replacement

Superseded by 0023.

**Context:** [0014](0014-worker-replace-flow.md) waited until the old Machine
was gone, so one stuck deletion (kubevirt-operator finalizers) stopped every
upgrade. It also replaced workers in pools the spec no longer lists, which
keeps a removed pool alive.

**Decision:** As 0014: control planes first, one replacement at a time, pools
in spec order, oldest first, every worker running and ready, the surge node
joins before the old one is drained. Changes: a replacement ends when the old
Machine is being deleted; a hanging deletion is left to the provider or a
human. A worker in a pool the spec does not list blocks with
`UnlistedNodePool`. The surge Machine drops `machineType`, `cpu`, and
`memory`; v2 logs a warning when the old Machine set them.

**Consequences:** The in-flight rule of [0013](0013-worker-surge-machine.md)
now also requires that the old Machine is not being deleted.

The current number of workers is the authority. No CRD holds the number a pool
should have, so the `vitistack.io/replaces` annotation is what tells a surge
Machine apart from a scale-up. Once the CRD holds that number, v2 drops the
annotation: a pool with more Machines than its count has a surge in flight,
and v2 removes its oldest outdated worker.
