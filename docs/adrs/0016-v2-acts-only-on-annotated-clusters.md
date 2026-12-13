# 0016: v2 acts only on annotated clusters

Accepted, 2026-12.

**Context:** [0012](0012-v2-owns-worker-machines.md) gated only the worker
phase and let v2 upgrade control planes on every Talos cluster. Until v1 is
trimmed, v1 still upgrades and scales unannotated clusters, so two operators
would act on the same nodes.

**Decision:** v2 reconciles a `KubernetesCluster` only when it is annotated
`vitistack.io/managed-by: talos-operator-v2`; that hands the whole cluster,
including its worker Machines, to v2. A trimmed v1 never creates, updates, or
deletes Machines on such a cluster, configures no new nodes, and writes no
Machine tracking keys to the Secret. On any other cluster v2 removes its own
finalizer and does nothing else, so removing the annotation hands the cluster
back and deletion never waits on v2.

**Consequences:** No `WorkersNotManaged` condition. The gate goes away with
v1 and a new CRD version.
