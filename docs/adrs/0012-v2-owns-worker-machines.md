# 0012: v2 owns worker Machines on annotated clusters

Superseded by 0016.

**Context:** v1 reconciles worker Machines by name (`<clusterId>-wrk<N>`): it
recreates missing ones, deletes extra ones, and tracks configured nodes in the
cluster Secret. A surge-and-replace ([0001](0001-upgrade-strategy.md)) would
fight it. Control plane upgrades don't touch Machines, so they never did.

**Decision:** The annotation `vitistack.io/managed-by: talos-operator-v2` on a
`KubernetesCluster` hands its Machines to v2. A trimmed v1 (no upgrades, no
scaling) never creates, updates, or deletes Machines on such a cluster,
configures no new nodes, and writes no Machine tracking keys to the Secret.
v2 runs the worker phase only on annotated clusters and otherwise sets
`WorkersNotManaged`. Control plane upgrades don't need the annotation.

**Consequences:** Needs a trimmed v1 release before v2 replaces workers. The
annotation goes away with v1 and a new CRD version.
