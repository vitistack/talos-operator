# 0013: Surge Machine is a sanitized clone, paired by annotation

Accepted, 2026-12.

**Context:** v2 doesn't build Machines from the node pool spec yet, and
v1's builder depends on operator settings. Later passes must find the
replacement pair; a random name can't be derived.

**Decision:** The surge Machine copies an allowlist from the old worker
Machine: labels `vitistack.io/clusterid` and `vitistack.io/node-role`, the
node-pool and `kubevirt.io/boot-source(-type)` annotations, and spec
`machineClass`, `provider`, `disks`, `os`, `network.networkNamespaceName`,
`cloudInit`, `tags`. Everything else is dropped. It is named
`<clusterId>-<nodePool>-<4 hex>`, owned by the `KubernetesCluster`, and
annotated `vitistack.io/replaces: <old Machine>` in the same Create. A
replacement is in flight while the named Machine exists.

**Consequences:** The allowlist lives in one place and grows as live
environments show more. Changing a machine class or disks later needs a
builder from the spec.
