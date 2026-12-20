# 0013: Surge Machine is a sanitized clone, paired by annotation

Superseded by 0023.

**Context:** v2 doesn't build Machines from the node pool spec yet. Later
passes must find the replacement pair, and a random name can't be derived.
kubevirt-operator cuts NetworkConfiguration `spec.name` to 32 bytes.

**Decision:** The surge Machine copies an allowlist from the old worker:
labels `vitistack.io/clusterid` and `vitistack.io/node-role`; the node-pool,
`kubevirt.io/boot-source(-type)`, and `vitistack.io/kubevirt-config`
annotations; spec `machineClass`, `provider`, `disks`, `os`,
`network.networkNamespaceName`, `cloudInit` without `networkData*`, and `tags`.
Everything else is dropped. It is named `<clusterId>-<nodePool>-<4 hex>`, with
the pool part cut so the name fits in 32 bytes. It is owned by the
`KubernetesCluster` and annotated `vitistack.io/replaces: <old Machine>` in the
same Create. A replacement is in flight while the named Machine exists.

**Consequences:** The allowlist lives in one place. Changing machine class or
disks later needs a builder from the spec.
