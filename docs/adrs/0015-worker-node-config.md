# 0015: New workers get v1's per-node config, endpoint from worker.yaml

Superseded by 0018.

**Context:** All environments use static IPs. A replacement must match the
node it replaces, and missing pool taints would let pods land where they
shouldn't. v1 resolves the endpoint from the `ENDPOINT_MODE` setting.

**Decision:** The `ConfigBuilder` starts from `worker.yaml` in the cluster
Secret, which already holds the tenant patches, and adds what v1 adds per
node: install disk, hostname (the Machine name), install image (the old
node's, target tag, [0005](0005-installer-image-schematic.md)) and
`net.ifnames=0`, the MAC placeholder, static network and the `ip=` kernel
argument from the NetworkConfiguration, node annotations, the endpoint
annotation, and the pool's taints. The endpoint annotation comes from
`cluster.controlPlane.endpoint` in `worker.yaml`.

**Consequences:** `TALOS_PREDICTABLE_NETWORK_NAMES` and `VITISTACK_NAME` move
into the v2 config. `ENDPOINT_MODE` isn't ported.
