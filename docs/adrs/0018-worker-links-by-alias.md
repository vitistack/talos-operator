# 0018: New workers select links by alias, not kernel name

Accepted, 2026-12.

**Context:** [0015](0015-worker-node-config.md) ported v1's static network on
a kernel name, the `ip=` kernel argument and `net.ifnames=0`. On 887 nodes
that config applies to nothing; they work only because cloud-init supplies the
address ([common#84](https://github.com/vitistack/common/pull/84),
`docs/proposals/migration-talos.md` §1.3). Kernel names depend on image and
hardware, and `eth0` is not stable with several NICs
([Talos docs](https://docs.siderolabs.com/talos/v1.14/networking/predictable-interface-names)).

**Decision:** The `ConfigBuilder` renders a `LinkAliasConfig` `net0` selected
by the MAC in the surge Machine's NetworkConfiguration, with the static address
and route from its status on that alias. No `ip=` argument, `net.ifnames=0`
patch or MAC placeholder. Other per-node values: install disk, hostname (the
Machine name), node annotations, endpoint, pool taints. The base config is
generated from the cluster's secrets bundle and typed intent (proposal §6.8),
not taken from `worker.yaml`, so it can be rendered for any target version.

**Consequences:** Needs multidoc network config (Talos 1.12+).
`TALOS_PREDICTABLE_NETWORK_NAMES` isn't ported. Cluster-wide settings need a
typed source (`TalosClusterConfig`) before workers are replaced on real clusters.
