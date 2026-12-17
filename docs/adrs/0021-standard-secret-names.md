# 0021: Cluster Secrets use the proposal's standard names

Accepted, 2026-12.

**Context:** v1 keeps everything in one Secret named `$SECRET_PREFIX<clusterId>`:
`talosconfig`, `secrets.bundle`, `kube.config`, the rendered `controlplane.yaml`
and `worker.yaml`, and progress flags. It has no owner reference, so a deleted
cluster's credentials outlive it (p-rgt-001,
[common#84](https://github.com/vitistack/common/pull/84) `migration-talos.md`
§1.3).

**Decision:** As the proposal's §7: one Secret per purpose, named after the
`KubernetesCluster`'s `metadata.name`, owned by it and written by talos-operator:

| Secret | Content |
|---|---|
| `<cluster>-kubeconfig` | Admin kubeconfig |
| `<cluster>-ca` | Cluster CA |
| `<cluster>-talos-secrets` | Talos secrets bundle and talosconfig |
| `<machine>-bootstrap` | Per-machine config, owned by its `TalosMachineConfig` |

No rendered role configs are stored ([0018](0018-worker-links-by-alias.md)).

**Consequences:** Deletion is garbage collection. The migration
([0020](0020-automated-fleet-migration.md)) copies v1's Secret into these;
until then v2 reads v1's Secret, and `SECRET_PREFIX` goes with it. Key names
inside the Secrets are not settled yet.
