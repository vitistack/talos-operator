# Plan: Talos v1.14 support

Goal: let the operator create, scale, and upgrade clusters running Talos v1.14
(latest: v1.14.7), patching the operator as it is today. No restructuring.

## Background

Talos v1.14 moves Kubernetes settings out of the v1alpha1 config into
multi-document configs (`KubeNodeConfig`, `KubeletConfig`, `KubeAPIServerConfig`,
...). Configs generated with the v1.14 version contract contain these documents,
and Talos rejects configs that set the same setting in both places.

Verified against `pkg/machinery` v1.14.7 (generate a v1.14 bundle, apply the
operator's per-node patches, validate):

| Operator patch | Result with v1.14 contract |
|---|---|
| `machine.nodeAnnotations` | rejected: `.machine.nodeAnnotations is already set in v1alpha1 config` |
| `machine.kubelet.extraConfig.registerWithTaints` | rejected: `kubelet config is already set in v1alpha1 config` |
| `machine.install.*`, `HostnameConfig`, `Layer2VIPConfig`, `LinkAliasConfig` | accepted |

Not affected: secrets bundles that already exist (the change to how cluster IDs
are encoded only affects new bundles), the minor-version skip guard
(`ValidateUpgradeTarget`), and the apply modes (`AUTO` and `NO_REBOOT`; the
`reboot` mode that v1.14 removed is not used).

## Decisions

- **Upgraded clusters keep their config format.** When a cluster is upgraded
  from v1.13 to v1.14, the regenerated role templates keep the v1alpha1 format,
  so nodes added later match the existing nodes. They don't get the new
  documents, and they don't get workload isolation.
- **New v1.14 clusters use Talos defaults**: workload isolation
  (`SecurityProfileConfig`) and weekly filesystem trim are on.

## Steps

Each step is test-first and is one commit that passes `go vet`, `make lint`, and
`make test`. Run Go commands with `GOWORK=off` (a parent `go.work` does not
include this module).

1. **Bump machinery** to `v1.14.7` (`go get`, `go mod tidy`). Expect no API
   breakage: the build, vet, and current tests pass.
2. **Add a v1.14 version adapter** (`internal/services/talosversion`):
   `v1_14.go`, constants, `ListSupportedVersions`, and switch routing so that
   1.13 → v1.13 and ≥1.14 → v1.14. Default Kubernetes is `1.37.x`.
   Tests in `adapter_test.go`.
3. **Node annotations and taints** (`talosconfigservice`): if the role template
   contains a `KubeNodeConfig` document, emit `KubeNodeConfig` patches
   (`annotations`, `taints`). Otherwise keep the v1alpha1 patches. Base the
   choice on the template, not the operator's `TALOS_VERSION`, so v1.13-format
   templates keep working after a v1.14 rollout. Tests: pure patch builders, plus
   generating a v1.14 bundle, patching it, and validating it.
4. **Kubernetes upgrade on multi-doc configs** (`talosclientservice`):
   `patchKubernetesImages` and `NodeHasKubeletImage` must read and write the
   images in `KubeletConfig`, `KubeAPIServerConfig`,
   `KubeControllerManagerConfig`, `KubeSchedulerConfig`, and `KubeProxyConfig`
   when those documents exist. Otherwise every Kubernetes upgrade of a new v1.14
   cluster loops forever. Tests cover v1alpha1-only and multi-doc configs.
5. **Keep the format when regenerating** (`upgradeservice.regenerateMachineConfigs`):
   if the stored template has no `KubeNodeConfig`, generate with the v1.13
   contract even when the target is v1.14. Thread the contract through
   `GenerateTalosConfigBundleWithSecrets` instead of reading `TALOS_VERSION`
   inside it. Tests cover choosing the contract.
6. **Chart and docs**: bump `charts/talos-operator/values.yaml` (`version`,
   `bootImage`, installer images) and the docs to v1.14.7. Check that the image
   factory schematic exists for v1.14. Document the etcd metrics port move
   (2379 → 2383) and that `ghcr.io/siderolabs/installer` is no longer published.

## Out of scope

- Moving other v1alpha1 fields to the new documents (they are deprecated but
  still accepted).
- An unrelated bug: `BuildResolverPatch` emits `dnsServers`, which Talos never
  accepted, and nothing calls it.
- The `internal/talos` / `internal/workload` architecture on the AI-instructions
  branch.

## Risks

- Tenant ConfigMap patches that set deprecated v1alpha1 Kubernetes fields
  (e.g. `cluster.apiServer`) will be rejected on new v1.14 clusters. Release
  notes must call this out.
- Workload isolation breaks in-tree iSCSI volumes on new v1.14 clusters.
