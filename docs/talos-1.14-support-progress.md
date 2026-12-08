# Talos v1.14 support: progress

Last updated: 2026-12-08 11:22 CET (+01:00)

Branch: `support-talos-v1.14` (from `main` at 7850ba5). Plan:
[talos-1.14-support-plan.md](talos-1.14-support-plan.md).

## Status

All six plan steps are implemented and committed. Nothing has been pushed or
tested against a real cluster yet.

| Step | Description | Commit | Status |
|---|---|---|---|
| – | Plan | d543338 | Done |
| 1 | Bump Talos machinery to v1.14.7 | cbdd96b | Done |
| 2 | Talos v1.14 version adapter | 73eb2ba | Done |
| 3 | Node annotations and taints in the template's config format | 5b9d865 | Done |
| 4 | Kubernetes upgrade images in v1.14 config documents | cdf5aed | Done |
| 5 | Keep the stored config format when regenerating templates | ba6eaf2 | Done |
| 6 | Default to Talos v1.14.7 (chart, settings, docs) | e53e7dd | Done |

## History

### Evaluation

- The operator used machinery v1.13.12. The latest Talos release was v1.14.7
  (v1.15 was in beta).
- The v1.14 changes that matter here:
  - Kubernetes settings moved into separate config documents (`KubeNodeConfig`,
    `KubeletConfig`, `Kube*Config`).
  - `UnattendedInstallConfig` was added.
  - etcd moved to 3.7, and its metrics port moved to 2383.
  - The `ghcr.io/siderolabs/installer` image is no longer published.
  - Workload isolation (sandboxd) and filesystem trim are on by default for
    new configs.
- A trial bump compiled and its tests passed. Talos rejected v1.14-contract
  configs patched with `machine.nodeAnnotations` and
  `machine.kubelet.extraConfig.registerWithTaints`.
- Kubernetes upgrades would loop on v1.14 clusters: images were only set in
  v1alpha1 fields, which v1.14 configs don't use.
- Ruled out: cluster IDs from persisted secrets bundles are the same under
  both contracts.

### Decisions (asked and answered)

- **Upgraded clusters keep their format.** Clusters created before v1.14 stay
  on the v1alpha1 layout and v1.13 defaults, also when templates are
  regenerated after an upgrade.
- **New clusters get Talos defaults.** New v1.14 clusters get the multi-doc
  layout, workload isolation and filesystem trim.

### Implementation notes

- **Step 1.** The bump caused staticcheck deprecation findings. To fix them:
  - Added `kubeletImage` and `installImage` helpers that read either config
    layout.
  - Replaced every `WithNodes` with `WithNode`, also in `etcdservice`. All the
    calls target a single node.
  - Kept the v1alpha1 image patch, with a `//nolint:staticcheck` that states
    the reason.
- **Step 2.** Added `V1_14Adapter`: Kubernetes 1.37.1, etcd 3.7.4. Talos 1.14
  and newer routes to it; 1.13 has its own adapter.
- **Step 3.**
  - The config layout is detected from the template itself (does it have a
    `KubeNodeConfig` document?), not from the operator's Talos version.
  - In v1.14 layout, annotations go to `KubeNodeConfig.annotations`.
  - Registration taints go to `KubeletConfig.config.registerWithTaints`, not
    `KubeNodeConfig.taints`. Talos keeps enforcing `KubeNodeConfig.taints`,
    which would take ownership away from the operator's reconciler.
  - The tests generate real v1.13 and v1.14 templates and validate the patched
    configs with Talos. Forcing the old layout onto a v1.14 template makes the
    tests fail.
- **Step 4.** If the config has a `KubeletConfig` document, upgrade images are
  set with strategic-merge patches on the `Kube*Config` documents. Otherwise
  the v1alpha1 path is used.
- **Step 5.**
  - `GenerateTalosConfigBundleWithSecrets` takes the stored template.
  - `keepConfigFormat` lowers the contract to v1.13 when that template has no
    `KubeNodeConfig`. It never raises the contract.
  - The upgrade service reads the stored template through the new
    `TalosStateService.GetControlPlaneTemplate`.
- **Step 6.**
  - Bumped the chart, `internal/settings` defaults, `.env.example` and
    `docs/vm-install-images.md` to v1.14.7, keeping factory schematic
    `060a9454…`. The v1.14.7 ISO and installer exist for that schematic.
  - Added an "Upgrading to Talos v1.14" section to `docs/cluster-upgrades.md`.

## Deviations from the plan

- `WithNodes` → `WithNode` also covers `etcdservice`.
- Image reader helpers were added in step 1 to clear deprecation findings.
- Registration taints use `KubeletConfig`, not `KubeNodeConfig.taints` (see
  step 3).
- Operator defaults (`internal/settings/settings.go`) and `.env.example` were
  bumped along with the chart.

## Open questions

- The default Kubernetes version stays at 1.36.6. Talos v1.14 supports 1.32 to
  1.37, so it works, but the v1.14 adapter's default is 1.37.1. Bump it?
- `GetControlPlaneTemplate` and the upgrade-service wiring have no direct unit
  tests, because the services are concrete types. The format choice is covered
  by `talosconfigservice` tests.
- etcd metrics moved to port 2383. Monitoring and firewall rules outside this
  repository may need updating.
- Not investigated: in an early scratch test, a v1.13 config with
  `install.extraKernelArgs` failed validation together with
  `grubUseUKICmdline: true`. It is likely a scratch artifact.
- Out of scope, pre-existing: `BuildResolverPatch` emits `dnsServers`
  (it should be `nameservers`), but nothing calls it.

## Remaining work

- End-to-end checks on a real environment:
  - upgrade a v1.13 cluster to v1.14 and confirm it keeps the v1alpha1 layout;
  - create a new v1.14 cluster;
  - run a Kubernetes upgrade on both.
- Review, then push and open a PR. Neither has happened yet.

## Checks run

Run before each commit, with `GOWORK=off` (a parent `go.work` excludes this
module):

- `gofmt -s -l`: clean
- `go vet ./...`: clean
- `make lint`: 0 issues
- `make test`: pass
