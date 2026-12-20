# CRD changes for talos-operator v2

> **Superseded** by the accepted
> [v1alpha3 proposal](https://github.com/vitistack/common/tree/main/docs/proposal-v1alpha3)
> (with its NodePool amendment): v2 moves to v1alpha3 instead of extending
> v1alpha1. Kept for the reasoning behind the v1alpha1 fields the current code
> still uses (`spec.data.osVersion`, `status.upgrade`).

Proposals for `vitistack/common`. All additive, in place in `v1alpha1`.
v2 runs alongside v1 until v1 is retired.

**Round-trip risk:** writers built against old `common` that `Update` typed
objects drop new fields. Losing `status.upgrade` (item 2) breaks the
one-node-at-a-time guarantee. Who besides v1 writes `KubernetesCluster`? (v1
uses unstructured Get+Update, so it preserves unknown fields.)

## 1. `spec.data.osVersion`

- Optional string, one version per cluster. Unset means no upgrades.
  Added on the `expand-kc-crd` branch (Go: `Spec.Cluster.OSVersion`).
- Later: validate the format (`^v[0-9]+\.[0-9]+\.[0-9]+$`) in a validating webhook.
- Replaces v1's `upgrade.vitistack.io/talos-target` annotation.
- Open: observed version in status, or a condition only?

## 2. `status.upgrade`: the node an upgrade installed

After `Reboot` returns, the node reports the old version as running and ready
for ~4 s (measured, [talos-local.md](talos-local.md)). Only the boot ID shows
it has not rebooted yet. A new boot on the old version means Talos rolled back.

```yaml
status:
  upgrade:
    machine: cp-0
    bootID: 0413110e-c40a-41b5-b147-ca0d8e305fa6
    osVersion: v1.14.7
```

Set after a successful install and before the reboot, cleared once the node
is ready on a new boot and uncordoned.
Only v2 writes it, via server-side apply. Drafted in a local `../common`
checkout ([ADR 0009](adrs/0009-boot-id-after-reboot.md)).

## 3. Talos API address on `Machine`

v1 uses `status.publicIPAddresses[0]`. Is that right, or should we add an
explicit field?

## 4. `status.conditions`

- Done (common branch, unreleased): `observedGeneration` (`int64`,
  `omitempty`). Without it a typed status apply is rejected with "field not
  declared in schema", because `statusapply` sets it on every condition.
- Done (common branch, unreleased): `status.state`, `status.phase` and
  `status.conditions` are optional. They were required, so the first status
  apply on a cluster without status was rejected.
- The list is atomic for server-side apply. v2 (SSA, force) and v1
  (`Status().Update`) will overwrite each other's conditions. Add
  `+listType=map` and `+listMapKey=type`; this needs unique `type` values in
  stored objects. (To confirm in envtest.)
- `status` is documented as `ok|warning|error|working|unknown`, with no enum.
  v2 writes `True|False|Unknown`. Agree on one.
- Moving to `[]metav1.Condition` is a breaking change, so leave it for
  `v1alpha2`.

## 5. Etcd backup gate

`EtcdBackup` exists, but nothing reconciles it. Who owns the backup
controller? What is the freshness threshold before a control-plane upgrade,
and should it be per-cluster or operator-wide?

