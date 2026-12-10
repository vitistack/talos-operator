# CRD changes for talos-operator v2

Proposals for `vitistack/common`. All additive, in place in `v1alpha1`.
v2 runs alongside v1 until v1 is retired.

**Round-trip risk:** writers built against old `common` that `Update` typed
objects drop new fields. Losing `status.upgrade` (item 2) breaks the
one-node-at-a-time guarantee. Who besides v1 writes `KubernetesCluster`? (v1
uses unstructured Get+Update, so it preserves unknown fields.)

## 1. `spec.cluster.talosVersion`

- Optional string, one version per cluster. Unset means no upgrades.
- Validation: `^v[0-9]+\.[0-9]+\.[0-9]+$`.
- Replaces v1's `upgrade.vitistack.io/talos-target` annotation.
- Open: observed version in status, or a condition only?

## 2. `status.upgrade`: the node being upgraded

Talos `Upgrade` returns before the node leaves `Running`. If the etcd leader
moves in that window, v2's leader-last selection picks a second control plane
(reproduced in `TestHandleUpdateNeverUpgradesTwoNodes`). Persist the target:

```yaml
status:
  upgrade:
    node: cp-0
    talosVersion: v1.14.7
```

Set on `Upgrade`, cleared once the node is Ready on the target version. Only v2
writes it, via server-side apply.

## 3. Talos API address on `Machine`

v1 uses `status.publicIPAddresses[0]`. Is that right, or should we add an
explicit field?

## 4. `status.conditions`

- No `observedGeneration` in the schema, so it's pruned, and v2's
  `FatalError`-at-generation check never matches. Add it
  (`int64`, `omitempty`).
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

