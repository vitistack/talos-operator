# Control plane upgrade strategies

How Cluster API and Sidero tools upgrade control planes, compared with v2's
in-place upgrade. Researched 2026-12-11 against CAPI v1.15.0, the Talos
control plane provider (CACPPT) at
[`d0a543f`](https://github.com/siderolabs/cluster-api-control-plane-provider-talos/tree/d0a543f08d50374496c46fca6eedf702de037af3),
and Omni at
[`62e3517`](https://github.com/siderolabs/omni/tree/62e3517cffb0c76b998dab8b89a92985447eb4ba).
Decision: [ADR 0001](adrs/0001-upgrade-strategy.md).

## KubeadmControlPlane (CAPI): replace

- **Triggers:** Kubernetes version, infrastructure template, kubeadm config,
  certificate expiry, `rolloutAfter`
  ([filters.go](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/controlplane/kubeadm/pkg/filters.go#L80-L102)).
- **Strategy:** `RollingUpdate.maxSurge` 0 or 1 (default 1). 1 creates a new
  Machine before removing an old one. 0 needs at least 3 replicas.
- **Gate:** Machines provisioned, API server, scheduler, controller-manager
  healthy, and every etcd member healthy, not just Node Ready
  ([update.go](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/controlplane/kubeadm/reconcilers/kubeadmcontrolplane/update.go#L146-L185)).
- **Selection:** Machines marked for deletion, then unhealthy or outdated
  ones, then the oldest in the most populated failure domain
  ([scale.go](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/controlplane/kubeadm/reconcilers/kubeadmcontrolplane/scale.go#L217-L242)).
- **etcd:** forwards leadership away from the target, then deletes the
  Machine. Its pre-terminate hook (after drain) rechecks quorum, forwards
  leadership again if needed, and removes the etcd member
  ([controller](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/controlplane/kubeadm/reconcilers/kubeadmcontrolplane/kubeadmcontrolplane_controller.go#L1514-L1527)).
- **Hooks:** pre-drain and pre-terminate hooks on Machine deletion
  ([lifecycle](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/docs/book/src/user/guide/lifecycle/machine_deletions.md)).
- **Remediation:** serialized; refuses to remediate a single initialized
  Machine or to lose quorum
  ([remediation.go](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/controlplane/kubeadm/reconcilers/kubeadmcontrolplane/remediation.go#L206-L232)).

## CACPPT (Sidero, Talos): replace

- `RollingUpdate` replaces Machines. `OnDelete` waits for a manual delete.
  Talos version, infrastructure template, and TalosConfig changes trigger it
  ([upgrade.go](https://github.com/siderolabs/cluster-api-control-plane-provider-talos/blob/d0a543f08d50374496c46fca6eedf702de037af3/controllers/upgrade.go#L28-L44)).
- **etcd:** before deleting the Machine, calls Talos `EtcdForfeitLeadership`,
  then `EtcdLeaveCluster`, or removes the member through a peer if leaving
  fails
  ([etcd.go](https://github.com/siderolabs/cluster-api-control-plane-provider-talos/blob/d0a543f08d50374496c46fca6eedf702de037af3/controllers/etcd.go#L815-L830)).
- No longer actively developed; community support only
  ([README](https://github.com/siderolabs/cluster-api-control-plane-provider-talos/blob/d0a543f08d50374496c46fca6eedf702de037af3/README.md#L4-L9)).

## Omni (Sidero, Talos): in place

Upgrades Talos on each node in place, gating the next node on readiness and
health checks, with explicit revert handling
([status.go](https://github.com/siderolabs/omni/blob/62e3517cffb0c76b998dab8b89a92985447eb4ba/internal/backend/runtime/omni/controllers/omni/talosupgrade/status.go#L399-L420)).

## CAPI in-place updates: alpha

The [in-place updates proposal](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/docs/proposals/20240807-in-place-updates.md)
is implemented behind the alpha `InPlaceUpdates` and `RuntimeSDK` gates. A
runtime extension decides whether it can apply a change and does the work;
otherwise CAPI replaces or blocks. There is no Talos extension. The older
[in-place propagation](https://github.com/kubernetes-sigs/cluster-api/blob/v1.15.0/docs/proposals/20221003-In-place-propagation-of-Kubernetes-objects-only-changes.md)
covers metadata only, not OS upgrades.

## Comparison

| | Replace (KCP, CACPPT) | In place (Omni, v2) |
| --- | --- | --- |
| Spare capacity | One Machine (surge 1) | None |
| etcd | Forfeit leadership, remove member, add new | Member kept; quorum must survive the reboot |
| Time | Provisioning per node | Install and reboot per node |
| Single control plane | Available with surge | Downtime during reboot |
| Failure | Stalls on capacity, provisioning, or membership | Stalls on a failed install or reboot |
| Rollback | Not automatic | Not automatic (Talos keeps the old slot) |

Common to all: Kubernetes API servers stay within one minor version of each
other, and kubelets are never newer than the API servers
([skew policy](https://kubernetes.io/releases/version-skew-policy/)).

## Takeaways for v2

1. Forfeit etcd leadership on the target instead of ordering the leader last.
   Adopted ([ADR 0008](adrs/0008-forfeit-etcd-leadership.md)).
2. Gate the next node on etcd member health and control plane components, not
   only Node Ready. Adopted ([ADR 0010](adrs/0010-etcd-health-gate.md)).
3. Decide single control plane behaviour explicitly (accept downtime or block).
   Accept downtime ([ADR 0010](adrs/0010-etcd-health-gate.md)).
~~4. Pin the target across passes (`status.upgrade`, see
   [crd-changes.md](crd-changes.md)). Not needed with name order and forfeit.~~
4. Pre-drain hooks: not needed yet.
