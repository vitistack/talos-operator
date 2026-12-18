# Implementation plan: v2 Talos upgrades

Iteration 1 upgrades the Talos version of existing clusters: control planes in
place, workers by a MachineSet controller in talos-operator that replaces
Machines (`InPlaceUpdates=False`, `maxSurge: 1`, `maxUnavailable: 0`). The
accepted [v1alpha3 proposal](https://github.com/vitistack/common/tree/main/docs/proposal-v1alpha3)
in `vitistack/common` wins on conflicts. Design decisions are in [adrs/](adrs/).

## Foundations

- [x] Define the consumer-owned `TalosUpgrader` and `WorkloadClient` interfaces in the controller package (ADR 0003).
- [x] Report every failed step once through `stepError` and `errorResult` (ADR 0004).
- [x] Enforce the package boundaries with depguard (ADR 0003).
- [x] Keep upgrade state in `status.upgrade` and credentials only in Secrets (ADR 0007).
- [x] Build the local QEMU Talos rig in `test/local/talos-local.sh`.
- [x] Seed the rig with a KubernetesCluster, Machines, and Secret using `hack/seed-talos-local.sh`.
- [x] Read the desired version from `spec.data.osVersion` and do nothing when it is empty.
- [x] Load the Secret name prefix from `SECRET_PREFIX` into `ControllerConfig`.
- [x] Poll only while an upgrade runs and rely on watches at rest.
- [x] Write status with server-side apply and guard it with an envtest spec.

## Adapters

- [x] Implement the Talos adapter in `internal/talos` with loopback mTLS tests.
- [x] Implement the workload adapter in `internal/workload` with a non-blocking drain (ADR 0011).
- [x] Wire both adapters into `cmd/main.go`.
- [ ] Add a `ConfigBuilder` to `internal/talos` that renders a `TalosConfig` into its `<machine>-bootstrap` Secret for the target version from the secrets bundle, with a `net0` link alias selected by MAC and the per-node values (ADR 0018).
- [ ] Build the installer image from the declared image and the target version instead of the node's install image (ADR 0019).
- [ ] Add `DeleteNode` to the workload adapter for worker teardown.

## Control-plane upgrade

- [x] Gate the upgrade on every control plane running and ready.
- [x] Drain, install, and record the upgrade in `status.upgrade`, one node per pass (ADR 0002).
- [x] Forfeit etcd leadership before the reboot (ADR 0008).
- [x] Detect the finished reboot by a new boot ID (ADR 0009).
- [x] Uncordon only the nodes we cordoned and clear the record in one pass (ADR 0006).
- [x] Treat a rollback to the old version as a fatal error and leave the node cordoned.
- [x] Block drain and reboot until every control plane sees a healthy etcd cluster (ADR 0010).
- [x] Verify a full control-plane upgrade live on the rig.
- [x] Add an envtest spec for the rolling upgrade, including `status.upgrade` field ownership.
- [ ] Rename the condition `TalosUpgrading` to `Upgrading`.
- [ ] Set `ControlPlaneUpgraded` once every control plane runs the target and `status.upgrade` is empty; MachineSets gate on it.
- [ ] Honour `spec.paused`.

## Workers: MachineSet controller

The MachineSet controller lives in talos-operator and stays OS-neutral so it
can move to `vitistack/common` later. The worker code in the cluster
reconciler is frozen; the items marked "rework" move into it.

- [x] Act only on clusters annotated `vitistack.io/managed-by: talos-operator-v2` and release the finalizer on all others (ADR 0016).
- [x] Find the oldest outdated worker after all control planes have converged (ADR 0017). Rework: a Machine is outdated when its template-hash label differs from its MachineSet's.
- [x] Create one surge Machine cloned from an allowlist with a `replaces` annotation (ADR 0013). Rework: build the Machine and its `TalosConfig` from the MachineSet template; the selector and hash replace `replaces`.
- [x] Wait on an in-flight replacement and report a failed or deleting surge in the condition.
- [ ] Add the v1alpha3 `KubernetesCluster`, `MachineSet` and `Machine` types to `vitistack/common` (branch `implement-v1alpha3`).
- [ ] Create one MachineSet per `spec.nodePools[]` from the cluster reconciler, owned by the cluster.
- [ ] Reconcile MachineSets: create Machines and their bootstrap config, roll by template hash within `maxSurge`/`maxUnavailable`, wait for `ControlPlaneUpgraded`, and report `Progressing`/`Ready` and the cluster's `WorkersReady`.
- [ ] Define `TalosConfig` and `TalosConfigTemplate` in talos-operator (`kubebuilder create api --group talos`) with the bootstrap contract status (`dataSecretName`, `image`, `Accepted`, `BootstrapReady`, `Applied`).
- [ ] Deliver the `dataSecretName` Secret as nocloud user-data from kubevirt-operator (machine provider contract; other repository).
- [ ] Record the MachineSet controller and replace strategy in an ADR superseding 0013 and the fixed surge of 0017.
- [ ] Check that the new node runs the target version and its Kubernetes Node is ready.
- [ ] Treat a new node on the wrong Talos version as a fatal error and leave the old worker untouched.
- [ ] Drain the old worker, delete its Kubernetes Node, then delete its Machine, one step per pass.
- [ ] Grant the reconciler RBAC to delete Machines.
- [ ] Add an envtest spec for a full worker replacement.
- [ ] Add a fake machine provider in `hack/` that boots a QEMU VM for a new Machine with its bootstrap Secret as nocloud user-data.
- [ ] Verify a full worker replacement live on the rig.

## Correctness

- [ ] Stop retrying a fatal error until the spec generation changes.
- [ ] Refuse a downgrade instead of treating it as a pending upgrade.
- [ ] Check the target version against the Talos and Kubernetes support matrix.
- [ ] Reject a target version newer than the Talos machinery library can render (`UnsupportedVersion`).
- [ ] Take or require an etcd backup before upgrading control planes.
- [ ] Allow a retry of the same version after a rollback.
- [ ] Surface a node that stays running but never becomes ready after an upgrade.
- [ ] Make `Upgrade` non-blocking instead of waiting for the installer to finish.
- [ ] Garbage-collect MachineSets and Machines through owner references when the KubernetesCluster is deleted, with a test.

## Migration

- [ ] Import observed versions and hand-applied settings from each node's running config, then dry-run the first re-render per node with a report per cluster (ADR 0020).
- [ ] Copy v1's `$SECRET_PREFIX<clusterId>` Secret into the standard Secrets with owner references, and delete orphaned v1 Secrets (ADR 0021).

## Plumbing

- [ ] Watch owned Machines from the MachineSet reconciler so rollout progress triggers a reconcile instead of a 15 s requeue.
- [ ] Decide which Machine status address is the node's Talos API address.
- [ ] Validate the `osVersion` format with a validating webhook.
- [ ] Move the `vitistack.io/managed-by` annotation key to `vitistack/common`.
- [ ] Release `vitistack/common` with the CRD changes and bump `go.mod`.
- [ ] Release a trimmed v1 that leaves Machines of annotated clusters alone.
- [ ] Read credentials from the standard Secrets `<cluster>-kubeconfig`, `<cluster>-ca` and `<cluster>-talos-secrets`, owned by the KubernetesCluster, and drop `SECRET_PREFIX` (ADR 0021; after the migration).
- [ ] Settle the key names inside the standard Secrets.

## Hygiene

- [x] Use OS-neutral names where the code is not about a Talos mechanism (ARCHITECTURE principle 9): `NodeInfo.TalosVersion` → `OSVersion` and the worker condition message "running Talos".
- [x] Rename `status.upgrade.talosVersion` → `osVersion` in common (common `66a415e`, pinned in go.mod).
- [x] Start each reconcile with a `tracing.Start` span (tracing off by default via `OTEL_SDK_DISABLED`).
- [ ] Remove the scaffold TODO and the leftover `logf.FromContext` call.
- [ ] Use or remove the unused fields in `ControllerConfig`.
- [ ] Use the v1alpha3 terms in docs and ADRs: `TalosMachineConfig` → `TalosConfig`, OS provider → bootstrap provider, NodePool → MachineSet.

## Rig experiments

- [ ] Observe a second `Upgrade` call while one runs.
- [ ] Observe an upgrade while another control plane is down.
- [ ] Record the errors from a node that is powered off or rebooting.
- [ ] Record the full stage sequence of a real upgrade.

## Assumptions confirmed

- [x] Workers being deleted are skipped, and a deleting old worker ends its replacement (ADR 0017).
- [x] Every worker must be running and ready before one is replaced.
- [x] A worker in a node pool the spec does not list blocks with `UnlistedNodePool` (ADR 0017).
- [x] A deleting surge Machine blocks until it is gone, then a new surge is created.
- [x] The surge Machine drops machine sizing fields and v2 logs a warning (ADR 0017).
- [x] The machine provider (kubevirt-operator) creates the NetworkConfiguration for a surge Machine.
