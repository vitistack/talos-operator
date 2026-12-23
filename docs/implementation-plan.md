# Implementation plan: v2 Talos upgrades

Iteration 1 upgrades the Talos version of existing clusters: control planes in
place, workers replaced through the NodePool and MachineSet controllers, which
we build in talos-operator (NodePool strategy default `type: Replace`,
`maxSurge: 1`, `maxUnavailable: 1`; `InPlace` is a per-pool opt-in). The accepted
[v1alpha3 proposal](https://github.com/vitistack/common/tree/main/docs/proposal-v1alpha3)
in `vitistack/common`, with its NodePool amendment (branch
`amend-proposal-with-nodepool`), wins on conflicts. Design decisions are in
[adrs/](adrs/); the target design is in
[ARCHITECTURE.md](ARCHITECTURE.md#planned-v1alpha3).

## Foundations

- [x] Define the consumer-owned `TalosUpgrader` and `WorkloadClient` interfaces in the controller package (ADR 0003).
- [x] Report every failed step once through `stepError` and `errorResult` (ADR 0004).
- [x] Enforce the package boundaries with depguard (ADR 0003).
- [x] Keep upgrade state out of Secrets; Secrets hold credentials only (ADR 0007).
- [x] Build the local QEMU Talos rig in `test/local/talos-local.sh`.
- [x] Seed the rig with a class, KubernetesCluster, Machines, TalosConfigs, and Secrets using `hack/seed-talos-local.sh`.
- [x] Read the desired version from `spec.osVersion` and do nothing when it is empty.
- [x] Read credentials from `<cluster>-talos-secrets` (`talosconfig`) and `<cluster>-kubeconfig` (`kubeconfig`); `SECRET_PREFIX` is gone (ADR 0021).
- [x] Poll only while an upgrade runs and rely on watches at rest.
- [x] Write status with server-side apply and guard it with an envtest spec.

## Adapters

- [x] Implement the Talos adapter in `internal/talos` with loopback mTLS tests.
- [x] Implement the workload adapter in `internal/workload` with a non-blocking drain (ADR 0011).
- [x] Wire both adapters into `cmd/main.go`.
- [x] Add a `ConfigBuilder` to `internal/talos` that renders a worker for its Talos version (1.12 and later) from the secrets bundle and typed intent, with a `net0` link alias selected by MAC (ADR 0018), and gets the installer schematic from the image factory.
- [x] Build the installer image from the declared image and the target version instead of the node's install image (ADR 0019).

## Control-plane upgrade

- [x] Gate the upgrade on every control plane running and ready.
- [x] Drain, install, and record the install, one node per pass (ADR 0002).
- [x] Forfeit etcd leadership before the reboot (ADR 0008).
- [x] Detect the finished reboot by a new boot ID (ADR 0009).
- [x] Uncordon only the nodes we cordoned and clear the record in one pass (ADR 0006).
- [x] Treat a rollback to the old version as a fatal error and leave the node cordoned.
- [x] Block drain and reboot until every control plane sees a healthy etcd cluster (ADR 0010).
- [x] Verify a full control-plane upgrade live on the rig.
- [x] Add an envtest spec for the rolling upgrade, including install-record field ownership.
- [x] Rename the condition `TalosUpgrading` to `Upgrading`.
- [x] Set `ControlPlaneUpgraded` once every control plane runs the target and no install is recorded (OS version only until Kubernetes upgrades exist); NodePools gate on it at the current generation.
- [x] Decide where the install record lives in v1alpha3: the Machine's `TalosConfig.status.install`, written by the cluster provider (ADR 0022).
- [x] Move the install record to `TalosConfig.status.install` and drop `status.upgrade`; a second record is a `FatalError`, a control plane without a `TalosConfig` waits.
- [x] Honour `spec.paused` in the cluster provider: no external action while set; deletion and handback still run.

## Workers: NodePool and MachineSet controllers

A NodePool works like a Deployment, a MachineSet like a ReplicaSet (proposal
§7). Both controllers live in talos-operator and stay OS-neutral
(ARCHITECTURE principle 9) so they can move to `vitistack/common` later; they
reconcile only objects labelled `vitistack.io/cluster-provider` with our
provider. The v1alpha1 worker code was removed in the v1alpha3 port; the
items marked "rework" carry its design into the new controllers.

Done in v1alpha1 (code removed, design kept):

- [x] Act only on clusters annotated `vitistack.io/managed-by: talos-operator-v2` and release the finalizer on all others (ADR 0016).
- [x] Find the oldest outdated worker after all control planes have converged (ADR 0017). Rework: a Machine is outdated when its MachineSet is not the NodePool's current one.
- [x] Create one surge Machine cloned from an allowlist with a `replaces` annotation (ADR 0013). Rework: the MachineSet controller builds the Machine and its `TalosConfig` from the MachineSet template; owner references replace `replaces`.
- [x] Wait on an in-flight replacement and report a failed or deleting surge in the condition.

Types (in `vitistack/common`, branch `implement-v1alpha3`):

- [x] v1alpha3 `KubernetesCluster` and `Machine` types.
- [ ] Finish the v1alpha1 conversion (KubernetesCluster, Machine, raw `status.legacy`) and test it against a live API server.
- [x] Add the `NodePool` kind: template (machine class, bootstrap template ref, versions, labels, taints), `strategy{maxSurge, maxUnavailable}`, `/scale`, status (`replicas`, `readyReplicas`, `updatedReplicas`, `currentMachineSet`) and conditions `Accepted`, `Progressing`, `Ready`.
- [x] Add the `MachineSet` kind: `replicas`, selector, template; no strategy.
- [x] Strategy source: `nodePools[].strategy` (`type: Replace | InPlace`, `maxSurge`, `maxUnavailable`) in the cluster spec, filled from the class's `defaults.nodePoolStrategy` when a cluster is created; the cluster provider copies it into `NodePool.spec.strategy` (CRD default 1/1 as the last fallback).
- [x] Rename the inline `NodePool`/`NodePoolStatus` Go types of `KubernetesCluster` to `ClusterNodePool`/`ClusterNodePoolStatus` so the kind can take the name; the status entry names its NodePool.
- [x] Port talos-operator to v1alpha3: class `clusterProvider.controllerName` instead of provider, `spec.osVersion`, labels from `vitistack/common`, the first `InternalIP` in `status.addresses`.
- [ ] Release `vitistack/common` and bump `go.mod` (builds use `go.work` until then).

Talos bootstrap provider (in talos-operator):

- [x] Define `TalosConfig` with `status.install` (`api/talos/v1alpha3`, ADR 0022).
- [x] Extend `TalosConfig` and add `TalosConfigTemplate` and `TalosClusterConfig` with the bootstrap contract status (`dataSecretName`, `dataFormat`, `image`, `versions`, conditions `Accepted`, `BootstrapReady`); a `TalosConfig` is owned by its Machine.
- [x] Render a worker `TalosConfig` into its `<name>-bootstrap` Secret once per generation, waiting for its inputs (`TalosConfigReconciler`, ADR 0025).
- [ ] Render control-plane `TalosConfig`s (the cluster provider bootstraps clusters).
- [ ] Set `Applied` once in-place updates apply configs to running nodes.
- [x] Watch the inputs (Machine, NetworkConfiguration, KubernetesCluster); only the class, `TalosClusterConfig` and Secrets (not cached) are polled every 15 s while waiting.
- [x] Annotate worker Nodes with cluster, Machine, machine class and pool (ADR 0026).
- [ ] Write `KubernetesCluster.status.endpoint` and the `<cluster>-talos-secrets` bundle (cluster-create and migration milestones).
- [ ] Fill `Machine.status.hardware` (interfaces, disks) from kubevirt-operator v2: a machine provider contract requirement.
- [ ] Report `InPlaceUpdates=False` on the classes we serve until in-place worker updates are implemented; workers are replaced by default anyway.
- [ ] NodePool with `strategy.type: InPlace` whose class no longer reports `InPlaceUpdates=True`: stop with `Progressing=False`.
- [ ] Make bootstrap configs from the class's current template only when a Machine is created or upgraded; a template edit alone changes nothing.
- [ ] Deliver the `dataSecretName` Secret as nocloud user-data from kubevirt-operator (machine provider contract; other repository).

NodePool controller:

- [ ] Create one NodePool per `spec.nodePools[]`, owned by the cluster; copy `replicas` for fixed pools, leave it to the autoscaler for autoscaled ones.
- [ ] Hash the template and find the current MachineSet by its `vitistack.io/template-hash` label.
- [ ] Replace: create a MachineSet `<cluster>-<pool>-<random>`, scale it up within `maxSurge`, wait for its Machines to be `Ready`, then scale the old one down within `maxUnavailable`; delete a MachineSet at zero replicas.
- [ ] Take a new Kubernetes version only after the cluster reports `ControlPlaneUpgraded=True` with `observedGeneration` equal to its generation, on clusters managed by v2.
- [ ] Report NodePool status and conditions, and the cluster's `WorkersReady`.

MachineSet controller:

- [ ] Create the bootstrap config from the class's worker template, then the Machine referring to it, one Machine per pass.
- [ ] Scale down: delete Machines that aren't `Ready` first, then the oldest.

Teardown and checks:

- [ ] Add a cluster-provider finalizer on worker Machines that drains the node and deletes its Kubernetes Node before the Machine goes (proposal §8.4).
- [ ] Add `DeleteNode` to the workload adapter for that finalizer.
- [ ] Check that a new node runs the target version and its Kubernetes Node is ready before it counts as `Ready`.
- [ ] Treat a new node on the wrong Talos version as a fatal error and leave the old MachineSet untouched.
- [x] Record the NodePool/MachineSet design and strategy in ADR 0023 (supersedes 0013, 0017) and template edits in ADR 0024.

Tests and rig:

- [ ] Envtest specs for a full replace rollout across both controllers, including scale during a rollout.
- [ ] Add a fake machine provider in `hack/` that boots a QEMU VM for a new Machine with its bootstrap Secret as nocloud user-data.
- [ ] Verify a full worker replacement live on the rig.

## Admission webhook (KubernetesCluster)

Scaffold with `kubebuilder create webhook --defaulting --programmatic-validation`
for the external `KubernetesCluster` type; acts only on our classes.

- [ ] Default: on create, copy every unset field from the class's `defaults`, including `nodePoolStrategy` into each pool without a `strategy`.
- [ ] Reject a class not allowed for the cluster's namespace (`allowedNamespaces`).
- [ ] Reject `strategy.type: InPlace` unless the class reports `InPlaceUpdates=True`.
- [ ] Reject `strategy.type: InPlace` with `maxUnavailable` 0 or 0%.
- [ ] Validate the `osVersion` format.
- [ ] Unit tests per rule, and an envtest spec through a real API server.

## Correctness

- [x] Stop retrying a refused upgrade or a rollback until the spec generation changes; retry other fatal errors with backoff (ADR 0027).
- [x] Refuse a downgrade Talos does not support; allow the ones it does (ADR 0027).
- [x] Check the target version against the Talos and Kubernetes support matrix (ADR 0027).
- [x] Reject a target version newer than the Talos machinery library knows (ADR 0027).
- [ ] Take or require an etcd backup before upgrading control planes.
- [ ] Allow a retry of the same version after a rollback.
- [ ] Surface a node that stays running but never becomes ready after an upgrade.
- [ ] Make `Upgrade` non-blocking instead of waiting for the installer to finish.
- [ ] Garbage-collect NodePools, MachineSets, Machines, and bootstrap configs through owner references when the KubernetesCluster is deleted, with a test.

## Migration

- [x] Hand a v1 cluster's control planes to v2 with `hack/adopt`: standard Secrets, a TalosConfig per control plane, Machine labels and `spec.bootstrap`, then `managed-by` (ADR 0029).
- [ ] Adopt workers (needs the NodePool and MachineSet controllers).
- [ ] Import observed versions and hand-applied settings from each node's running config, then dry-run the first re-render per node with a report per cluster (ADR 0020).
- [x] Copy v1's `$SECRET_PREFIX<clusterId>` Secret into the standard Secrets with owner references (`hack/adopt`, ADR 0021).
- [ ] Delete orphaned v1 Secrets (ADR 0021).

## Plumbing

- [ ] Watch owned objects (NodePool: MachineSets; MachineSet: Machines) so rollout progress triggers a reconcile instead of a 15 s requeue.
- [ ] Decide which Machine status address is the node's Talos API address (interim: the first `InternalIP`).
- [ ] Move the `vitistack.io/managed-by` annotation key to `vitistack/common`.
- [ ] Release `vitistack/common` with the CRD changes and bump `go.mod`.
- [ ] Release a trimmed v1 that leaves Machines of annotated clusters alone.
- [ ] Own the standard Secrets by the KubernetesCluster and use `<cluster>-ca` where needed (ADR 0021).
- [ ] Watch `KubernetesClusterClass` so a class created after its clusters is picked up before the SyncPeriod.
- [ ] Settle the key names inside the standard Secrets.

## Hygiene

- [x] Use OS-neutral names where the code is not about a Talos mechanism (ARCHITECTURE principle 9): `NodeInfo.TalosVersion` → `OSVersion` and the worker condition message "running Talos".
- [x] Rename `status.upgrade.talosVersion` → `osVersion` in common (common `66a415e`, pinned in go.mod).
- [x] Start each reconcile with a `tracing.Start` span (tracing off by default via `OTEL_SDK_DISABLED`).
- [ ] Remove the scaffold TODO and the leftover `logf.FromContext` call.
- [ ] Use or remove the unused fields in `ControllerConfig`.
- [ ] Use the v1alpha3 terms in docs and ADRs: `TalosMachineConfig` → `TalosConfig`, OS provider → bootstrap provider, pool (NodePool) vs set (MachineSet).

## Rig experiments

- [ ] Observe a second `Upgrade` call while one runs.
- [ ] Observe an upgrade while another control plane is down.
- [ ] Record the errors from a node that is powered off or rebooting.
- [ ] Record the full stage sequence of a real upgrade.
- [ ] Install a `nocloud` installer over a node installed with a `metal` installer (ADR 0019 assumes the platform can change on upgrade).

## Assumptions confirmed

- [x] Workers being deleted are skipped, and a deleting old worker ends its replacement (ADR 0017).
- [x] Every worker must be running and ready before one is replaced.
- [x] A worker in a node pool the spec does not list blocks with `UnlistedNodePool` (ADR 0017).
- [x] A deleting surge Machine blocks until it is gone, then a new surge is created.
- [x] The surge Machine drops machine sizing fields and v2 logs a warning (ADR 0017).
- [x] The machine provider (kubevirt-operator) creates the NetworkConfiguration for a surge Machine.
