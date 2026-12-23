# Talos Operator: Architecture

How `talos-operator` reconciles `KubernetesCluster` resources into running Talos
Kubernetes clusters, and why it is built this way. This document holds the
design and the vocabulary; the coding rules that follow from it each have one
home, listed in [AGENTS.md](../AGENTS.md#where-the-rules-live). Decisions are
recorded in [adrs/](adrs/README.md); what is built and what is next is in
[implementation-plan.md](implementation-plan.md).

## Layout

```text
                       cmd/main  (wiring: LoadConfig, build adapters,
                          |       register controller, start manager)
        +-----------------+------------------+
        v                                    v
internal/controller/vitistack         internal/talos      (Talos gRPC + config gen)
  - KubernetesClusterReconciler       internal/workload   (target K8s client-go)
  - phases (ensure<Thing>)              - Talos machinery SDK, gRPC, mTLS
  - TalosUpgrader, WorkloadClient       - config generation, image factory
  - NodeInfo, NodeState, EtcdHealth     - workload K8s node/drain ops
internal/controller/talos               - hides wire types & Talos/gRPC quirks
  - TalosConfigReconciler                    |
    (bootstrap provider, ADR 0025)           |
  - ConfigBuilder, MachineIntent             |
internal/controller/outcome                  |
  - RetryError, RejectedError                |
        ^                                    |
        +------------ imports ---------------+
```

Each controller package declares the interfaces it calls. `outcome` holds the
two errors every adapter returns, so both controller packages share them.

The controller package owns both the interfaces and the domain types they use,
and never imports `internal/talos` or `internal/workload`. Both adapters
implement the interfaces and depend inward on the controller package;
`internal/talos` never imports `client.Client` or `ctrl`, and
`internal/workload` never imports `ctrl` or `internal/talos`. `cmd/main`
is the only place that wires them together. `make lint` enforces these import
rules with depguard (see `.golangci.yml`).

There is no separate `core` package: with domain types used only by the
reconciler and its adapters, a neutral package adds indirection without removing
coupling.

## Core ideas

1. **Interfaces belong to the consumer.** The controller package declares the
   small interfaces it actually calls (`TalosUpgrader`, `WorkloadClient`), so
   Talos SDK and client-go types never reach the reconciler and the
   reconciler is tested with plain fakes (rules: `go-design`).
2. **The vocabulary is types, not logic.** `NodeInfo`, `NodeState`, and
   `EtcdHealth` hold only the fields the reconciler reads, in domain terms.
3. **Stateless adapters, per-cluster credentials.** Unlike a central HTTP API,
   Talos has no global endpoint: each cluster has its own mTLS `talosconfig`,
   `kubeconfig`, and node IPs. `main` constructs stateless `*talos.Client` and
   `*workload.Client` adapters holding only static operator config (RPC
   timeouts, supported version mappings); per-cluster credentials are passed
   per method call.
4. **Secrets hold credentials only.** Cluster credentials live in Secrets with
   standard names owned by the `KubernetesCluster` (ADR 0021):
   `<cluster>-kubeconfig`, `<cluster>-ca`, `<cluster>-talos-secrets`
   (secrets bundle and talosconfig). Rendered configs are not stored; they
   are generated per Talos version (ADR 0018). v2 reads the talosconfig from
   `<cluster>-talos-secrets` and the kubeconfig from `<cluster>-kubeconfig`;
   `hack/adopt` copies v1's Secret there (ADR 0029). Secrets are **never** used as a
   state database for flags, timestamps, health checks, or upgrade bookkeeping.
5. **Observed state, not sticky flags.** Every phase decides what to do from
   live observations: child `Machine` CRs, `ControlPlaneVirtualSharedIP`, the
   credential `Secret`, Talos node state, and workload K8s `Node` objects.
6. **Async is a state; never block or poll.** Applying config, rebooting,
   bootstrapping etcd, and upgrading a node are asynchronous. Adapters perform
   one bounded-timeout RPC and return a domain state (`NodeStateMaintenance`,
   `NodeStateRunning`, `NodeStateUpgrading`) or `*RetryError{RetryAfter}`.
   The reconciler turns that into a `RequeueAfter` and returns immediately.
7. **One node at a time, built on Talos.** Compare the desired version with
   the observed nodes and change one node per cluster at a time, requeueing
   until it settles. Use what Talos already does (install, etcd checks,
   rollback) instead of reimplementing it. See [Upgrades](#upgrades).
8. **Policy in the reconciler, mechanics in adapters.** Ordering (CP-0 first,
   etcd quorum checks, one-at-a-time scale-down and upgrades, conditions,
   requeue delays) lives in `internal/controller/vitistack`. Adapters only
   execute single-operation mechanics and map errors (`talos-adapters`).
9. **One operator per provider.** Another OS or Kubernetes distribution gets
   its own operator, selected by the class's `clusterProvider.controllerName`, not another adapter
   here. So the control-plane upgrade may use Talos names, but `internal/workload` stays
   provider-neutral: no Talos imports, and the Nodes it cordons are marked
   with `vitistack.io/cordoned-by: <operator name>` so `Uncordon` only undoes
   its own cordons. When a second operator needs it, the workload client moves
   to `vitistack/common` together with `RetryError` and `RejectedError`.
   To keep the next operator from starting over, without abstracting for it now:
   - Talos knowledge stays behind `TalosUpgrader` and in `internal/talos`. Code
     that works on Machines and Kubernetes Nodes (worker surge-and-replace,
     teardown, readiness gates) asks it questions in domain terms, such as which
     OS version a node runs, and names nothing after Talos.
   - Condition reasons, messages, status fields and annotations use
     OS-neutral words (`osVersion`, "node", "machine") unless they describe a
     Talos mechanism (etcd leadership, boot ID).
   - No `OSProvider` interface or plugin registry until a second provider
     exists; the code that is lifted then is the code that already avoids
     Talos.

## Vocabulary

One word per concept, in code, conditions, logs, and docs. Use these words and
don't invent synonyms; if a concept is missing, add it here in the same change.

| Term | Meaning | In code |
|---|---|---|
| Machine | The `Machine` CR for one VM or host. Named by us | `machine`, `cpMachines`, `workers` |
| Node | The Kubernetes Node in the workload cluster, named by the node's hostname. Never assume it equals the Machine name | `NodeInfo.NodeName`, `nodeName` |
| control plane, worker | A node's role, from the Machine's `vitistack.io/role` label | `RoleControlPlane`, `RoleWorker` |
| node pool | A named group of identical workers: a `NodePool` object per `spec.nodePools[]` entry, which rolls out like a Deployment | `pool`, `PoolLabel` |
| MachineSet | v1alpha3: keeps `replicas` Machines from one template, like a ReplicaSet; written only by the NodePool controller | planned |
| bootstrap config | v1alpha3: the per-Machine config object the bootstrap provider renders into a data Secret; for Talos a `TalosConfig`, made from a `TalosConfigTemplate` | planned |
| target version | The OS version the spec asks for | `targetVersion` |
| running version | The OS version a node runs now | `NodeInfo.OSVersion` |
| OS version | Generic word for both above. Say `Talos` only inside `internal/talos` or for a Talos mechanism | `OSVersion`, never `TalosVersion` outside `internal/talos` |
| outdated | A node whose running version differs from the target version | `outdated` |
| install | Write a new OS version to a node's disk (Talos `Upgrade` API); it runs only after a reboot | `Upgrade`, "Installed Talos …" |
| reboot | Boot a node into the installed version | `Reboot` |
| upgrade | The whole in-place sequence for a control plane: drain, install, reboot, uncordon | `ensureControlPlaneOSVersion` |
| install record | The boot ID and version of an install that hasn't booted yet, in the Machine's `TalosConfig.status.install` (ADR 0022) | `controlPlaneNode.install`, `applyInstall` |
| boot ID | Changes on every boot; tells "still going down" from "booted again" | `NodeInfo.BootID` |
| rollback | A node booted a version other than the one installed | `refusedError`, `UpgradeRefused` |
| replace | Worker update that needs new Machines: a new MachineSet is scaled up, and once its Machines are ready the old one is drained and scaled down | planned |
| in place | Update that keeps the Machines. Always for control planes; for a worker pool only with `strategy.type: InPlace`, which needs `InPlaceUpdates=True` on the class | |
| drain, cordon, uncordon | Kubernetes Node operations through `WorkloadClient`, respecting PDBs | `Drain`, `Uncordon` |
| phase | One ordered step of a pass (see Reconcile pipeline) | `ensure<Thing>` methods |
| pass | One call of `Reconcile`; does at most one external mutation | |

Naming patterns:

- `ensure<Thing>` brings one thing to its desired state, one step per pass,
  and reports whether it is done.
- Act functions are named for the action and its target:
  `drainAndUpgradeControlPlane`, `rebootControlPlane`, `finishControlPlane`.
- Pure decisions are named for the answer: `etcdProblem`, `replacement`.
- Condition reasons are `UpperCamelCase` verbs or states from this table:
  `DrainingNode`, `RebootingNode`, `WaitingForEtcd`.

## Reconcile pipeline

### Today

Each pass of the `KubernetesCluster` reconciler runs these steps in order and
stops as soon as a step waits or has performed an external mutation (exact
shape: `talos-reconciler` skill):

1. **Gate:** fetch the cluster; act only on clusters whose
   `KubernetesClusterClass` names `talos.vitistack.io/cluster` as
   `clusterProvider.controllerName` and that are annotated
   `vitistack.io/managed-by: talos-operator-v2`, releasing our finalizer on
   all others, including clusters whose class is missing (ADR 0016;
   `hack/adopt` sets the annotation on v1 clusters, ADR 0029); set up
   the deferred status apply; handle deletion; add the finalizer; stop while
   `spec.paused` is set.
2. **Target:** no `spec.osVersion` -> nothing to do.
3. **Control planes:** in-place upgrade, one node at a time (see Upgrades).
4. **Done:** `Upgrading=False, reason=Completed` and
   `ControlPlaneUpgraded=True, reason=UpToDate`. Every pass that reaches the
   control planes sets `ControlPlaneUpgraded=False, reason=Pending` first, so
   only a pass that verifies them all on target and uncordoned leaves it
   True; a node a drain left cordoned is uncordoned first, one per pass.
   Paused, halted, target-less, and handed-back passes leave it alone: a
   reader must also require its `observedGeneration` to equal the cluster's
   `metadata.generation` and the cluster to be managed by v2. True can lag
   one pass when a control plane falls off target at the same generation
   and the status apply conflicts; NodePools only roll on a new generation,
   so that lag never starts a rollout. It compares the OS version only until
   Kubernetes upgrades exist. Workers are
   not upgraded until the NodePool and MachineSet controllers exist.

Cluster bring-up, scale-down, endpoints, and workload label sync are still
done by v1.

### Planned (v1alpha3)

Following the accepted [v1alpha3 proposal](https://github.com/vitistack/common/tree/main/docs/proposal-v1alpha3)
(with the NodePool amendment), the work splits over controllers that talk
only through conditions:

```text
KubernetesCluster --(cluster provider: this reconciler)--> control-plane Machines + TalosConfigs
       |                                                     ControlPlaneUpgraded, WorkersReady, Ready ...
       +--(NodePool controller)--> NodePool per spec.nodePools[] --> MachineSet per template
                                                                       |
                         (MachineSet controller) TalosConfig + Machine per replica
```

- **Cluster provider (this reconciler):** validate (`Accepted`), endpoint
  (`EndpointReady`), control-plane Machines, bootstrap once
  (`ControlPlaneInitialized`), kubeconfig, health (`ControlPlaneReady`), and
  in-place control-plane upgrades (`ControlPlaneUpgraded`, `Upgrading`). Its
  finalizer on each Machine drains the node and removes it from the control
  plane before the Machine goes.
- **NodePool controller:** one NodePool per pool; hashes the template; rolls
  out by replace (new MachineSet, scale up, wait for `Ready`, scale the old one
  down) within `strategy.maxSurge`/`maxUnavailable`; takes a new Kubernetes
  version only after `ControlPlaneUpgraded=True` at the cluster's current
  generation, on clusters managed by v2; writes `WorkersReady`.
- **MachineSet controller:** creates a bootstrap config (from the class's
  current worker template; a template edit alone changes nothing, ADR 0024),
  then the Machine; on scale-down deletes not-`Ready`
  Machines first, then the oldest.
- `spec.paused` stops every controller from changing the cluster or its
  children.

The NodePool and MachineSet controllers are generic: we build them in this
repository, free of Talos (principle 9), so they can move to `common`.

## Upgrades

Control planes are upgraded in place, workers are replaced; both one node per
cluster at a time.

**Control planes.** Since Talos 1.13 the upgrade API only installs, so the
reconciler waits until every control plane is running and ready and etcd is
healthy as every control plane sees it, then drains the node through
`WorkloadClient` (PDBs respected), installs, reboots, and uncordons it once it
is back. Nodes older than Talos 1.13 are rejected; there is no fallback to the
legacy upgrade API, whose drain, reboot, and etcd lock would conflict with
these steps.

- Before the next node is drained, every control plane not on the target is checked against
  the support matrix of our Talos machinery (`TalosUpgrader.CheckUpgrade`):
  the upgrade path, including downgrades Talos allows, and `spec.version`
  against the target. A refusal sets `Ready=False/UpgradeRefused`; a node
  installed for the current target is still rebooted and uncordoned, one
  installed for an earlier target stays cordoned (ADR 0027), and one a drain
  left cordoned with nothing installed is uncordoned before the refusal. If
  that uncordon fails (e.g. the workload API is down), its error is reported
  and retried instead, so a rollout never halts with such a node cordoned.
- A refusal or a rollback halts passes until the generation changes; pausing
  and unpausing the cluster retries. Any other `RejectedError` (credentials,
  a node's state) sets `Ready=False/Error` and is retried with exponential
  backoff, since a fix outside the spec clears it. Every pass removes it
  first and sets it again only if the step fails again (ADR 0027).
- The install pass records the node's boot ID in the install record and a
  later pass reboots, so the record is stored before the node goes down.
  Until the boot ID changes the node is still going down, even if it reports
  running and ready. A new boot on any other version than the one installed
  means Talos rolled back: `UpgradeRefused`, and the node stays cordoned.
- The install record is the Machine's `TalosConfig.status.install`, written
  by the cluster provider under its own field manager (ADR 0022); at most one
  per cluster; a second one sets `Ready=False/Error` and is retried with
  backoff. A control plane without a
  `TalosConfig` blocks the upgrade (`WaitingForTalosConfig`). Only in-place
  upgrades need the record; replaced Machines never get one. When
  `spec.osVersion` changes mid-upgrade, the node with a record is installed
  over before any other node is drained.
- A drain that left pods cordons the node without a record. If the target
  then moves, the node is uncordoned, one per pass, before another node is
  drained or rebooted and before the rollout reports done, so a node is
  taken down only while no other control plane is cordoned by us. Those
  passes need the workload API, also for a staged reboot (ADR 0028).
- Drain and uncordon go by `NodeInfo.NodeName`, the hostname Talos registers
  as the Kubernetes Node name, never by the `Machine` name.
- The installer image is built from the declared image (factory, platform,
  schematic) and the target version, never from the node's
  `machine.install.image` (ADR 0019). The reconciler reads the image and the
  extensions from the control plane's `TalosConfig`, asks `ImageFactory` for
  the schematic only when it installs, and passes the full image reference to
  `TalosUpgrader.Upgrade`.

**Workers (planned).** Replaced, only after every control plane runs the
target. The new node installs the desired version from its own machine
config; the old node is drained (PDBs are waited on, never forced), then
deleted.

- ADR 0023: a replace through a new MachineSet, as above. The fixed surge of
  one becomes the NodePool strategy: the pool's `strategy` in the cluster
  spec, else the class's `defaults.nodePoolStrategy` (copied at creation),
  else `type: Replace`, `maxSurge: 1`, `maxUnavailable: 1`. Workers are
  replaced by default; `type: InPlace` is a per-pool opt-in, rejected unless
  the class reports `InPlaceUpdates=True`. Control planes are always in place.
  Never fewer than n is `maxUnavailable: 0`,
  which only works for replace: an in-place update takes the node out.

## Ownership & deletion

- Today v2 creates nothing; it writes only the install record in
  `TalosConfig.status` and, on deletion, only releases its finalizer: v1
  still tears clusters down.
- Planned: the `KubernetesCluster` owns its NodePools, control-plane Machines,
  and endpoint resources; a NodePool owns its MachineSets; a MachineSet its
  Machines; a Machine its bootstrap config. Garbage collection follows the
  owner references, and the Machine finalizer drains first. The cluster
  Secrets carry an owner reference to the `KubernetesCluster` (ADR 0021).

## Benefits

- **Replaceable:** Talos SDK upgrades or version-specific config changes stay
  isolated in `internal/talos`.
- **Testable:** Reconciler unit tests use hand-written fakes returning domain
  values; Talos and workload operations are tested in their own packages.
- **Small surface:** Reconcilers cannot depend on Talos wire types or gRPC
  quirks, and interfaces cannot grow past what the reconciler calls.
