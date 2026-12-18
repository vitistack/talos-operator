# Talos Operator: Architecture

How `talos-operator` reconciles `KubernetesCluster` resources into running Talos
Kubernetes clusters, and why it is built this way. The coding rules that follow
from it are in [AGENTS.md](../AGENTS.md) and the skills under
[.github/skills](../.github/skills): `talos-reconciler`, `talos-adapters`,
`reconciler-tdd`, and `go-design`. Key decisions are recorded in
[adrs/](adrs/README.md).

## Layout

```text
                       cmd/main  (wiring: LoadConfig, build adapters,
                          |       register controller, start manager)
        +-----------------+------------------+
        v                                    v
internal/controller/vitistack         internal/talos      (Talos gRPC + config gen)
  - KubernetesClusterReconciler       internal/workload   (target K8s client-go)
  - ordered phase pipeline              - Talos machinery SDK, gRPC, mTLS
  - consumer interfaces:                - version-specific config adapters
      TalosUpgrader                      - workload K8s node/drain/label ops
      ConfigBuilder                     - hides wire types & Talos/gRPC quirks
      WorkloadClient                         |
  - domain vocabulary:                       |
      NodeInfo, NodeState,                   |
      ClusterBundle,                         |
      RetryError, RejectedError              |
        ^                                    |
        +------------ imports ---------------+
```

The controller package owns both the interfaces and the domain types they use,
and never imports `internal/talos` or `internal/workload`. Both adapters
implement the interfaces and depend inward on the controller package. `cmd/main`
is the only place that wires them together. `make lint` enforces these import
rules with depguard (see `.golangci.yml`).

There is no separate `core` package: with domain types used only by the
reconciler and its adapters, a neutral package adds indirection without removing
coupling.

## Core ideas

1. **Interfaces belong to the consumer.** The controller package declares the
   small interfaces it actually calls (`TalosUpgrader`, `ConfigBuilder`,
   `WorkloadClient`). No `siderolabs/talos` or `client-go/kubernetes` types
   cross the boundary.
2. **The vocabulary is types, not logic.** `NodeInfo`, `NodeState`, and
   `ClusterBundle` hold only the fields the reconciler reads, in domain terms.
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
   are generated per Talos version (ADR 0018). Until the migration, v2 reads
   v1's `$SECRET_PREFIX<clusterId>` Secret. Secrets are **never** used as a
   state database for flags, timestamps, health checks, or upgrade bookkeeping.
5. **Observed state, not sticky flags.** Every phase decides what to do from
   live observations: child `Machine` CRs, `ControlPlaneVirtualSharedIP`, the
   credential `Secret`, Talos node state, and workload K8s `Node` objects.
6. **Async is a state; never block or poll.** Applying config, rebooting,
   bootstrapping etcd, and upgrading a node are asynchronous. Adapters perform
   one bounded-timeout RPC and return a domain state (`NodeStateMaintenance`,
   `NodeStateRunning`, `NodeStateUpgrading`) or `*RetryError{RetryAfter}`.
   The reconciler turns that into a `RequeueAfter` and returns immediately.
7. **One unified upgrade & drift model, built on Talos.** Compare the desired
   version (first iteration: the cluster's single `spec.data.osVersion`) against
   observed nodes and change **one node at a time**, requeueing until settled.
   Control planes are upgraded in place. Since Talos 1.13 the upgrade API only
   installs, so the reconciler waits until every control plane is ready (etcd
   included), then drains the node through `WorkloadClient` (PDBs respected),
   installs, reboots, and uncordons it once it is back. Nodes older than Talos
   1.13 are rejected; there is no fallback to the legacy upgrade API, whose
   drain, reboot, and etcd lock would conflict with these steps.
   The installer image is built from the declared image (factory, platform,
   schematic) and the target version, never from the node's
   `machine.install.image` (ADR 0019). The current code still swaps the tag of
   the node's image until the declared image field exists.
   The install pass records the node's boot ID in `status.upgrade` and a later
   pass reboots, so the record is stored before the node goes down. Until the
   boot ID changes the node is still going down, even if it reports running
   and ready. A new boot on any other version than the one installed means
   Talos rolled back: `FatalError`, and the node stays cordoned.
   The reconciler drains and uncordons by `NodeInfo.NodeName`, the hostname
   Talos registers as the Kubernetes Node name, never by the `Machine` name.
   Workers are surged and replaced, one per cluster at a time and only after
   every control plane runs the target: the new node installs the desired
   version from its machine config, and the old node is drained through
   `WorkloadClient` (PDBs are waited on, never forced). The surge `Machine` is
   an allowlisted clone of the old one, named `<clusterId>-<nodePool>-<4 hex>` (at most 32 bytes)
   and annotated `vitistack.io/replaces: <old Machine>`. v2 acts only on clusters annotated
   `vitistack.io/managed-by: talos-operator-v2` and releases its finalizer
   on all others (ADRs 0013-0016). Don't
   reimplement what Talos already does.
8. **Policy in the reconciler, mechanics in adapters.** Ordering (CP-0 first,
   etcd quorum checks, one-at-a-time scale-down and upgrades, conditions,
   requeue delays) lives in `internal/controller/vitistack`. Adapters only
   execute single-operation mechanics and map errors.
9. **One operator per provider.** Another OS or Kubernetes distribution gets
   its own operator, selected by `spec.cluster.provider`, not another adapter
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
| control plane, worker | A node's role, from the Machine's role label | `controlPlaneRole`, `workerRole` |
| node pool | A named group of workers in `spec.topology.workers.nodePools` | `pool`, `NodePoolAnnotation` |
| target version | The OS version the spec asks for | `targetVersion` |
| running version | The OS version a node runs now | `NodeInfo.OSVersion` |
| OS version | Generic word for both above. Say `Talos` only inside `internal/talos` or for a Talos mechanism | `OSVersion`, never `TalosVersion` outside `internal/talos` |
| outdated | A node whose running version differs from the target version | `outdated` |
| install | Write a new OS version to a node's disk (Talos `Upgrade` API); it runs only after a reboot | `Upgrade`, "Installed Talos …" |
| reboot | Boot a node into the installed version | `Reboot` |
| upgrade | The whole in-place sequence for a control plane: drain, install, reboot, uncordon | `ensureControlPlaneOSVersion` |
| install record | `status.upgrade`: the Machine, boot ID, and version of an install that hasn't booted yet | `upgStatus` |
| boot ID | Changes on every boot; tells "still going down" from "booted again" | `NodeInfo.BootID` |
| rollback | A node booted a version other than the one installed | `RejectedError`, `FatalError` |
| surge Machine | A new worker Machine created to replace an outdated one | `surge`, `surgeMachine` |
| old Machine | The worker Machine a surge Machine replaces | `old`, `vitistack.io/replaces` |
| replace | Worker update: create the surge Machine, wait until it is ready, drain and delete the old one | `replacement`, `ensureWorkerOSVersion` |
| drain, cordon, uncordon | Kubernetes Node operations through `WorkloadClient`, respecting PDBs | `Drain`, `Uncordon` |
| phase | One ordered step of the Reconcile pipeline below | `ensure<Thing>` methods |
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

Each `Reconcile` pass runs these phases in order and stops as soon as a phase
needs to wait or has performed a state-mutating external action:

1. **Gate & validate** — fetch `KubernetesCluster`, check provider (`talos`),
   set up deferred `statusapply.Patch`, handle deletion/finalizer, skip if
   `FatalError` at current generation, validate spec (odd CP count, >=1 nodepool).
2. **Prerequisites & endpoint** — ensure `NetworkNamespace` is Ready; reconcile
   control-plane endpoint (`ControlPlaneVirtualSharedIP` / `talosvip` / `custom`).
3. **Scale-down (before Machine changes)** — if excess Machines exist, remove
   one node at a time cleanly: etcd member remove (if CP) -> cordon/drain ->
   delete K8s Node -> delete `Machine` CR.
4. **Machines** — reconcile desired `Machine` CRs (owned by `KubernetesCluster`)
   and surface machine provisioning health.
5. **Credentials & Talos bootstrap** — ensure credential `Secret` exists;
   apply config to CP-0 (maintenance mode) -> bootstrap etcd (idempotent) ->
   retrieve `kubeconfig` -> apply config to remaining CPs and workers.
6. **Workload sync** — sync K8s Node labels, taints, and annotations; clean up
   orphaned nodes.
7. **Rolling upgrades** — if the desired Talos version differs from observed
   nodes: control planes first, in place (all CPs Running and Ready and etcd
   healthy as every CP sees it, then `Upgrade` the next one); then workers, surge-and-replace, one step per pass (new `Machine` ->
   IP, NetworkConfiguration, and maintenance mode -> apply config -> new node
   on target and Ready -> drain old node -> delete old K8s Node -> delete old
   `Machine`).
8. **Steady state** — all phases converged: mark `Ready`, apply deterministic
   status (no-op if unchanged), and return with a long drift-check interval
   (e.g. 5m).

## Talos / gRPC error mapping

| Talos / gRPC outcome | Adapter returns |
|---|---|
| Maintenance probe: insecure `Version` succeeds | `NodeStateMaintenance`, `nil` |
| `MachineStatus` stage booting / running / upgrading / rebooting | matching `NodeState`, `nil` |
| `Bootstrap`: already bootstrapped | `nil` (idempotent success) |
| `Unavailable`, `DeadlineExceeded`, `EOF`, connection refused | `*RetryError{RetryAfter: ...}` |
| `InvalidArgument`, `FailedPrecondition`, incompatible version | `*RejectedError{Message: ...}` |
| `Upgrade`: install stream ends with exit code 0 | `nil`; the caller reboots next |
| `Upgrade`: install stream ends with a non-zero exit code | wrapped `error` (controller backs off) |
| `Upgrade`: node runs Talos older than 1.13 | `*RejectedError{Message: ...}` |
| `Node`: `/proc/sys/kernel/random/boot_id` via `Read` | `NodeInfo.BootID` |
| Anything else | wrapped `error` (controller backs off) |

- Every RPC uses a caller `ctx` bounded by the adapter's configured timeout.
- Only safe, human-readable messages go into `RejectedError.Message`; raw gRPC
  or Talos error details stay in `Err` for logs.

## Ownership & deletion

- `KubernetesCluster` owns child `Machine` and `ControlPlaneVirtualSharedIP`
  CRs via owner references and watches them with predicates that drop
  heartbeat-only status updates.
- On deletion, the finalizer ensures owned resources are cleaned up before
  removing the finalizer. The cluster Secrets carry an owner reference to the
  `KubernetesCluster`, so garbage collection removes them (ADR 0021). Deleting
  an already-gone resource is success.

## Benefits

- **Replaceable:** Talos SDK upgrades or version-specific config changes stay
  isolated in `internal/talos`.
- **Testable:** Reconciler unit tests use hand-written fakes returning domain
  values; Talos config/error translation and workload K8s operations are tested
  directly in their respective packages.
- **Small surface:** Reconcilers cannot depend on Talos wire types or gRPC
  quirks, and interfaces cannot grow past what the reconciler calls.
