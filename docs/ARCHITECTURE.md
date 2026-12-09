# Talos Operator: Architecture

How `talos-operator` reconciles `KubernetesCluster` resources into running Talos
Kubernetes clusters, and why it is built this way. The coding rules that follow
from it are in [AGENTS.md](../AGENTS.md) and the skills under
[.github/skills](../.github/skills): `talos-reconciler`, `talos-adapters`,
`reconciler-tdd`, and `go-design`.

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
      TalosClient                       - workload K8s node/drain/label ops
      ConfigBuilder                     - hides wire types & Talos/gRPC quirks
      WorkloadClient                         |
  - domain vocabulary:                       |
      NodeInfo, NodeState,                   |
      ClusterBundle, EtcdHealth,             |
      RetryError, RejectedError              |
        ^                                    |
        +------------ imports ---------------+
```

The controller package owns both the interfaces and the domain types they use,
and never imports `internal/talos` or `internal/workload`. Both adapters
implement the interfaces and depend inward on the controller package. `cmd/main`
is the only place that wires them together.

There is no separate `core` package: with domain types used only by the
reconciler and its adapters, a neutral package adds indirection without removing
coupling.

## Core ideas

1. **Interfaces belong to the consumer.** The controller package declares the
   small interfaces it actually calls (`TalosClient`, `ConfigBuilder`,
   `WorkloadClient`). No `siderolabs/talos` or `client-go/kubernetes` types
   cross the boundary.
2. **The vocabulary is types, not logic.** `NodeInfo`, `NodeState`,
   `ClusterBundle`, and `EtcdHealth` hold only the fields the reconciler reads,
   in domain terms.
3. **Stateless adapters, per-cluster credentials.** Unlike a central HTTP API,
   Talos has no global endpoint: each cluster has its own mTLS `talosconfig`,
   `kubeconfig`, and node IPs. `main` constructs stateless `*talos.Client` and
   `*workload.Client` adapters holding only static operator config (RPC
   timeouts, supported version mappings); per-cluster credentials are passed
   per method call.
4. **Secrets hold credentials only.** The cluster `Secret` stores only immutable
   cluster credentials (`talosconfig`, `kubeconfig`, `secrets.yaml`, base role
   configs). It is **never** used as a state database for flags, timestamps,
   health checks, or upgrade bookkeeping.
5. **Observed state, not sticky flags.** Every phase decides what to do from
   live observations: child `Machine` CRs, `ControlPlaneVirtualSharedIP`, the
   credential `Secret`, Talos node state, and workload K8s `Node` objects.
6. **Async is a state; never block or poll.** Applying config, rebooting,
   bootstrapping etcd, and upgrading a node are asynchronous. Adapters perform
   one bounded-timeout RPC and return a domain state (`NodeStateMaintenance`,
   `NodeStateConfigured`, `NodeStateUpgrading`) or `*RetryError{RetryAfter}`.
   The reconciler turns that into a `RequeueAfter` and returns immediately.
7. **One unified upgrade & drift model.** Talos upgrades, Kubernetes upgrades,
   and extension/schematic updates all run through a single declarative rolling
   reconciler: compare desired node spec (version + installer image) against
   observed node state, check safety gates (etcd quorum + all nodes Ready),
   upgrade **one node per pass**, and requeue until settled.
8. **Policy in the reconciler, mechanics in adapters.** Ordering (CP-0 first,
   etcd quorum checks, one-at-a-time scale-down and upgrades, conditions,
   requeue delays) lives in `internal/controller/vitistack`. Adapters only
   execute single-operation mechanics and map errors.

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
7. **Rolling upgrades** — if desired Talos/K8s version or schematic differs
   from observed nodes, verify pre-upgrade health (etcd + nodes Ready) and
   advance one node at a time.
8. **Steady state** — all phases converged: mark `Ready`, apply deterministic
   status (no-op if unchanged), and return with a long drift-check interval
   (e.g. 5m).

## Talos / gRPC error mapping

| Talos / gRPC outcome | Adapter returns |
|---|---|
| Maintenance probe: insecure `Version` succeeds | `NodeStateMaintenance`, `nil` |
| Maintenance probe: TLS `certificate required` | `NodeStateConfigured`, `nil` |
| `Bootstrap`: already bootstrapped | `nil` (idempotent success) |
| `Unavailable`, `DeadlineExceeded`, `EOF`, connection refused | `*RetryError{RetryAfter: ...}` |
| `InvalidArgument`, `FailedPrecondition`, incompatible version | `*RejectedError{Message: ...}` |
| `Upgrade`: locked / already in progress | `UpgradeStateRunning`, `nil` |
| Anything else | wrapped `error` (controller backs off) |

- Every RPC uses a caller `ctx` bounded by the adapter's configured timeout.
- Only safe, human-readable messages go into `RejectedError.Message`; raw gRPC
  or Talos error details stay in `Err` for logs.

## Ownership & deletion

- `KubernetesCluster` owns child `Machine` and `ControlPlaneVirtualSharedIP`
  CRs via owner references and watches them with predicates that drop
  heartbeat-only status updates.
- On deletion, the finalizer ensures owned resources and the credential `Secret`
  are cleaned up before removing the finalizer. Deleting an already-gone
  resource is success.

## Benefits

- **Replaceable:** Talos SDK upgrades or version-specific config changes stay
  isolated in `internal/talos`.
- **Testable:** Reconciler unit tests use hand-written fakes returning domain
  values; Talos config/error translation and workload K8s operations are tested
  directly in their respective packages.
- **Small surface:** Reconcilers cannot depend on Talos wire types or gRPC
  quirks, and interfaces cannot grow past what the reconciler calls.
