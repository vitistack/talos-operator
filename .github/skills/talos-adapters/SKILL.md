---
name: talos-adapters
description: The single home of the adapter rules in talos-operator - how internal/talos (Talos gRPC, later config generation) and internal/workload (workload cluster Kubernetes API) implement the controller's consumer-owned interfaces, map errors, and are tested. Use when adding or modifying Talos RPC calls, config generation, or workload cluster operations.
---

# Talos and workload adapters

Package boundaries and why they exist are in `docs/ARCHITECTURE.md`; Go rules
(consumer-owned interfaces, concrete constructors) are in `go-design`; test
workflow in `reconciler-tdd`. This skill covers what is specific to the
adapters.

The interfaces and domain types are declared in the controller packages and
documented there: `TalosUpgrader`, `NodeInfo`, `NodeState`, `EtcdHealth`
(`internal/controller/vitistack/talos.go`), `WorkloadClient` (`workload.go`),
`ConfigBuilder`, `MachineIntent` (`internal/controller/talos/config_builder.go`),
and `RetryError`, `RejectedError` (`internal/controller/outcome`). Read those
doc comments; they are the contract.

## Stateless, credentials per call

- Adapters hold only static operator configuration (timeouts, retry delay,
  cordon marker). Per-cluster credentials (`talosconfig`, `kubeconfig`) and
  node IPs or names are arguments to each call.
- The installer image comes from the declared image and the target version,
  never from the node's `machine.install.image` (ADR 0019). The reconciler
  builds the reference; `Upgrade` pulls and installs exactly what it is given.
- Support rules come from machinery, not from our own version tables:
  `CheckUpgrade` applies `compatibility.UpgradeableFrom` and
  `SupportedWith` and asks no node (ADR 0027).
- Every method that does I/O bounds its work with `context.WithTimeout`
  (`RPCTimeout`; `InstallTimeout` for `Upgrade`), so an unresponsive node never
  hangs a reconcile worker.
- Talos calls go straight to the node (`WithEndpoints(nodeIP)`), not proxied
  through another node that may be rebooting. Close every per-call client:
  `defer func() { _ = tc.Close() }()`.
- Never wait for progress: return the observed state or a `*RetryError`, and
  let the reconciler requeue. `Drain` evicts once per pod per call and
  reports whether pods are left.
- Normalise external values here (version tags, stage names, hostnames), so
  the reconciler compares them exactly.

## Error mapping

All Talos SDK and gRPC types, status codes, and Kubernetes API errors stay
inside the adapter. Each adapter has one `mapError`; it is the only place
that inspects codes. `Message` is fixed, human-readable text; raw details
stay in `Err` for logs. Wrap with operation and target
(`"reading Talos version of 10.0.0.1"`).

`internal/talos` (`errors.go`):

| gRPC outcome | Returns |
|---|---|
| `Unavailable`, `DeadlineExceeded` | `*RetryError` |
| `Unauthenticated`, `PermissionDenied` | `*RejectedError` |
| `Unimplemented` (e.g. Talos below 1.13) | `*RejectedError` |
| `InvalidArgument` | `*RejectedError` |
| `FailedPrecondition` with exactly the upgrade lock message | `*RetryError` |
| other `FailedPrecondition` | `*RejectedError` |
| anything else, incl. Talos pre-check failures without a code | wrapped error |

The lock message is matched against one named constant, because Talos uses
the same code for permanent preconditions; it is the only string match.

`internal/workload` (`client.go`):

| API outcome | Returns |
|---|---|
| network error, `ServiceUnavailable`, `ServerTimeout`, `Timeout`, `TooManyRequests` | `*RetryError` |
| `Unauthorized`, `Forbidden`, invalid kubeconfig | `*RejectedError` |
| anything else | wrapped error |

Inside `Drain`, an eviction answered `NotFound` (pod gone) or
`TooManyRequests` (blocked by a PodDisruptionBudget) is not an error: the pod
counts as left, and `Drain` reports false.

## Testing adapters

- **`internal/talos`**: table tests for pure mappings (errors, stages, image
  tag). RPCs run through the real Talos client against an in-process mutual-TLS
  gRPC server on loopback with a generated talosconfig (`server_test.go`); no
  test-only seam in production code.
- **`internal/workload`**: stdlib tests against an envtest API server started
  in `TestMain` (real eviction, PodDisruptionBudget, and graceful-deletion
  behaviour; no kubelet, so tests delete terminating pods themselves). They
  skip when no envtest binaries are found.
- Every row of the error tables has a case.
