---
name: talos-adapters
description: Pattern for implementing the Talos gRPC/config adapter (internal/talos) and workload Kubernetes adapter (internal/workload) behind consumer-owned interfaces. Use when adding or modifying Talos RPC calls, config generation, version adapters, or workload cluster operations.
---

# Talos & workload adapters pattern

Follow `docs/ARCHITECTURE.md`. Work test-first before implementing new adapter
methods or error mappings.

## Where things live

- The **controller package** (`internal/controller/vitistack`) owns the
  vocabulary: consumer interfaces (`TalosUpgrader`, `ConfigBuilder`,
  `WorkloadClient`), domain types (`NodeInfo`, `NodeState`, `ClusterBundle`),
  and typed errors (`RetryError`, `RejectedError`).
  It never imports `internal/talos`, `internal/workload`,
  `github.com/siderolabs/talos`, or `k8s.io/client-go/kubernetes`.
- **`internal/talos`** implements `TalosUpgrader` and `ConfigBuilder`, importing
  the controller package's types (dependency points inward). It never imports
  `client.Client` or `ctrl`.
- **`internal/workload`** implements `WorkloadClient`, importing the controller
  package's types. It never imports `ctrl` or `internal/talos`.
- `cmd/main.go` builds one stateless `*talos.Client` and one `*workload.Client`
  and hands them to the reconciler.

Keep interfaces narrow—only the methods the reconciler actually calls.

## Statelessness & per-cluster credentials

- Adapters hold only static operator configuration (RPC timeouts, version
  adapter registry). The reconciler passes the declared image (factory,
  platform, schematic) and the target version; the adapter turns them into an
  installer image and never reads the node's `machine.install.image` (ADR 0019).
- Per-cluster credentials (`talosconfig []byte` or `kubeconfig []byte`) and
  target node IPs are passed as arguments to each call.
- Every method takes `ctx context.Context` first and applies an explicit
  per-operation timeout via `context.WithTimeout` so an unresponsive node never
  hangs a reconcile worker.
- Always close per-call Talos gRPC clients (`defer func() { _ = c.Close() }()`)
  before returning.

## Shared error & state types

```go
type NodeState int // NodeStateUnknown, NodeStateMaintenance, NodeStateBooting, NodeStateRunning, NodeStateUpgrading, NodeStateRebooting

// NodeInfo is what the reconciler reads about one Talos node.
type NodeInfo struct {
	State        NodeState
	TalosVersion string // normalised by the adapter, e.g. "v1.14.7"
	Ready        bool   // Talos MachineStatus ready: all services healthy, etcd included on control planes
}

// RejectedError: retrying cannot help (invalid config, unsupported version).
type RejectedError struct {
	Message string
	Err     error
}

// RetryError: the node or API cannot answer right now; try again after RetryAfter.
type RetryError struct {
	Message    string
	RetryAfter time.Duration
	Err        error
}
```

## Talos / gRPC mapping

All Talos SDK wire types, gRPC status codes, TLS maintenance-mode quirks, and
Talos version-specific config differences stay unexported inside `internal/talos`:

| Outcome | Adapter returns |
|---|---|
| Maintenance probe: insecure `Version` succeeds | `NodeStateMaintenance`, `nil` |
| `MachineStatus` stage booting / running / upgrading / rebooting | matching `NodeState`, `nil` |
| `Bootstrap`: already bootstrapped | `nil` (idempotent success) |
| `codes.Unavailable`, `codes.DeadlineExceeded`, `io.EOF`, connection refused | `*RetryError{RetryAfter: ...}` |
| `codes.InvalidArgument`, `codes.FailedPrecondition`, incompatible version | `*RejectedError{Message: ...}` |
| `Upgrade`: request accepted | `nil`; progress is observed through `Node` |
| `Upgrade`: Talos etcd pre-checks fail (plain error, no gRPC code) | wrapped error (controller backs off) |
| Anything else | plain wrapped error |

Notes:

- Never block or `time.Sleep` waiting for a node to reboot; return the state or
  `*RetryError` and let the reconciler requeue.
- Only safe, human-readable text goes into `RejectedError.Message`; raw gRPC or
  Talos details stay in `Err` for logs.
- Wrap errors with operation and target:
  `fmt.Errorf("applying talos config to %s: %w", nodeIP, err)`.
- Prefer `grpc/status.Code(err)` and `errors.Is` over string matching.

## Testing adapters

- **`internal/talos`**: table-driven unit tests (`t.Parallel()`) for error
  mapping (every gRPC status code and sentinel), version-specific config patch
  generation, and tenant patch application. RPCs run through the real Talos
  client against an in-process mutual-TLS gRPC server on loopback
  (`server_test.go`), with no test-only seam.
- **`internal/workload`**: stdlib tests against an envtest API server started
  in `TestMain` (real eviction, PodDisruptionBudget, and graceful-deletion
  behaviour; no kubelet, so tests delete terminating pods themselves). They
  skip when no envtest binaries are found.
