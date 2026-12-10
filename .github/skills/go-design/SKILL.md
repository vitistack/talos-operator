---
name: go-design
description: Rules and self-review checklist for designing Go types, interfaces, packages, constructors, and function signatures in talos-operator. Load before writing or proposing any new or changed Go API, including sketches and examples in chat, so designs are idiomatic Go and fit docs/ARCHITECTURE.md.
---

# Go design

Idiomatic Go, not Java or .NET translated into Go. Follow `docs/ARCHITECTURE.md`;
this skill turns it and the Go style guides into rules you can check.

## Before designing anything

1. Read `docs/ARCHITECTURE.md` and the skill for the code you touch
   (`talos-reconciler`, `talos-adapters`, `reconciler-tdd`).
2. Search for existing vocabulary before inventing names: `TalosUpgrader`,
   `ConfigBuilder`, `WorkloadClient`, `NodeInfo`, `NodeState`, `RetryError`,
   `RejectedError`. Extend these; don't add parallel types.
3. Name the consumer. If no code calls it yet, don't design it.

## Interfaces

- Declared by the **consumer**, in the package that calls the methods. For this
  repo that is `internal/controller/vitistack`. Never in `internal/talos` or
  `internal/workload`.
- Contain only methods the consumer calls today. 1–5 methods; add a method when a
  caller needs it, not before.
- No interface without a consumer that needs a second implementation (a test fake
  counts). Don't create an interface "for mocking later".
- Implementers return concrete types: `func NewClient(cfg Config) *Client`, never
  `func NewClient(...) TalosUpgrader`.
- Signatures use domain types from the controller package. No
  `siderolabs/talos`, gRPC, protobuf, or `client-go/kubernetes` types cross the
  boundary.
- Name by role, not as an abstraction: `TalosUpgrader`, `ConfigBuilder`. No `I`
  prefix, no `Interface`, `Impl`, or `Abstract`.

## Construction and dependencies

- No factories. Adapters are stateless and built once in `cmd/main.go`;
  per-cluster credentials (`talosconfig`, `kubeconfig`) and node IPs are
  **arguments to each method**, not state captured by a per-cluster client.
- Inject through struct literals or a constructor that takes everything it
  needs. No globals, `init()` side effects, service locators, or functional
  options for a handful of settings.
- No hidden inputs in logic: no `os.Getenv`, `time.Now`, `rand`, or default
  clients. Read config once in `main`; inject time behind a function value when
  tests need determinism.
- Dependencies point inward: adapters import the controller package, never the
  reverse.

## Names

- Banned in type and package names: `Factory`, `Manager`, `Service`, `Helper`,
  `Util`, `Utils`, `Common`, `Base`, `Impl`, `Wrapper`, and `Handler` outside
  HTTP.
- No stutter: `talos.Client`, not `talos.TalosClient`.
- No `Get` prefix on getters: `Version()`, not `GetVersion()`.
- Initialisms keep their case: `NodeIP`, `TalosAPIURL`, `ID`.
- Short names in small scopes (`c`, `n`, `err`), descriptive names for exported
  and package-level identifiers.

## Types and signatures

- Plain structs with only the fields the consumer reads. The zero value is
  valid or obviously "unknown"; enums start with `XxxUnknown` at `0`.
- `ctx context.Context` first; never stored in a struct.
- Return `(T, error)`. No out-parameters, no `(T, bool, error)` when a typed
  state or error says it better.
- No boolean parameters that switch behaviour (`Reset(ctx, true, false)`). Use
  separate methods or a small named-field struct.
- Errors callers branch on are `*RetryError` or `*RejectedError`; add a
  sentinel only when a caller must `errors.Is` it.
- No generics unless they remove real duplication across types today.
- No goroutines or channels in reconcilers or adapters unless you can state who
  owns, stops, and collects errors from them.

## Worked example: Talos access for the upgrade phase

Wrong (provider-owned abstraction, factory, per-cluster client):

```go
// internal/talos
type ClientFactory interface {
	ForCluster(ctx context.Context, cluster types.NamespacedName) (NodeClient, error)
}
type NodeClient interface { /* 8 methods, Talos-shaped */ }
```

Also wrong (consumer-declared, but imports adapter types and connects per cluster):

```go
// internal/controller/vitistack
type talosNodes interface {
	Version(ctx context.Context, node string) (talos.Version, error) // imports internal/talos
}
connectTalos func(ctx context.Context, c *v1alpha1.KubernetesCluster) (talosNodes, error)
```

Right: the consumer declares only what the upgrade phase calls, in domain
types, with credentials per call. Talos already validates etcd before a
control-plane upgrade, so there is no `EtcdHealth` method to duplicate it:

```go
// internal/controller/vitistack
type TalosUpgrader interface {
	Node(ctx context.Context, talosconfig []byte, nodeIP string) (NodeInfo, error)
	ApplyMaintenanceConfig(ctx context.Context, nodeIP string, machineConfig []byte) error
	Upgrade(ctx context.Context, talosconfig []byte, nodeIP, talosVersion string) error
}
```

```go
// cmd/main.go
r := &vitistack.KubernetesClusterReconciler{
	Client: mgr.GetClient(),
	Talos:  talos.NewClient(cfg.Talos),
}
```

## Self-review before presenting code or a sketch

Answer every question; if one fails, redesign first.

- [ ] Which package calls this interface? Is it declared there?
- [ ] Does every method have a caller today?
- [ ] Do constructors return concrete types?
- [ ] Does the controller package import `internal/talos`, `internal/workload`,
      `siderolabs/talos`, or `client-go/kubernetes`? (Must be no.)
- [ ] Any banned name, stutter, or `Get` prefix?
- [ ] Any hidden input (`os.Getenv`, `time.Now`, global)?
- [ ] Any state captured that the architecture says is passed per call?
- [ ] Did I reuse existing domain types instead of inventing parallel ones?
- [ ] Is there a simpler version with fewer types or less indirection?
