---
name: go-design
description: Rules and self-review checklist for designing Go types, interfaces, packages, constructors, function signatures, and for decomposing long or complex functions in talos-operator. Load before writing or proposing any new or changed Go API, including sketches and examples in chat, and whenever a function grows or a funlen, gocognit, nestif or argument-limit lint trips.
---

# Go design

Idiomatic Go, not Java or .NET translated into Go. Follow `docs/ARCHITECTURE.md`;
this skill turns it and the Go style guides into rules you can check.

## Before designing anything

1. Read `docs/ARCHITECTURE.md` and the skill for the code you touch
   (`talos-reconciler`, `talos-adapters`, `reconciler-tdd`).
2. Search for existing vocabulary before inventing names: the
   [Vocabulary](../../../docs/ARCHITECTURE.md#vocabulary) in
   `docs/ARCHITECTURE.md`, and types such as `TalosUpgrader`,
   `ConfigBuilder`, `WorkloadClient`, `NodeInfo`, `NodeState`, `RetryError`,
   `RejectedError`. Extend these; don't add parallel types or synonyms.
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
- A name's length matches its scope. One letter (`c`, `n`, `i`) only when
  the whole scope fits in about ten lines; a loop body longer than that names
  its variable (`machine`, not `m`).
- Names say what, in the domain's words, not how: `ensureOSVersion`, not
  `handleUpgrades`; `newWorkerNodeName`, not `surgeName`. Avoid `handle`,
  `process`, `do`, `manage`, `data` and `info` in new names.
- Qualify a name when two of a kind meet in one scope: `cpMachines` beside
  workers, `targetVersion` beside the running `info.OSVersion`.
- Enums are named for what the value is (`controlPlaneAction`, `NodeState`),
  never with a generic suffix (`Kind`, `Type`, `Mode`, `Enum`). If you need
  the suffix, you have not named the concept yet.
- The constants of one enum share one grammar: all verbs for actions
  (`rebootInstalled`, `installNext`) or all adjectives or nouns for states
  (`NodeStateRunning`). Never mix them (`controlPlaneWait` next to
  `controlPlanesUpgraded`).
- Read the `switch` aloud: `case rebootInstalled:` should be a sentence.
  Prefix constants only when they would otherwise clash; exported states keep
  the type prefix (`NodeStateRunning`), as Go does (`http.StatusOK`).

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

## Decomposing functions

`funlen`, `gocognit`, `nestif` and revive's `argument-limit` and
`file-length-limit` are smoke alarms. They say a function holds more than one
idea; they don't say where to split it. The fix is to name the ideas and give
each its own function, never to cut the function where the line count runs out.

Rules:

1. **Extract a concept, not a range of lines.** An extracted function has a
   one-sentence doc comment that makes sense without its caller, and a name
   from the domain vocabulary. If the best name is `…Rest`, `…Part2`,
   `continue…`, `process…` or `handle…`, it is a cut, not a concept.
2. **Observe, decide, act.** Reconciler logic splits into three kinds:
   - *observe*: read cluster state, Talos, or the workload cluster (I/O,
     returns domain values);
   - *decide*: a pure function over those values that picks the next step
     (no `ctx`, client, adapter, or status patch);
   - *act*: one external mutation and its condition.
   Most complexity belongs in *decide*, where a plain table test covers it.
3. **A group of values that travels together is a type.** When several locals
   are passed on together, or a function returns several flags the caller
   switches on, name the group as a struct or a small enum
   (`controlPlaneNode` is an example).
4. **Each extracted function can be tested on its own.** If a test has to
   rebuild the caller's state to reach it, it isn't a unit yet.
5. **One level of abstraction per function.** A phase method reads like a
   table of contents: calls and early returns, about ten steps, no inline
   loops over details.
6. **Plain steps over clever expressions.** A sort or condition with several
   parts is a few `if` statements with a comment each, not a `cmp.Or` chain
   or a nested closure.
7. **Name the concepts before editing.** When a limit trips, list the
   functions, types, and enum constants you will extract (name and one-line
   doc) first, and check each against Names and the self-review. Never
   silence a limit with `//nolint`, and never add to the baseline in
   `.golangci.yml`; shrink it when you refactor a baselined function.

Signs of a cut rather than a concept:

- more than four parameters, or the caller's locals passed through;
- several `bool` returns, or a result the caller immediately switches on;
- a function with one caller that means nothing except "the next part";
- a new function in the same file that repeats the caller's parameter list.

Example: `ensureControlPlaneOSVersion` (cognitive complexity 39).

Wrong, a cut: the second half takes the first half's locals.

```go
pending, onTarget, installed, rebooted, done, res, err := r.collectControlPlanes(ctx, cluster, statusPatch, talosconfig, targetVersion)
if done || err != nil {
	return false, res, err
}
return r.continueControlPlaneUpgrade(ctx, statusPatch, talosconfig, kubeconfig, pending, onTarget, installed, rebooted, targetVersion)
```

Right, concepts: observe the nodes, decide the step in a pure function, act.

```go
// observeControlPlanes reads every control plane Machine's node from Talos.
func (r *KubernetesClusterReconciler) observeControlPlanes(ctx context.Context, cluster *v1.KubernetesCluster, talosconfig []byte) ([]controlPlaneNode, error)

// nextControlPlaneStep decides what the upgrade does next from the observed
// nodes, the install record, and the target version. Pure.
func nextControlPlaneStep(nodes []controlPlaneNode, record *v1.KubernetesClusterUpgradeStatus, targetVersion string) controlPlaneStep
```

The phase method then reads: observe, decide, check etcd if the step takes a
node down, and call the existing act function (`drainAndUpgradeControlPlane`,
`rebootControlPlane`, `finishControlPlane`) for the step.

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
types, with credentials per call. Each method has a caller today; a method
such as `ApplyMaintenanceConfig` is added when the worker phase calls it, not
before:

```go
// internal/controller/vitistack
type TalosUpgrader interface {
	Node(ctx context.Context, talosconfig []byte, nodeIP string) (NodeInfo, error)
	Upgrade(ctx context.Context, talosconfig []byte, nodeIP, talosVersion string) error
	Reboot(ctx context.Context, talosconfig []byte, nodeIP string) error
	ForfeitEtcdLeadership(ctx context.Context, talosconfig []byte, nodeIP string) error
	EtcdHealth(ctx context.Context, talosconfig []byte, nodeIP string) (EtcdHealth, error)
}
```

```go
// cmd/main.go
r := &vitistack.KubernetesClusterReconciler{
	Client: mgr.GetClient(),
	Talos:  talos.NewClient(cfg.Talos),
}
```

## Code review checklist

The Go style guides ([Effective Go](https://go.dev/doc/effective_go),
[Go Code Review Comments](https://go.dev/wiki/CodeReviewComments), the
[Google Go Style Guide](https://google.github.io/styleguide/go/)) spelled out
as checks. Each bad/good pair is a correction a human made in this repository;
[corrections.md](corrections.md) logs them with commits. Walk the list when
writing code and when reviewing it.

**Names**

- Length matches scope. Bad: `m := &machines.Items[i]` used through a 60-line
  loop. Good: `machine`.
- Say what in the domain's words, not how. Bad: `handleUpgrades`, `surgeName`.
  Good: `ensureOSVersion`, `newWorkerNodeName`.
- Qualify when two of a kind meet. Bad: `talosVersion` beside the running
  `info.OSVersion`. Good: `targetVersion`.
- Enums name what the value is. Bad: `ControlPlaneStepKind`. Good:
  `controlPlaneAction`.
- Tests are renamed with the code they test (`TestEnsureOSVersion...`).
- Receivers are one or two letters, the same on every method; never `this`
  or `self`.

**Shape**

- Concepts, not cuts (see Decomposing functions). Bad:
  `collectControlPlanes` returning seven values into
  `continueControlPlaneUpgrade`. Good: observe, decide, act.
- Plain steps over clever expressions. Bad: a `cmp.Or` chain over a closure
  around `slices.IndexFunc`. Good: an index map and one commented `if` per
  tie-break.
- One thing per line. Bad:
  `if err := r.Create(ctx, surgeMachine(cluster, outdated, name)); err != nil`.
  Good: build the object into a named local, then `Create` it.
- Indent the error flow: handle the error and return; the happy path stays
  left-aligned, with no `else` after `return`.
- No named results except to document two results of the same type; no naked
  returns. (The deferred status apply in `Reconcile` is the one exception.)
- Files by theme, not by kind: a declaration lives next to the code that uses
  it (`errors.go`, `talos.go`, `upgrade_workers.go`), each with its own test
  file. A file nearing the length limit holds two themes.

**APIs and dependencies**

- Only real APIs. Check every identifier from another package with `go doc`
  before using it. Bad: `tracing.Start` from `vitistack/common` (never
  existed). Good: `vititracer.StartSpan`.
- Interfaces belong to the consumer (see the worked example). Bad:
  `ClientFactory` in `internal/talos`. Good: `TalosUpgrader` in the controller
  package.
- slog only. Bad: `zap.New(...)`, even in tests. Good:
  `logr.FromSlogHandler(slog.NewTextHandler(...))`.

**Errors, comments and tests**

- Error strings are lowercase, have no trailing punctuation, and don't start
  with "failed to"; condition messages are human sentences without
  `err.Error()`.
- Doc comments are full sentences that start with the name and say what the
  code is or does, not how its caller uses it.
- Declare an empty slice as `var s []T`, unless it is encoded to JSON or the
  capacity is known (`make([]T, 0, n)`).
- Test failures say `got X, want Y` with the input when it isn't in the
  subtest name.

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
- [ ] Does every function do one thing that its doc comment states in one
      sentence, without referring to its caller?
- [ ] Is decision logic a pure function, separate from I/O and mutations?
- [ ] Any function with more than four parameters, or several flag returns?
- [ ] Do new names come from the Vocabulary, with no new synonyms?
- [ ] Is every new enum named for what its value is, and do its constants
      read as one grammar in a `switch`?
- [ ] Does the change pass the Code review checklist, and does it repeat any
      mistake in [corrections.md](corrections.md)?
