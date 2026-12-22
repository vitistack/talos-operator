---
name: go-design
description: The single home of the Go code rules for talos-operator - principles, interfaces, construction, names, types, errors, concurrency, logging, comments, file layout, decomposing functions, and the review checklist. Load before writing, proposing, or reviewing any Go code, including sketches in chat, and whenever a funlen, gocognit, nestif or argument-limit lint trips.
---

# Go design

Idiomatic Go, not Java or .NET translated into Go. Write code a tired
colleague can read and change at 3am: simple, boring, idiomatic Go beats
clever Go. `docs/ARCHITECTURE.md` says what goes where and why; this skill
says how to write it. Reconciler-specific rules live in `talos-reconciler`,
adapter rules in `talos-adapters`, testing rules in `reconciler-tdd`.

Bad/good pairs below marked *(corrected)* are corrections a human made in
this repository; [corrections.md](corrections.md) logs them with commits.

## Principles

Follow [Effective Go](https://go.dev/doc/effective_go),
[Go Code Review Comments](https://go.dev/wiki/CodeReviewComments), the
[Google Go Style Guide](https://google.github.io/styleguide/go/), and the Go
Proverbs. In particular:

- Clear is better than clever. A little copying is better than a little
  dependency.
- The bigger the interface, the weaker the abstraction. Accept interfaces,
  return structs.
- Make the zero value useful.
- Errors are values: handle them, don't just check them. Don't panic.
- When two solutions work, pick the one with fewer concepts, less
  indirection, and less magic. No abstractions, options, or generics for
  hypothetical needs. Solve today's problem.

## Before designing anything

1. Read `docs/ARCHITECTURE.md` and the skill for the code you touch.
2. Search for existing vocabulary before inventing names: the
   [Vocabulary](../../../docs/ARCHITECTURE.md#vocabulary) and existing types
   such as `TalosUpgrader`, `WorkloadClient`, `NodeInfo`, `NodeState`,
   `RetryError`, `RejectedError`. Extend these; don't add parallel types or
   synonyms.
3. Name the consumer. If no code calls it yet, don't design it.

## Interfaces

- Declared by the **consumer**, in the package that calls the methods. For this
  repo that is `internal/controller/vitistack`. Never in `internal/talos` or
  `internal/workload`. *(corrected)* Bad: `ClientFactory` in `internal/talos`.
  Good: `TalosUpgrader` in the controller package.
- Contain only methods the consumer calls today. 1–5 methods; add a method when a
  caller needs it, not before.
- No interface without a consumer that needs a second implementation (a test fake
  counts). Don't create an interface "for mocking later".
- Implementers return concrete types: `func NewClient(cfg Config) *Client`, never
  `func NewClient(...) TalosUpgrader`.
- Signatures use domain types from the controller package. No
  `siderolabs/talos`, gRPC, protobuf, or `client-go/kubernetes` types cross the
  boundary.
- Name by role, not as an abstraction: `TalosUpgrader`, `WorkloadClient`. No `I`
  prefix, no `Interface`, `Impl`, or `Abstract`.

## Construction and dependencies

- `cmd/main.go` is the composition root and holds wiring only: parse config
  once with `LoadConfig(os.LookupEnv)`, build dependencies, start. No logic.
- No factories. Adapters are stateless and built once in `cmd/main.go`;
  per-cluster credentials (`talosconfig`, `kubeconfig`) and node IPs are
  **arguments to each method**, not state captured by a per-cluster client.
- Inject through struct literals or a constructor that takes everything it
  needs. No globals, `init()` side effects (except scheme registration),
  service locators, DI containers, or functional options for a handful of
  settings. No `os.Exit` outside `main`.
- No hidden inputs in logic: no `os.Getenv`, `time.Now`, `rand`, or default
  clients. Inject time, randomness, and IDs behind a function value or tiny
  interface when tests need determinism (`Reconciler.Rand io.Reader`).
- Dependencies point inward: adapters import the controller package, never the
  reverse.
- Use what common provides. Look in `vitistack/common/pkg/operator` before
  writing a helper, and check every identifier with `go doc` at the pinned
  version before using it. *(corrected)* Bad: a span built by hand with
  `vititracer.StartSpan`. Good: `tracing.Start(ctx, name, req)`. When
  something shared is missing, it belongs in `vitistack/common`: ask, don't
  copy.

## Names

- Package names: short, lowercase, singular, no underscores.
- Banned in type and package names: `Factory`, `Manager`, `Service`, `Helper`,
  `Util`, `Utils`, `Common`, `Base`, `Impl`, `Wrapper`, and `Handler` outside
  HTTP. One exception: `ImageFactory`, because Talos's
  [Image Factory](https://factory.talos.dev) is the domain's name for the
  service, not a creational pattern.
- No stutter: `talos.Client`, not `talos.TalosClient`.
- No `Get` prefix on getters: `Version()`, not `GetVersion()`.
- Initialisms keep their case: `NodeIP`, `TalosAPIURL`, `ID`, `VIP`.
- A name's length matches its scope. One letter (`c`, `n`, `i`) only when
  the whole scope fits in about ten lines. *(corrected)* Bad:
  `m := &machines.Items[i]` used through a 60-line loop. Good: `machine`.
- Names say what, in the domain's words, not how. Avoid `handle`, `process`,
  `do`, `manage`, `data` and `info` in new names. *(corrected)* Bad:
  `handleUpgrades`, `surgeName`. Good: `ensureOSVersion`, `newWorkerNodeName`.
- Qualify a name when two of a kind meet in one scope. *(corrected)* Bad:
  `talosVersion` beside the running `info.OSVersion`. Good: `targetVersion`;
  `cpMachines` beside workers.
- Enums are named for what the value is, never with a generic suffix (`Kind`,
  `Type`, `Mode`, `Enum`). If you need the suffix, you have not named the
  concept yet. *(corrected)* Bad: `ControlPlaneStepKind`. Good:
  `controlPlaneAction`.
- The constants of one enum share one grammar: all verbs for actions
  (`rebootInstalled`, `installNext`) or all adjectives or nouns for states
  (`NodeStateRunning`). Never mix them (`controlPlaneWait` next to
  `controlPlanesUpgraded`).
- Read the `switch` aloud: `case rebootInstalled:` should be a sentence.
  Prefix constants only when they would otherwise clash; exported states keep
  the type prefix (`NodeStateRunning`), as Go does (`http.StatusOK`).
- Receivers are one or two letters, the same on every method; never `this`
  or `self`.
- Tests are renamed with the code they test (`TestEnsureOSVersion...`).

## Types and signatures

- Plain structs with only the fields the consumer reads. The zero value is
  valid or obviously "unknown"; enums start with `XxxUnknown` at `0`.
- `ctx context.Context` first, named `ctx`; never stored in a struct.
- Return `(T, error)`. No out-parameters, no `(T, bool, error)` when a typed
  state or error says it better.
- No boolean parameters that switch behaviour (`Reset(ctx, true, false)`). Use
  separate methods or a small named-field struct.
- No named results except to document two results of the same type; no naked
  returns. (The deferred status apply in `Reconcile` is the one exception.)
- Declare an empty slice as `var s []T`, unless it is encoded to JSON or the
  capacity is known (`make([]T, 0, n)`).
- Prefer concrete types. No generics unless they remove real duplication
  across types today.

## Errors

- Return errors; don't panic outside `main` or for truly unrecoverable
  programmer errors.
- Wrap with context: `fmt.Errorf("bootstrapping control plane %s: %w", ip, err)`.
  Lowercase, no trailing punctuation, no "failed to".
- Handle an error once: return it or log it, never both. Log at the boundary
  where it is handled.
- Errors callers branch on are `*RetryError` or `*RejectedError`; add a
  sentinel or custom type only when a caller must branch on it. Check with
  `errors.Is` / `errors.AsType`.
- Never string-match `err.Error()` when a typed error or gRPC status code
  exists. If no typed signal exists, match one named constant in the adapter
  and say why in a comment.
- Never ignore an error silently. If discarding is intended, write `_ =` with
  a comment.
- Indent the error flow: handle the error and return; the happy path stays
  left-aligned, with no `else` after `return`.

## Concurrency

- No goroutines or channels in reconcilers or adapters unless you can state
  who owns, stops, and collects errors from them.
- The sender closes channels. Protect shared state with `sync.Mutex` before
  reaching for clever lock-free designs.

## Logging

- `log/slog` only, with balanced key/value attributes; never zap, also not in
  tests. In reconcilers get the logger per call with
  `logr.FromContextAsSlogLogger(ctx)`; don't pass loggers between steps or
  store them on the reconciler. Elsewhere inject `*slog.Logger`.
- Messages follow the
  [Kubernetes style](https://github.com/kubernetes/community/blob/master/contributors/devel/sig-instrumentation/logging.md#message-style-guidelines):
  start with a capital letter, no trailing period, active voice, past tense,
  and name the object type: `"Could not delete Pod"`, `"Deleted Machine"`.

```go
log := logr.FromContextAsSlogLogger(ctx)
log.Info("Created Machine", "name", machine.Name)
log.Error("Could not create Machine", "name", name, "err", err)
```

## Comments and files

- Comments explain why, not what. Every exported identifier gets a doc
  comment that is a full sentence starting with its name, and says what the
  code is or does, not how its caller uses it.
- No dead code, no commented-out code.
- TODO comments use exactly `// TODO: <what and why>`.
- Files by theme, not by kind: a declaration lives next to the code that uses
  it (`errors.go`, `talos.go`, `install_record.go`), each with its own test
  file. A file nearing the length limit holds two themes.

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
6. **Plain steps over clever expressions, one thing per line.** A sort or
   condition with several parts is a few `if` statements with a comment
   each. *(corrected)* Bad: a `cmp.Or` chain over a closure around
   `slices.IndexFunc`. Good: an index map and one commented `if` per
   tie-break. Bad:
   `if err := r.Create(ctx, surgeMachine(cluster, outdated, name)); err != nil`.
   Good: build the object into a named local, then `Create` it.
7. **Name the concepts before editing.** When a limit trips, list the
   functions, types, and enum constants you will extract (name and one-line
   doc) first, and check each against Names and the Review checklist. Never
   silence a limit with `//nolint`, and never add to the baseline in
   `.golangci.yml`; shrink it when you refactor a baselined function.

Signs of a cut rather than a concept:

- more than four parameters, or the caller's locals passed through;
- several `bool` returns, or a result the caller immediately switches on;
- a function with one caller that means nothing except "the next part";
- a new function in the same file that repeats the caller's parameter list.

Example: `ensureControlPlaneOSVersion` (cognitive complexity 39).

*(corrected)* Wrong, a cut: the second half takes the first half's locals.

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
	Upgrade(ctx context.Context, talosconfig []byte, nodeIP, imageRef string) error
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

## Review checklist

Walk it before presenting code or a sketch, and when reviewing. Each item
points at a rule above; if one fails, redesign first.

- [ ] Interfaces: declared by the package that calls them; every method has a
      caller today; constructors return concrete types.
- [ ] Boundaries: the controller package imports none of `internal/talos`,
      `internal/workload`, `siderolabs/talos`, `client-go/kubernetes`.
- [ ] Construction: no hidden input (`os.Getenv`, `time.Now`, global), no
      per-cluster state the architecture passes per call, nothing
      re-implemented that common provides.
- [ ] Names: from the Vocabulary, no synonyms, no banned word, stutter, or
      `Get`; length matches scope; qualified where two of a kind meet; enums
      named for what the value is, constants in one grammar.
- [ ] Shape: every function does one thing its doc comment states without
      referring to its caller; decisions are pure; no more than four
      parameters or several flag returns; no clever expressions.
- [ ] Errors and logs: wrapped once, lowercase; messages without
      `err.Error()`; slog in Kubernetes style.
- [ ] Simpler: a version with fewer types or less indirection?
- [ ] Repeats: none of the mistakes in [corrections.md](corrections.md).
