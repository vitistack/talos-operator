# talos-operator - AI Agent Guide

KUBEBUILDER STANDARDS

Kubebuilder scaffold output is a project skeleton, not a reference design. Where
this section and the Vitistack section below differ, the Vitistack section and
the skills in `.github/skills/` win.

## Project Structure

Multi-group layout (`multigroup: true` in `PROJECT`). The API types are external
and live in `github.com/vitistack/common`; there is no local `api/` directory.

```
cmd/main.go                        Manager entry (wiring only)
internal/controller/vitistack/*    Reconcilers for the vitistack group
internal/talos/*                   Talos adapter (hand-written)
internal/workload/*                Workload cluster adapter (hand-written)
config/rbac/role.yaml              Generated RBAC (DO NOT EDIT)
Makefile                           Build/test/deploy commands
PROJECT                            Kubebuilder metadata (DO NOT EDIT)
```

## Critical Rules

### Never Edit These (Auto-Generated)

- `config/crd/bases/*.yaml` - from `vitistack/common` (`make common-crds`)
- `config/rbac/role.yaml` - from `make manifests`
- `**/zz_generated.*.go` - from `make generate`
- `PROJECT` - from `kubebuilder [OPTIONS]`

### Never Remove Scaffold Markers

Do NOT delete `// +kubebuilder:scaffold:*` comments. CLI injects code at these markers.

### Keep Project Structure

Do not move scaffolded files around. The CLI expects them in specific locations.

### Always Use CLI Commands

Always use `kubebuilder create api` and `kubebuilder create webhook` to scaffold controllers and webhooks. Do NOT hand-create files the CLI scaffolds.
Adapters (`internal/talos`, `internal/workload`), unit tests, and fakes are not scaffolded; write them by hand following the Vitistack rules below.

Controller for a type from `vitistack/common`:

```bash
kubebuilder create api \
  --group vitistack --version v1alpha1 --kind <Kind> \
  --controller=true --resource=false \
  --external-api-path=github.com/vitistack/common/pkg/v1alpha1 \
  --external-api-domain=io \
  --external-api-module=github.com/vitistack/common
```

Webhook for a type from `vitistack/common`: same flags with `kubebuilder create webhook`
plus `--defaulting` and/or `--programmatic-validation`, only the ones needed. If
`--force` is used, back up custom logic first and restore it after scaffolding.

Omit `@<version>` on `--external-api-module` to use the version in `go.mod`.

### RBAC

RBAC comes from `+kubebuilder:rbac` markers on the reconciler. Change the marker,
then run `make manifests`.

### E2E Tests Require an Isolated Kind Cluster

The e2e tests are designed to validate the solution in an isolated environment (similar to GitHub Actions CI).
Ensure you run them against a dedicated [Kind](https://kind.sigs.k8s.io/) cluster (not your “real” dev/prod cluster).

## Running and Deploying

```bash
make run                                   # Run locally against the current kubeconfig context
export IMG=<registry>/talos-operator:<tag>
make docker-build docker-push IMG=$IMG     # Or: kind load docker-image $IMG --name <cluster>
make deploy IMG=$IMG
make build-installer IMG=$IMG              # Generate dist/install.yaml from Kustomize manifests
kubectl logs -n talos-operator-system deployment/talos-operator-controller-manager -c manager -f
```

## Logging Message Style

Follow the Kubernetes logging message style guidelines:

- Start from a capital letter
- Do not end the message with a period
- Active voice: subject present (`"Deployment could not create Pod"`) or omitted (`"Could not create Pod"`)
- Past tense: `"Could not delete Pod"` not `"Cannot delete Pod"`
- Specify object type: `"Deleted Pod"` not `"Deleted"`
- Balanced key-value pairs

```go
log := logr.FromContextAsSlogLogger(ctx)
log.Info("Created Machine", "name", m.Name)
log.Error("Could not create Machine", "name", name, "err", err)
```

## References

- **Kubebuilder Book**: <https://book.kubebuilder.io>
- **controller-runtime FAQ**: <https://github.com/kubernetes-sigs/controller-runtime/blob/main/FAQ.md>
- **API Conventions**: <https://github.com/kubernetes/community/blob/master/contributors/devel/sig-architecture/api-conventions.md>
- **Markers Reference**: <https://book.kubebuilder.io/reference/markers.html>
- **Logging Conventions**: <https://github.com/kubernetes/community/blob/master/contributors/devel/sig-instrumentation/logging.md#message-style-guidelines>

## AGENTS.md FOR VITISTACK GO PROJECTS BELOW

Go project. Write code a tired colleague can read and change at 3am.
Simple, boring, idiomatic Go beats clever Go every time.

## Commands

Run these before declaring any task done:

- Format: `gofmt -s -w .` (or `goimports`)
- Vet: `go vet ./...`
- Lint: `make lint`
- Unit tests: `go test -race ./...` (single: `go test -race ./internal/foo -run TestX`)
- Full test incl. envtest: `make test`; envtest/Ginkgo suites only: `make test-integration`
- Tidy: `go mod tidy` (only when dependencies changed)

Use the Makefile targets when applicable.

If any of these fail, fix the cause. Do not silence linters with `//nolint` unless
you state why in the comment.

## Guiding principles

Follow Effective Go, the Go Code Review Comments, the Google Go Style Guide,
and the Go Proverbs. In particular:

- Clear is better than clever. A little copying is better than a little dependency.
- Don't communicate by sharing memory; share memory by communicating, but use a
  mutex when a mutex is simpler.
- The bigger the interface, the weaker the abstraction. Accept interfaces, return structs.
- Make the zero value useful.
- Errors are values. Don't just check errors, handle them gracefully.
- Don't panic.
- Concurrency is not parallelism. Don't add goroutines without a reason you can state.
- Design the architecture, name the components, document the details.

When two solutions work, pick the one with fewer concepts, fewer lines of
indirection, and less magic. Do not add abstractions, options, or generics
for hypothetical future needs. Solve today's problem.

## Kubernetes operator (controller-runtime)

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the system design.

Layout:

- `internal/controller/vitistack` owns the reconcilers and the domain vocabulary
  they need: consumer interfaces (`TalosUpgrader`, `ConfigBuilder`, `WorkloadClient`),
  domain types (`NodeInfo`, `NodeState`, `ClusterBundle`),
  and typed errors (`RetryError`, `RejectedError`). It must not import
  `internal/talos`, `internal/workload`, `github.com/siderolabs/talos`, or
  `k8s.io/client-go/kubernetes`.
- `internal/talos` is the Talos gRPC and config-generation adapter. It implements
  the controller's `TalosUpgrader` and `ConfigBuilder` interfaces and depends inward
  on the controller package's types. It must not import `client.Client` or `ctrl`.
- `internal/workload` is the target workload Kubernetes API adapter (node
  readiness, cordon/drain, label/taint/annotation sync). It implements
  `WorkloadClient` and depends inward on the controller package. It must not
  import `ctrl` or `internal/talos`.
- CRD types, apply configurations, finalizers (`finalizers/v2`), predicates,
  tracing, `operator.GetObject`, and `statusapply` come from
  `github.com/vitistack/common`. Use them rather than re-implementing them here.
  When something shared is missing (e.g. a `KubernetesCluster` provider
  predicate), it belongs in `vitistack/common`: ask, don't copy.

### Skills

The reusable patterns live in skills under `.github/skills/`. Load them before
working on the matching code:

- `talos-reconciler`: pass shape, ordered phase pipeline, deferred server-side
  status apply, conditions, finalizers, deletion, and return values.
- `talos-adapters`: `TalosUpgrader`, `ConfigBuilder`, and `WorkloadClient`
  interfaces, `NodeState`, gRPC/Talos error mapping, and adapter testing.
- `reconciler-tdd`: test-first workflow, table-driven unit tests with fakes,
  and the manager-driven envtest suite every controller needs.
- `go-design`: interface ownership, construction, naming, signatures,
  decomposing functions, and a self-review checklist. Load it before writing or proposing any new or changed
  Go type, interface, package, or constructor, including sketches in chat.
- `adr`: when and how to record a minimal ADR in `docs/adrs/` once a pivotal
  design decision is settled, and how to supersede one.
- `change-workflow`: outline, outline review, test-first implementation, and
  adversarial review for any change to Go logic, with the `outline-reviewer`
  and `adversary` agents in `.github/agents/`. Load it before changing
  reconciler or adapter code; it lists the few changes that may skip reviews.

Rules that are easy to miss:

- Every reconciler has both a table-driven unit test (each return branch) and
  a manager-driven envtest suite (behaviour over many passes). A change isn't
  done without both.
- **Secrets hold credentials only** (`talosconfig`, `kubeconfig`, secrets bundle,
  base role configs). Never store operational flags, timestamps, health results,
  or upgrade state in Secrets. Derive state from observed cluster/node state and
  typed `.Status`.
- **Never sleep or poll inside `Reconcile`.** Perform at most one state-mutating
  external action per pass and return `ctrl.Result{RequeueAfter: d}, nil`.
- Handle errors once per phase: a step that fails returns a `*stepError`
  (condition reason and message, wrapped error), and `errorResult` turns it
  into the condition and `ctrl.Result`. Waiting branches still set their
  condition and `return` at the call site.
- Trust CRD validation: compare spec values exactly, no trimming or
  case-folding. Normalise external API values only in the adapters.
- Status is written only by the single deferred `statusPatch.Apply`. The patch
  starts from the fields we already own: assign slices directly (don't use
  appending `WithX` setters) and set fields to `nil` to drop them.
- Return real errors (`ctrl.Result{}, err`) for unexpected failures so
  controller-runtime applies exponential backoff and increments error metrics.
- Fatal errors: `FatalError` condition + `reconcile.TerminalError`. Waiting:
  `RequeueAfter` with an adapter-supplied delay or a named constant, nil error.
- Status messages never contain `err.Error()`, secrets, or raw API bodies.
- Reconcilers get their logger with `logr.FromContextAsSlogLogger(ctx)`;
  tests must pass `logr.NewContext(t.Context(), logr.Discard())`.

### Repository specifics

- Reconcilers are built as struct literals in `cmd/main.go`; stateless
  `*talos.Client` and `*workload.Client` adapters satisfy the controller's
  interfaces.
- RBAC comes from `+kubebuilder:rbac` markers; change the marker, then run
  `make manifests`.
- API types and CRDs live in `github.com/vitistack/common`. Change them there,
  bump the module, then `make common-crds manifests`. Never hand-edit
  `zz_generated.*`, generated apply configurations, or CRD YAML.
- Unit-test fakes live in `*_controller_unit_test.go`. Concurrency-safe
  in-memory fakes for envtest live in `fakes_test.go`. Envtest specs are in
  `*_controller_test.go`; shared envtest helpers live in `suite_test.go`.

## Dependencies

- Use the standard library first: `log/slog`, `encoding/json`, `errors`,
  `context`, `testing`, `slices`, `maps`, `cmp`, `sync`, `net`, `time`.
- No Viper, no global `k8sclient`, no `vlog`. Parse config once via
  `LoadConfig(os.LookupEnv)` in `cmd/main.go`.
- Do not add a third-party dependency without asking. If one seems justified,
  state what it replaces and why the stdlib is insufficient.
- No assertion/mocking frameworks or DI containers. Hand-written fakes and
  explicit wiring only. Exception: envtest suites use Ginkgo/Gomega; do not
  use them in unit tests.

## Architecture: dependency injection and inversion

- Wire dependencies explicitly in `cmd/main.go` (the composition root). No
  globals, no `init()` side effects (except scheme registration), no service
  locators, no `os.Exit` outside `main`.
- Inject through constructors or struct literals:
  `func NewClient(cfg Config, log *slog.Logger) *Client`. Constructors take
  everything the type needs; no hidden `os.Getenv`, `time.Now`, or default
  clients inside business logic.
- Depend on abstractions at the consumer: define small interfaces (1–5 methods)
  in the package that uses them, not the package that implements them. Do not
  create an interface until there is a consumer that needs one.
- Inject time, randomness, and IDs behind tiny interfaces or function values
  when code needs to be deterministic in tests.
- `cmd/` contains wiring only: parse config, build dependencies, start. No logic.

## Code style

- Package names: short, lowercase, singular, no underscores. No `util`, `common`,
  `helpers`, or `base` packages.
- Names: avoid stutter (`talos.Client`, not `talos.TalosClientService`). Short
  names in small scopes, descriptive names in large ones. Initialisms stay
  uppercase (`ID`, `URL`, `HTTP`, `IP`, `VIP`, `TLS`, `API`). Use the words in
  the [Vocabulary](docs/ARCHITECTURE.md#vocabulary); don't invent synonyms.
- Keep functions small and focused. Early return; keep the happy path
  left-aligned. Avoid deep nesting and `else` after `return`.
- `make lint` limits function length, cognitive complexity, nesting, argument
  count and file length. When a limit trips, extract named concepts (observe,
  decide, act); never cut a function in half, `//nolint` a limit, or add to the
  baseline in `.golangci.yml`. See "Decomposing functions" in `go-design`.
- Prefer concrete types and plain structs. Use generics only when they remove
  real duplication across types, never as a default.
- Comments explain why, not what. Every exported identifier gets a doc comment
  starting with its name.
- No dead code, no commented-out code.
- TODO comments use exactly the format `// TODO: <what and why>`.

## Errors

- Return errors; do not panic outside `main` or truly unrecoverable programmer errors.
- Wrap with context: `fmt.Errorf("bootstrapping control plane %s: %w", ip, err)`.
  Lowercase, no trailing punctuation, no "failed to" noise.
- Handle an error once: either return it or log it, never both.
- Use sentinel errors (`var ErrNotFound = errors.New(...)`) or custom types
  only when callers must branch on them; check with `errors.Is` / `errors.AsType`.
- Never string-match `err.Error()` when a typed error or gRPC status code exists.
- Never ignore an error silently. If discarding is intended, write `_ =` with a comment.

## Concurrency and context

- `context.Context` is the first parameter, named `ctx`. Never store it in a struct.
- Every goroutine has a clear owner, a way to stop, and a way to report errors.
- The sender closes channels. Protect shared state with `sync.Mutex` before
  reaching for clever lock-free designs.
- Always run tests with `-race`.

## Logging

- Use `log/slog` with structured key/value attributes. In reconcilers get it
  per call with `logr.FromContextAsSlogLogger(ctx)`; do not pass loggers
  between steps or store them on the reconciler. Elsewhere inject `*slog.Logger`.
- Start each Reconcile with a `tracing.Start` span (`vitistack/common/pkg/operator/tracing`) and record the returned error on it with `vititracer.SpanError`.
- Log at the boundary where an error is handled, not at every layer.

## Testing

- Work test-first (red, green, refactor): write a failing test for each
  behavior, see it fail for the right reason, then write the least code that
  makes it pass. No production code without a test asking for it. For
  reconcilers follow the `reconciler-tdd` skill.
- Table-driven tests with `t.Run` subtests; use `t.Parallel()` where safe.
- Stdlib `testing` only. Use hand-written fakes for injected interfaces; avoid
  mocks that assert call sequences.
- Use `t.Helper()`, `t.TempDir()`, and `t.Cleanup()`.
- A bug fix includes a regression test that fails without the fix.

## Workflow

- Follow the `change-workflow` skill: outline first, have it reviewed, implement
  test-first, then hand the diff to the `adversary` agent before handing back.
- Start each change with a failing test; refactor only with tests green.
- Make the smallest change that solves the task. Do not refactor unrelated code
  or reformat files you are not otherwise touching.
- If requirements are ambiguous or a change affects public APIs, ask before implementing.
- Never edit generated files (`*_generated.go`, `zz_generated.*`) or `vendor/`.
  Change the source and regenerate.
- Before finishing: format, vet, lint, and test. Report what you ran and the result.
- When the user corrects agent-written code (by hand or in chat), add an entry
  to `.github/skills/go-design/corrections.md`: where, wrong, right, rule. If
  the same kind of correction is already logged, turn it into a rule or a
  Code review checklist item in the `go-design` skill.

## Commits

- Run no git commands that change the repository (commit, branch, stage,
  remove, push) unless the user has explicitly given permission.
- When permitted, commit incrementally on the working branch: one commit per
  logical step, not one monolithic commit at the end.
- Each commit builds and passes `make test` and `make lint`.

## Implementing a plan on a branch

Applies only when the user explicitly tells the agent to implement a plan
(or a task such as "implement a controller for kind X") on a separate branch.
That instruction is the permission to branch and commit:

- Create the branch from the base the user names (default: the current branch)
  and work only there.
- Work test-first throughout (see Testing and the `reconciler-tdd` skill).
- Commit at each milestone of the plan, following the Commits rules above.
  A milestone is a behaviour that works and is tested, not a file or a layer.
- Never push, merge, rebase, force anything, or rewrite history unless told to.
- Keep going without asking about decisions the plan, architecture, or these
  rules already settle. Stop and ask when a decision changes the public API,
  needs another repository (e.g. `vitistack/common`), or adds a dependency.
- Hand back with: the commits made, what each covers, deviations and why, open
  questions, and the checks run with their results.

## Reviewing and discussing code

Every finding or suspicion is confirmed by a test before it is reported as a fact:

- Write the smallest test that would fail if the suspicion is right, in the
  normal test files, and run it.
- Fails: the finding is confirmed. Report it with the test. Fix the code only
  when asked.
- Passes: the suspicion is refuted. Say so. Keep the test only if it pins
  behaviour nothing else covers.
- If a finding can't be tested (e.g. naming, structure, or docs), say that it
  is an opinion, not a confirmed bug.
