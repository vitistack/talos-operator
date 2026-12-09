# talos-operator - AI Agent Guide

KUBEBUILDER STANDARDS

## Project Structure

**Single-group layout (default):**

```
cmd/main.go                    Manager entry (registers controllers/webhooks)
api/<version>/*_types.go       CRD schemas (+kubebuilder markers)
api/<version>/zz_generated.*   Auto-generated (DO NOT EDIT)
internal/controller/*          Reconciliation logic
internal/webhook/*             Validation/defaulting (if present)
config/crd/bases/*             Generated CRDs (DO NOT EDIT)
config/rbac/role.yaml          Generated RBAC (DO NOT EDIT)
config/samples/*               Example CRs (edit these)
Makefile                       Build/test/deploy commands
PROJECT                        Kubebuilder metadata Auto-generated (DO NOT EDIT)
```

**Multi-group layout** (for projects with multiple API groups):

```
api/<group>/<version>/*_types.go       CRD schemas by group
internal/controller/<group>/*          Controllers by group
internal/webhook/<group>/<version>/*   Webhooks by group and version (if present)
```

Multi-group layout organizes APIs by group name (e.g., `batch`, `apps`). Check the `PROJECT` file for `multigroup: true`.

**To convert to multi-group layout:**

1. Run: `kubebuilder edit --multigroup=true`
2. Move APIs: `mkdir -p api/<group> && mv api/<version> api/<group>/`
3. Move controllers: `mkdir -p internal/controller/<group> && mv internal/controller/*.go internal/controller/<group>/`
4. Move webhooks (if present): `mkdir -p internal/webhook/<group> && mv internal/webhook/<version> internal/webhook/<group>/`
5. Update import paths in all files
6. Fix `path` in `PROJECT` file for each resource
7. Update test suite CRD paths (add one more `..` to relative paths)

## Critical Rules

### Never Edit These (Auto-Generated)

- `config/crd/bases/*.yaml` - from `make manifests`
- `config/rbac/role.yaml` - from `make manifests`
- `config/webhook/manifests.yaml` - from `make manifests`
- `**/zz_generated.*.go` - from `make generate`
- `PROJECT` - from `kubebuilder [OPTIONS]`

### Never Remove Scaffold Markers

Do NOT delete `// +kubebuilder:scaffold:*` comments. CLI injects code at these markers.

### Keep Project Structure

Do not move files around. The CLI expects files in specific locations.

### Always Use CLI Commands

Always use `kubebuilder create api` and `kubebuilder create webhook` to scaffold. Do NOT create files manually.

### E2E Tests Require an Isolated Kind Cluster

The e2e tests are designed to validate the solution in an isolated environment (similar to GitHub Actions CI).
Ensure you run them against a dedicated [Kind](https://kind.sigs.k8s.io/) cluster (not your “real” dev/prod cluster).

## After Making Changes

**After editing `*_types.go` or markers:**

```
make manifests  # Regenerate CRDs/RBAC from markers
make generate   # Regenerate DeepCopy methods
```

**After editing `*.go` files:**

```
make lint-fix   # Auto-fix code style
make test       # Run unit tests
```

## CLI Commands Cheat Sheet

### Create API (your own types)

```bash
kubebuilder create api --group <group> --version <version> --kind <Kind>
```

### Deploy Image Plugin (scaffold to deploy/manage ANY container image)

Generate a controller that deploys and manages a container image (nginx, redis, memcached, your app, etc.):

```bash
# Example: deploying memcached
kubebuilder create api --group example.com --version v1alpha1 --kind Memcached \
  --image=memcached:alpine \
  --plugins=deploy-image.go.kubebuilder.io/v1-alpha
```

Scaffolds good-practice code: reconciliation logic, status conditions, finalizers, RBAC. Use as a reference implementation.

### Create Webhooks

```bash
# Validation + defaulting
kubebuilder create webhook --group <group> --version <version> --kind <Kind> \
  --defaulting --programmatic-validation

# Conversion webhook (for multi-version APIs)
kubebuilder create webhook --group <group> --version v1 --kind <Kind> \
  --conversion --spoke v2
```

### Controller for Core Kubernetes Types

```bash
# Watch Pods
kubebuilder create api --group core --version v1 --kind Pod \
  --controller=true --resource=false

# Watch Deployments
kubebuilder create api --group apps --version v1 --kind Deployment \
  --controller=true --resource=false
```

### Controller for External Types (e.g., from other operators)

Watch resources from external APIs (cert-manager, Argo CD, Istio, etc.):

```bash
# Example: watching cert-manager Certificate resources
kubebuilder create api \
  --group cert-manager --version v1 --kind Certificate \
  --controller=true --resource=false \
  --external-api-path=github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1 \
  --external-api-domain=io \
  --external-api-module=github.com/cert-manager/cert-manager
```

**Note:** Use `--external-api-module=<module>@<version>` only if you need a specific version. Otherwise, omit `@<version>` to use what's in go.mod.

### Webhook for External Types

```bash
# Example: validating external resources
kubebuilder create webhook \
  --group cert-manager --version v1 --kind Issuer \
  --defaulting \
  --external-api-path=github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1 \
  --external-api-domain=io \
  --external-api-module=github.com/cert-manager/cert-manager
```

## Testing & Development

```bash
make test              # Run unit tests (uses envtest: real K8s API + etcd)
make run               # Run locally (uses current kubeconfig context)
```

Tests use **Ginkgo + Gomega** (BDD style). Check `suite_test.go` for setup.

## Deployment Workflow

```bash
# 1. Regenerate manifests
make manifests generate

# 2. Build & deploy
export IMG=<registry>/<project>:tag
make docker-build docker-push IMG=$IMG  # Or: kind load docker-image $IMG --name <cluster>
make deploy IMG=$IMG

# 3. Test
kubectl apply -k config/samples/

# 4. Debug
kubectl logs -n <project>-system deployment/<project>-controller-manager -c manager -f
```

### API Design

**Key markers for** `api/<version>/*_types.go`:

```go
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:printcolumn:name="Status",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].status"

// On fields:
// +kubebuilder:validation:Required
// +kubebuilder:validation:Minimum=1
// +kubebuilder:validation:MaxLength=100
// +kubebuilder:validation:Pattern="^[a-z]+$"
// +kubebuilder:default="value"
```

- **Use** `metav1.Condition` for status (not custom string fields)
- **Use predefined types**: `metav1.Time` instead of `string` for dates
- **Follow K8s API conventions**: Standard field names (`spec`, `status`, `metadata`)

### Controller Design

**RBAC markers in** `internal/controller/*_controller.go`:

```go
// +kubebuilder:rbac:groups=mygroup.example.com,resources=mykinds,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=mygroup.example.com,resources=mykinds/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=mygroup.example.com,resources=mykinds/finalizers,verbs=update
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
```

**Implementation rules:**

- **Idempotent reconciliation**: Safe to run multiple times
- **Re-fetch before updates**: `r.Get(ctx, req.NamespacedName, obj)` before `r.Update` to avoid conflicts
- **Structured logging**: `log := log.FromContext(ctx); log.Info("msg", "key", val)`
- **Owner references**: Enable automatic garbage collection (`SetControllerReference`)
- **Watch secondary resources**: Use `.Owns()` or `.Watches()`, not just `RequeueAfter`
- **Finalizers**: Clean up external resources (buckets, VMs, DNS entries)

### Logging

**Follow Kubernetes logging message style guidelines:**

- Start from a capital letter
- Do not end the message with a period
- Active voice: subject present (`"Deployment could not create Pod"`) or omitted (`"Could not create Pod"`)
- Past tense: `"Could not delete Pod"` not `"Cannot delete Pod"`
- Specify object type: `"Deleted Pod"` not `"Deleted"`
- Balanced key-value pairs

```go
log.Info("Starting reconciliation")
log.Info("Created Deployment", "name", deploy.Name)
log.Error(err, "Failed to create Pod", "name", name)
```

**Reference:** <https://github.com/kubernetes/community/blob/master/contributors/devel/sig-instrumentation/logging.md#message-style-guidelines>

### Webhooks

- **Create all types together**: `--defaulting --programmatic-validation --conversion`
- **When`--force`is used**: Backup custom logic first, then restore after scaffolding
- **For multi-version APIs**: Use hub-and-spoke pattern (`--conversion --spoke v2`)
  - Hub version: Usually oldest stable version (v1)
  - Spoke versions: Newer versions that convert to/from hub (v2, v3)
  - Example: `--group crew --version v1 --kind Captain --conversion --spoke v2` (v1 is hub, v2 is spoke)

### Learning from Examples

The **deploy-image plugin** scaffolds a complete controller following good practices. Use it as a reference implementation:

```bash
kubebuilder create api --group example --version v1alpha1 --kind MyApp \
  --image=<your-image> --plugins=deploy-image.go.kubebuilder.io/v1-alpha
```

Generated code includes: status conditions (`metav1.Condition`), finalizers, owner references, events, idempotent reconciliation.

## Distribution Options

### Option 1: YAML Bundle (Kustomize)

```bash
# Generate dist/install.yaml from Kustomize manifests
make build-installer IMG=<registry>/<project>:tag
```

**Key points:**

- The `dist/install.yaml` is generated from Kustomize manifests (CRDs, RBAC, Deployment)
- Commit this file to your repository for easy distribution
- Users only need `kubectl` to install (no additional tools required)

**Example:** Users install with a single command:

```bash
kubectl apply -f https://raw.githubusercontent.com/<org>/<repo>/<tag>/dist/install.yaml
```

### Option 2: Helm Chart

```bash
kubebuilder edit --plugins=helm/v2-alpha                      # Generates dist/chart/ (default)
kubebuilder edit --plugins=helm/v2-alpha --output-dir=charts  # Generates charts/chart/
```

**For development:**

```bash
make helm-deploy IMG=<registry>/<project>:<tag>          # Deploy manager via Helm
make helm-deploy IMG=$IMG HELM_EXTRA_ARGS="--set ..."    # Deploy with custom values
make helm-status                                         # Show release status
make helm-uninstall                                      # Remove release
make helm-history                                        # View release history
make helm-rollback                                       # Rollback to previous version
```

**For end users/production:**

```bash
helm install my-release ./<output-dir>/chart/ --namespace <ns> --create-namespace
```

**Important:** If you add webhooks or modify manifests after initial chart generation:

1. Backup any customizations in `<output-dir>/chart/values.yaml` and `<output-dir>/chart/manager/manager.yaml`
2. Re-run: `kubebuilder edit --plugins=helm/v2-alpha --force` (use same `--output-dir` if customized)
3. Manually restore your custom values from the backup

### Publish Container Image

```bash
export IMG=<registry>/<project>:<version>
make docker-build docker-push IMG=$IMG
```

## References

### Essential Reading

- **Kubebuilder Book**: <https://book.kubebuilder.io> (comprehensive guide)
- **controller-runtime FAQ**: <https://github.com/kubernetes-sigs/controller-runtime/blob/main/FAQ.md> (common patterns and questions)
- **Good Practices**: <https://book.kubebuilder.io/reference/good-practices.html> (why reconciliation is idempotent, status conditions, etc.)
- **Logging Conventions**: <https://github.com/kubernetes/community/blob/master/contributors/devel/sig-instrumentation/logging.md#message-style-guidelines> (message style, verbosity levels)

### API Design & Implementation

- **API Conventions**: <https://github.com/kubernetes/community/blob/master/contributors/devel/sig-architecture/api-conventions.md>
- **Operator Pattern**: <https://kubernetes.io/docs/concepts/extend-kubernetes/operator/>
- **Markers Reference**: <https://book.kubebuilder.io/reference/markers.html>

### Tools & Libraries

- **controller-runtime**: <https://github.com/kubernetes-sigs/controller-runtime>
- **controller-tools**: <https://github.com/kubernetes-sigs/controller-tools>
- **Kubebuilder Repo**: <https://github.com/kubernetes-sigs/kubebuilder>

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
  they need: consumer interfaces (`TalosClient`, `ConfigBuilder`, `WorkloadClient`),
  domain types (`NodeInfo`, `NodeState`, `ClusterBundle`, `EtcdHealth`, `UpgradePlan`),
  and typed errors (`RetryError`, `RejectedError`). It must not import
  `internal/talos`, `internal/workload`, `github.com/siderolabs/talos`, or
  `k8s.io/client-go/kubernetes`.
- `internal/talos` is the Talos gRPC and config-generation adapter. It implements
  the controller's `TalosClient` and `ConfigBuilder` interfaces and depends inward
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
- `talos-adapters`: `TalosClient`, `ConfigBuilder`, and `WorkloadClient`
  interfaces, `NodeState`, gRPC/Talos error mapping, and adapter testing.
- `reconciler-tdd`: test-first workflow, table-driven unit tests with fakes,
  and the manager-driven envtest suite every controller needs.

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
- Each error branch spells out its condition and `return` at the call site;
  no helpers that hide what is returned.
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
  uppercase (`ID`, `URL`, `HTTP`, `IP`, `VIP`, `TLS`, `API`).
- Keep functions small and focused. Early return; keep the happy path
  left-aligned. Avoid deep nesting and `else` after `return`.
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
- Start each Reconcile with a `tracing.Start` span from `vitistack/common`.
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

- Start each change with a failing test; refactor only with tests green.
- Make the smallest change that solves the task. Do not refactor unrelated code
  or reformat files you are not otherwise touching.
- If requirements are ambiguous or a change affects public APIs, ask before implementing.
- Never edit generated files (`*_generated.go`, `zz_generated.*`) or `vendor/`.
  Change the source and regenerate.
- Before finishing: format, vet, lint, and test. Report what you ran and the result.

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
