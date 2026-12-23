# talos-operator - AI Agent Guide

KUBEBUILDER STANDARDS

Kubebuilder scaffold output is a project skeleton, not a reference design. Where
this section and the Vitistack section below differ, the Vitistack section and
the skills in `.github/skills/` win.

## Project Structure

Multi-group layout (`multigroup: true` in `PROJECT`). Shared API types live in
`github.com/vitistack/common`. Only the Talos bootstrap types
(`talos.vitistack.io`, e.g. `TalosConfig`) are local, in `api/talos/`.

```
cmd/main.go                        Manager entry (wiring only)
api/talos/v1alpha3/*               Local talos.vitistack.io types (kubebuilder create api)
internal/controller/vitistack/*    Reconcilers for the vitistack group
internal/controller/talos/*        Reconcilers for the talos group (bootstrap provider)
internal/controller/outcome        RetryError, RejectedError shared by adapters
internal/talos/*                   Talos adapter (hand-written)
internal/workload/*                Workload cluster adapter (hand-written)
config/rbac/role.yaml              Generated RBAC (DO NOT EDIT)
Makefile                           Build/test/deploy commands
PROJECT                            Kubebuilder metadata (DO NOT EDIT)
```

## Critical Rules

### Never Edit These (Auto-Generated)

- `config/crd/bases/*.yaml` - from the `api/talos` markers (`make manifests`);
  the vitistack CRDs are not copied in (`make common-crds` fetches them to
  `bin/` for envtest)
- `config/rbac/role.yaml` - from `make manifests`
- `**/zz_generated.*.go` - from `make generate`
- generated apply configurations and anything under `vendor/`
- `PROJECT` - from `kubebuilder [OPTIONS]`

Change the source and regenerate.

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
  --group vitistack --version v1alpha3 --kind <Kind> \
  --controller=true --resource=false \
  --external-api-path=github.com/vitistack/common/pkg/v1alpha3 \
  --external-api-domain=io \
  --external-api-module=github.com/vitistack/common
```

Webhook for a type from `vitistack/common`: same flags with `kubebuilder create webhook`
plus `--defaulting` and/or `--programmatic-validation`, only the ones needed. If
`--force` is used, back up custom logic first and restore it after scaffolding.

Omit `@<version>` on `--external-api-module` to use the version in `go.mod`.

### RBAC and CRDs

RBAC comes from `+kubebuilder:rbac` markers on the reconciler. Change the marker,
then run `make manifests`. Shared API types and CRDs live in `github.com/vitistack/common`:
change them there, bump the module, then run `make common-crds manifests`.
Local `api/talos` types: change the Go type, then `make manifests generate`
(CRD, deepcopy, apply configurations).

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

## References

- **Kubebuilder Book**: <https://book.kubebuilder.io>
- **controller-runtime FAQ**: <https://github.com/kubernetes-sigs/controller-runtime/blob/main/FAQ.md>
- **API Conventions**: <https://github.com/kubernetes/community/blob/master/contributors/devel/sig-architecture/api-conventions.md>
- **Markers Reference**: <https://book.kubebuilder.io/reference/markers.html>

## AGENTS.md FOR VITISTACK GO PROJECTS BELOW

Go project. Write code a tired colleague can read and change at 3am.
Simple, boring, idiomatic Go beats clever Go every time.

## Safety

This operator runs about 500 production Kubernetes clusters that host
health-care services. One wrong drain, reboot, or delete can take
patient-facing workloads down, and a bug runs on every cluster at once. When
correct and fast conflict, choose correct.

Invariants. Each must be pinned by a test; weakening one needs an ADR and
the user's approval:

- At most one node per cluster is being drained, upgraded, rebooted, or
  replaced at a time.
- A pool never has fewer ready workers than it asks for: the replacement is
  Ready before the old node is drained.
- Nothing is drained or rebooted while etcd is unhealthy or any control plane
  is not running and ready.
- Drains evict through the API and respect PodDisruptionBudgets: never force,
  never delete pods directly; a pod a PDB blocks is waited for, not skipped.
- Unknown, unreadable, or unexpected state means wait and report a
  condition, never act on a guess. A read error is not "absent" or "healthy".
- Delete only what we created and can identify exactly (owner reference or
  `vitistack.io/replaces`).

A change that adds or alters a path that deletes, drains, cordons, reboots,
upgrades, or creates a Machine, or relaxes a gate, wait, or timeout, goes
through the full `change-workflow`. Its outline lists each such action with
the gate in front of it.

## Where the rules live

Each rule has one home. Don't restate a rule elsewhere; link to its home.
When rules disagree, the home wins; fix the other copy.

| Topic | Home |
|---|---|
| Stakes, invariants, process, commands, commits | this file |
| System design, layout, package boundaries, vocabulary, why | [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) |
| Decisions and their reasons | [docs/adrs/](docs/adrs/) (`adr` skill) |
| What is built and what is next | [docs/implementation-plan.md](docs/implementation-plan.md) |
| Go code: principles, interfaces, construction, names, errors, concurrency, logging, comments, decomposing functions, review checklist | `go-design` skill |
| Reconciler: pass shape, error handling, return values, status, conditions, finalizers, wiring | `talos-reconciler` skill |
| Adapters: `internal/talos`, `internal/workload`, error mapping, adapter tests | `talos-adapters` skill |
| Testing: test-first, unit tables and fakes, envtest suites | `reconciler-tdd` skill |
| Change loop: outline, reviews, adversary | `change-workflow` skill, `.github/agents/` |
| Past corrections to agent code | `.github/skills/go-design/corrections.md` |

Skills live in `.github/skills/`. Before writing, proposing, or reviewing Go
code, load `go-design` and the skill for the code you touch; before changing
Go logic, load `change-workflow`. Their rules apply even when not repeated here.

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

## Dependencies

- Use the standard library first: `log/slog`, `encoding/json`, `errors`,
  `context`, `testing`, `slices`, `maps`, `cmp`, `sync`, `net`, `time`.
- No Viper, no global `k8sclient`, no `vlog`, no zap.
- Do not add a third-party dependency without asking. If one seems justified,
  state what it replaces and why the stdlib is insufficient.
- No assertion/mocking frameworks or DI containers. Hand-written fakes and
  explicit wiring only. Exception: envtest suites use Ginkgo/Gomega; do not
  use them in unit tests.

## Workflow

- For questions asking how the codebase works, where a behaviour or safety gate
  lives, or for a walkthrough of commits, delegate to the `librarian` agent.
- Follow the `change-workflow` skill: outline first, have it reviewed, implement
  test-first, then hand the diff to the `adversary` agent before handing back.
- Work test-first (`reconciler-tdd`): no production code without a failing
  test asking for it; a bug fix starts with a regression test; refactor only
  with tests green.
- Make the smallest change that solves the task. Do not refactor unrelated code
  or reformat files you are not otherwise touching.
- If requirements are ambiguous or a change affects public APIs, ask before implementing.
- Before finishing: format, vet, lint, and test. Report what you ran and the result.
- When the user corrects agent-written code (by hand or in chat), add an entry
  to `.github/skills/go-design/corrections.md`: where, wrong, right, rule. If
  the same kind of correction is already logged, turn it into a rule in its
  home (see Where the rules live).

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
- Work test-first throughout (`reconciler-tdd`).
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
