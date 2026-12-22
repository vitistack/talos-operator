---
name: reconciler-tdd
description: The single home of the testing rules in talos-operator - test-first workflow, stdlib table-driven unit tests with controller-runtime's fake client and hand-written Talos/Workload fakes, envtest suites, and which cases every reconciler needs. Use whenever adding, changing, fixing, or refactoring reconciler or adapter behaviour, before writing production code.
---

# Test-driven reconcilers

Adapter-specific test setups (loopback Talos server, envtest workload
cluster) are in `talos-adapters`; everything else about tests is here.

Every reconciler has both test layers, and a change isn't done without both.
Neither replaces the other:

- **Unit tests** (stdlib `testing`, fake client): one table case per return
  branch and phase transition. Fast; pin exact `ctrl.Result`, errors,
  conditions, status fields, finalizers, and adapter calls.
- **Envtest specs** (Ginkgo/Gomega, real API server): what a single
  fake-client call can't show: CRD validation and defaults, finalizers on a
  real API server, server-side apply field ownership, and behaviour over many
  passes (a rolling upgrade from start to finish).

## Workflow (red, green, refactor)

1. **Red.** Add one table case describing the behaviour: the observed state
   (cluster, child objects, fake Talos/Workload state) and the expected
   result, error, condition reason, status, and adapter calls. Run it and see
   it fail for the expected reason (not a compile error or nil-logger panic).
2. **Green.** Write the least production code that makes it pass.
3. **Refactor.** Clean up with all cases green.
4. Repeat per behaviour. A bug fix starts with a case that reproduces it and
   fails without the fix.
5. **Prove the test bites.** For a test you didn't see red (written after the
   code, or guarding a refactor), break the code it guards briefly and watch
   it fail. A test that can't fail is worse than none.

Always run with `-race`. While iterating:
`go test -race ./internal/controller/vitistack -run TestEnsureOSVersion`

## Unit tests

- Stdlib `testing` only: table-driven, `t.Run` subtests, `t.Parallel()` where
  safe, `t.Helper()`, `t.TempDir()`, `t.Cleanup()`. No assertion or mocking
  libraries; Ginkgo/Gomega only in envtest.
- Plain comparisons; `errors.Is` / `errors.As` for errors. Failures say
  `got X, want Y`, with the input when the subtest name doesn't show it.
- Pass `testCtx(t)` (`logr.NewContext(t.Context(), logr.Discard())`):
  reconcilers read their logger from `ctx`.
- Build the reconciler as a struct literal with
  `fake.NewClientBuilder().WithScheme(testScheme(t))`, adding
  `WithStatusSubresource(&KubernetesCluster{})` when status is written and
  `WithInterceptorFuncs` to inject API errors (read errors, apply conflicts).
- Fixtures (`testCluster`, `testClass`, `controlPlanes`, `machine`,
  `talosConfig`, `seedRecord`, `running`) and the fakes live in
  `kubernetescluster_controller_unit_test.go`. The base cluster is already
  managed by v2 and its class names this operator; cases change only what
  they test. Seed install records with `seedRecord` (a status apply under
  `StatusFieldOwner`), never in the fixture object: SSA drops only fields the
  manager owns, so a record set directly would never be cleared.
- The fake client does not run CRD validation; a status apply the API server
  rejects (e.g. an empty `status` that SSA turns into `null`) only fails in
  envtest.

### Hand-written fakes

One field per return value, a record per call that matters (which node was
drained, upgraded, rebooted); no call-order assertions.

```go
type fakeTalos struct {
	nodes      map[string]NodeInfo
	upgradeErr error

	upgraded []string
}

func (f *fakeTalos) Upgrade(_ context.Context, _ []byte, nodeIP, _ string) error {
	f.upgraded = append(f.upgraded, nodeIP)
	return f.upgradeErr
}
```

### Table fields

`name`, the fakes, `objs`, `funcs` (interceptors), the starting status, then
wants: `wantResult`, `wantErr`, `wantCondition`, `wantReason`, the adapter
calls (`wantDrained`, `wantUpgraded`, ...), and the status written. See
`TestEnsureOSVersion` in `upgrade_controlplanes_test.go`. A pure decision
function (go-design: observe, decide, act) gets its own plain table
(`TestNextControlPlaneStep`).

## Required unit cases

For the reconciler as built today, each return branch has a case:

- object gone; class of another provider or missing (finalizer released);
  not managed by v2 (finalizer removed);
  finalizer added (no external call); deletion removes only our finalizer;
  paused: no external call
- empty target version: no-op
- credentials Secret missing (wait) or unreadable (error)
- `*RetryError` -> `RequeueAfter`, nil error; `*RejectedError` ->
  `Ready=False/Error` + error (retried); refusal -> `UpgradeRefused` +
  terminal error, halted at that generation; plain error -> `TransientError`
  + error
- status apply conflict -> `RequeueAfter: requeueStatusConflict`
- each phase's waits, gates, and actions; for upgrades: at most one node
  changes per pass, the etcd and readiness gates block, and the upgrade
  converges
- every Safety invariant in AGENTS.md that the change touches

A new phase or controller adds its branches here as it is built (see
`docs/implementation-plan.md` for what is planned).

## Envtest specs

`make test` runs them (it sets `KUBEBUILDER_ASSETS` and the common CRDs);
focus with `-ginkgo.focus`. They live in `<kind>_controller_test.go`; the
suite setup is in `suite_test.go`.

- Each spec creates its own namespace (`GenerateName: testNamespacePrefix`),
  so nothing leaks between specs.
- Today the specs call `Reconcile` directly against `k8sClient` with the unit
  fakes, pass by pass. That is the way to check server-side apply ownership:
  seed status with the same field owner, reconcile, and read it back.
- Poll with `Eventually`/`Consistently` when something else (a manager, a
  watch) moves state; change specs through a retrying Get/Update.
- Logs go through slog to `GinkgoWriter`; never zap.

Required specs: status written on a real API server; handback to v1 and
deletion; each rolling upgrade (control planes, workers) from start to
finish, including the status fields we own. A phase that depends on a watch
gets a manager-driven spec: `startManager` in `suite_test.go` runs the
reconciler in a manager, and concurrency-safe fakes live in `fakes_test.go`
(see the "TalosConfig Controller in a manager" spec).
