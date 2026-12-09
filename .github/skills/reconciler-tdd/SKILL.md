---
name: reconciler-tdd
description: Test-driven workflow for vitistack controller-runtime reconcilers in talos-operator - table-driven unit tests with controller-runtime's fake client and hand-written Talos/Workload fakes, plus a manager-driven envtest suite per controller. Use whenever adding, changing, fixing, or refactoring reconciler behavior, before writing production code.
---

# Test-driven reconcilers

Every reconciler has both test layers. Neither replaces the other:

- **Unit tests** (stdlib `testing`, fake client): one table case per return
  branch and phase transition. Fast; pin exact `ctrl.Result`, errors,
  conditions, finalizers, and adapter call counts.
- **Envtest suite** (Ginkgo/Gomega, real API server, running manager): the
  behaviour a user sees over many passes — cluster bring-up to `Ready`, waiting
  on `NetworkNamespace` and `Machine` readiness, scale-up/scale-down, rolling
  upgrades, `FatalError` recovery on spec change, deletion, and provider
  filtering. This catches what a single `Reconcile` call can't: watch events,
  finalizers on a real API server, CRD validation, server-side apply field
  ownership, and rate-limiter backoff.

## Workflow (red, green, refactor)

1. **Red.** Add one table case describing the behavior: the observed state
   (cluster + child objects + fake Talos/Workload state) and the expected
   result, error, condition reason, finalizer, and adapter calls. Run it and
   see it fail for the expected reason (not a compile error or nil-logger panic).
2. **Green.** Write the least production code that makes it pass.
3. **Refactor.** Clean up with all cases green. Run with `-race`.
4. Repeat per behavior. A bug fix starts with a case that reproduces it.
5. **Prove the test bites.** For a test that passed without you seeing it red
   (e.g. written after the code), break the code it guards briefly and watch it
   fail. A test that can't fail is worse than none.

Run a single test while iterating:
`go test -race ./internal/controller/vitistack -run TestKubernetesClusterReconcile`

## Unit test shape

- Stdlib `testing` only, table-driven, `t.Run` + `t.Parallel()`.
- Ginkgo/Gomega are only for the envtest suites.
- Plain comparisons (`if got != want`), `errors.Is` for errors.

### Hand-written fakes

Keep fakes in `*_controller_unit_test.go`. One field per return value, counters
per call that matters; no call-order assertions.

```go
type fakeTalos struct {
	nodeState map[string]NodeState
	applyErr  error
	bootErr   error

	applyCalls int
	bootCalls  int
}

func (f *fakeTalos) ApplyConfig(_ context.Context, _ []byte, ip string, _ []byte) error {
	f.applyCalls++
	return f.applyErr
}
```

### Reconciler under test

```go
func newTestReconciler(t *testing.T, tc TalosClient, cb ConfigBuilder, wc WorkloadClient, objs ...client.Object) *KubernetesClusterReconciler {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1.KubernetesCluster{}). // status writes behave like a real API server
		WithObjects(objs...).
		Build()
	return &KubernetesClusterReconciler{
		Client:        c,
		Scheme:        scheme,
		Talos:         tc,
		ConfigBuilder: cb,
		Workload:      wc,
	}
}

// Reconcile reads its logger from ctx and gets nil without one.
func testCtx(t *testing.T) context.Context {
	return logr.NewContext(t.Context(), logr.Discard())
}

var errTerminal = reconcile.TerminalError(nil) // errors.Is matches any TerminalError
```

The base test object already has the finalizer and `talos` provider so a single
`Reconcile` reaches the phase under test; cases `mutate` it.

### Table fields

`name`, `talos`, `workload`, `objs`, `mutate func(*v1.KubernetesCluster)`,
`absent bool`, then wants: `wantResult ctrl.Result`, `wantErr error`,
`wantReason string`, `wantFinalizer bool`, and call counts. After `Reconcile`,
re-`Get` the object and check finalizer and condition reason. Check the full
status in a dedicated test for the ready path.

## Required unit cases

Each return branch of the reconciler gets a case:

- object gone; other provider; finalizer added (no external call)
- `FatalError` at current generation skipped; at an older generation retried
- invalid spec (even CP replicas, 0 nodepools) -> `FatalError` + terminal error
- `NetworkNamespace` not ready -> requeue, no `Machine` created
- `Machine` provisioning / failure timeout -> condition + requeue
- Talos bootstrap stages: CP-0 apply -> bootstrap -> kubeconfig -> remaining CPs -> workers
- `*RetryError` -> `RequeueAfter`, nil error; `*RejectedError` -> `FatalError` + terminal; plain error -> err
- scale-down: etcd remove -> drain -> delete Node -> delete `Machine` (one at a time)
- rolling upgrade: blocked on unhealthy etcd/nodes; upgrades one node per pass; converges to `Ready`
- deletion: no finalizer; owned resources deleted; already gone -> finalizer removed; delete error retries
- status apply conflict -> `RequeueAfter: requeueStatusConflict` (via fake client `WithInterceptorFuncs`)

## Envtest suite

One `Describe` per controller in `<kind>_controller_test.go`, run by `make test`
(needs `COMMON_CRDS_DIR` and `KUBEBUILDER_ASSETS`; focus with `-ginkgo.focus`):

- `BeforeEach`: a fresh namespace (`createTestNamespace`), fresh concurrency-safe
  in-memory fakes (`fakes_test.go`), and `startManager(ns, setup)` from
  `suite_test.go`. Each spec gets its own namespace-scoped manager so nothing
  leaks between specs.
- Object helpers live in `suite_test.go`; poll with `Eventually`/`Consistently`
  and pass `Gomega` through so failed Gets retry.
- Spec changes go through a retrying Get/Update (`Eventually`).
- Server-side apply ownership (no duplicated slices, dropped fields) is checked
  by calling `Reconcile` directly against `k8sClient` after seeding status with
  the same field owner.

Required specs:

- bring-up: finalizer added; waits for `NetworkNamespace`; creates `Machine` CRs;
  bootstraps Talos; reaches `Ready` with full status
- other provider: ignored (no finalizer, no child resources, no external calls)
- spec changes: scale-up, scale-down (clean etcd/drain ordering), invalid spec ->
  `FatalError` until fixed
- transient errors: `TransientError`, then `Ready` once the fake recovers
- rolling upgrade: upgrades one node at a time, respects etcd health gate
- deletion: cleans up owned resources and Secret, removes finalizer; retries
  failing cleanup without orphaning
