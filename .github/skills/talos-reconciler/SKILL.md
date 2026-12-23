---
name: talos-reconciler
description: The single home of the reconciler rules in talos-operator - pass shape, error handling, return values, status and conditions, finalizers, and wiring for the KubernetesCluster reconciler and its phases (control-plane and worker upgrades today; NodePool and MachineSet controllers planned). Use when creating, modifying, or reviewing Reconcile, a phase, status, conditions, finalizers, or requeue logic.
---

# Talos reconciler pattern

Go code rules are in `go-design`, testing rules in `reconciler-tdd`; follow
both alongside this skill. The reference implementation is `Reconcile` in
`internal/controller/vitistack/kubernetescluster_controller.go`: read it
rather than a copy here.

## Every pass

- Idempotent, level-based, non-blocking: decide from the observed state of
  the cluster, child CRs, Talos nodes, and workload nodes, never from "what
  changed" or flags stored in a Secret.
- Never sleep or poll inside `Reconcile`. Perform at most one state-mutating
  external action per pass, then return `ctrl.Result{RequeueAfter: d}, nil`.
- Every external call receives `ctx`.

## Shape of a pass (today)

1. `tracing.Start` (`vitistack/common/pkg/operator/tracing`) and a deferred
   `vititracer.SpanError` registered first, so it runs last and also records
   status apply errors. Logger from `logr.FromContextAsSlogLogger(ctx)`.
2. Get the `KubernetesCluster`; `NotFound` -> `return ctrl.Result{}, nil`.
3. Not annotated `vitistack.io/managed-by: talos-operator-v2` -> remove our
   finalizer and return (ADR 0016). Checked before the class, so handback
   works while the class cannot be read.
4. `servesCluster`: the class named by `spec.className` must exist and name
   `talos.vitistack.io/cluster` as `clusterProvider.controllerName`; if not,
   remove our finalizer and return.
5. Create the status patch with `KubernetesClusterStatusUpdater` and register
   the single deferred `statusPatch.Apply` (see Status).
6. Deletion timestamp set: our finalizer absent -> return; else
   `handleDeletion`.
7. `finalizers.Add`: return if it errored or added the finalizer.
8. `halted`: `spec.paused`, or `Ready=False/UpgradeRefused` at the current
   generation (ADR 0027) -> return; deletion and handback above still run.
   Any other `Ready=False` is removed; a pass that fails again sets it anew. Empty `spec.osVersion` ->
   return.
9. `ensureOSVersion`: set `ControlPlaneUpgraded=False/Pending`, read the
   credentials Secrets, then the phase `ensureControlPlaneOSVersion`, then set
   `Upgrading=False/Completed` and `ControlPlaneUpgraded=True/UpToDate`.
   Workers wait for the NodePool and MachineSet controllers.

The install record is written by `applyInstall`, a direct status apply on the
control plane's `TalosConfig` under `StatusFieldOwner`, not by the
`KubernetesCluster` status patch (ADR 0022).

A phase method returns `(done bool, res ctrl.Result, err error)`; the caller
stops at the first phase that errors or is not done (waiting, or it performed
an external mutation). A phase reads like a table of contents: observe,
decide, act (see go-design, Decomposing functions).

Not built yet (tracked in `docs/implementation-plan.md`; don't write code that
assumes them): provider predicates and `Owns` watches, deletion cleanup of what
v2 created, and the v1alpha3 phases and controllers.

## Error handling: once per phase

Call sites check `err != nil` once and return a `*stepError` that says how
the failure is reported: `Reason` is the condition reason if the adapter asks
to retry, `Message` the fixed human text for an unexpected error, and `Err` the
wrapped error with operation and target.

```go
drained, err := r.Workload.Drain(ctx, kubeconfig, target.name)
if err != nil {
	return ctrl.Result{}, &stepError{
		Reason:  reasonWorkloadUnreachable,
		Message: "Could not drain control plane node " + target.name,
		Err:     fmt.Errorf("draining node %s: %w", target.name, err),
	}
}
```

The phase boundary passes the error to `errorResult`, the only place that
checks for `*refusedError`, `*RetryError` and `*RejectedError`. Never match
error strings or gRPC status codes in the reconciler.

- `*refusedError` (the spec's target is refused or rolled back) ->
  `Ready=False/UpgradeRefused` (message from `e.Message`),
  `return ctrl.Result{}, reconcile.TerminalError(err)`; `halted` skips passes
  at that generation (ADR 0027).
- `*RejectedError` -> `Ready=False/Error` (message from `e.Message`),
  `return ctrl.Result{}, err`: a fix outside the spec (credentials, node
  state) clears it, so it retries with backoff.
- If the deferred status apply fails, the pass returns a non-terminal error
  (the step error's text only), so it is retried until its condition is
  written.
- `*RetryError` -> `step.Reason` with `e.Message`,
  `return ctrl.Result{RequeueAfter: e.RetryAfter}, nil`.
- other `error` -> `TransientError` condition with `step.Message` (never
  `err.Error()`), `return ctrl.Result{}, err`.

Waiting is not an error: a step that waits on progress (pods left to drain, a
node not ready) sets its condition and returns `RequeueAfter` at the call site.

## Spec values

Trust CRD validation: compare spec values exactly, with no `strings.TrimSpace`,
`EqualFold`, or case-folding "just in case". Normalise external API values once
inside `internal/talos` or `internal/workload`.

## Return values

- `ctrl.Result{}, err`: unexpected error; the rate limiter backs off and error
  metrics increment. Never also set `RequeueAfter`.
- `ctrl.Result{RequeueAfter: d}, nil`: waiting on async external progress (VM
  booting, node rebooting, etcd quorum forming, upgrade settling). `d` comes
  from `*RetryError.RetryAfter` or a named constant. No magic durations.
- `ctrl.Result{}, reconcile.TerminalError(err)`: retrying the same spec
  cannot help; `UpgradeRefused` is already set.
- `ctrl.Result{}, nil`: converged. Nothing polls at rest; watches and the
  manager's `SyncPeriod` bring the next pass.

## Status and conditions

- Status is written **only** by the single deferred server-side `Apply`. Never
  call `Apply`, `Status().Update`, or `Update` inside a phase.
- Because `ExtractKubernetesClusterStatus` starts from fields our field manager
  already owns: assign slices directly (don't use appending `WithX` setters)
  and set fields to `nil` to drop them.
- Keep status deterministic (no per-pass timestamps or counters) so applying an
  unchanged status is a no-op (no watch event).
- Messages are for humans: fixed text or `RejectedError.Message`. Never
  `err.Error()`, secrets, or raw API responses.
- Secrets hold credentials only (`talosconfig`, `kubeconfig`, secrets
  bundle). Never store operational flags, timestamps, health results, or
  upgrade state in a Secret; derive state from observed cluster and node
  state and typed `.status`.

## Deletion and finalizers

- Add the finalizer before any external write or child resource creation.
- On deletion, delete what this reconciler created and owns, then remove the
  finalizer. Today `handleDeletion` only removes the finalizer, because v1
  still owns cluster teardown.
- Deleting something already gone is success. An unavailable API never blocks
  forever: requeue and surface it in a condition.

## Wiring

- The reconciler struct holds `client.Client`, `Scheme`, the consumer
  interfaces (`TalosUpgrader`, `WorkloadClient`), injected inputs (`Rand`),
  and immutable `Config`. It is built as a struct literal in `cmd/main.go`.
- `SetupWithManager` configures `For(&KubernetesCluster{})` and `Named(...)`.
  Add `Owns`, predicates, and rate-limiter settings when a phase needs the
  watch, not before.
- A wait on an input that a watch covers returns `ctrl.Result{}` (the event
  brings the next pass); a wait on an uncached or unwatched input requeues
  with a named delay. `TalosConfigReconciler` is the example: `waitFor` vs
  `pollFor` in `inputs.go`, field indexes and map funcs in `watches.go`.
- Nothing mutates the reconciler after setup; reconciles run concurrently.
- RBAC comes from `+kubebuilder:rbac` markers on the reconciler, then
  `make manifests`. Grant only the verbs a phase uses today.
