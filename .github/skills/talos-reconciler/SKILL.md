---
name: talos-reconciler
description: Pattern for writing or refactoring vitistack controller-runtime reconcilers in talos-operator that orchestrate multi-phase KubernetesCluster lifecycle (Machines, endpoints, Talos bootstrap, workload sync, rolling upgrades). Use when creating, modifying, or reviewing Reconcile, status, conditions, finalizers, or requeue logic.
---

# Talos reconciler pattern

Follow `docs/ARCHITECTURE.md` and work test-first with the `reconciler-tdd`
skill alongside this one.

## Shape of a pass

`Reconcile` is idempotent, level-based, and non-blocking: decide from the
observed state of the cluster, child CRs, Talos nodes, and workload K8s nodes,
never from "what changed" or sticky flags in a Secret. Every pass runs these
steps in order:

1. Start a span with `tracing.Start` (`vitistack/common/pkg/operator/tracing`) and get the logger
   via `logr.FromContextAsSlogLogger(ctx)`.
2. Fetch `KubernetesCluster` with `operator.GetObject`; `NotFound` ->
   `return ctrl.Result{}, nil`.
3. Provider check: not `talos` -> `return ctrl.Result{}, nil`. Also filter
   with a provider predicate from `vitistack/common` in `SetupWithManager`.
4. Create the status patch with
   `ac.KubernetesClusterStatusUpdater(&cluster, string(StatusFieldOwner))` and
   register a single deferred `statusPatch.Apply` (see Status).
5. Deletion timestamp set: if our finalizer is absent -> return; else run
   `handleDeletion`.
6. `finalizers.Add`: return if it errored or added the finalizer.
7. `FatalError` condition at `ObservedGeneration >= Generation` -> return, do
   nothing until the spec changes.
8. Run the ordered phase pipeline (`reconcileEndpoint` -> `reconcileScaleDown`
   -> `reconcileMachines` -> `reconcileTalos` -> `reconcileWorkload` ->
   `reconcileUpgrades`). Each phase returns `(done bool, res ctrl.Result, err error)`.
   Stop on the first phase that errors or returns `done == false` (waiting or
   performed an external mutation).

Keep `Reconcile` short; each phase is a named method. Never sleep or poll
inside `Reconcile`. Every external call receives `ctx`.

```go
func (r *KubernetesClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (res ctrl.Result, err error) {
	ctx, span := tracing.Start(ctx, "KubernetesClusterReconciler", req)
	// Registered first so it runs last and also records status apply errors.
	defer func() {
		_ = vititracer.SpanError(span, err)
		span.End()
	}()

	var cluster v1.KubernetesCluster
	if err := operator.GetObject(ctx, r, req, &cluster); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if cluster.Spec.Cluster.Provider != v1.KubernetesProviderTypeTalos {
		return ctrl.Result{}, nil
	}

	statusPatch, err := ac.KubernetesClusterStatusUpdater(&cluster, string(StatusFieldOwner))
	if err != nil {
		return ctrl.Result{}, err
	}
	defer func() {
		if uerr := statusPatch.Apply(ctx, r.Client, StatusFieldOwner, client.ForceOwnership); client.IgnoreNotFound(uerr) != nil {
			if apierrors.IsConflict(uerr) {
				res, err = ctrl.Result{RequeueAfter: requeueStatusConflict}, nil
				return
			}
			err = errors.Join(err, uerr)
		}
	}()

	if !cluster.GetDeletionTimestamp().IsZero() {
		if !finalizers.Contains(&cluster, finalizerName) {
			return ctrl.Result{}, nil
		}
		return r.handleDeletion(ctx, &cluster, statusPatch)
	}
	if added, err := finalizers.Add(ctx, r, &cluster, finalizerName); err != nil || added {
		return ctrl.Result{}, err
	}
	if c, ok := statusPatch.GetCondition(conditionReady); ok &&
		c.Status == metav1.ConditionFalse &&
		c.Reason == reasonFatalError &&
		c.ObservedGeneration >= cluster.GetGeneration() {
		return ctrl.Result{}, nil
	}

	return r.sync(ctx, &cluster, statusPatch)
}
```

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
checks for `*RetryError` and `*RejectedError`. Never match error strings or
gRPC status codes in the reconciler.

- `*RejectedError` -> `FatalError` condition (message from `e.Message`),
  `return ctrl.Result{}, reconcile.TerminalError(err)`.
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
- `ctrl.Result{}, reconcile.TerminalError(err)`: retrying cannot help;
  `FatalError` condition is already set.
- `ctrl.Result{RequeueAfter: requeueSteadyState}, nil`: converged and `Ready`;
  use a long drift-check interval (e.g. 5m) and rely on watches/predicates for
  immediate reactions.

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
- Secrets are credentials-only; never persist operational flags, timestamps, or
  upgrade state in the Secret.

## Deletion and finalizers

- Add the finalizer before any external write or child resource creation.
- On deletion, clean up owned `ControlPlaneVirtualSharedIP`, VIP
  `NetworkConfiguration`, credential `Secret`, and child `Machine` CRs; once
  all are gone, remove the finalizer.
- Deleting something already gone is success. An unavailable API never blocks
  forever: requeue and surface it in a condition.

## Wiring

- Reconciler struct holds `client.Client`, `Scheme`, consumer interfaces
  (`TalosUpgrader`, `ConfigBuilder`, `WorkloadClient`), and immutable `Config`.
- `SetupWithManager` configures `For(&KubernetesCluster{})` with the provider
  predicate from `vitistack/common`, `Owns(&Machine{})` and
  `Owns(&ControlPlaneVirtualSharedIP{})` with predicates that drop
  heartbeat-only status updates, `Named(...)`, `MaxConcurrentReconciles`, and
  `workqueue.NewTypedItemExponentialFailureRateLimiter`.
- Nothing mutates the reconciler after setup; reconciles run concurrently.
- RBAC comes from `+kubebuilder:rbac` markers, then `make manifests`.
