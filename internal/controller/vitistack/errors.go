package vitistack

import (
	"errors"

	"github.com/vitistack/talos-operator/internal/controller/outcome"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	// conditionReady mirrors conditionClusterProvisioned for talos-operator,
	// which reads Ready False with reason Error as "give up".
	conditionReady            = "Ready"
	conditionReadyReasonError = "Error"
	// reasonUpgradeRefused is the Ready reason for a target the spec asks
	// for that cannot be reached; passes halt until the generation changes.
	reasonUpgradeRefused = "UpgradeRefused"

	reasonTransientError = "TransientError"
)

// stepError records how a failed reconcile step is reported in status, so the
// phase can return one error and errorResult can handle it in one place.
type stepError struct {
	// Reason is the condition reason when the wrapped error is a *outcome.RetryError.
	Reason string
	// Message is safe to show in status conditions for unexpected errors.
	Message string
	Err     error
}

func (e *stepError) Error() string { return e.Err.Error() }

func (e *stepError) Unwrap() error { return e.Err }

// refusedError is a target in the cluster's spec that cannot be reached:
// Talos refuses the upgrade, or rolled it back. Retrying the same spec only
// repeats it, so passes halt until the generation changes.
type refusedError struct {
	// Message is safe to show in status conditions.
	Message string
	Err     error
}

func (e *refusedError) Error() string {
	if e.Err == nil {
		return e.Message
	}
	return e.Err.Error()
}

func (e *refusedError) Unwrap() error { return e.Err }

// errorResult sets the condition for an error from a reconcile step and
// returns what controller-runtime should do with it. It is the only place the
// upgrade phase checks for refusedError, RetryError and RejectedError.
//
// A refusal is terminal. Any other rejection is fatal too, but a fix outside
// the spec (rotated credentials, a node's state) clears it, so it is returned
// for retries with exponential backoff.
func errorResult(statusPatch *kcStatusPatch, err error) (ctrl.Result, error) {
	if e, ok := errors.AsType[*refusedError](err); ok {
		statusPatch.SetCondition(fatalCondition(reasonUpgradeRefused, e.Message))
		return ctrl.Result{}, reconcile.TerminalError(err)
	}
	if e, ok := errors.AsType[*outcome.RejectedError](err); ok {
		statusPatch.SetCondition(fatalCondition(conditionReadyReasonError, e.Message))
		return ctrl.Result{}, err
	}
	step, ok := errors.AsType[*stepError](err)
	if !ok {
		statusPatch.SetCondition(upgradingCondition(reasonTransientError, "Could not upgrade the cluster"))
		return ctrl.Result{}, err
	}
	if e, ok := errors.AsType[*outcome.RetryError](err); ok {
		statusPatch.SetCondition(upgradingCondition(step.Reason, e.Message))
		return ctrl.Result{RequeueAfter: e.RetryAfter}, nil
	}
	statusPatch.SetCondition(upgradingCondition(reasonTransientError, step.Message))
	return ctrl.Result{}, err
}

// fatalCondition reports a failure that needs a human. With reason
// reasonUpgradeRefused reconciling stops until the spec changes; to retry
// without another change, pause and unpause the cluster, which bumps the
// generation.
func fatalCondition(reason, message string) *metav1.Condition {
	return &metav1.Condition{Type: conditionReady, Status: metav1.ConditionFalse, Reason: reason, Message: message}
}

// stoppedByRefusal reports whether the spec at generation, the cluster's
// current one, was refused, so the pass stops until the spec changes. Any
// other fatal condition is from an earlier pass and is removed; a pass that
// fails again sets it anew, keeping its transition time.
func stoppedByRefusal(statusPatch *kcStatusPatch, generation int64) bool {
	cond, ok := statusPatch.GetCondition(conditionReady)
	if !ok || cond.Status != metav1.ConditionFalse {
		return false
	}
	if cond.Reason == reasonUpgradeRefused && cond.ObservedGeneration == generation {
		return true
	}
	statusPatch.RemoveCondition(conditionReady)
	return false
}
