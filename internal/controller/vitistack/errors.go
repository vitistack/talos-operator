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

// errorResult sets the condition for an error from a reconcile step and
// returns what controller-runtime should do with it. It is the only place the
// upgrade phase checks for RetryError and RejectedError.
func errorResult(statusPatch *kcStatusPatch, err error) (ctrl.Result, error) {
	if e, ok := errors.AsType[*outcome.RejectedError](err); ok {
		statusPatch.SetCondition(fatalCondition(e.Message))
		return ctrl.Result{}, reconcile.TerminalError(err)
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

// fatalCondition reports that reconciling stops until the spec changes. To
// retry without another change, pause and unpause the cluster: both bump the
// generation.
func fatalCondition(message string) *metav1.Condition {
	return &metav1.Condition{Type: conditionReady, Status: metav1.ConditionFalse, Reason: conditionReadyReasonError, Message: message}
}

// stoppedByFatalError reports whether a fatal error was set at generation, the
// cluster's current one, so the pass stops until the spec changes. A fatal
// error from an older generation is removed so the pass starts afresh.
func stoppedByFatalError(statusPatch *kcStatusPatch, generation int64) bool {
	cond, ok := statusPatch.GetCondition(conditionReady)
	if !ok || cond.Status != metav1.ConditionFalse || cond.Reason != conditionReadyReasonError {
		return false
	}
	if cond.ObservedGeneration == generation {
		return true
	}
	statusPatch.RemoveCondition(conditionReady)
	return false
}
