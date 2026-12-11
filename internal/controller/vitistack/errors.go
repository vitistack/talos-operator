package vitistack

import (
	"errors"
	"time"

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

// RetryError means the node or API cannot answer right now, e.g. while it
// reboots. The reconciler requeues after RetryAfter without returning an error.
type RetryError struct {
	// Message is safe to show in status conditions.
	Message    string
	RetryAfter time.Duration
	Err        error
}

func (e *RetryError) Error() string {
	if e.Err == nil {
		return e.Message
	}
	return e.Message + ": " + e.Err.Error()
}

func (e *RetryError) Unwrap() error { return e.Err }

// RejectedError means retrying cannot help, e.g. an invalid config or an
// unsupported version. The reconciler sets FatalError and stops until the spec
// changes.
type RejectedError struct {
	// Message is safe to show in status conditions.
	Message string
	Err     error
}

func (e *RejectedError) Error() string {
	if e.Err == nil {
		return e.Message
	}
	return e.Message + ": " + e.Err.Error()
}

func (e *RejectedError) Unwrap() error { return e.Err }

// stepError records how a failed reconcile step is reported in status, so the
// phase can return one error and errorResult can handle it in one place.
type stepError struct {
	// Reason is the condition reason when the wrapped error is a *RetryError.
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
	if e, ok := errors.AsType[*RejectedError](err); ok {
		statusPatch.SetCondition(fatalCondition(e.Message))
		return ctrl.Result{}, reconcile.TerminalError(err)
	}
	step, ok := errors.AsType[*stepError](err)
	if !ok {
		statusPatch.SetCondition(upgradingCondition(reasonTransientError, "Could not upgrade the cluster"))
		return ctrl.Result{}, err
	}
	if e, ok := errors.AsType[*RetryError](err); ok {
		statusPatch.SetCondition(upgradingCondition(step.Reason, e.Message))
		return ctrl.Result{RequeueAfter: e.RetryAfter}, nil
	}
	statusPatch.SetCondition(upgradingCondition(reasonTransientError, step.Message))
	return ctrl.Result{}, err
}

// fatalCondition reports that reconciling stops until the spec changes.
func fatalCondition(message string) *metav1.Condition {
	return &metav1.Condition{Type: conditionReady, Status: metav1.ConditionFalse, Reason: conditionReadyReasonError, Message: message}
}
