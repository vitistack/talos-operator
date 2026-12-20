package talos

import (
	"errors"

	"github.com/vitistack/talos-operator/internal/controller/outcome"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	reasonUnsupportedVersion      = "UnsupportedVersion"
	reasonInvalidConfig           = "InvalidConfig"
	reasonNotAccepted             = "NotAccepted"
	reasonImageFactoryUnavailable = "ImageFactoryUnavailable"
	reasonTransientError          = "TransientError"
)

// stepError records how a failed step is reported in status, so the pass
// returns one error and errorResult handles it in one place.
type stepError struct {
	// Reason is the BootstrapReady reason when the wrapped error is a
	// *outcome.RetryError.
	Reason string
	// Message is safe to show in status conditions for unexpected errors.
	Message string
	Err     error
}

func (e *stepError) Error() string { return e.Err.Error() }

func (e *stepError) Unwrap() error { return e.Err }

// errorResult sets the conditions for an error from a step and returns what
// controller-runtime should do with it. A rejection is recorded at the
// generation, so the TalosConfig is not rendered again until its spec changes.
func errorResult(statusPatch *tcStatusPatch, generation int64, err error) (ctrl.Result, error) {
	if e, ok := errors.AsType[*outcome.RejectedError](err); ok {
		statusPatch.Status().WithObservedGeneration(generation)
		statusPatch.SetCondition(&metav1.Condition{Type: conditionAccepted, Status: metav1.ConditionFalse, Reason: rejectedReason(err), Message: e.Message})
		statusPatch.SetCondition(notReady(reasonNotAccepted, "The Talos config was not accepted"))
		return ctrl.Result{}, reconcile.TerminalError(err)
	}
	step, ok := errors.AsType[*stepError](err)
	if !ok {
		statusPatch.SetCondition(notReady(reasonTransientError, "Could not write the bootstrap data"))
		return ctrl.Result{}, err
	}
	if e, ok := errors.AsType[*outcome.RetryError](err); ok {
		statusPatch.SetCondition(notReady(step.Reason, e.Message))
		return ctrl.Result{RequeueAfter: e.RetryAfter}, nil
	}
	statusPatch.SetCondition(notReady(reasonTransientError, step.Message))
	return ctrl.Result{}, err
}

// rejectedReason is the Accepted reason for a rejection.
func rejectedReason(err error) string {
	if errors.Is(err, ErrUnsupportedVersion) {
		return reasonUnsupportedVersion
	}
	return reasonInvalidConfig
}

// notReady reports that the bootstrap data for the current generation is not
// written.
func notReady(reason, message string) *metav1.Condition {
	return &metav1.Condition{Type: conditionBootstrapReady, Status: metav1.ConditionFalse, Reason: reason, Message: message}
}
