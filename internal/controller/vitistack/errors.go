package vitistack

import "time"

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
