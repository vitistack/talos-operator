// Package outcome holds the errors adapters return to tell a reconciler what
// to do next: retry later or stop until the spec changes.
package outcome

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

// RejectedError means the request is wrong as sent and needs a human, e.g.
// an invalid config, rejected credentials, or an unsupported version.
// Retrying the same call without a fix cannot help.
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
