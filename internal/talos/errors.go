package talos

import (
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/vitistack/talos-operator/internal/controller/vitistack"
)

// upgradeLocked is the message Talos sends with FailedPrecondition while
// another install or upgrade holds the lock. The code alone can't tell it from
// permanent preconditions such as "machine is not installed".
const upgradeLocked = "another installation/upgrade is already in progress"

// mapError turns a Talos API error into the controller's error vocabulary.
// what describes the operation, e.g. "reading Talos version of 10.0.0.1".
func (c *Client) mapError(err error, what string) error {
	wrapped := fmt.Errorf("%s: %w", what, err)
	st := status.Convert(err)
	switch st.Code() {
	case codes.Unavailable, codes.DeadlineExceeded:
		return &vitistack.RetryError{Message: "Talos node is unreachable", RetryAfter: c.cfg.RetryAfter, Err: wrapped}
	case codes.Unauthenticated, codes.PermissionDenied:
		return &vitistack.RejectedError{Message: "Talos node rejected the credentials", Err: wrapped}
	case codes.Unimplemented:
		return &vitistack.RejectedError{Message: "Talos node does not support the operation", Err: wrapped}
	case codes.InvalidArgument:
		return &vitistack.RejectedError{Message: "Talos node rejected the request", Err: wrapped}
	case codes.FailedPrecondition:
		if st.Message() == upgradeLocked {
			return &vitistack.RetryError{Message: "Talos node is busy with another upgrade", RetryAfter: c.cfg.RetryAfter, Err: wrapped}
		}
		return &vitistack.RejectedError{Message: "Talos node cannot perform the operation in its current state", Err: wrapped}
	default:
		return wrapped
	}
}
