package vitistack

import (
	"errors"
	"testing"
	"time"

	vitistackv1alpha3ac "github.com/vitistack/common/pkg/v1alpha3/applyconfiguration/pkg/v1alpha3"
	"github.com/vitistack/talos-operator/internal/controller/outcome"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestErrorResult(t *testing.T) {
	t.Parallel()

	errBoom := errors.New("boom")
	const (
		stepMsg  = "Could not reach node"
		retryMsg = "Node is not answering"
	)
	tests := []struct {
		name          string
		err           error
		wantResult    ctrl.Result
		wantErr       error
		wantCondition string
		wantReason    string
		wantMessage   string
	}{
		{
			name: "retry requeues with the step reason and the adapter message",
			err: &stepError{Reason: reasonNodeUnreachable, Message: stepMsg, Err: &outcome.RetryError{
				Message: retryMsg, RetryAfter: time.Minute, Err: errBoom,
			}},
			wantResult:    ctrl.Result{RequeueAfter: time.Minute},
			wantCondition: conditionUpgrading,
			wantReason:    reasonNodeUnreachable,
			wantMessage:   retryMsg,
		},
		{
			name: "rejected is fatal and terminal",
			err: &stepError{Reason: reasonNodeUnreachable, Message: stepMsg, Err: &outcome.RejectedError{
				Message: "Unsupported version", Err: errBoom,
			}},
			wantErr:       reconcile.TerminalError(nil),
			wantCondition: conditionReady,
			wantReason:    conditionReadyReasonError,
			wantMessage:   "Unsupported version",
		},
		{
			name:          "other error shows the step message",
			err:           &stepError{Reason: reasonNodeUnreachable, Message: stepMsg, Err: errBoom},
			wantErr:       errBoom,
			wantCondition: conditionUpgrading,
			wantReason:    reasonTransientError,
			wantMessage:   stepMsg,
		},
		{
			name:          "unwrapped error falls back to a generic message",
			err:           errBoom,
			wantErr:       errBoom,
			wantCondition: conditionUpgrading,
			wantReason:    reasonTransientError,
			wantMessage:   "Could not upgrade the cluster",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			statusPatch, err := vitistackv1alpha3ac.KubernetesClusterStatusUpdater(testCluster(), string(StatusFieldOwner))
			if err != nil {
				t.Fatal(err)
			}

			res, err := errorResult(statusPatch, tt.err)

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
			if res != tt.wantResult {
				t.Errorf("result = %+v, want %+v", res, tt.wantResult)
			}
			cond, ok := statusPatch.GetCondition(tt.wantCondition)
			if !ok {
				t.Fatalf("condition %s not set", tt.wantCondition)
			}
			if cond.Reason != tt.wantReason || cond.Message != tt.wantMessage {
				t.Errorf("condition = %s %q, want %s %q", cond.Reason, cond.Message, tt.wantReason, tt.wantMessage)
			}
		})
	}
}
