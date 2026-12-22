package talos

import (
	"errors"
	"testing"

	"github.com/vitistack/talos-operator/internal/controller/outcome"
)

// Versions TestCheckUpgrade moves between: a node one patch behind the target,
// and a Kubernetes version Talos 1.14 supports.
const (
	talosPatch        = "v1.14.7"
	talosTarget       = "v1.14.8"
	talosPrevMinor    = "v1.13.4"
	kubernetesInRange = "1.33.2"
)

func TestCheckUpgrade(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		nodeVersion       string
		targetVersion     string
		kubernetesVersion string
		wantRejected      bool
	}{
		{name: "patch upgrade", nodeVersion: talosPatch, targetVersion: talosTarget, kubernetesVersion: kubernetesInRange},
		{name: "minor upgrade", nodeVersion: talosPrevMinor, targetVersion: talosTarget, kubernetesVersion: kubernetesInRange},
		{name: "kubernetes version with a v prefix", nodeVersion: talosPatch, targetVersion: talosTarget, kubernetesVersion: "v" + kubernetesInRange},
		{name: "no kubernetes version skips its check", nodeVersion: talosPrevMinor, targetVersion: talosTarget},
		{name: "minor downgrade Talos allows", nodeVersion: talosTarget, targetVersion: talosPrevMinor, kubernetesVersion: kubernetesInRange},
		{name: "patch downgrade Talos allows", nodeVersion: talosTarget, targetVersion: talosPatch, kubernetesVersion: kubernetesInRange},
		{name: "host too old", nodeVersion: "v1.11.5", targetVersion: talosTarget, wantRejected: true},
		{name: "target unknown to machinery", nodeVersion: talosTarget, targetVersion: "v1.99.0", wantRejected: true},
		{name: "host too new to downgrade from", nodeVersion: "v1.16.0", targetVersion: talosTarget, wantRejected: true},
		{name: "kubernetes too old for target", nodeVersion: talosPatch, targetVersion: talosTarget, kubernetesVersion: "1.31.4", wantRejected: true},
		{name: "kubernetes too new for target", nodeVersion: talosPatch, targetVersion: talosTarget, kubernetesVersion: "1.38.0", wantRejected: true},
		{name: "node version not semver", nodeVersion: "latest", targetVersion: talosTarget, wantRejected: true},
		{name: "target version not semver", nodeVersion: talosPatch, targetVersion: "next", wantRejected: true},
		{name: "kubernetes version not semver", nodeVersion: talosPatch, targetVersion: talosTarget, kubernetesVersion: "stable", wantRejected: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := testClient().CheckUpgrade(tt.nodeVersion, tt.targetVersion, tt.kubernetesVersion)

			if !tt.wantRejected {
				if err != nil {
					t.Fatalf("CheckUpgrade() = %v, want nil", err)
				}
				return
			}
			rejected, ok := errors.AsType[*outcome.RejectedError](err)
			if !ok {
				t.Fatalf("CheckUpgrade() = %v, want *outcome.RejectedError", err)
			}
			if rejected.Message == "" {
				t.Error("RejectedError.Message is empty")
			}
		})
	}
}
