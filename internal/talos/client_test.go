package talos

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/siderolabs/talos/pkg/machinery/api/common"
	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/resources/runtime"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/vitistack/talos-operator/internal/controller/outcome"
	"github.com/vitistack/talos-operator/internal/controller/vitistack"
)

var _ vitistack.TalosUpgrader = (*Client)(nil)

const (
	testRetryAfter = 7 * time.Second
	testHostname   = "cp-0"
	upgradedGHCR   = "ghcr.io/siderolabs/installer:v1.15.0"
)

func testClient() *Client {
	return NewClient(Config{RPCTimeout: 5 * time.Second, InstallTimeout: 5 * time.Second, RetryAfter: testRetryAfter})
}

func runningNode() *fakeNode {
	return &fakeNode{
		version:        "v1.14.7",
		bootID:         "boot-1",
		hostname:       testHostname,
		installerImage: "factory.talos.dev/installer/abc123:v1.14.7",
		machineStatus:  runtime.MachineStatusSpec{Stage: runtime.MachineStageRunning, Status: runtime.MachineStatusStatus{Ready: true}},
		members:        []*machine.EtcdMember{{Hostname: testHostname}, {Hostname: "cp-1"}, {Hostname: "cp-2", IsLearner: true}},
	}
}

func TestNode(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		stage runtime.MachineStage
		ready bool
		want  vitistack.NodeState
	}{
		{"running", runtime.MachineStageRunning, true, vitistack.NodeStateRunning},
		{"maintenance", runtime.MachineStageMaintenance, false, vitistack.NodeStateMaintenance},
		{"booting", runtime.MachineStageBooting, false, vitistack.NodeStateBooting},
		{"installing", runtime.MachineStageInstalling, false, vitistack.NodeStateBooting},
		{"rebooting", runtime.MachineStageRebooting, false, vitistack.NodeStateRebooting},
		{"shutting down", runtime.MachineStageShuttingDown, false, vitistack.NodeStateRebooting},
		{"upgrading", runtime.MachineStageUpgrading, false, vitistack.NodeStateUpgrading},
		{"resetting", runtime.MachineStageResetting, false, vitistack.NodeStateUnknown},
		{"unknown", runtime.MachineStageUnknown, false, vitistack.NodeStateUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			n := runningNode()
			n.machineStatus = runtime.MachineStatusSpec{Stage: tt.stage, Status: runtime.MachineStatusStatus{Ready: tt.ready}}
			ip, tc := n.start(t)

			got, err := testClient().Node(t.Context(), tc, ip)
			if err != nil {
				t.Fatal(err)
			}
			want := vitistack.NodeInfo{State: tt.want, NodeName: testHostname, BootID: "boot-1", OSVersion: "v1.14.7", Ready: tt.ready}
			if got != want {
				t.Errorf("Node() = %+v, want %+v", got, want)
			}
		})
	}
}

func TestNodeErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		err       error
		wantRetry bool
		wantRej   bool
	}{
		{"unavailable", status.Error(codes.Unavailable, "rebooting"), true, false},
		{"deadline", status.Error(codes.DeadlineExceeded, "slow"), true, false},
		{"permission denied", status.Error(codes.PermissionDenied, "no"), false, true},
		{"unauthenticated", status.Error(codes.Unauthenticated, "no"), false, true},
		{"internal", status.Error(codes.Internal, "boom"), false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			n := runningNode()
			n.errs = map[string]error{"Version": tt.err}
			ip, tc := n.start(t)

			_, err := testClient().Node(t.Context(), tc, ip)
			checkErr(t, err, tt.wantRetry, tt.wantRej)
		})
	}
}

func TestNodeUnreachableIsRetry(t *testing.T) {
	t.Parallel()
	n := runningNode()
	_, tc := n.start(t)

	_, err := testClient().Node(t.Context(), tc, "127.0.0.1:1")
	checkErr(t, err, true, false)
}

func TestNodeInvalidTalosconfigIsRejected(t *testing.T) {
	t.Parallel()
	_, err := testClient().Node(t.Context(), []byte("context: [nope"), "127.0.0.1:1")
	checkErr(t, err, false, true)
}

func TestEtcdHealth(t *testing.T) {
	t.Parallel()
	n := runningNode()
	n.alarms = []*machine.EtcdMemberAlarm{
		{MemberId: 1, Alarm: machine.EtcdMemberAlarm_NONE},
		{MemberId: 2, Alarm: machine.EtcdMemberAlarm_NOSPACE},
	}
	ip, tc := n.start(t)

	got, err := testClient().EtcdHealth(t.Context(), tc, ip)
	if err != nil {
		t.Fatal(err)
	}
	wantMembers := []vitistack.EtcdMember{{Hostname: testHostname}, {Hostname: "cp-1"}, {Hostname: "cp-2", Learner: true}}
	if !slices.Equal(got.Members, wantMembers) {
		t.Errorf("Members = %+v, want %+v", got.Members, wantMembers)
	}
	if !slices.Equal(got.Alarms, []string{"NOSPACE"}) {
		t.Errorf("Alarms = %v, want [NOSPACE]", got.Alarms)
	}
	if !slices.Equal(n.queriedLocal, []bool{true}) {
		t.Errorf("QueryLocal = %v, want [true]", n.queriedLocal)
	}
}

func TestEtcdHealthUnavailableIsRetry(t *testing.T) {
	t.Parallel()
	n := runningNode()
	n.errs = map[string]error{"EtcdAlarmList": status.Error(codes.Unavailable, "down")}
	ip, tc := n.start(t)

	_, err := testClient().EtcdHealth(t.Context(), tc, ip)
	checkErr(t, err, true, false)
}

func TestForfeitEtcdLeadership(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		members      int
		wantForfeits int
	}{
		{"several members", 3, 1},
		{"only member", 1, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			n := runningNode()
			n.members = n.members[:tt.members]
			n.errs = map[string]error{}
			if tt.members == 1 {
				// Talos refuses to forfeit with an untyped error; we must not call it.
				n.errs["EtcdForfeitLeadership"] = errors.New("cannot forfeit leadership, only one member")
			}
			ip, tc := n.start(t)

			if err := testClient().ForfeitEtcdLeadership(t.Context(), tc, ip); err != nil {
				t.Fatal(err)
			}
			if n.forfeits != tt.wantForfeits {
				t.Errorf("forfeits = %d, want %d", n.forfeits, tt.wantForfeits)
			}
		})
	}
}

func TestReboot(t *testing.T) {
	t.Parallel()
	n := runningNode()
	ip, tc := n.start(t)

	if err := testClient().Reboot(t.Context(), tc, ip); err != nil {
		t.Fatal(err)
	}
	if n.reboots != 1 {
		t.Errorf("reboots = %d, want 1", n.reboots)
	}
}

func TestRebootUnavailableIsRetry(t *testing.T) {
	t.Parallel()
	n := runningNode()
	n.errs = map[string]error{"Reboot": status.Error(codes.Unavailable, "down")}
	ip, tc := n.start(t)

	err := testClient().Reboot(t.Context(), tc, ip)
	checkErr(t, err, true, false)
}

func TestUpgrade(t *testing.T) {
	t.Parallel()
	n := runningNode()
	ip, tc := n.start(t)

	if err := testClient().Upgrade(t.Context(), tc, ip, "v1.15.0"); err != nil {
		t.Fatal(err)
	}
	want := []string{"factory.talos.dev/installer/abc123:v1.15.0"}
	if !slices.Equal(n.pulled, want) {
		t.Errorf("pulled = %v, want %v", n.pulled, want)
	}
	if !slices.Equal(n.upgraded, want) {
		t.Errorf("upgraded = %v, want %v", n.upgraded, want)
	}
	if !slices.Equal(n.pullNamespaces, []common.ContainerdNamespace{common.ContainerdNamespace_NS_SYSTEM}) {
		t.Errorf("pull namespaces = %v, want [NS_SYSTEM]", n.pullNamespaces)
	}
}

func TestUpgradeErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		mutate       func(*fakeNode)
		wantRetry    bool
		wantRej      bool
		wantUpgrades int
	}{
		{"failed install", func(n *fakeNode) { n.exitCode = 1 }, false, false, 1},
		{"no exit code", func(n *fakeNode) { n.noExitCode = true }, false, false, 1},
		{"no lifecycle service", func(n *fakeNode) {
			n.errs = map[string]error{rpcUpgrade: status.Error(codes.Unimplemented, "unknown service")}
		}, false, true, 0},
		{"not installed", func(n *fakeNode) {
			n.errs = map[string]error{rpcUpgrade: status.Error(codes.FailedPrecondition, "machine is not installed")}
		}, false, true, 0},
		{"upgrade in progress", func(n *fakeNode) {
			n.errs = map[string]error{rpcUpgrade: status.Error(codes.FailedPrecondition, "another installation/upgrade is already in progress")}
		}, true, false, 0},
		{"pull unavailable", func(n *fakeNode) {
			n.errs = map[string]error{"Pull": status.Error(codes.Unavailable, "registry down")}
		}, true, false, 0},
		{"no install image", func(n *fakeNode) { n.installerImage = "" }, false, true, 0},
		{"no machine config", func(n *fakeNode) { n.noMachineConfig = true }, false, true, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			n := runningNode()
			tt.mutate(n)
			ip, tc := n.start(t)

			err := testClient().Upgrade(t.Context(), tc, ip, "v1.15.0")
			checkErr(t, err, tt.wantRetry, tt.wantRej)
			if len(n.upgraded) != tt.wantUpgrades {
				t.Errorf("upgrades = %d, want %d", len(n.upgraded), tt.wantUpgrades)
			}
		})
	}
}

func TestInstallerImage(t *testing.T) {
	t.Parallel()
	tests := []struct {
		image   string
		want    string
		wantErr bool
	}{
		{"ghcr.io/siderolabs/installer:v1.14.7", upgradedGHCR, false},
		{"factory.talos.dev/metal-installer/abc123:v1.14.7", "factory.talos.dev/metal-installer/abc123:v1.15.0", false},
		{"registry.local:5000/installer:v1.14.7", "registry.local:5000/installer:v1.15.0", false},
		{"registry.local:5000/installer", "registry.local:5000/installer:v1.15.0", false},
		{"ghcr.io/siderolabs/installer:v1.14.7@sha256:abcd", upgradedGHCR, false},
		{"ghcr.io/siderolabs/installer@sha256:abcd", upgradedGHCR, false},
		{"", "", true},
	}
	for _, tt := range tests {
		t.Run(tt.image, func(t *testing.T) {
			t.Parallel()
			got, err := installerImage(tt.image, "v1.15.0")
			if (err != nil) != tt.wantErr {
				t.Fatalf("installerImage() error = %v, wantErr %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Errorf("installerImage() = %q, want %q", got, tt.want)
			}
		})
	}
}

func checkErr(t *testing.T, err error, wantRetry, wantRejected bool) {
	t.Helper()
	if err == nil {
		t.Fatal("want error, got nil")
	}
	retry, isRetry := errors.AsType[*outcome.RetryError](err)
	_, isRejected := errors.AsType[*outcome.RejectedError](err)
	if isRetry != wantRetry || isRejected != wantRejected {
		t.Fatalf("err = %v (retry %v, rejected %v), want retry %v, rejected %v", err, isRetry, isRejected, wantRetry, wantRejected)
	}
	if isRetry && retry.RetryAfter != testRetryAfter {
		t.Errorf("RetryAfter = %v, want %v", retry.RetryAfter, testRetryAfter)
	}
}
