package talos

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/siderolabs/talos/pkg/machinery/resources/network"
	"github.com/siderolabs/talos/pkg/machinery/resources/runtime"

	"github.com/vitistack/talos-operator/internal/controller/vitistack"
)

// bootIDPath is read instead of the BootID resource, which only exists from Talos 1.14.
// TODO: when all clusters are on 1.14+ we can use the BootID resource instead of looking up bootID manually
const bootIDPath = "/proc/sys/kernel/random/boot_id"

// Node implements vitistack.TalosUpgrader.
func (c *Client) Node(ctx context.Context, talosconfig []byte, nodeIP string) (vitistack.NodeInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.RPCTimeout)
	defer cancel()

	tc, err := connect(ctx, talosconfig, nodeIP)
	if err != nil {
		return vitistack.NodeInfo{}, err
	}
	defer func() { _ = tc.Close() }()

	version, err := tc.Version(ctx)
	if err != nil {
		return vitistack.NodeInfo{}, c.mapError(err, "reading Talos version of "+nodeIP)
	}
	if len(version.GetMessages()) == 0 {
		return vitistack.NodeInfo{}, fmt.Errorf("reading Talos version of %s: empty response", nodeIP)
	}

	ms, err := safe.StateGetByID[*runtime.MachineStatus](ctx, tc.COSI, runtime.MachineStatusID)
	if err != nil {
		return vitistack.NodeInfo{}, c.mapError(err, "reading machine status of "+nodeIP)
	}

	hostname, err := safe.StateGetByID[*network.HostnameStatus](ctx, tc.COSI, network.HostnameID)
	if err != nil {
		return vitistack.NodeInfo{}, c.mapError(err, "reading hostname of "+nodeIP)
	}

	bootID, err := readFile(ctx, tc.Read, bootIDPath)
	if err != nil {
		return vitistack.NodeInfo{}, c.mapError(err, "reading boot ID of "+nodeIP)
	}

	return vitistack.NodeInfo{
		State:        nodeState(ms.TypedSpec().Stage),
		NodeName:     hostname.TypedSpec().Hostname,
		BootID:       strings.TrimSpace(bootID),
		TalosVersion: version.GetMessages()[0].GetVersion().GetTag(),
		Ready:        ms.TypedSpec().Status.Ready,
	}, nil
}

func readFile(ctx context.Context, read func(context.Context, string) (io.ReadCloser, error), path string) (string, error) {
	r, err := read(ctx, path)
	if err != nil {
		return "", err
	}
	defer func() { _ = r.Close() }()
	b, err := io.ReadAll(r)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func nodeState(stage runtime.MachineStage) vitistack.NodeState {
	switch stage {
	case runtime.MachineStageMaintenance:
		return vitistack.NodeStateMaintenance
	case runtime.MachineStageBooting, runtime.MachineStageInstalling:
		return vitistack.NodeStateBooting
	case runtime.MachineStageRunning:
		return vitistack.NodeStateRunning
	case runtime.MachineStageRebooting, runtime.MachineStageShuttingDown:
		return vitistack.NodeStateRebooting
	case runtime.MachineStageUpgrading:
		return vitistack.NodeStateUpgrading
	default:
		return vitistack.NodeStateUnknown
	}
}
