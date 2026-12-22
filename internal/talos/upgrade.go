package talos

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/siderolabs/talos/pkg/machinery/api/common"
	"github.com/siderolabs/talos/pkg/machinery/api/machine"
)

// systemContainerd is where talosctl pulls installer images; the installer
// only reads images from this store.
var systemContainerd = &common.ContainerdInstance{
	Driver:    common.ContainerDriver_CRI,
	Namespace: common.ContainerdNamespace_NS_SYSTEM,
}

// Reboot implements vitistack.TalosUpgrader.
func (c *Client) Reboot(ctx context.Context, talosconfig []byte, nodeIP string) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.RPCTimeout)
	defer cancel()

	tc, err := connect(ctx, talosconfig, nodeIP)
	if err != nil {
		return err
	}
	defer func() { _ = tc.Close() }()

	if err := tc.Reboot(ctx); err != nil {
		return c.mapError(err, "rebooting "+nodeIP)
	}
	return nil
}

// Upgrade implements vitistack.TalosUpgrader. It pulls and installs imageRef
// and does not reboot. It blocks until the install finishes or
// InstallTimeout passes.
func (c *Client) Upgrade(ctx context.Context, talosconfig []byte, nodeIP, imageRef string) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.InstallTimeout)
	defer cancel()

	tc, err := connect(ctx, talosconfig, nodeIP)
	if err != nil {
		return err
	}
	defer func() { _ = tc.Close() }()

	pull, err := tc.ImageClient.Pull(ctx, &machine.ImageServicePullRequest{Containerd: systemContainerd, ImageRef: imageRef})
	if err != nil {
		return c.mapError(err, "pulling "+imageRef+" on "+nodeIP)
	}
	if err := drain(pull); err != nil {
		return c.mapError(err, "pulling "+imageRef+" on "+nodeIP)
	}

	upgrade, err := tc.LifecycleClient.Upgrade(ctx, &machine.LifecycleServiceUpgradeRequest{
		Containerd: systemContainerd,
		Source:     &machine.InstallArtifactsSource{ImageName: imageRef},
	})
	if err != nil {
		return c.mapError(err, "upgrading "+nodeIP+" to "+imageRef)
	}
	for {
		resp, err := upgrade.Recv()
		if errors.Is(err, io.EOF) {
			return fmt.Errorf("upgrading %s to %s: stream ended without exit code", nodeIP, imageRef)
		}
		if err != nil {
			return c.mapError(err, "upgrading "+nodeIP+" to "+imageRef)
		}
		exit, ok := resp.GetProgress().GetResponse().(*machine.LifecycleServiceInstallProgress_ExitCode)
		if !ok {
			continue
		}
		if exit.ExitCode != 0 {
			return fmt.Errorf("upgrading %s to %s: installer exited with code %d", nodeIP, imageRef, exit.ExitCode)
		}
		return nil
	}
}

func drain[T any](stream interface{ Recv() (T, error) }) error {
	for {
		_, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}
