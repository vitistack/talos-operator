package talos

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/cosi-project/runtime/pkg/state"
	"github.com/siderolabs/talos/pkg/machinery/api/common"
	"github.com/siderolabs/talos/pkg/machinery/api/machine"
	"github.com/siderolabs/talos/pkg/machinery/resources/config"

	"github.com/vitistack/talos-operator/internal/controller/vitistack"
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

// Upgrade implements vitistack.TalosUpgrader. It installs talosVersion with
// the node's current installer image, keeping its schematic, and does not
// reboot. It blocks until the install finishes or InstallTimeout passes.
func (c *Client) Upgrade(ctx context.Context, talosconfig []byte, nodeIP, talosVersion string) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.InstallTimeout)
	defer cancel()

	tc, err := connect(ctx, talosconfig, nodeIP)
	if err != nil {
		return err
	}
	defer func() { _ = tc.Close() }()

	mc, err := safe.StateGetByID[*config.MachineConfig](ctx, tc.COSI, config.ActiveID)
	if state.IsNotFoundError(err) {
		return &vitistack.RejectedError{Message: "Talos node has no machine configuration", Err: fmt.Errorf("reading machine config of %s: %w", nodeIP, err)}
	}
	if err != nil {
		return c.mapError(err, "reading machine config of "+nodeIP)
	}
	var current string
	if cfg := mc.Config(); cfg != nil && cfg.Machine() != nil {
		current = cfg.Machine().Install().Image()
	}
	image, err := installerImage(current, talosVersion)
	if err != nil {
		return &vitistack.RejectedError{Message: "Talos node has no installer image configured", Err: fmt.Errorf("upgrading %s: %w", nodeIP, err)}
	}

	pull, err := tc.ImageClient.Pull(ctx, &machine.ImageServicePullRequest{Containerd: systemContainerd, ImageRef: image})
	if err != nil {
		return c.mapError(err, "pulling "+image+" on "+nodeIP)
	}
	if err := drain(pull); err != nil {
		return c.mapError(err, "pulling "+image+" on "+nodeIP)
	}

	upgrade, err := tc.LifecycleClient.Upgrade(ctx, &machine.LifecycleServiceUpgradeRequest{
		Containerd: systemContainerd,
		Source:     &machine.InstallArtifactsSource{ImageName: image},
	})
	if err != nil {
		return c.mapError(err, "upgrading "+nodeIP+" to "+image)
	}
	for {
		resp, err := upgrade.Recv()
		if errors.Is(err, io.EOF) {
			return fmt.Errorf("upgrading %s to %s: stream ended without exit code", nodeIP, image)
		}
		if err != nil {
			return c.mapError(err, "upgrading "+nodeIP+" to "+image)
		}
		exit, ok := resp.GetProgress().GetResponse().(*machine.LifecycleServiceInstallProgress_ExitCode)
		if !ok {
			continue
		}
		if exit.ExitCode != 0 {
			return fmt.Errorf("upgrading %s to %s: installer exited with code %d", nodeIP, image, exit.ExitCode)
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

// installerImage returns image with its tag set to talosVersion and any digest
// dropped, so a factory schematic image keeps its schematic.
func installerImage(image, talosVersion string) (string, error) {
	if image == "" {
		return "", errors.New("no installer image")
	}
	repo, _, _ := strings.Cut(image, "@")
	if i := strings.LastIndex(repo, ":"); i > strings.LastIndex(repo, "/") {
		repo = repo[:i]
	}
	return repo + ":" + talosVersion, nil
}
