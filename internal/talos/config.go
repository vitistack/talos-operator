package talos

import (
	"bytes"
	"fmt"
	"strings"

	"github.com/Masterminds/semver/v3"
	"github.com/siderolabs/talos/pkg/machinery/config"
	cfgdoc "github.com/siderolabs/talos/pkg/machinery/config/config"
	"github.com/siderolabs/talos/pkg/machinery/config/configpatcher"
	"github.com/siderolabs/talos/pkg/machinery/config/container"
	"github.com/siderolabs/talos/pkg/machinery/config/encoder"
	"github.com/siderolabs/talos/pkg/machinery/config/generate"
	"github.com/siderolabs/talos/pkg/machinery/config/generate/secrets"
	"github.com/siderolabs/talos/pkg/machinery/config/machine"
	"github.com/siderolabs/talos/pkg/machinery/version"
	"go.yaml.in/yaml/v4"

	"github.com/vitistack/talos-operator/internal/controller/outcome"
	talosctrl "github.com/vitistack/talos-operator/internal/controller/talos"
)

// oldestContract is the first contract with multi-document network config,
// which the link alias and the static address need (ADR 0018).
var oldestContract = config.TalosVersion1_12

// installedMode validates configs as an installed node does.
type installedMode struct{}

func (installedMode) String() string        { return "metal" }
func (installedMode) RequiresInstall() bool { return true }
func (installedMode) InContainer() bool     { return false }

// Render generates a worker config for intent.OSVersion from the secrets
// bundle, adds the Machine's intent, and applies the matching patches.
// Configs that can't be rendered are rejected, wrapping
// talosctrl.ErrUnsupportedVersion or talosctrl.ErrInvalidConfig.
func (c *Client) Render(secretsBundle []byte, intent talosctrl.MachineIntent) (talosctrl.MachineConfig, error) {
	contract, err := renderContract(intent.OSVersion)
	if err != nil {
		return talosctrl.MachineConfig{}, err
	}
	bundle, err := loadBundle(secretsBundle)
	if err != nil {
		return talosctrl.MachineConfig{}, err
	}
	base, err := generateWorker(bundle, contract, intent)
	if err != nil {
		return talosctrl.MachineConfig{}, err
	}
	docs, err := withIntent(base.Documents(), contract, intent)
	if err != nil {
		return talosctrl.MachineConfig{}, err
	}
	data, err := applyPatches(docs, intent)
	if err != nil {
		return talosctrl.MachineConfig{}, err
	}
	return talosctrl.MachineConfig{
		Data:     data,
		Contract: fmt.Sprintf("v%d.%d", contract.Major, contract.Minor),
	}, nil
}

// renderContract returns the config contract for osVersion, rejecting
// versions older than oldestContract or newer than this machinery.
func renderContract(osVersion string) (*config.VersionContract, error) {
	contract, err := config.ParseContractFromVersion(osVersion)
	if err != nil {
		return nil, rejectVersion(osVersion, err)
	}
	newest, err := config.ParseContractFromVersion(version.Tag)
	if err != nil {
		return nil, fmt.Errorf("parsing machinery version %q: %w", version.Tag, err)
	}
	if oldestContract.Greater(contract) || contract.Greater(newest) {
		return nil, rejectVersion(osVersion, fmt.Errorf("supported contracts are %s to %s", oldestContract, newest))
	}
	return contract, nil
}

func rejectVersion(osVersion string, err error) error {
	return &outcome.RejectedError{
		Message: "Talos version " + osVersion + " is not supported",
		Err:     fmt.Errorf("%w %q: %w", talosctrl.ErrUnsupportedVersion, osVersion, err),
	}
}

func rejectConfig(message string, err error) error {
	return &outcome.RejectedError{Message: message, Err: fmt.Errorf("%w: %w", talosctrl.ErrInvalidConfig, err)}
}

// loadBundle decodes secrets.yaml as talosctl's secrets.LoadBundle does.
func loadBundle(data []byte) (*secrets.Bundle, error) {
	bundle := &secrets.Bundle{Clock: secrets.NewClock()}
	if err := yaml.NewDecoder(bytes.NewReader(data)).Decode(bundle); err != nil {
		return nil, fmt.Errorf("decoding secrets bundle: %w", err)
	}
	return bundle, nil
}

// generateWorker is talosctl gen config for one worker: everything that
// depends only on the cluster and the contract.
func generateWorker(bundle *secrets.Bundle, contract *config.VersionContract, intent talosctrl.MachineIntent) (config.Provider, error) {
	opts := []generate.Option{
		generate.WithVersionContract(contract),
		generate.WithSecretsBundle(bundle),
		generate.WithInstallDisk(intent.InstallDisk),
		generate.WithInstallImage(intent.InstallImage),
	}
	if intent.Discovery != nil {
		opts = append(opts, generate.WithClusterDiscovery(*intent.Discovery))
	}
	kubernetesVersion := strings.TrimPrefix(intent.KubernetesVersion, "v")
	in, err := generate.NewInput(intent.ClusterName, intent.Endpoint, kubernetesVersion, opts...)
	if err != nil {
		return nil, fmt.Errorf("generating input for cluster %s: %w", intent.ClusterName, err)
	}
	cfg, err := in.Config(machine.TypeWorker)
	if err != nil {
		return nil, fmt.Errorf("generating worker config: %w", err)
	}
	return cfg, nil
}

// applyPatches applies the patches matching intent.OSVersion in order,
// validates the result, and encodes it.
func applyPatches(docs []cfgdoc.Document, intent talosctrl.MachineIntent) ([]byte, error) {
	cfg, err := container.New(docs...)
	if err != nil {
		return nil, rejectConfig("Talos config is invalid", err)
	}
	patches, err := matchingPatches(intent)
	if err != nil {
		return nil, err
	}
	out, err := configpatcher.Apply(configpatcher.WithConfig(cfg), patches)
	if err != nil {
		return nil, rejectConfig("Talos config patch does not apply", err)
	}
	patched, err := out.Config()
	if err != nil {
		return nil, rejectConfig("Talos config patch does not apply", err)
	}
	if _, err := patched.ValidateAsClient(installedMode{}); err != nil {
		return nil, rejectConfig("Talos config is invalid", err)
	}
	data, err := patched.EncodeBytes(encoder.WithComments(encoder.CommentsDisabled))
	if err != nil {
		return nil, fmt.Errorf("encoding Talos config: %w", err)
	}
	return data, nil
}

// matchingPatches loads the patches whose OSVersions constraint matches
// intent.OSVersion.
func matchingPatches(intent talosctrl.MachineIntent) ([]configpatcher.Patch, error) {
	osVersion, err := semver.NewVersion(intent.OSVersion)
	if err != nil {
		return nil, rejectVersion(intent.OSVersion, err)
	}
	var patches []configpatcher.Patch
	for i, p := range intent.Patches {
		constraint, err := semver.NewConstraint(p.OSVersions)
		if err != nil {
			return nil, rejectConfig(fmt.Sprintf("Talos config patch %d has an invalid version range", i), err)
		}
		if !constraint.Check(osVersion) {
			continue
		}
		patch, err := configpatcher.LoadPatch([]byte(p.Patch))
		if err != nil {
			return nil, rejectConfig(fmt.Sprintf("Talos config patch %d does not parse", i), err)
		}
		patches = append(patches, patch)
	}
	return patches, nil
}
