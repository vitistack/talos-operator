package talos

import (
	"context"
	"errors"
	"net"
	"net/netip"

	corev1 "k8s.io/api/core/v1"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
)

// ConfigBuilder renders a Machine's Talos config and resolves its installer
// image. Rendering is pure: the same bundle and intent give the same bytes.
type ConfigBuilder interface {
	// SchematicID asks the image factory for the schematic with these
	// extensions.
	SchematicID(ctx context.Context, factory string, extensions []string) (string, error)
	// Render generates the machine config for intent.OSVersion from the
	// cluster's secrets bundle (secrets.yaml).
	Render(secretsBundle []byte, intent MachineIntent) (MachineConfig, error)
}

// Errors Render wraps in a *outcome.RejectedError, so the reconciler can tell
// which condition reason to set.
var (
	// ErrUnsupportedVersion means the config can't be rendered for the OS
	// version: older than the oldest supported or newer than the renderer.
	ErrUnsupportedVersion = errors.New("unsupported OS version")
	// ErrInvalidConfig means the intent or a template patch can't make a
	// valid config, e.g. a patch that doesn't parse or apply.
	ErrInvalidConfig = errors.New("invalid config")
)

// MachineIntent is everything that goes into one worker's Talos config.
type MachineIntent struct {
	ClusterName string
	// Endpoint is the Kubernetes API URL, e.g. https://10.0.0.10:6443.
	Endpoint          string
	KubernetesVersion string
	OSVersion         string
	InstallImage      string
	InstallDisk       string
	Hostname          string
	Link              LinkIntent
	Nameservers       []string
	TimeServers       []string
	HostDNS           *talosv1alpha3.HostDNS
	KubeletExtraArgs  map[string]string
	KernelModules     []string
	NodeLabels        map[string]string
	NodeTaints        []corev1.Taint
	// NodeAnnotations go on the worker's Kubernetes Node when it registers.
	NodeAnnotations map[string]string
	// Discovery is Talos cluster discovery; nil keeps the Talos default.
	Discovery *bool
	Patches   []talosv1alpha3.VersionedPatch
}

// LinkIntent is the Machine's one network link, named by Alias and selected
// by MAC, with a static address.
type LinkIntent struct {
	Alias   string
	MAC     net.HardwareAddr
	MTU     int32
	Address netip.Prefix
	Gateway netip.Addr
}

// MachineConfig is a rendered Talos config.
type MachineConfig struct {
	Data []byte
	// Contract is the Talos config contract it was rendered for, e.g. v1.12.
	Contract string
}
