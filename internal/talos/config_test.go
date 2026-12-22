package talos

import (
	"bytes"
	"errors"
	"net"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/siderolabs/talos/pkg/machinery/config"
	"github.com/siderolabs/talos/pkg/machinery/config/configloader"
	"github.com/siderolabs/talos/pkg/machinery/config/encoder"
	"github.com/siderolabs/talos/pkg/machinery/config/generate/secrets"
	corev1 "k8s.io/api/core/v1"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
	"github.com/vitistack/talos-operator/internal/controller/outcome"
	talosctrl "github.com/vitistack/talos-operator/internal/controller/talos"
)

const (
	testAlias = "net0"
	rotateArg = "true"
	testPool  = "workers"
	// allVersions matches every supported OS version.
	allVersions = ">=1.12.0"
)

func testBundle(t *testing.T) []byte {
	t.Helper()
	clock := secrets.NewFixedClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	bundle, err := secrets.NewBundle(clock, config.TalosVersion1_12)
	if err != nil {
		t.Fatalf("generating secrets bundle: %v", err)
	}
	data, err := encoder.NewEncoder(bundle, encoder.WithComments(encoder.CommentsDisabled)).Encode()
	if err != nil {
		t.Fatalf("encoding secrets bundle: %v", err)
	}
	return data
}

func testIntent(osVersion string) talosctrl.MachineIntent {
	mac, _ := net.ParseMAC("52:54:00:12:34:56")
	return talosctrl.MachineIntent{
		ClusterName:       "c1",
		Endpoint:          "https://10.0.0.10:6443",
		KubernetesVersion: "1.33.2",
		OSVersion:         osVersion,
		InstallImage:      "factory.example/nocloud-installer/abc:" + osVersion,
		InstallDisk:       "/dev/vda",
		Hostname:          "c1-workers-x7k2p",
		Link: talosctrl.LinkIntent{
			Alias:   testAlias,
			MAC:     mac,
			MTU:     1450,
			Address: netip.MustParsePrefix("10.0.0.21/24"),
			Gateway: netip.MustParseAddr("10.0.0.1"),
		},
		Nameservers:      []string{"10.0.0.53"},
		TimeServers:      []string{"ntp.example"},
		HostDNS:          &talosv1alpha3.HostDNS{Enabled: true, ForwardKubeDNSToHost: true},
		KubeletExtraArgs: map[string]string{"rotate-server-certificates": rotateArg},
		KernelModules:    []string{"nvidia"},
		NodeLabels:       map[string]string{"pool": testPool},
		NodeAnnotations:  map[string]string{"vitistack.io/nodepool": testPool},
		NodeTaints:       []corev1.Taint{{Key: "gpu", Value: "true", Effect: corev1.TaintEffectNoSchedule}, {Key: "dedicated", Effect: corev1.TaintEffectNoExecute}},
		Discovery:        new(false),
	}
}

func loadRendered(t *testing.T, mc talosctrl.MachineConfig) config.Provider {
	t.Helper()
	cfg, err := configloader.NewFromBytes(mc.Data)
	if err != nil {
		t.Fatalf("loading rendered config: %v\n%s", err, mc.Data)
	}
	if _, err := cfg.ValidateAsClient(installedMode{}); err != nil {
		t.Fatalf("validating rendered config: %v\n%s", err, mc.Data)
	}
	return cfg
}

// installTarget reads the install disk and image from whichever place the
// contract keeps them.
func installTarget(cfg config.Provider) (disk, image string) {
	if u := cfg.UnattendedInstallConfig(); u != nil {
		return u.VolumeSelector().String(), u.InstallerImage()
	}
	return cfg.Machine().Install().Disk(), cfg.Machine().Install().Image()
}

func TestRender(t *testing.T) {
	t.Parallel()
	bundle := testBundle(t)
	for _, tc := range []struct {
		osVersion    string
		wantContract string
	}{
		{osVersion: "v1.12.4", wantContract: "v1.12"},
		{osVersion: "v1.13.0", wantContract: "v1.13"},
		{osVersion: "v1.14.2", wantContract: "v1.14"},
	} {
		t.Run(tc.osVersion, func(t *testing.T) {
			t.Parallel()
			mc, err := (&Client{}).Render(bundle, testIntent(tc.osVersion))
			if err != nil {
				t.Fatalf("Render: %v", err)
			}
			if mc.Contract != tc.wantContract {
				t.Errorf("Contract = %q, want %q", mc.Contract, tc.wantContract)
			}
			checkRendered(t, loadRendered(t, mc), tc.osVersion)
		})
	}
}

func checkRendered(t *testing.T, cfg config.Provider, osVersion string) {
	t.Helper()
	if got := cfg.Machine().Type().String(); got != "worker" {
		t.Errorf("machine type = %q, want worker", got)
	}
	if got := cfg.K8sClusterConfig().ClusterEndpoint().String(); got != "https://10.0.0.10:6443" {
		t.Errorf("endpoint = %q", got)
	}
	disk, image := installTarget(cfg)
	if !bytes.Contains([]byte(disk), []byte("/dev/vda")) || image != "factory.example/nocloud-installer/abc:"+osVersion {
		t.Errorf("install = (%q, %q)", disk, image)
	}
	if got := cfg.NetworkHostnameConfig().Hostname(); got != "c1-workers-x7k2p" {
		t.Errorf("hostname = %q", got)
	}
	checkNetwork(t, cfg)
	checkKubernetes(t, cfg)
	if got := cfg.KernelModuleConfigs(); len(got) != 1 || got[0].Name() != "nvidia" {
		t.Errorf("kernel modules = %v, want [nvidia]", got)
	}
	if cfg.Cluster().Discovery().Enabled() {
		t.Error("discovery enabled, want disabled")
	}
}

func checkNetwork(t *testing.T, cfg config.Provider) {
	t.Helper()
	aliases := cfg.NetworkLinkAliasConfigs()
	if len(aliases) != 1 || aliases[0].Name() != testAlias ||
		aliases[0].LinkSelector().String() != `mac(link.permanent_addr) == "52:54:00:12:34:56"` {
		t.Errorf("link aliases = %v", aliases)
	}
	links := cfg.NetworkCommonLinkConfigs()
	if len(links) != 1 || links[0].Name() != testAlias {
		t.Fatalf("links = %v, want one net0", links)
	}
	if mtu, _ := links[0].MTU().Get(); mtu != 1450 {
		t.Errorf("MTU = %d, want 1450", mtu)
	}
	if a := links[0].Addresses(); len(a) != 1 || a[0].Address() != netip.MustParsePrefix("10.0.0.21/24") {
		t.Errorf("addresses = %v", a)
	}
	if r := links[0].Routes(); len(r) != 1 || r[0].Gateway().ValueOrZero() != netip.MustParseAddr("10.0.0.1") {
		t.Errorf("routes = %v", r)
	}
	if r := cfg.NetworkResolverConfig().Resolvers(); len(r) != 1 || r[0].Addr != netip.MustParseAddr("10.0.0.53") {
		t.Errorf("resolvers = %v", r)
	}
	if got := cfg.NetworkTimeSyncConfig().Servers(); !slices.Equal(got, []string{"ntp.example"}) {
		t.Errorf("time servers = %v", got)
	}
	if h := cfg.NetworkHostDNSConfig(); !h.HostDNSEnabled() || !h.ForwardKubeDNSToHost() {
		t.Error("host DNS not enabled with forwarding")
	}
}

func checkKubernetes(t *testing.T, cfg config.Provider) {
	t.Helper()
	node := cfg.K8sNodeConfig()
	if got := node.Labels()["pool"]; got != testPool {
		t.Errorf("label pool = %q", got)
	}
	if got := node.Annotations()["vitistack.io/nodepool"]; got != testPool {
		t.Errorf("annotation vitistack.io/nodepool = %q", got)
	}
	taints := node.Taints()
	if taints["gpu"] != "true:NoSchedule" || taints["dedicated"] != "NoExecute" {
		t.Errorf("taints = %v", taints)
	}
	if got := cfg.K8sKubeletConfig().ExtraArgs()["rotate-server-certificates"]; !slices.Equal(got, []string{rotateArg}) {
		t.Errorf("kubelet extra args = %v", got)
	}
	if got := cfg.K8sKubeletConfig().Image(); got != "ghcr.io/siderolabs/kubelet:v1.33.2" {
		t.Errorf("kubelet image = %q", got)
	}
}

func TestRenderIsDeterministic(t *testing.T) {
	t.Parallel()
	bundle := testBundle(t)
	intent := testIntent("v1.14.2")
	intent.NodeLabels = map[string]string{"a": "1", "b": "2", "c": "3"}
	intent.KubeletExtraArgs = map[string]string{"x": "1", "y": "2", "z": "3"}
	first, err := (&Client{}).Render(bundle, intent)
	if err != nil {
		t.Fatalf("Render: %v", err)
	}
	for range 5 {
		again, err := (&Client{}).Render(bundle, intent)
		if err != nil {
			t.Fatalf("Render: %v", err)
		}
		if !bytes.Equal(first.Data, again.Data) {
			t.Fatal("two renders of the same intent differ")
		}
	}
}

func TestRenderPatches(t *testing.T) {
	t.Parallel()
	bundle := testBundle(t)
	intent := testIntent("v1.13.0")
	intent.Patches = []talosv1alpha3.VersionedPatch{
		{OSVersions: ">=1.13.0 <1.14.0", Patch: "machine:\n  env:\n    MATCHED: \"yes\"\n"},
		{OSVersions: ">=1.14.0", Patch: "machine:\n  env:\n    SKIPPED: \"yes\"\n"},
		{OSVersions: allVersions, Patch: "machine:\n  env:\n    MATCHED: \"later wins\"\n"},
	}
	mc, err := (&Client{}).Render(bundle, intent)
	if err != nil {
		t.Fatalf("Render: %v", err)
	}
	env := loadRendered(t, mc).Machine().Env()
	if env["MATCHED"] != "later wins" {
		t.Errorf("MATCHED = %q, want %q", env["MATCHED"], "later wins")
	}
	if _, ok := env["SKIPPED"]; ok {
		t.Error("patch for another version was applied")
	}
}

func TestRenderRejects(t *testing.T) {
	t.Parallel()
	bundle := testBundle(t)
	for _, tc := range []struct {
		name    string
		mutate  func(*talosctrl.MachineIntent)
		wantErr error
	}{
		{name: "older than 1.12", mutate: func(i *talosctrl.MachineIntent) { i.OSVersion = "v1.11.5" }, wantErr: talosctrl.ErrUnsupportedVersion},
		{name: "newer than the renderer", mutate: func(i *talosctrl.MachineIntent) { i.OSVersion = "v1.15.0" }, wantErr: talosctrl.ErrUnsupportedVersion},
		{name: "not a version", mutate: func(i *talosctrl.MachineIntent) { i.OSVersion = "latest" }, wantErr: talosctrl.ErrUnsupportedVersion},
		{name: "patch does not parse", mutate: func(i *talosctrl.MachineIntent) {
			i.Patches = []talosv1alpha3.VersionedPatch{{OSVersions: allVersions, Patch: "machine: [unclosed"}}
		}, wantErr: talosctrl.ErrInvalidConfig},
		{name: "patch does not apply", mutate: func(i *talosctrl.MachineIntent) {
			i.Patches = []talosv1alpha3.VersionedPatch{{OSVersions: allVersions, Patch: "machine:\n  type: [1]\n"}}
		}, wantErr: talosctrl.ErrInvalidConfig},
		{name: "patch makes the config invalid", mutate: func(i *talosctrl.MachineIntent) {
			i.Patches = []talosv1alpha3.VersionedPatch{{OSVersions: allVersions, Patch: "apiVersion: v1alpha1\nkind: LinkConfig\nname: net0\naddresses:\n  - address: 0.0.0.0/24\n"}}
		}, wantErr: talosctrl.ErrInvalidConfig},
		{name: "bad version constraint", mutate: func(i *talosctrl.MachineIntent) {
			i.Patches = []talosv1alpha3.VersionedPatch{{OSVersions: "soon", Patch: "machine: {}\n"}}
		}, wantErr: talosctrl.ErrInvalidConfig},
		{name: "two taints with one key", mutate: func(i *talosctrl.MachineIntent) {
			i.NodeTaints = []corev1.Taint{{Key: "k", Effect: corev1.TaintEffectNoSchedule}, {Key: "k", Effect: corev1.TaintEffectNoExecute}}
		}, wantErr: talosctrl.ErrInvalidConfig},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			intent := testIntent("v1.13.0")
			tc.mutate(&intent)
			_, err := (&Client{}).Render(bundle, intent)
			var rejected *outcome.RejectedError
			if !errors.As(err, &rejected) || !errors.Is(err, tc.wantErr) {
				t.Fatalf("Render error = %v, want a RejectedError wrapping %v", err, tc.wantErr)
			}
		})
	}
}

func TestRenderBadBundle(t *testing.T) {
	t.Parallel()
	_, err := (&Client{}).Render([]byte("certs: [nope"), testIntent("v1.13.0"))
	var rejected *outcome.RejectedError
	if err == nil || errors.As(err, &rejected) {
		t.Fatalf("Render error = %v, want a plain error", err)
	}
}
