package talos

import (
	"errors"
	"fmt"
	"net/netip"

	"github.com/siderolabs/talos/pkg/machinery/cel"
	"github.com/siderolabs/talos/pkg/machinery/cel/celenv"
	"github.com/siderolabs/talos/pkg/machinery/config"
	cfgdoc "github.com/siderolabs/talos/pkg/machinery/config/config"
	"github.com/siderolabs/talos/pkg/machinery/config/types/k8s"
	"github.com/siderolabs/talos/pkg/machinery/config/types/meta"
	"github.com/siderolabs/talos/pkg/machinery/config/types/network"
	"github.com/siderolabs/talos/pkg/machinery/config/types/runtime"
	"github.com/siderolabs/talos/pkg/machinery/config/types/v1alpha1"
	"github.com/siderolabs/talos/pkg/machinery/nethelpers"
	corev1 "k8s.io/api/core/v1"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
	talosctrl "github.com/vitistack/talos-operator/internal/controller/talos"
)

// generatedDocs are the generated documents the intent changes. Documents
// a contract doesn't generate are nil.
type generatedDocs struct {
	machine  *v1alpha1.Config
	resolver *network.ResolverConfigV1Alpha1
	node     *k8s.KubeNodeConfigV1Alpha1
	kubelet  *k8s.KubeletConfigV1Alpha1
	// others are the documents kept as generated.
	others []cfgdoc.Document
}

// splitGenerated sorts the generated documents into the ones the intent
// changes and the rest. The generated HostnameConfig is dropped: the intent
// replaces it.
func splitGenerated(docs []cfgdoc.Document) generatedDocs {
	var g generatedDocs
	for _, doc := range docs {
		switch d := doc.(type) {
		case *v1alpha1.Config:
			g.machine = d
		case *network.ResolverConfigV1Alpha1:
			g.resolver = d
		case *k8s.KubeNodeConfigV1Alpha1:
			g.node = d
		case *k8s.KubeletConfigV1Alpha1:
			g.kubelet = d
		case *network.HostnameConfigV1Alpha1:
		default:
			g.others = append(g.others, doc)
		}
	}
	return g
}

// withIntent adds the Machine's intent to the generated documents, each
// setting where the contract keeps it: Talos 1.14 moved Kubernetes, host DNS
// and kernel module settings from the v1alpha1 document to their own kinds.
func withIntent(docs []cfgdoc.Document, contract *config.VersionContract, intent talosctrl.MachineIntent) ([]cfgdoc.Document, error) {
	g := splitGenerated(docs)
	if g.machine == nil || g.machine.MachineConfig == nil {
		return nil, errors.New("generated config has no machine section")
	}
	links, err := networkDocs(intent)
	if err != nil {
		return nil, err
	}
	if err := setNameservers(&g, intent.Nameservers); err != nil {
		return nil, err
	}
	setHostDNS(&g, contract, intent.HostDNS)
	if err := setKubernetes(g, contract, intent); err != nil {
		return nil, err
	}
	modules := setKernelModules(g, contract, intent.KernelModules)

	out := []cfgdoc.Document{g.machine}
	if g.node != nil {
		out = append(out, g.node)
	}
	if g.kubelet != nil {
		out = append(out, g.kubelet)
	}
	if g.resolver != nil {
		out = append(out, g.resolver)
	}
	out = append(out, g.others...)
	out = append(out, links...)
	return append(out, modules...), nil
}

// networkDocs names the Machine's link by MAC and gives it its hostname,
// static address, default route, and time servers.
func networkDocs(intent talosctrl.MachineIntent) ([]cfgdoc.Document, error) {
	link := intent.Link
	selector, err := cel.ParseBooleanExpression(fmt.Sprintf("mac(link.permanent_addr) == %q", link.MAC.String()), celenv.LinkLocator())
	if err != nil {
		return nil, fmt.Errorf("building link selector for %s: %w", link.MAC, err)
	}
	hostname := network.NewHostnameConfigV1Alpha1()
	hostname.ConfigAuto = new(nethelpers.AutoHostnameKindOff)
	hostname.ConfigHostname = intent.Hostname

	alias := network.NewLinkAliasConfigV1Alpha1(link.Alias)
	alias.Selector.Match = selector

	linkConfig := network.NewLinkConfigV1Alpha1(link.Alias)
	linkConfig.LinkMTU = uint32(max(link.MTU, 0))
	linkConfig.LinkAddresses = []network.AddressConfig{{AddressAddress: link.Address}}
	if link.Gateway.IsValid() {
		linkConfig.LinkRoutes = []network.RouteConfig{{RouteGateway: meta.Addr{Addr: link.Gateway}}}
	}

	docs := []cfgdoc.Document{hostname, alias, linkConfig}
	if len(intent.TimeServers) > 0 {
		timeSync := network.NewTimeSyncConfigV1Alpha1()
		timeSync.TimeNTP = &network.NTPConfig{Servers: intent.TimeServers}
		docs = append(docs, timeSync)
	}
	return docs, nil
}

// setNameservers puts the nameservers in the ResolverConfig, adding one when
// the contract didn't generate it.
func setNameservers(g *generatedDocs, nameservers []string) error {
	if len(nameservers) == 0 {
		return nil
	}
	resolvers := make([]network.NameserverConfig, 0, len(nameservers))
	for _, ns := range nameservers {
		addr, err := netip.ParseAddr(ns)
		if err != nil {
			return rejectConfig("Nameserver "+ns+" is not an IP address", err)
		}
		resolvers = append(resolvers, network.NameserverConfig{Address: meta.Addr{Addr: addr}})
	}
	if g.resolver == nil {
		g.resolver = network.NewResolverConfigV1Alpha1()
	}
	g.resolver.ResolverNameservers = resolvers
	return nil
}

// setHostDNS sets host DNS where the contract keeps it; nil keeps the
// generated default.
func setHostDNS(g *generatedDocs, contract *config.VersionContract, hostDNS *talosv1alpha3.HostDNS) {
	if hostDNS == nil {
		return
	}
	if contract.HostDNSMultidocConfig() {
		if g.resolver == nil {
			g.resolver = network.NewResolverConfigV1Alpha1()
		}
		g.resolver.ResolverHostDNS = network.HostDNSConfig{
			HostDNSEnabled:              new(hostDNS.Enabled),
			HostDNSForwardKubeDNSToHost: new(hostDNS.ForwardKubeDNSToHost),
		}
		return
	}
	setV1Alpha1HostDNS(g.machine.MachineConfig, hostDNS)
}

// setV1Alpha1HostDNS sets host DNS in the v1alpha1 document, where Talos
// before 1.14 reads it.
//
//nolint:staticcheck // Deprecated in 1.14, the only place for 1.12 and 1.13.
func setV1Alpha1HostDNS(machine *v1alpha1.MachineConfig, hostDNS *talosv1alpha3.HostDNS) {
	if machine.MachineFeatures == nil {
		machine.MachineFeatures = &v1alpha1.FeaturesConfig{}
	}
	machine.MachineFeatures.HostDNSSupport = &v1alpha1.HostDNSConfig{
		HostDNSConfigEnabled:        new(hostDNS.Enabled),
		HostDNSForwardKubeDNSToHost: new(hostDNS.ForwardKubeDNSToHost),
	}
}

// setKubernetes sets node labels, annotations, taints, and kubelet arguments
// where the contract keeps them.
func setKubernetes(g generatedDocs, contract *config.VersionContract, intent talosctrl.MachineIntent) error {
	taints, err := nodeTaints(intent.NodeTaints)
	if err != nil {
		return err
	}
	args := kubeletArgs(intent.KubeletExtraArgs)
	if !contract.MultidocKubernetesConfigSupported() {
		setV1Alpha1Kubernetes(g.machine.MachineConfig, intent, taints, args)
		return nil
	}
	if g.node == nil || g.kubelet == nil {
		return fmt.Errorf("generated config for contract %s has no KubeNodeConfig or KubeletConfig", contract)
	}
	g.node.LabelsConfig = intent.NodeLabels
	g.node.AnnotationsConfig = intent.NodeAnnotations
	g.node.TaintsConfig = taints
	g.kubelet.KubeletArgs = args
	return nil
}

// nodeTaints converts taints to Talos' key: value:effect map. Two taints
// with one key can't be expressed and are rejected.
func nodeTaints(taints []corev1.Taint) (map[string]string, error) {
	if len(taints) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(taints))
	for _, taint := range taints {
		if _, ok := out[taint.Key]; ok {
			return nil, rejectConfig("Two node taints have the key "+taint.Key, errors.New("duplicate taint key"))
		}
		value := string(taint.Effect)
		if taint.Value != "" {
			value = taint.Value + ":" + value
		}
		out[taint.Key] = value
	}
	return out, nil
}

// setV1Alpha1Kubernetes sets the intent's node labels and annotations, the
// taints, and the kubelet arguments in the v1alpha1 document, where Talos
// before 1.14 reads them.
//
//nolint:staticcheck // Deprecated in 1.14, the only place for 1.12 and 1.13.
func setV1Alpha1Kubernetes(machine *v1alpha1.MachineConfig, intent talosctrl.MachineIntent, taints map[string]string, args meta.Args) {
	machine.MachineNodeLabels = intent.NodeLabels
	machine.MachineNodeAnnotations = intent.NodeAnnotations
	machine.MachineNodeTaints = taints
	if args == nil {
		return
	}
	if machine.MachineKubelet == nil {
		machine.MachineKubelet = &v1alpha1.KubeletConfig{}
	}
	machine.MachineKubelet.KubeletExtraArgs = args
}

// kubeletArgs converts extra kubelet arguments to Talos' form.
func kubeletArgs(extraArgs map[string]string) meta.Args {
	if len(extraArgs) == 0 {
		return nil
	}
	args := make(meta.Args, len(extraArgs))
	for k, v := range extraArgs {
		args[k] = meta.NewArgValue(v, nil)
	}
	return args
}

// setKernelModules loads the modules: as KernelModuleConfig documents, which
// it returns, or in the v1alpha1 document before the contract supports them.
func setKernelModules(g generatedDocs, contract *config.VersionContract, modules []string) []cfgdoc.Document {
	if len(modules) == 0 {
		return nil
	}
	if contract.MultidocKernelModuleConfigSupported() {
		docs := make([]cfgdoc.Document, 0, len(modules))
		for _, name := range modules {
			docs = append(docs, runtime.NewKernelModuleConfigV1Alpha1(name))
		}
		return docs
	}
	setV1Alpha1KernelModules(g.machine.MachineConfig, modules)
	return nil
}

// setV1Alpha1KernelModules loads the modules from the v1alpha1 document,
// where Talos before 1.14 reads them.
//
//nolint:staticcheck // Deprecated in 1.14, the only place for 1.12 and 1.13.
func setV1Alpha1KernelModules(machine *v1alpha1.MachineConfig, modules []string) {
	if machine.MachineKernel == nil {
		machine.MachineKernel = &v1alpha1.KernelConfig{}
	}
	for _, name := range modules {
		machine.MachineKernel.KernelModules = append(machine.MachineKernel.KernelModules, &v1alpha1.KernelModuleConfig{ModuleName: name})
	}
}
