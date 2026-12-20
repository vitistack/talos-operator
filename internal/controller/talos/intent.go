package talos

import (
	"fmt"
	"net"
	"net/netip"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
	"github.com/vitistack/talos-operator/internal/controller/outcome"
)

// defaultLinkAlias names the primary link when the template declares none.
const defaultLinkAlias = "net0"

// machineAddress is a Machine's static IPv4 address and optional gateway.
type machineAddress struct {
	address netip.Prefix
	gateway netip.Addr
}

// machineIntent is what goes into the worker's config, from the TalosConfig's
// own spec and the observed inputs. InstallImage is set later, from the image
// factory's answer.
func machineIntent(config *talosv1alpha3.TalosConfig, in renderInputs) (MachineIntent, error) {
	hw := in.machine.Status.Hardware
	mac, err := net.ParseMAC(hw.Interfaces[0].MAC)
	if err != nil {
		return MachineIntent{}, fmt.Errorf("parsing MAC of machine %s: %w", in.machine.Name, err)
	}
	link, err := linkIntent(config.Spec.Template.Network.Links, mac, in.address)
	if err != nil {
		return MachineIntent{}, err
	}
	tmpl := config.Spec.Template
	return MachineIntent{
		ClusterName:       config.Spec.ClusterName,
		Endpoint:          in.endpoint,
		KubernetesVersion: config.Spec.Version,
		OSVersion:         config.Spec.OSVersion,
		InstallDisk:       hw.Disks[0].Path,
		Hostname:          in.machine.Name,
		Link:              link,
		Nameservers:       tmpl.Network.Nameservers,
		TimeServers:       tmpl.Network.TimeServers,
		HostDNS:           tmpl.Network.HostDNS,
		KubeletExtraArgs:  tmpl.Kubelet.ExtraArgs,
		KernelModules:     tmpl.MachineClasses[in.machine.Spec.ClassName].KernelModules,
		NodeLabels:        config.Spec.Labels,
		NodeTaints:        config.Spec.Taints,
		Discovery:         in.discovery,
		Patches:           tmpl.Patches,
	}, nil
}

// linkIntent is the Machine's one link: the template's link, or net0 when the
// template declares none. More than one link is rejected; only the primary
// interface has an address.
func linkIntent(links []talosv1alpha3.Link, mac net.HardwareAddr, addr machineAddress) (LinkIntent, error) {
	link := LinkIntent{Alias: defaultLinkAlias, MAC: mac, Address: addr.address, Gateway: addr.gateway}
	switch len(links) {
	case 0:
		return link, nil
	case 1:
		link.Alias, link.MTU = links[0].Alias, links[0].MTU
		return link, nil
	}
	return LinkIntent{}, &outcome.RejectedError{
		Message: fmt.Sprintf("The template declares %d links; only one is supported", len(links)),
		Err:     ErrInvalidConfig,
	}
}

// installerExtensions are the template's image extensions followed by those
// of the Machine's class.
func installerExtensions(config *talosv1alpha3.TalosConfig, className string) []string {
	tmpl := config.Spec.Template
	exts := make([]string, 0, len(tmpl.Image.Extensions)+len(tmpl.MachineClasses[className].Extensions))
	exts = append(exts, tmpl.Image.Extensions...)
	return append(exts, tmpl.MachineClasses[className].Extensions...)
}

// installerImage is the image factory's installer for the platform and
// schematic at the OS version.
func installerImage(image talosv1alpha3.InstallerImage, schematicID, osVersion string) string {
	return image.Factory + "/" + image.Platform + "-installer/" + schematicID + ":" + osVersion
}
