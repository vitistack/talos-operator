package talos

import (
	"net"
	"net/netip"

	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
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
func machineIntent(config *talosv1alpha3.TalosConfig, in renderInputs) MachineIntent {
	hw := in.machine.Status.Hardware
	tmpl := config.Spec.Template
	return MachineIntent{
		ClusterName:       config.Spec.ClusterName,
		Endpoint:          in.endpoint,
		KubernetesVersion: config.Spec.Version,
		OSVersion:         config.Spec.OSVersion,
		InstallDisk:       hw.Disks[0].Path,
		Hostname:          in.machine.Name,
		Link:              linkIntent(tmpl.Network.Links, in.mac, in.address),
		Nameservers:       tmpl.Network.Nameservers,
		TimeServers:       tmpl.Network.TimeServers,
		HostDNS:           tmpl.Network.HostDNS,
		KubeletExtraArgs:  tmpl.Kubelet.ExtraArgs,
		KernelModules:     tmpl.MachineClasses[in.machine.Spec.ClassName].KernelModules,
		NodeLabels:        config.Spec.Labels,
		NodeTaints:        config.Spec.Taints,
		NodeAnnotations:   nodeAnnotations(config.Spec.ClusterName, in.machine),
		Discovery:         in.discovery,
		Patches:           tmpl.Patches,
	}
}

// linkIntent is the Machine's one link: the template's link (the CRD allows
// at most one), or net0 when the template declares none.
func linkIntent(links []talosv1alpha3.Link, mac net.HardwareAddr, addr machineAddress) LinkIntent {
	link := LinkIntent{Alias: defaultLinkAlias, MAC: mac, Address: addr.address, Gateway: addr.gateway}
	if len(links) > 0 {
		link.Alias, link.MTU = links[0].Alias, links[0].MTU
	}
	return link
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

// nodeAnnotations are the annotations a worker's Node carries: its cluster,
// Machine, machine class and, if the Machine has one, pool.
func nodeAnnotations(cluster string, machine *vitistackv1alpha3.Machine) map[string]string {
	annotations := map[string]string{
		vitistackv1alpha3.NodeClusterNameAnnotation:  cluster,
		vitistackv1alpha3.NodeMachineAnnotation:      machine.Name,
		vitistackv1alpha3.NodeMachineClassAnnotation: machine.Spec.ClassName,
	}
	if pool := machine.Labels[vitistackv1alpha3.PoolLabel]; pool != "" {
		annotations[vitistackv1alpha3.NodePoolAnnotation] = pool
	}
	return annotations
}
