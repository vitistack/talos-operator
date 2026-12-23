package main

import (
	"context"
	"fmt"

	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"

	"github.com/vitistack/talos-operator/internal/controller/vitistack"
)

// checkNodes reads every control plane through Talos and the workload API
// with the copied credentials, and returns the Talos version they all run.
// The nodes must run the template's image, so v2's first upgrade keeps their
// platform and extensions.
func (a *adopter) checkNodes(ctx context.Context, ad *adoption) (string, error) {
	var version string
	machineOf := map[string]string{}
	for i := range ad.controlPlanes {
		m := &ad.controlPlanes[i]
		node, err := a.checkNode(ctx, ad, m)
		if err != nil {
			return "", err
		}
		if other, ok := machineOf[node.NodeName]; ok {
			return "", fmt.Errorf("control plane Machines %s and %s are the same node %s", other, m.Name, node.NodeName)
		}
		machineOf[node.NodeName] = m.Name
		if version != "" && node.OSVersion != version {
			return "", fmt.Errorf(
				"the Talos versions differ: Machine %s runs %s, an earlier one %s",
				m.Name,
				node.OSVersion,
				version,
			)
		}
		version = node.OSVersion
	}
	if target := ad.cluster.Spec.OSVersion; target != "" && target != version {
		return "", fmt.Errorf(
			"KubernetesCluster %s has spec.osVersion %q but its control planes run %s; adoption would start an upgrade",
			ad.cluster.Name,
			target,
			version,
		)
	}
	return version, nil
}

func (a *adopter) checkNode(
	ctx context.Context,
	ad *adoption,
	m *vitistackv1alpha3.Machine,
) (vitistack.NodeInfo, error) {
	ip := machineIP(m)
	node, err := a.talos.Node(ctx, ad.credentials.talosconfig, ip)
	if err != nil {
		return node, fmt.Errorf("reading Talos node of Machine %s at %s: %w", m.Name, ip, err)
	}
	switch {
	case node.State != vitistack.NodeStateRunning || node.NodeName == "":
		return node, fmt.Errorf("control plane Machine %s is not running (state %d, node %q)",
			m.Name, node.State, node.NodeName)
	case node.OSVersion == "":
		return node, fmt.Errorf("control plane Machine %s reports no Talos version", m.Name)
	}
	if err := a.checkImage(ctx, ad, m); err != nil {
		return node, err
	}
	exists, err := a.workload.NodeExists(ctx, ad.credentials.kubeconfig, node.NodeName)
	if err != nil {
		return node, fmt.Errorf("reading workload Node %s: %w", node.NodeName, err)
	}
	if !exists {
		return node, fmt.Errorf("the workload cluster has no Node %s for Machine %s", node.NodeName, m.Name)
	}
	return node, nil
}

// checkImage refuses a node that doesn't run the platform and extensions
// the template declares for its Machine class.
func (a *adopter) checkImage(ctx context.Context, ad *adoption, m *vitistackv1alpha3.Machine) error {
	ip := machineIP(m)
	image, err := a.talos.InstalledImage(ctx, ad.credentials.talosconfig, ip)
	if err != nil {
		return fmt.Errorf("reading the image of Machine %s: %w", m.Name, err)
	}
	if image.Platform != ad.template.Image.Platform {
		return fmt.Errorf(
			"control plane Machine %s runs platform %q, the template %q",
			m.Name,
			image.Platform,
			ad.template.Image.Platform,
		)
	}
	extensions := ad.template.InstallerExtensions(m.Spec.ClassName)
	want, err := a.talos.SchematicID(ctx, ad.template.Image.Factory, extensions)
	if err != nil {
		return fmt.Errorf("getting the schematic of %v from %s: %w", extensions, ad.template.Image.Factory, err)
	}
	if image.SchematicID != want {
		return fmt.Errorf(
			"control plane Machine %s runs schematic %q, the template's extensions %v are %q",
			m.Name,
			image.SchematicID,
			extensions,
			want,
		)
	}
	return nil
}
