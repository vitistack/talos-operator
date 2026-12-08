package talosconfigservice

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/siderolabs/talos/pkg/machinery/config"
	"github.com/siderolabs/talos/pkg/machinery/config/configloader"
	"github.com/siderolabs/talos/pkg/machinery/config/types/k8s"
)

// nodeConfigFormat says where a machine config keeps its Kubernetes node
// settings. Talos v1.14 moved them out of v1alpha1 into separate documents and
// rejects patches that set them in both places, so every node patch must
// target the format the template was generated with.
type nodeConfigFormat int

const (
	// formatV1Alpha1 keeps node settings under machine.* (Talos v1.13 and older contracts).
	formatV1Alpha1 nodeConfigFormat = iota
	// formatMultiDoc keeps node settings in KubeNodeConfig and KubeletConfig documents.
	formatMultiDoc
)

// detectNodeConfigFormat inspects the config itself rather than the operator's
// Talos version, because clusters created before an upgrade keep their format.
func detectNodeConfigFormat(cfgYAML []byte) (nodeConfigFormat, error) {
	provider, err := configloader.NewFromBytes(cfgYAML)
	if err != nil {
		return formatV1Alpha1, fmt.Errorf("loading machine config: %w", err)
	}
	for _, doc := range provider.Documents() {
		if doc.Kind() == k8s.KubeNodeConfig {
			return formatMultiDoc, nil
		}
	}
	return formatV1Alpha1, nil
}

// keepConfigFormat returns the contract to regenerate a cluster's templates
// with. A cluster created before Talos v1.14 keeps the v1alpha1 format, and its
// v1.13 defaults, rather than switching format and defaults mid-life (workload
// isolation and filesystem trim would otherwise turn on). An empty template
// means there is nothing to keep.
func keepConfigFormat(contract *config.VersionContract, existingTemplate []byte) (*config.VersionContract, error) {
	if len(existingTemplate) == 0 || !contract.Greater(config.TalosVersion1_13) {
		return contract, nil
	}
	format, err := detectNodeConfigFormat(existingTemplate)
	if err != nil {
		return nil, err
	}
	if format == formatV1Alpha1 {
		return config.TalosVersion1_13, nil
	}
	return contract, nil
}

// nodeAnnotationsPatch renders a patch that sets Kubernetes node annotations.
func nodeAnnotationsPatch(format nodeConfigFormat, annotations map[string]string) string {
	if len(annotations) == 0 {
		return ""
	}
	var patch strings.Builder
	indent := "    "
	if format == formatMultiDoc {
		fmt.Fprintf(&patch, "apiVersion: v1alpha1\nkind: %s\nannotations:\n", k8s.KubeNodeConfig)
		indent = "  "
	} else {
		patch.WriteString("machine:\n  nodeAnnotations:\n")
	}
	for _, key := range slices.Sorted(maps.Keys(annotations)) {
		fmt.Fprintf(&patch, "%s%s: %q\n", indent, key, annotations[key])
	}
	return patch.String()
}
