package talosconfigservice

import (
	"fmt"
	"maps"
	"strings"

	"github.com/siderolabs/talos/pkg/machinery/config/types/k8s"
	"github.com/vitistack/common/pkg/loggers/vlog"
	vitistackv1alpha1 "github.com/vitistack/common/pkg/v1alpha1"
	corev1 "k8s.io/api/core/v1"
)

const controlPlaneRole = "control-plane"

// DesiredNodeLabelsAndTaints returns the labels and taints declared in the
// KubernetesCluster topology for the machine's role (control plane) or nodepool.
func DesiredNodeLabelsAndTaints(cluster *vitistackv1alpha1.KubernetesCluster, m *vitistackv1alpha1.Machine) (map[string]string, []corev1.Taint) {
	if m.Labels[vitistackv1alpha1.NodeRoleAnnotation] == controlPlaneRole {
		return maps.Clone(cluster.Spec.Topology.ControlPlane.Metadata.Labels), nil
	}

	poolName := m.Annotations[vitistackv1alpha1.NodePoolAnnotation]
	for i := range cluster.Spec.Topology.Workers.NodePools {
		np := &cluster.Spec.Topology.Workers.NodePools[i]
		if np.Name != poolName {
			continue
		}
		taints := make([]corev1.Taint, 0, len(np.Taint))
		for _, t := range np.Taint {
			effect := corev1.TaintEffect(t.Effect)
			switch effect {
			case corev1.TaintEffectNoSchedule, corev1.TaintEffectPreferNoSchedule, corev1.TaintEffectNoExecute:
				taints = append(taints, corev1.Taint{Key: t.Key, Value: t.Value, Effect: effect})
			default:
				vlog.Warn(fmt.Sprintf("Ignoring taint %q on nodepool %q: invalid effect %q", t.Key, np.Name, t.Effect))
			}
		}
		return maps.Clone(np.Metadata.Labels), taints
	}
	return nil, nil
}

// buildRegisterWithTaintsPatch registers taints when the kubelet first creates the
// Node, so no pod can schedule before the reconciler runs. Kubelet does not own them
// afterwards, which leaves day-2 changes to the operator's reconciler. That is why
// multi-doc configs use KubeletConfig rather than KubeNodeConfig taints, which
// Talos keeps enforcing.
func buildRegisterWithTaintsPatch(format nodeConfigFormat, taints []corev1.Taint) string {
	if len(taints) == 0 {
		return ""
	}
	var patch strings.Builder
	indent := "        "
	if format == formatMultiDoc {
		fmt.Fprintf(&patch, "apiVersion: v1alpha1\nkind: %s\nconfig:\n  registerWithTaints:\n", k8s.KubeletConfig)
		indent = "    "
	} else {
		patch.WriteString("machine:\n  kubelet:\n    extraConfig:\n      registerWithTaints:\n")
	}
	for _, t := range taints {
		fmt.Fprintf(&patch, "%s- key: %q\n%s  value: %q\n%s  effect: %s\n", indent, t.Key, indent, t.Value, indent, t.Effect)
	}
	return patch.String()
}
