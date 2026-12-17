package vitistack

import (
	"cmp"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"

	"github.com/go-logr/logr"
	vitistackv1alpha1 "github.com/vitistack/common/pkg/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	reasonReplacingWorker     = "ReplacingWorker"
	reasonWaitingForSurgeNode = "WaitingForSurgeNode"
	reasonDeletingMachine     = "DeletingMachine"
	reasonUnlistedNodePool    = "UnlistedNodePool"
)

// Machine annotations the surge Machine sets or clones (ADR 0013).
// TODO: move these keys to vitistack/common next to NodePoolAnnotation so
// providers and operators share one definition.
const (
	// replacesAnnotation on a surge Machine names the worker Machine it replaces.
	replacesAnnotation       = "vitistack.io/replaces"
	bootSourceAnnotation     = "kubevirt.io/boot-source"
	bootSourceTypeAnnotation = "kubevirt.io/boot-source-type"
	kubevirtConfigAnnotation = "vitistack.io/kubevirt-config"
)

// maxMachineName is the longest Machine name kubevirt-operator keeps whole as
// a NetworkConfiguration name.
const maxMachineName = 32

// ensureWorkerOSVersion replaces the workers that do not run targetVersion, one at a
// time: pools in spec order, oldest Machine first (ADR 0014). Every worker must
// be running and ready before one is replaced; an unreachable worker blocks.
// It reports done when every worker runs targetVersion.
func (r *KubernetesClusterReconciler) ensureWorkerOSVersion(ctx context.Context, kubernetesCluster *vitistackv1alpha1.KubernetesCluster, statusPatch *kcStatusPatch, talosconfig []byte, targetVersion string) (bool, ctrl.Result, error) {
	log := logr.FromContextAsSlogLogger(ctx)

	var machines vitistackv1alpha1.MachineList
	if err := r.List(ctx, &machines, client.InNamespace(kubernetesCluster.Namespace), client.MatchingLabels{
		vitistackv1alpha1.ClusterIdAnnotation: kubernetesCluster.Spec.Cluster.ClusterId,
		vitistackv1alpha1.NodeRoleAnnotation:  workerRole,
	}); err != nil {
		return false, ctrl.Result{}, &stepError{
			Message: "Could not list worker machines",
			Err:     fmt.Errorf("listing worker machines: %w", err),
		}
	}

	// Finish the replacement in flight before looking for the next one.
	if surge, old := replacement(machines.Items); surge != nil {
		switch {
		case !surge.DeletionTimestamp.IsZero():
			statusPatch.SetCondition(upgradingCondition(reasonDeletingMachine, "Waiting for worker machine "+surge.Name+" to be deleted"))
		case surge.Status.Phase == vitistackv1alpha1.MachinePhaseFailed:
			msg := "Worker machine " + surge.Name + " that replaces " + old.Name + " failed"
			if surge.Status.FailureReason != nil {
				msg += " (" + *surge.Status.FailureReason + ")"
			}
			statusPatch.SetCondition(upgradingCondition(reasonWaitingForSurgeNode, msg+"; waiting for it to recover"))
		default:
			statusPatch.SetCondition(upgradingCondition(reasonWaitingForSurgeNode, "Waiting for worker machine "+surge.Name+" to replace "+old.Name))
		}
		return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
	}

	// A worker on its way out is never replaced again.
	workers := slices.DeleteFunc(machines.Items, func(m vitistackv1alpha1.Machine) bool {
		return !m.DeletionTimestamp.IsZero()
	})

	// Removing a pool is scaling, which v1 still owns; replacing its workers
	// would keep the pool alive.
	pools := kubernetesCluster.Spec.Topology.Workers.NodePools
	for _, m := range workers {
		pool := m.Annotations[vitistackv1alpha1.NodePoolAnnotation]
		if !slices.ContainsFunc(pools, func(p vitistackv1alpha1.KubernetesClusterNodePool) bool { return p.Name == pool }) {
			statusPatch.SetCondition(upgradingCondition(reasonUnlistedNodePool, "Worker machine "+m.Name+" is in node pool \""+pool+"\", which the spec does not list"))
			return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
		}
	}

	sortWorkers(workers, pools)

	// we require the whole node pool to be running and ready before upgrading another node.
	var outdated *vitistackv1alpha1.Machine
	for i := range workers {
		m := &workers[i]
		ip := machineIP(m)
		if ip == "" {
			statusPatch.SetCondition(upgradingCondition(reasonWaitingForNodes, "Waiting for worker machine "+m.Name+" to get an IP address"))
			return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
		}
		info, err := r.Talos.Node(ctx, talosconfig, ip)
		if err != nil {
			return false, ctrl.Result{}, &stepError{
				Reason:  reasonNodeUnreachable,
				Message: "Could not read the state of worker node " + m.Name,
				Err:     fmt.Errorf("reading talos node %s: %w", m.Name, err),
			}
		}
		if info.State != NodeStateRunning || !info.Ready {
			statusPatch.SetCondition(upgradingCondition(reasonWaitingForNodes, "Waiting for worker node "+m.Name+" to be running and ready"))
			return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
		}
		if outdated == nil && info.OSVersion != targetVersion {
			outdated = m
		}
	}

	// success, no more workers to upgrade
	if outdated == nil {
		return true, ctrl.Result{}, nil
	}

	name, err := newWorkerNodeName(kubernetesCluster.Spec.Cluster.ClusterId, outdated.Annotations[vitistackv1alpha1.NodePoolAnnotation], r.Rand)
	if err != nil {
		return false, ctrl.Result{}, &stepError{
			Message: "Could not name the machine that replaces worker machine " + outdated.Name,
			Err:     fmt.Errorf("naming surge machine for %s: %w", outdated.Name, err),
		}
	}

	sm := surgeMachine(kubernetesCluster, outdated, name)
	if err := r.Create(ctx, sm); err != nil {
		return false, ctrl.Result{}, &stepError{
			Message: "Could not create the machine that replaces worker machine " + outdated.Name,
			Err:     fmt.Errorf("creating surge machine %s for %s: %w", name, outdated.Name, err),
		}
	}
	log.Info("Created Machine", "machine", name, "replaces", outdated.Name)
	if dropped := droppedSizing(outdated); len(dropped) > 0 {
		log.Warn("Created Machine without the sizing of the Machine it replaces", "machine", name, "replaces", outdated.Name, "machineClass", outdated.Spec.MachineClass, "dropped", dropped)
	}
	statusPatch.SetCondition(upgradingCondition(reasonReplacingWorker, "Created worker machine "+name+" to replace "+outdated.Name+" with one running OS version "+targetVersion))
	return false, ctrl.Result{RequeueAfter: requeueUpgradeWait}, nil
}

// replacement returns the first surge Machine whose replaced worker still
// exists and is not being deleted, and that worker (ADR 0017). It returns nils
// when no replacement is in flight.
func replacement(machines []vitistackv1alpha1.Machine) (surge, old *vitistackv1alpha1.Machine) {
	for i := range machines {
		name, ok := machines[i].Annotations[replacesAnnotation]
		if !ok {
			continue
		}
		j := slices.IndexFunc(machines, func(m vitistackv1alpha1.Machine) bool { return m.Name == name })
		if j >= 0 && machines[j].DeletionTimestamp.IsZero() {
			return &machines[i], &machines[j]
		}
	}
	return nil, nil
}

// newWorkerNodeName names a surge Machine <clusterID>-<pool>-<4 hex>. It cuts the
// front part, never the random suffix, so the name fits maxMachineName.
func newWorkerNodeName(clusterID, pool string, random io.Reader) (string, error) {
	var b [2]byte
	if _, err := io.ReadFull(random, b[:]); err != nil {
		return "", fmt.Errorf("reading random name suffix: %w", err)
	}
	suffix := "-" + hex.EncodeToString(b[:])
	prefix := clusterID
	if pool != "" {
		prefix += "-" + pool
	}
	prefix = prefix[:min(len(prefix), maxMachineName-len(suffix))]
	return strings.TrimRight(prefix, "-") + suffix, nil
}

// surgeMachine returns a Machine named name that replaces the worker old,
// owned by cluster. It copies only the allowlisted metadata and spec of old
// (ADR 0013), so provider state such as network data and IPs is not shared.
func surgeMachine(cluster *vitistackv1alpha1.KubernetesCluster, old *vitistackv1alpha1.Machine, name string) *vitistackv1alpha1.Machine {
	m := &vitistackv1alpha1.Machine{
		Name:      name,
		Namespace: old.Namespace,
		OwnerReferences: []metav1.OwnerReference{
			*metav1.NewControllerRef(cluster, vitistackv1alpha1.GroupVersion.WithKind("KubernetesCluster")),
		},
		Labels: pick(old.Labels,
			vitistackv1alpha1.ClusterIdAnnotation,
			vitistackv1alpha1.NodeRoleAnnotation,
		),
		Annotations: pick(old.Annotations,
			vitistackv1alpha1.NodePoolAnnotation,
			bootSourceAnnotation,
			bootSourceTypeAnnotation,
			kubevirtConfigAnnotation,
		),
		Spec: vitistackv1alpha1.MachineSpec{
			MachineClass: old.Spec.MachineClass,
			Provider:     old.Spec.Provider,
			Disks:        slices.Clone(old.Spec.Disks),
			OS:           old.Spec.OS,
			Network:      vitistackv1alpha1.MachineNetwork{NetworkNamespaceName: old.Spec.Network.NetworkNamespaceName},
			Tags:         maps.Clone(old.Spec.Tags),
		},
	}
	m.Annotations[replacesAnnotation] = old.Name
	if old.Spec.CloudInit != nil {
		// Network data would give the new machine the old one's static IP.
		ci := *old.Spec.CloudInit
		ci.NetworkData = ""
		ci.NetworkDataBase64 = ""
		ci.NetworkDataSecretRef = nil
		ci.NetworkDataConfigMapRef = nil
		m.Spec.CloudInit = &ci
	}
	return m
}

// pick returns the entries of src under keys. The result is never nil.
func pick(src map[string]string, keys ...string) map[string]string {
	dst := make(map[string]string, len(keys))
	for _, k := range keys {
		if v, ok := src[k]; ok {
			dst[k] = v
		}
	}
	return dst
}

// sortWorkers puts workers in replacement order: node pools in spec order,
// oldest Machine first within a pool. Every worker must be in one of pools.
func sortWorkers(workers []vitistackv1alpha1.Machine, pools []vitistackv1alpha1.KubernetesClusterNodePool) {
	poolIndex := make(map[string]int, len(pools))
	for i, p := range pools {
		poolIndex[p.Name] = i
	}
	slices.SortFunc(workers, func(a, b vitistackv1alpha1.Machine) int {
		// first, order by nodepool
		poolA := poolIndex[a.Annotations[vitistackv1alpha1.NodePoolAnnotation]]
		poolB := poolIndex[b.Annotations[vitistackv1alpha1.NodePoolAnnotation]]
		if poolA != poolB {
			return cmp.Compare(poolA, poolB)
		}
		// if same nodepool, order by created timestamp
		if c := a.CreationTimestamp.Compare(b.CreationTimestamp.Time); c != 0 {
			return c
		}
		// if same nodepool and same creation time (granularity is 1 sec), order by name,
		// so we get the same order every time.
		return strings.Compare(a.Name, b.Name)
	})
}

// droppedSizing names the sizing fields set on old that surgeMachine does not
// copy; the surge Machine is sized by its MachineClass alone (ADR 0017).
func droppedSizing(old *vitistackv1alpha1.Machine) []string {
	var dropped []string
	if old.Spec.MachineType != "" {
		dropped = append(dropped, "machineType")
	}
	if old.Spec.CPU != (vitistackv1alpha1.MachineCPU{}) {
		dropped = append(dropped, "cpu")
	}
	if old.Spec.Memory != 0 {
		dropped = append(dropped, "memory")
	}
	return dropped
}
