package vitistack

import "context"

// WorkloadClient is what the reconciler needs from the workload cluster's
// Kubernetes API. The kubeconfig is passed per call so one implementation
// serves every cluster.
//
// An unreachable API returns *outcome.RetryError; requests that can never succeed
// return *outcome.RejectedError.
type WorkloadClient interface {
	// Drain cordons the node and evicts its pods through the Eviction API, so
	// PodDisruptionBudgets are respected. It never deletes pods directly and
	// never waits: it reports true once the node is cordoned and has no pods
	// left to evict, and false while evictions are pending or blocked. It marks
	// the nodes it cordons so Uncordon can tell them apart.
	Drain(ctx context.Context, kubeconfig []byte, nodeName string) (bool, error)

	// Uncordon makes a node that Drain cordoned schedulable again and removes
	// the mark. It reports false and changes nothing when the node has no mark,
	// so a node someone else cordoned stays cordoned.
	Uncordon(ctx context.Context, kubeconfig []byte, nodeName string) (bool, error)
}
