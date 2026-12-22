package vitistack

import "context"

// TalosUpgrader is what the reconciler needs from Talos to roll a cluster to a
// new Talos version. Credentials and node IPs are passed per call so one
// implementation serves every cluster.
//
// Unreachable nodes (e.g. rebooting) return *outcome.RetryError; requests Talos
// refuses for good return *outcome.RejectedError.
type TalosUpgrader interface {
	// Node reports the node's lifecycle state, Talos version, and readiness.
	Node(ctx context.Context, talosconfig []byte, nodeIP string) (NodeInfo, error)

	// Upgrade installs the installer image imageRef into the node's inactive
	// boot slot and returns when the installer has finished. The node keeps
	// running the old version until Reboot. Talos neither checks etcd health
	// nor drains the node: the caller does.
	Upgrade(ctx context.Context, talosconfig []byte, nodeIP, imageRef string) error

	// Reboot asks the node to reboot and returns once Talos has accepted it;
	// progress is observed through Node.
	Reboot(ctx context.Context, talosconfig []byte, nodeIP string) error

	// ForfeitEtcdLeadership moves etcd leadership away from the node if it
	// leads, so its reboot does not force an election. It returns nil when the
	// node is not the leader or is the only member.
	ForfeitEtcdLeadership(ctx context.Context, talosconfig []byte, nodeIP string) error

	// EtcdHealth reports the etcd cluster's members and alarms as the node
	// sees them.
	EtcdHealth(ctx context.Context, talosconfig []byte, nodeIP string) (EtcdHealth, error)

	// CheckUpgrade returns *outcome.RejectedError when Talos does not support
	// moving a node from nodeVersion to targetVersion, or targetVersion does
	// not support kubernetesVersion. An empty kubernetesVersion is not
	// checked. It asks no node.
	CheckUpgrade(nodeVersion, targetVersion, kubernetesVersion string) error
}

// ImageFactory resolves the schematic of a Talos installer image.
type ImageFactory interface {
	// SchematicID returns the ID the image factory at factory gives the
	// schematic with extensions.
	SchematicID(ctx context.Context, factory string, extensions []string) (string, error)
}

// NodeInfo is the observed state of one Talos node.
type NodeInfo struct {
	State NodeState
	// NodeName is the node's hostname, which Talos registers as its
	// Kubernetes Node name.
	NodeName string
	// BootID changes every time the node boots.
	BootID string
	// OSVersion is the running OS version, normalised by the implementation,
	// e.g. "v1.14.7".
	OSVersion string
	// Ready is true when all Talos services are healthy, etcd included on
	// control planes.
	Ready bool
}

// EtcdHealth is the etcd cluster as one control plane node sees it.
type EtcdHealth struct {
	Members []EtcdMember
	// Alarms are active etcd alarms, e.g. "NOSPACE"; empty when there are none.
	Alarms []string
}

// EtcdMember is one member of the etcd cluster.
type EtcdMember struct {
	// Hostname is the member's name, which Talos sets to the node's hostname.
	Hostname string
	// Learner is true until the member is promoted to a voting member.
	Learner bool
}

// NodeState is the lifecycle stage of a Talos node.
type NodeState int

// Node states. NodeStateUnknown is the zero value.
const (
	NodeStateUnknown NodeState = iota
	NodeStateMaintenance
	NodeStateBooting
	NodeStateRunning
	NodeStateUpgrading
	NodeStateRebooting
)
