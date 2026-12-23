package main

import (
	"bytes"
	"context"

	"sigs.k8s.io/controller-runtime/pkg/client"

	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
	"github.com/vitistack/talos-operator/internal/controller/vitistack"
	"github.com/vitistack/talos-operator/internal/talos"
)

// What v1 writes (talos-operator origin/main).
const (
	v1ClusterIDLabel   = "vitistack.io/clusterid"
	v1RoleLabel        = "vitistack.io/node-role"
	v1RoleControlPlane = "control-plane"
	v1TalosconfigKey   = "talosconfig"
	v1SecretsBundleKey = "secrets.bundle"
	v1KubeconfigKey    = "kube.config"
)

// What v2 reads. The controller packages keep these unexported;
// TestAdoptedClusterIsManagedByV2 fails when they drift apart.
const (
	managedByAnnotation     = "vitistack.io/managed-by"
	managedByV2             = "talos-operator-v2"
	clusterProviderName     = "talos.vitistack.io/cluster"
	talosSecretsSuffix      = "-talos-secrets"
	talosconfigKey          = "talosconfig"
	secretsBundleKey        = "secrets.yaml"
	kubeconfigSecretSuffix  = "-kubeconfig"
	kubeconfigKey           = "kubeconfig"
	talosConfigKind         = "TalosConfig"
	talosConfigTemplateKind = "TalosConfigTemplate"
)

// talosNodes is what adoption reads from Talos and the image factory.
type talosNodes interface {
	Node(ctx context.Context, talosconfig []byte, nodeIP string) (vitistack.NodeInfo, error)
	InstalledImage(ctx context.Context, talosconfig []byte, nodeIP string) (talos.InstalledImage, error)
	SchematicID(ctx context.Context, factory string, extensions []string) (string, error)
}

// workloadNodes is what adoption reads from the workload cluster.
type workloadNodes interface {
	// NodeExists reports whether the workload cluster has a Node named name.
	NodeExists(ctx context.Context, kubeconfig []byte, name string) (bool, error)
}

// adopter hands v1 clusters to v2.
type adopter struct {
	client   client.Client
	talos    talosNodes
	workload workloadNodes
	// className is the v2 KubernetesClusterClass the cluster gets.
	className string
	// secretPrefix is v1's SECRET_PREFIX.
	secretPrefix string
	// dryRun stops adoption after the dry run of its writes.
	dryRun bool
}

// adoption is what the preflight found: everything the writes need.
type adoption struct {
	cluster     *vitistackv1alpha3.KubernetesCluster
	templateRef vitistackv1alpha3.ObjectReference
	template    talosv1alpha3.TalosConfigTemplateSpec
	credentials credentials
	// osVersion is the Talos version every control plane runs.
	osVersion     string
	controlPlanes []vitistackv1alpha3.Machine
}

// credentials are the cluster's credentials as v1 stored them.
type credentials struct {
	talosconfig   []byte
	secretsBundle []byte
	kubeconfig    []byte
}

func (c credentials) equal(o credentials) bool {
	return bytes.Equal(c.talosconfig, o.talosconfig) &&
		bytes.Equal(c.secretsBundle, o.secretsBundle) &&
		bytes.Equal(c.kubeconfig, o.kubeconfig)
}

// adopt checks the cluster and, if nothing is in the way, writes what hands
// its control planes to v2. Every write first runs as a server-side dry run,
// so a refusal in preflight, the dry run, or the recheck that starts the real
// pass writes nothing. A refusal later in the real pass may leave writes in
// place but never hands the cluster over; a rerun finishes it, or refuses
// writes that no longer match.
func (a *adopter) adopt(ctx context.Context, key client.ObjectKey) error {
	ad, err := a.preflight(ctx, key)
	if err != nil {
		return err
	}
	dryRun := &pass{dryRun: true, existed: map[objectID]bool{}}
	if err := a.write(ctx, ad, dryRun); err != nil || a.dryRun {
		return err
	}
	return a.write(ctx, ad, &pass{existed: dryRun.existed})
}
