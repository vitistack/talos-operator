package talos

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strconv"

	vitistackv1alpha1 "github.com/vitistack/common/pkg/v1alpha1"
	vitistackv1alpha3 "github.com/vitistack/common/pkg/v1alpha3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	talosv1alpha3 "github.com/vitistack/talos-operator/api/talos/v1alpha3"
	"github.com/vitistack/talos-operator/internal/controller/outcome"
)

const (
	talosConfigKind        = "TalosConfig"
	talosClusterConfigKind = "TalosClusterConfig"
	machineKind            = "Machine"

	// clusterSecretsSuffix names the Secret with the cluster's secrets
	// bundle: <KubernetesCluster name>-talos-secrets (ADR 0021).
	clusterSecretsSuffix = "-talos-secrets"
	secretsBundleKey     = "secrets.yaml"

	reasonWaitingForMachine       = "WaitingForMachine"
	reasonWaitingForCluster       = "WaitingForCluster"
	reasonWaitingForClusterConfig = "WaitingForClusterConfig"
	reasonWaitingForAddress       = "WaitingForAddress"
	reasonWaitingForSecrets       = "WaitingForSecrets"
)

// renderInputs is what a worker's config is rendered from, besides its
// TalosConfig.
type renderInputs struct {
	machine *vitistackv1alpha3.Machine
	// mac is the Machine's primary interface, the first it reports.
	mac      net.HardwareAddr
	endpoint string
	// discovery is the TalosClusterConfig's cluster discovery setting.
	discovery     *bool
	address       machineAddress
	secretsBundle []byte
}

// readInputs reads everything the config is rendered from. An input that
// isn't there yet is a wait, not an error: the objects come from other
// controllers and appear in their own time. The Machine, KubernetesCluster
// and NetworkConfiguration are watched; the class, TalosClusterConfig and
// Secret are polled.
func (r *TalosConfigReconciler) readInputs(ctx context.Context, config *talosv1alpha3.TalosConfig) (renderInputs, error) {
	m, err := r.readMachine(ctx, config)
	if err != nil {
		return renderInputs{}, err
	}
	cluster, endpoint, err := r.readCluster(ctx, config)
	if err != nil {
		return renderInputs{}, err
	}
	discovery, err := r.readDiscovery(ctx, cluster)
	if err != nil {
		return renderInputs{}, err
	}
	// The machine provider reports MACs it generated; a malformed one is a
	// bug there, so it is a plain error, not a wait.
	mac, err := net.ParseMAC(m.Status.Hardware.Interfaces[0].MAC)
	if err != nil {
		return renderInputs{}, fmt.Errorf("parsing MAC of machine %s: %w", m.Name, err)
	}
	addr, err := r.readAddress(ctx, client.ObjectKeyFromObject(m), mac)
	if err != nil {
		return renderInputs{}, err
	}
	bundle, err := r.readSecretsBundle(ctx, config)
	if err != nil {
		return renderInputs{}, err
	}
	return renderInputs{machine: m, mac: mac, endpoint: endpoint, discovery: discovery, address: addr, secretsBundle: bundle}, nil
}

// readMachine reads the Machine that controls the TalosConfig. It must have
// reported the hardware the config is rendered for.
func (r *TalosConfigReconciler) readMachine(ctx context.Context, config *talosv1alpha3.TalosConfig) (*vitistackv1alpha3.Machine, error) {
	owner := controllingMachine(config)
	if owner == nil {
		return nil, waitFor(reasonWaitingForMachine, "Waiting for a Machine to own the TalosConfig")
	}
	var m vitistackv1alpha3.Machine
	if err := r.Get(ctx, client.ObjectKey{Namespace: config.Namespace, Name: owner.Name}, &m); err != nil {
		return nil, readError(err, waitFor(reasonWaitingForMachine, "Waiting for Machine "+owner.Name), "Machine "+owner.Name)
	}
	// A Machine recreated under the same name is not our owner; this
	// TalosConfig waits for garbage collection instead of rendering for it.
	if m.UID != owner.UID {
		return nil, waitFor(reasonWaitingForMachine, "Waiting for Machine "+owner.Name+" to be the one that owns the TalosConfig")
	}
	hw := m.Status.Hardware
	if hw == nil || len(hw.Interfaces) == 0 || len(hw.Disks) == 0 || hw.Disks[0].Path == "" {
		return nil, waitFor(reasonWaitingForMachine, "Waiting for Machine "+m.Name+" to report its hardware")
	}
	return &m, nil
}

// readCluster reads the KubernetesCluster and its API endpoint URL.
func (r *TalosConfigReconciler) readCluster(ctx context.Context, config *talosv1alpha3.TalosConfig) (*vitistackv1alpha3.KubernetesCluster, string, error) {
	var cluster vitistackv1alpha3.KubernetesCluster
	if err := r.Get(ctx, client.ObjectKey{Namespace: config.Namespace, Name: config.Spec.ClusterName}, &cluster); err != nil {
		return nil, "", readError(err, waitFor(reasonWaitingForCluster, "Waiting for KubernetesCluster "+config.Spec.ClusterName), "KubernetesCluster "+config.Spec.ClusterName)
	}
	ep := cluster.Status.Endpoint
	if ep == nil || ep.Host == "" || ep.Port == 0 {
		return nil, "", waitFor(reasonWaitingForCluster, "Waiting for KubernetesCluster "+cluster.Name+" to report its API endpoint")
	}
	return &cluster, "https://" + net.JoinHostPort(ep.Host, strconv.Itoa(int(ep.Port))), nil
}

// readDiscovery reads the discovery setting from the TalosClusterConfig the
// cluster's class names. Workers wait for it, so they never render with
// defaults the control planes don't share.
func (r *TalosConfigReconciler) readDiscovery(ctx context.Context, cluster *vitistackv1alpha3.KubernetesCluster) (*bool, error) {
	var class vitistackv1alpha3.KubernetesClusterClass
	if err := r.Get(ctx, client.ObjectKey{Name: cluster.Spec.ClassName}, &class); err != nil {
		return nil, readError(err, pollFor(reasonWaitingForClusterConfig, "Waiting for KubernetesClusterClass "+cluster.Spec.ClassName), "KubernetesClusterClass "+cluster.Spec.ClassName)
	}
	ref := class.Spec.ClusterProvider.ParametersRef
	if ref == nil || ref.Group != talosv1alpha3.GroupVersion.Group || ref.Kind != talosClusterConfigKind {
		return nil, pollFor(reasonWaitingForClusterConfig, "Waiting for KubernetesClusterClass "+class.Name+" to name a TalosClusterConfig")
	}
	var params talosv1alpha3.TalosClusterConfig
	if err := r.Get(ctx, client.ObjectKey{Name: ref.Name}, &params); err != nil {
		return nil, readError(err, pollFor(reasonWaitingForClusterConfig, "Waiting for TalosClusterConfig "+ref.Name), "TalosClusterConfig "+ref.Name)
	}
	return params.Spec.Kubernetes.Discovery.Enabled, nil
}

// readAddress reads the static address of the Machine's primary interface
// from the NetworkConfiguration of the same name.
func (r *TalosConfigReconciler) readAddress(ctx context.Context, key client.ObjectKey, mac net.HardwareAddr) (machineAddress, error) {
	var nc vitistackv1alpha1.NetworkConfiguration
	if err := r.Get(ctx, key, &nc); err != nil {
		return machineAddress{}, readError(err, waitFor(reasonWaitingForAddress, "Waiting for NetworkConfiguration "+key.Name), "NetworkConfiguration "+key.Name)
	}
	for _, iface := range nc.Status.NetworkInterfaces {
		if sameMAC(iface.MacAddress, mac) {
			return interfaceAddress(nc.Name, iface)
		}
	}
	return machineAddress{}, waitFor(reasonWaitingForAddress, "Waiting for an address for Machine "+key.Name)
}

// sameMAC compares MACs as addresses, since providers write them in different
// cases and separators.
func sameMAC(s string, mac net.HardwareAddr) bool {
	other, err := net.ParseMAC(s)
	return err == nil && other.String() == mac.String()
}

// interfaceAddress is the first IPv4 address of iface with its subnet's prefix
// length.
func interfaceAddress(name string, iface vitistackv1alpha1.NetworkConfigurationInterface) (machineAddress, error) {
	if len(iface.IPv4Addresses) == 0 || iface.IPv4Subnet == "" {
		return machineAddress{}, waitFor(reasonWaitingForAddress, "Waiting for an address in NetworkConfiguration "+name)
	}
	addr, err := netip.ParseAddr(iface.IPv4Addresses[0])
	if err != nil {
		return machineAddress{}, &stepError{Message: "Could not read the address in NetworkConfiguration " + name, Err: fmt.Errorf("parsing address in networkconfiguration %s: %w", name, err)}
	}
	subnet, err := netip.ParsePrefix(iface.IPv4Subnet)
	if err != nil {
		return machineAddress{}, &stepError{Message: "Could not read the subnet in NetworkConfiguration " + name, Err: fmt.Errorf("parsing subnet in networkconfiguration %s: %w", name, err)}
	}
	if !subnet.Contains(addr) {
		return machineAddress{}, &stepError{
			Message: "The address in NetworkConfiguration " + name + " is not in its subnet",
			Err:     fmt.Errorf("address %s of networkconfiguration %s is not in subnet %s", addr, name, subnet),
		}
	}
	result := machineAddress{address: netip.PrefixFrom(addr, subnet.Bits())}
	if iface.IPv4Gateway != "" {
		gw, err := netip.ParseAddr(iface.IPv4Gateway)
		if err != nil {
			return machineAddress{}, &stepError{Message: "Could not read the gateway in NetworkConfiguration " + name, Err: fmt.Errorf("parsing gateway in networkconfiguration %s: %w", name, err)}
		}
		result.gateway = gw
	}
	return result, nil
}

// readSecretsBundle reads the cluster's secrets bundle.
func (r *TalosConfigReconciler) readSecretsBundle(ctx context.Context, config *talosv1alpha3.TalosConfig) ([]byte, error) {
	name := config.Spec.ClusterName + clusterSecretsSuffix
	var secret corev1.Secret
	if err := r.Get(ctx, client.ObjectKey{Namespace: config.Namespace, Name: name}, &secret); err != nil {
		return nil, readError(err, pollFor(reasonWaitingForSecrets, "Waiting for Secret "+name), "Secret "+name)
	}
	bundle := secret.Data[secretsBundleKey]
	if len(bundle) == 0 {
		return nil, pollFor(reasonWaitingForSecrets, "Waiting for the secrets bundle in Secret "+name)
	}
	return bundle, nil
}

// waitFor is a step that waits for a watched input another controller
// writes. It doesn't requeue: the watch starts the next pass.
func waitFor(reason, message string) error {
	return &stepError{Reason: reason, Err: &outcome.RetryError{Message: message}}
}

// pollFor is a step that waits for an input that isn't watched, so the pass
// is requeued to look again.
func pollFor(reason, message string) error {
	return &stepError{Reason: reason, Err: &outcome.RetryError{Message: message, RetryAfter: requeueInputWait}}
}

// readError is notFound if the object doesn't exist yet, else an error.
func readError(err, notFound error, what string) error {
	if apierrors.IsNotFound(err) {
		return notFound
	}
	return &stepError{Message: "Could not read " + what, Err: fmt.Errorf("getting %s: %w", what, err)}
}
