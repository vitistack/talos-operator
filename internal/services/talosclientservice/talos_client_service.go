package talosclientservice

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"github.com/Masterminds/semver/v3"
	"github.com/cosi-project/runtime/pkg/safe"
	common "github.com/siderolabs/talos/pkg/machinery/api/common"
	machineapi "github.com/siderolabs/talos/pkg/machinery/api/machine"
	talosclient "github.com/siderolabs/talos/pkg/machinery/client"
	clientconfig "github.com/siderolabs/talos/pkg/machinery/client/config"
	talosconfig "github.com/siderolabs/talos/pkg/machinery/config"
	"github.com/siderolabs/talos/pkg/machinery/config/configpatcher"
	"github.com/siderolabs/talos/pkg/machinery/config/encoder"
	k8sconfig "github.com/siderolabs/talos/pkg/machinery/config/types/k8s"
	v1alpha1config "github.com/siderolabs/talos/pkg/machinery/config/types/v1alpha1"
	"github.com/siderolabs/talos/pkg/machinery/resources/config"
	"github.com/siderolabs/talos/pkg/machinery/resources/k8s"
	"github.com/siderolabs/talos/pkg/machinery/resources/runtime"
	"github.com/vitistack/common/pkg/loggers/vlog"
	vitistackv1alpha1 "github.com/vitistack/common/pkg/v1alpha1"
)

type TalosClientService struct{}

// Upper bounds for the Talos calls of a node upgrade. None of them has a
// deadline of its own, and the reconcile context has none either, so a node
// that accepts the call and never answers would hold the reconcile worker.
const (
	// installerPullTimeout bounds pulling the installer image into the node's
	// containerd store (also the legacy Upgrade call, which pulls it itself).
	installerPullTimeout = 5 * time.Minute
	// installerRunTimeout bounds LifecycleService.Upgrade running the installer.
	installerRunTimeout = 5 * time.Minute
	// rebootCallTimeout bounds the Reboot call; the node answers it right away
	// and reboots afterwards.
	rebootCallTimeout = time.Minute
)

// ErrUpgradeStepTimedOut marks an upgrade call that ran out of time before the
// node finished it. Unlike a dropped connection, it does not mean the node is
// rebooting: the pull or the install hung.
var ErrUpgradeStepTimedOut = errors.New("upgrade step timed out")

// stepTimedOut wraps err with ErrUpgradeStepTimedOut when ctx ran out of time.
func stepTimedOut(ctx context.Context, err error) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("%w: %w", ErrUpgradeStepTimedOut, err)
	}
	return err
}

// RequeueError signals that the reconciler should requeue without treating it as a failure.
// This allows non-blocking waits by returning early and letting the controller retry.
type RequeueError struct {
	Reason   string
	Duration time.Duration
}

func (e *RequeueError) Error() string {
	return fmt.Sprintf("requeue needed: %s (after %v)", e.Reason, e.Duration)
}

// NewRequeueError creates a new RequeueError with the specified reason and duration.
func NewRequeueError(reason string, duration time.Duration) *RequeueError {
	return &RequeueError{Reason: reason, Duration: duration}
}

// IsRequeueError checks if the error is a RequeueError and returns it if so.
func IsRequeueError(err error) (*RequeueError, bool) {
	var requeueErr *RequeueError
	if errors.As(err, &requeueErr) {
		return requeueErr, true
	}
	return nil, false
}

func NewTalosClientService() *TalosClientService {
	return &TalosClientService{}
}

func (s *TalosClientService) CreateTalosClient(
	ctx context.Context,
	insecure bool,
	clientConfig *clientconfig.Config,
	endpointIps []string) (*talosclient.Client, error) {
	var tClient *talosclient.Client
	var err error

	if !insecure {
		tClient, err = talosclient.New(ctx,
			talosclient.WithConfig(clientConfig),
			talosclient.WithEndpoints(endpointIps...),
		)
		if err != nil {
			return nil, fmt.Errorf("failed to create secure Talos client: %w", err)
		}
	} else {
		// For insecure mode (maintenance/unconfigured nodes), do NOT use WithConfig
		// as the node doesn't have the cluster CA yet and doesn't require client auth
		tClient, err = talosclient.New(ctx,
			talosclient.WithTLSConfig(&tls.Config{
				InsecureSkipVerify: true, // #nosec G402
			}),
			talosclient.WithEndpoints(endpointIps...),
		)
		if err != nil {
			return nil, fmt.Errorf("failed to create insecure Talos client: %w", err)
		}
	}
	return tClient, nil
}

func (s *TalosClientService) ApplyConfigToNode(
	ctx context.Context,
	insecure bool,
	clientConfig *clientconfig.Config,
	nodeIP string,
	configData []byte) error {
	nodeClient, err := s.CreateTalosClient(ctx, insecure, clientConfig, []string{nodeIP})
	if err != nil {
		return fmt.Errorf("failed to create Talos client: %w", err)
	}
	defer func() { _ = nodeClient.Close() }()

	// For nodes in maintenance mode (insecure=true), the maintenance server only
	// accepts AUTO, TRY, or REBOOT modes. TryModeTimeout is only relevant for TRY mode.
	// When applying to a maintenance node, the node will install and reboot automatically.
	//
	// This matches the behavior of `talosctl apply-config --insecure`:
	// - The maintenance server receives the config
	// - Validates it
	// - Applies it (which triggers install and reboot)
	//
	// See: https://github.com/siderolabs/talos/blob/main/internal/app/maintenance/server.go
	nodeCtx := talosclient.WithNode(ctx, nodeIP)
	resp, err := nodeClient.ApplyConfiguration(nodeCtx, &machineapi.ApplyConfigurationRequest{
		Data:   configData,
		Mode:   machineapi.ApplyConfigurationRequest_AUTO,
		DryRun: false,
		// Note: TryModeTimeout is not set as it's only applicable for TRY mode
		// and maintenance mode doesn't support NO_REBOOT or STAGED modes
	})
	if err != nil {
		return fmt.Errorf("error applying configuration to node %s: %w", nodeIP, err)
	}

	// Log response details for debugging
	for _, msg := range resp.Messages {
		details := ""
		if msg.ModeDetails != "" {
			details = fmt.Sprintf(" details=%s", msg.ModeDetails)
		}
		warnings := ""
		if len(msg.Warnings) > 0 {
			warnings = fmt.Sprintf(" warnings=%v", msg.Warnings)
		}
		vlog.Info(fmt.Sprintf("Talos apply configuration response: node=%s mode=%s%s%s",
			nodeIP, msg.Mode.String(), details, warnings))
	}
	return nil
}

// WaitForNodeRebootAfterApply waits for a node to go down and come back up after applying configuration.
// This is important for maintenance mode nodes that will install and reboot after receiving config.
// The function first waits for the API to become unreachable (node rebooting), then waits for it to become reachable again.
//
// Parameters:
//   - nodeIP: The IP address of the node
//   - initialWait: Time to wait before starting to check (allows reboot to begin)
//   - timeout: Maximum time to wait for the node to come back up
//   - interval: Time between reachability checks
//
// Returns nil if the node comes back up, or an error if timeout is exceeded.
func (s *TalosClientService) WaitForNodeRebootAfterApply(
	nodeIP string,
	initialWait time.Duration,
	timeout time.Duration,
	interval time.Duration) error {
	addr := net.JoinHostPort(nodeIP, "50000")

	// Wait for initial period to allow the node to start rebooting
	vlog.Info(fmt.Sprintf("Waiting %v for node to begin reboot: node=%s", initialWait, nodeIP))
	time.Sleep(initialWait)

	// First, optionally wait for the node to go down (become unreachable)
	// This is a quick check - we don't wait long because some nodes might already be rebooting
	downCheckDeadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(downCheckDeadline) {
		conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err != nil {
			vlog.Info(fmt.Sprintf("Node is rebooting (API unreachable): node=%s", nodeIP))
			break
		}
		_ = conn.Close()
		time.Sleep(2 * time.Second)
	}

	// Now wait for the node to come back up
	deadline := time.Now().Add(timeout)
	for {
		if time.Now().After(deadline) {
			return fmt.Errorf("timeout waiting for node %s to come back up after reboot", nodeIP)
		}

		conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err != nil {
			vlog.Info(fmt.Sprintf("Node still rebooting: node=%s error=%s", nodeIP, err.Error()))
			time.Sleep(interval)
			continue
		}
		_ = conn.Close()

		vlog.Info(fmt.Sprintf("Node is back up after reboot: node=%s", nodeIP))
		return nil
	}
}

// IsTalosAPIReachable performs a single non-blocking check to see if a Talos API is reachable on a specific IP.
func (s *TalosClientService) IsTalosAPIReachable(nodeIP string) bool {
	addr := net.JoinHostPort(nodeIP, "50000")
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

// IsNodeInMaintenanceMode checks if a node is still in Talos maintenance mode by
// making an insecure gRPC call (no client certificate). Talos serves the Version
// API over the insecure maintenance endpoint, so the call distinguishes the two
// states:
//   - Maintenance node: accepts the insecure call, Version succeeds (no mTLS).
//   - Configured node: enforces mTLS and rejects the no-cert call with a TLS
//     "certificate required" error.
//   - Unreachable node: connection times out (also returns false).
//
// IMPORTANT: do not invert this to expect an "API not implemented in maintenance
// mode" error — Version *is* implemented in maintenance mode. Treating Version
// success as "not maintenance" makes every new node look already-configured, so
// configuration is skipped and the node never joins the cluster.
func (s *TalosClientService) IsNodeInMaintenanceMode(nodeIP string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tClient, err := s.CreateTalosClient(ctx, true, nil, []string{nodeIP})
	if err != nil {
		return false
	}
	defer func() { _ = tClient.Close() }()

	nodeCtx := talosclient.WithNode(ctx, nodeIP)
	_, err = tClient.Version(nodeCtx)
	// A successful insecure (no-cert) call means the node is still in maintenance
	// mode; a secured node would have rejected it with a TLS certificate error.
	return err == nil
}

func (s *TalosClientService) WaitForTalosAPIs(
	machines []*vitistackv1alpha1.Machine,
	timeout time.Duration,
	interval time.Duration) error {
	deadline := time.Now().Add(timeout)
	ips := []string{}
	for _, m := range machines {
		if len(m.Status.NetworkInterfaces) == 0 || len(m.Status.PublicIPAddresses) == 0 {
			continue
		}
		ips = append(ips, m.Status.PublicIPAddresses[0])
	}

	for {
		if time.Now().After(deadline) {
			return fmt.Errorf("timeout waiting for Talos APIs to be reachable on %v", ips)
		}

		allOK := true
		for _, ip := range ips {
			addr := net.JoinHostPort(ip, "50000")
			conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
			if err != nil {
				vlog.Warn("Talos API port not reachable yet: node=" + ip + " error=" + err.Error())
				allOK = false
				continue
			}
			_ = conn.Close()
		}

		if allOK {
			return nil
		}
		time.Sleep(interval)
	}
}

// WaitForKubernetesAPIReady waits for the Kubernetes API server to be accessible on the given endpoint.
// This should be called after bootstrap to ensure the API server is fully ready before configuring workers.
func (s *TalosClientService) WaitForKubernetesAPIReady(
	endpointIP string,
	timeout time.Duration,
	interval time.Duration) error {
	deadline := time.Now().Add(timeout)
	addr := net.JoinHostPort(endpointIP, "6443")

	for {
		if time.Now().After(deadline) {
			return fmt.Errorf("timeout waiting for Kubernetes API server to be reachable on %s", addr)
		}

		// Try to establish a TCP connection to port 6443
		conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err != nil {
			vlog.Info("Kubernetes API not reachable yet: endpoint=" + addr + " error=" + err.Error())
			time.Sleep(interval)
			continue
		}
		_ = conn.Close()

		vlog.Info("Kubernetes API server is reachable: endpoint=" + addr)
		return nil
	}
}

// IsKubernetesAPIReady performs a single non-blocking check to see if the Kubernetes API server is reachable.
// Returns true if reachable, false otherwise. This is the non-blocking alternative to WaitForKubernetesAPIReady.
func (s *TalosClientService) IsKubernetesAPIReady(endpointIP string) bool {
	addr := net.JoinHostPort(endpointIP, "6443")
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		vlog.Info("Kubernetes API not reachable: endpoint=" + addr + " error=" + err.Error())
		return false
	}
	_ = conn.Close()
	vlog.Info("Kubernetes API server is reachable: endpoint=" + addr)
	return true
}

// AreTalosAPIsReady performs a single non-blocking check to see if all Talos APIs are reachable.
// Returns true if all are reachable, false otherwise. This is the non-blocking alternative to WaitForTalosAPIs.
func (s *TalosClientService) AreTalosAPIsReady(machines []*vitistackv1alpha1.Machine) bool {
	for _, m := range machines {
		if m == nil || len(m.Status.PublicIPAddresses) == 0 {
			return false
		}
		ip := m.Status.PublicIPAddresses[0]
		addr := net.JoinHostPort(ip, "50000")
		conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err != nil {
			vlog.Info("Talos API not reachable: node=" + m.Name + " addr=" + addr + " error=" + err.Error())
			return false
		}
		_ = conn.Close()
	}
	vlog.Info(fmt.Sprintf("All %d Talos APIs are reachable", len(machines)))
	return true
}

func (s *TalosClientService) BootstrapTalosControlPlane(
	ctx context.Context,
	tClient *talosclient.Client,
	controlPlaneIP string) error {
	ctx = talosclient.WithNode(ctx, controlPlaneIP)
	if err := tClient.Bootstrap(ctx, &machineapi.BootstrapRequest{}); err != nil {
		return fmt.Errorf("talos bootstrap failed: %w", err)
	}

	vlog.Info("Talos bootstrap initiated: node=" + controlPlaneIP)
	return nil
}

func (s *TalosClientService) BootstrapTalosControlPlaneWithRetry(
	ctx context.Context,
	tClient *talosclient.Client,
	controlPlaneIP string,
	timeout time.Duration,
	interval time.Duration) error {
	deadline := time.Now().Add(timeout)
	var lastErr error

	for {
		if err := s.BootstrapTalosControlPlane(ctx, tClient, controlPlaneIP); err == nil {
			return nil
		} else {
			lastErr = err
			// CA mismatch is not transient — return immediately so the caller can reset state
			if IsCACertMismatchError(err) {
				return err
			}
			// Check if this is a retryable error
			if !IsRetryableBootstrapError(err) {
				return err
			}
			vlog.Info("Bootstrap attempt failed (will retry): node=" + controlPlaneIP + " error=" + err.Error())
		}
		if time.Now().After(deadline) {
			return lastErr
		}
		time.Sleep(interval)
	}
}

func (s *TalosClientService) GetKubeconfigWithRetry(
	ctx context.Context,
	clientCfg *clientconfig.Config,
	nodesIp string,
	endpointIp string,
	timeout time.Duration,
	interval time.Duration) ([]byte, error) {
	deadline := time.Now().Add(timeout)

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}

		tClient, err := talosclient.New(ctx, talosclient.WithConfig(clientCfg), talosclient.WithEndpoints(nodesIp))
		if err != nil {
			return nil, fmt.Errorf("failed to create Talos client for kubeconfig: %w", err)
		}

		// Use endpoint IP for node context as well when using VIP/load balancer
		ctxWithNode := talosclient.WithNode(ctx, nodesIp)

		kubeconfig, err := tClient.Kubeconfig(ctxWithNode)
		if err == nil && len(kubeconfig) > 0 {
			return kubeconfig, nil
		}

		if time.Now().After(deadline) {
			if err != nil {
				return nil, fmt.Errorf("timeout waiting for kubeconfig: %w", err)
			}
			return nil, fmt.Errorf("timeout waiting for kubeconfig: received empty config")
		}

		vlog.Info("Kubeconfig not ready yet, retrying: endpoint=" + endpointIp + " node=" + nodesIp)
		time.Sleep(interval)
	}
}

func isTLSHandshakeAuthError(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "x509:") || strings.Contains(s, "tls:")
}

// IsCACertMismatchError checks if the error is specifically a CA certificate mismatch.
// This indicates the node has a different CA than the operator expects, which happens
// when a cluster is deleted and recreated while the node still has the old CA.
// Unlike transient TLS errors, this won't resolve by retrying — the node needs
// to be re-configured with the correct CA.
func IsCACertMismatchError(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "certificate signed by unknown authority") ||
		strings.Contains(s, "certificate is not trusted")
}

// isRetryableBootstrapError checks if a bootstrap error is transient and should be retried.
// This includes TLS handshake errors, connection issues, and service unavailability.
// IsRetryableBootstrapError checks if a bootstrap error is transient and should be retried.
// This includes TLS handshake errors, connection issues, and service unavailability.
func IsRetryableBootstrapError(err error) bool {
	if err == nil {
		return false
	}

	// Check for TLS/auth errors first
	if isTLSHandshakeAuthError(err) {
		return true
	}

	s := err.Error()

	// Check for connection/transport errors that indicate the node is still coming up
	retryablePatterns := []string{
		"transport: authentication handshake failed",
		"connection refused",
		"connection reset",
		"i/o timeout",
		"no route to host",
		"unavailable",
		"Unavailable",
		"DeadlineExceeded",
		"deadline exceeded",
		"EOF",
		"broken pipe",
		"connection closed",
	}

	for _, pattern := range retryablePatterns {
		if strings.Contains(s, pattern) {
			return true
		}
	}

	return false
}

// nodeInfo holds node IP and hostname for status checking.
type nodeInfo struct {
	ip       string
	hostname string
}

// collectNodeInfo extracts IPv4 addresses and hostnames from machines.
func collectNodeInfo(machines []*vitistackv1alpha1.Machine) []nodeInfo {
	nodes := []nodeInfo{}
	for _, m := range machines {
		if len(m.Status.PublicIPAddresses) == 0 {
			continue
		}
		ip := findFirstIPv4(m.Status.PublicIPAddresses)
		if ip != "" {
			nodes = append(nodes, nodeInfo{ip: ip, hostname: m.Name})
		}
	}
	return nodes
}

// findFirstIPv4 returns the first IPv4 address from a list of IPs.
func findFirstIPv4(ips []string) string {
	for _, ipAddr := range ips {
		if !strings.Contains(ipAddr, ":") { // Simple IPv4 check (no colons)
			return ipAddr
		}
	}
	return ""
}

// WaitForNodesReady waits for all specified nodes to report nodeReady=true via Talos NodeStatus resource.
// This queries the Talos COSI API to check the Kubernetes node status as seen by Talos.
func (s *TalosClientService) WaitForNodesReady(
	ctx context.Context,
	clientConfig *clientconfig.Config,
	machines []*vitistackv1alpha1.Machine,
	timeout time.Duration,
	interval time.Duration) error {
	deadline := time.Now().Add(timeout)
	nodes := collectNodeInfo(machines)

	if len(nodes) == 0 {
		vlog.Info("No nodes to wait for, skipping node ready check")
		return nil
	}

	readyNodes := make(map[string]bool)

	for {
		if time.Now().After(deadline) {
			return s.buildTimeoutError(nodes, readyNodes)
		}

		if s.checkAllNodesReady(ctx, clientConfig, nodes, readyNodes) {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
}

// buildTimeoutError creates an error listing nodes that are not ready.
func (s *TalosClientService) buildTimeoutError(nodes []nodeInfo, readyNodes map[string]bool) error {
	notReady := []string{}
	for _, n := range nodes {
		if !readyNodes[n.hostname] {
			notReady = append(notReady, n.hostname+"("+n.ip+")")
		}
	}
	return fmt.Errorf("timeout waiting for nodes to be ready: %v", notReady)
}

// checkAllNodesReady checks all nodes and returns true if all are ready.
func (s *TalosClientService) checkAllNodesReady(
	ctx context.Context,
	clientConfig *clientconfig.Config,
	nodes []nodeInfo,
	readyNodes map[string]bool) bool {
	allReady := true
	for _, n := range nodes {
		if readyNodes[n.hostname] {
			continue
		}

		ready, err := s.checkNodeReady(ctx, clientConfig, n.ip, n.hostname)
		if err != nil {
			vlog.Warn(fmt.Sprintf("Error checking node status: node=%s ip=%s error=%v", n.hostname, n.ip, err))
			allReady = false
			continue
		}
		if !ready {
			vlog.Info(fmt.Sprintf("Node not ready yet: node=%s ip=%s", n.hostname, n.ip))
			allReady = false
		} else {
			vlog.Info(fmt.Sprintf("Node is ready: node=%s ip=%s", n.hostname, n.ip))
			readyNodes[n.hostname] = true
		}
	}
	return allReady
}

// checkNodeReady queries the Talos NodeStatus resource to check if the node reports Ready.
func (s *TalosClientService) checkNodeReady(
	ctx context.Context,
	clientConfig *clientconfig.Config,
	nodeIP string,
	hostname string) (bool, error) {
	tClient, err := s.CreateTalosClient(ctx, false, clientConfig, []string{nodeIP})
	if err != nil {
		return false, fmt.Errorf("failed to create Talos client: %w", err)
	}
	defer func() { _ = tClient.Close() }()

	nodeCtx := talosclient.WithNode(ctx, nodeIP)

	// Query NodeStatus resource from the k8s namespace
	// safe.StateListAll uses the default namespace from the resource definition
	nodeStatusList, err := safe.StateListAll[*k8s.NodeStatus](nodeCtx, tClient.COSI)
	if err != nil {
		return false, fmt.Errorf("failed to list NodeStatus resources: %w", err)
	}

	// Find the node status matching the hostname
	for ns := range nodeStatusList.All() {
		spec := ns.TypedSpec()
		if spec.Nodename == hostname {
			if spec.NodeReady {
				return true, nil
			}
			return false, nil
		}
	}

	// Node status not found yet (kubelet may not have registered)
	return false, nil
}

// IsKubernetesNodeReady checks if a node's kubelet is ready and the node can accept pods.
// This queries the Talos NodeStatus resource which tracks kubelet registration and readiness.
func (s *TalosClientService) IsKubernetesNodeReady(
	ctx context.Context,
	clientConfig *clientconfig.Config,
	nodeIP string,
	hostname string,
) (bool, error) {
	return s.checkNodeReady(ctx, clientConfig, nodeIP, hostname)
}

// UpgradeNode initiates a Talos OS upgrade on a single node.
// The node will download the new image and reboot to apply the upgrade.
// This is equivalent to `talosctl upgrade --image <installerImage>`.
//
// Talos v1.13 introduced the LifecycleService, which supersedes the deprecated
// MachineService.Upgrade API. The LifecycleService is implemented by the node
// itself, so the choice of API is governed by the version *currently running*
// on the node — not the target version. A node still running v1.12.x does not
// implement LifecycleService, so upgrading it (even to v1.13) must go through
// the legacy API; only nodes already on v1.13+ use the LifecycleClient.
func (s *TalosClientService) UpgradeNode(
	ctx context.Context,
	tClient *talosclient.Client,
	nodeIP string,
	installerImage string,
) error {
	vlog.Info(fmt.Sprintf("Initiating Talos upgrade: node=%s image=%s", nodeIP, installerImage))

	if s.nodeSupportsLifecycleUpgrade(ctx, tClient, nodeIP) {
		return s.upgradeNodeViaLifecycle(ctx, tClient, nodeIP, installerImage)
	}
	return s.upgradeNodeLegacy(ctx, tClient, nodeIP, installerImage)
}

// nodeSupportsLifecycleUpgrade reports whether the node's currently-running Talos
// version implements the LifecycleService (v1.13+). On any error determining the
// version it returns false, falling back to the legacy upgrade API.
func (s *TalosClientService) nodeSupportsLifecycleUpgrade(
	ctx context.Context,
	tClient *talosclient.Client,
	nodeIP string,
) bool {
	running, err := s.GetTalosVersion(ctx, tClient, nodeIP)
	if err != nil {
		vlog.Warn(fmt.Sprintf("Could not determine running Talos version, using legacy upgrade API: node=%s error=%s", nodeIP, err.Error()))
		return false
	}

	v, err := semver.NewVersion(strings.TrimPrefix(running, "v"))
	if err != nil {
		vlog.Warn(fmt.Sprintf("Could not parse running Talos version %q, using legacy upgrade API: node=%s", running, nodeIP))
		return false
	}

	// LifecycleService is available from v1.13 onward.
	return v.Major() > 1 || (v.Major() == 1 && v.Minor() >= 13)
}

// upgradeNodeLegacy performs the upgrade via the deprecated MachineService.Upgrade
// API. Used for nodes running Talos < v1.13 which do not implement LifecycleService.
func (s *TalosClientService) upgradeNodeLegacy(
	ctx context.Context,
	tClient *talosclient.Client,
	nodeIP string,
	installerImage string,
) error {
	// The node pulls and validates the installer image before it answers.
	nodeCtx, cancel := context.WithTimeout(talosclient.WithNode(ctx, nodeIP), installerPullTimeout)
	defer cancel()

	// Parameters: image, stage (false = immediate), force (false = normal).
	//nolint:staticcheck // SA1019: legacy API retained for nodes running Talos < v1.13
	resp, err := tClient.Upgrade(nodeCtx, installerImage, false, false)
	if err != nil {
		return stepTimedOut(nodeCtx, fmt.Errorf("upgrade API call failed for node %s: %w", nodeIP, err))
	}

	for _, msg := range resp.Messages {
		vlog.Info(fmt.Sprintf("Talos upgrade response: node=%s ack=%s", nodeIP, msg.Ack))
	}

	return nil
}

// upgradeNodeViaLifecycle performs the upgrade via the v1.13+ LifecycleService.
// Unlike the legacy unary API, Upgrade is a server-streaming RPC that emits
// progress messages until completion; a non-zero exit code in the stream
// signals failure (the server does not return a gRPC error for it).
func (s *TalosClientService) upgradeNodeViaLifecycle(
	ctx context.Context,
	tClient *talosclient.Client,
	nodeIP string,
	installerImage string,
) error {
	// Use WithNode (singular): streaming RPCs are not multiplexed across nodes.
	nodeCtx := talosclient.WithNode(ctx, nodeIP)

	containerdInstance := &common.ContainerdInstance{
		Driver:    common.ContainerDriver_CONTAINERD,
		Namespace: common.ContainerdNamespace_NS_SYSTEM,
	}

	// Talos v1.13 split upgrade into pull-then-upgrade: LifecycleService.Upgrade
	// does NOT pull the installer image, it requires the image to already exist in
	// the node's containerd store (unlike the legacy MachineService.Upgrade, which
	// pulled it itself). Pre-pull it first, mirroring talosctl's lifecycle flow,
	// otherwise the upgrade fails with "not found in containerd store".
	pullCtx, cancelPull := context.WithTimeout(nodeCtx, installerPullTimeout)
	err := s.pullInstallerImage(pullCtx, tClient, nodeIP, installerImage, containerdInstance)
	err = stepTimedOut(pullCtx, err)
	cancelPull()
	if err != nil {
		return err
	}

	req := &machineapi.LifecycleServiceUpgradeRequest{
		Containerd: containerdInstance,
		Source: &machineapi.InstallArtifactsSource{
			ImageName: installerImage,
		},
	}

	if err := s.runLifecycleInstaller(nodeCtx, tClient, nodeIP, req); err != nil {
		return err
	}

	// Talos v1.13 LifecycleService.Upgrade installs the new version to disk but
	// does NOT reboot (unlike the legacy MachineService.Upgrade, which rebooted
	// as part of its sequence). The node keeps running the old version until it
	// reboots into the freshly-installed one, so issue the reboot explicitly —
	// mirroring talosctl's pull→upgrade→reboot flow. A dropped connection here
	// means the node is already going down to reboot, which the caller treats as
	// a successful initiation (see isConnectionError handling in the rolling
	// upgrade executor).
	vlog.Info(fmt.Sprintf("Rebooting node to boot into upgraded Talos: node=%s", nodeIP))
	rebootCtx, cancelReboot := context.WithTimeout(nodeCtx, rebootCallTimeout)
	defer cancelReboot()
	if rerr := tClient.Reboot(rebootCtx); rerr != nil {
		return fmt.Errorf("reboot after lifecycle upgrade failed for node %s: %w", nodeIP, rerr)
	}

	return nil
}

// runLifecycleInstaller runs the installer through LifecycleService.Upgrade and
// follows its progress stream until the installer exits.
func (s *TalosClientService) runLifecycleInstaller(
	nodeCtx context.Context,
	tClient *talosclient.Client,
	nodeIP string,
	req *machineapi.LifecycleServiceUpgradeRequest,
) error {
	ctx, cancel := context.WithTimeout(nodeCtx, installerRunTimeout)
	defer cancel()

	stream, err := tClient.LifecycleClient.Upgrade(ctx, req)
	if err != nil {
		return stepTimedOut(ctx, fmt.Errorf("lifecycle upgrade API call failed for node %s: %w", nodeIP, err))
	}

	for {
		resp, rerr := stream.Recv()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return stepTimedOut(ctx, fmt.Errorf("lifecycle upgrade stream error for node %s: %w", nodeIP, rerr))
		}

		progress := resp.GetProgress()
		if progress == nil {
			continue
		}

		if msg := progress.GetMessage(); msg != "" {
			vlog.Info(fmt.Sprintf("Talos lifecycle upgrade: node=%s %s", nodeIP, msg))
		}

		// ExitCode is delivered through a oneof, so GetExitCode() returning 0
		// is ambiguous with "unset" — check the concrete type to know it was sent.
		if _, ok := progress.Response.(*machineapi.LifecycleServiceInstallProgress_ExitCode); ok {
			if code := progress.GetExitCode(); code != 0 {
				return fmt.Errorf("lifecycle upgrade failed on node %s with exit code %d", nodeIP, code)
			}
			vlog.Info(fmt.Sprintf("Talos lifecycle upgrade completed: node=%s exitCode=0", nodeIP))
		}
	}

	return nil
}

// pullInstallerImage pre-pulls the installer image into the node's containerd
// store via the v1.13+ ImageService.Pull streaming RPC. This is a prerequisite
// for upgradeNodeViaLifecycle: LifecycleService.Upgrade reads the image from the
// store and does not pull it. The lifecycle path is only taken for v1.13+ nodes,
// which always implement ImageService, so no legacy fallback is needed here.
func (s *TalosClientService) pullInstallerImage(
	nodeCtx context.Context,
	tClient *talosclient.Client,
	nodeIP string,
	installerImage string,
	containerdInstance *common.ContainerdInstance,
) error {
	vlog.Info(fmt.Sprintf("Pulling Talos installer image: node=%s image=%s", nodeIP, installerImage))

	stream, err := tClient.ImageClient.Pull(nodeCtx, &machineapi.ImageServicePullRequest{
		Containerd: containerdInstance,
		ImageRef:   installerImage,
	})
	if err != nil {
		return fmt.Errorf("image pull API call failed for node %s: %w", nodeIP, err)
	}

	for {
		resp, rerr := stream.Recv()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return fmt.Errorf("image pull stream error for node %s: %w", nodeIP, rerr)
		}

		if name := resp.GetName(); name != "" {
			vlog.Info(fmt.Sprintf("Talos installer image pulled: node=%s image=%s", nodeIP, name))
		}
	}

	return nil
}

// NodeUpgradeInfo contains information about a node to upgrade
type NodeUpgradeInfo struct {
	Name           string
	IP             string
	IsControlPlane bool
}

// UpgradeKubernetes initiates a Kubernetes version upgrade on the cluster.
// This performs a rolling upgrade of all Kubernetes components by patching the machine
// configuration on each node:
// - Control plane nodes: kubelet, apiserver, controller-manager, scheduler, proxy
// - Worker nodes: kubelet only
//
// The upgrade process for each node:
// 1. Fetches the current full machine config from the node
// 2. Patches the Kubernetes component images to the new version
// 3. Applies the patched config without reboot (Talos handles rolling update)
func (s *TalosClientService) UpgradeKubernetes(
	ctx context.Context,
	tClient *talosclient.Client,
	nodes []NodeUpgradeInfo,
	targetVersion string,
) error {
	if len(nodes) == 0 {
		return fmt.Errorf("no nodes provided for Kubernetes upgrade")
	}

	vlog.Info(fmt.Sprintf("Initiating Kubernetes upgrade: nodes=%d version=%s", len(nodes), targetVersion))

	// Normalize version (ensure it has 'v' prefix for image tags)
	if !strings.HasPrefix(targetVersion, "v") {
		targetVersion = "v" + targetVersion
	}

	// Upgrade control plane nodes first, then workers
	var controlPlanes, workers []NodeUpgradeInfo
	for _, node := range nodes {
		if node.IsControlPlane {
			controlPlanes = append(controlPlanes, node)
		} else {
			workers = append(workers, node)
		}
	}

	// Upgrade control plane nodes (all components)
	for _, node := range controlPlanes {
		if err := s.upgradeNodeKubernetes(ctx, tClient, node.IP, targetVersion, true); err != nil {
			return fmt.Errorf("failed to upgrade control plane node %s: %w", node.IP, err)
		}
	}

	// Upgrade worker nodes (kubelet only)
	for _, node := range workers {
		if err := s.upgradeNodeKubernetes(ctx, tClient, node.IP, targetVersion, false); err != nil {
			return fmt.Errorf("failed to upgrade worker node %s: %w", node.IP, err)
		}
	}

	vlog.Info(fmt.Sprintf("Kubernetes upgrade completed: controlplanes=%d workers=%d version=%s",
		len(controlPlanes), len(workers), targetVersion))
	return nil
}

// upgradeNodeKubernetes upgrades Kubernetes components on a single node
func (s *TalosClientService) upgradeNodeKubernetes(
	ctx context.Context,
	tClient *talosclient.Client,
	nodeIP string,
	targetVersion string,
	isControlPlane bool,
) error {
	nodeType := "worker"
	if isControlPlane {
		nodeType = "control-plane"
	}
	vlog.Info(fmt.Sprintf("Upgrading Kubernetes on node: ip=%s type=%s version=%s", nodeIP, nodeType, targetVersion))

	nodeCtx := talosclient.WithNode(ctx, nodeIP)

	// Fetch the current full machine config from the node via COSI
	mc, err := safe.StateGetByID[*config.MachineConfig](nodeCtx, tClient.COSI, config.ActiveID)
	if err != nil {
		return fmt.Errorf("failed to fetch current machine config from node %s: %w", nodeIP, err)
	}

	cfgBytes, changed, err := s.kubernetesImagesConfig(mc.Provider(), targetVersion, isControlPlane)
	if err != nil {
		return err
	}
	if !changed {
		vlog.Info(fmt.Sprintf("Node %s machine config already has Kubernetes %s images, waiting for the components to restart", nodeIP, targetVersion))
		return nil
	}

	// Apply the patched config with NO_REBOOT mode
	// Talos will automatically roll out the Kubernetes component changes
	resp, err := tClient.ApplyConfiguration(nodeCtx, &machineapi.ApplyConfigurationRequest{
		Data: cfgBytes,
		Mode: machineapi.ApplyConfigurationRequest_NO_REBOOT,
	})
	if err != nil {
		return fmt.Errorf("failed to apply Kubernetes upgrade configuration: %w", err)
	}

	// Log response
	for _, msg := range resp.Messages {
		vlog.Info(fmt.Sprintf("Kubernetes upgrade config applied: node=%s type=%s mode_details=%s", nodeIP, nodeType, msg.ModeDetails))
		for _, warning := range msg.Warnings {
			vlog.Warn(fmt.Sprintf("Kubernetes upgrade warning: %s", warning))
		}
	}

	return nil
}

// kubernetesImagesConfig returns the node's config with the Kubernetes images
// for targetVersion set, and whether that differs from the config it has.
// When every image is already set there is nothing to apply: the components
// may not have restarted yet, but the config is right. Comparing the whole
// config, not just the kubelet image, keeps a control plane whose kubelet was
// patched earlier from skipping its apiserver, controller-manager, scheduler
// and proxy images.
func (s *TalosClientService) kubernetesImagesConfig(
	provider talosconfig.Provider,
	targetVersion string,
	isControlPlane bool,
) ([]byte, bool, error) {
	var newProvider talosconfig.Provider
	var err error
	if hasDocument(provider, k8sconfig.KubeletConfig) {
		newProvider, err = patchKubernetesImageDocuments(provider, targetVersion, isControlPlane)
	} else {
		newProvider, err = provider.PatchV1Alpha1(func(cfg *v1alpha1config.Config) error {
			return s.patchKubernetesImages(cfg, targetVersion, isControlPlane)
		})
	}
	if err != nil {
		return nil, false, fmt.Errorf("failed to patch machine config: %w", err)
	}

	cfgBytes, err := newProvider.EncodeBytes(encoder.WithComments(encoder.CommentsDisabled))
	if err != nil {
		return nil, false, fmt.Errorf("failed to serialize patched config: %w", err)
	}
	currentBytes, err := provider.EncodeBytes(encoder.WithComments(encoder.CommentsDisabled))
	if err != nil {
		return nil, false, fmt.Errorf("failed to serialize current config: %w", err)
	}
	return cfgBytes, !bytes.Equal(currentBytes, cfgBytes), nil
}

// hasDocument reports whether the config contains a document of the given kind.
func hasDocument(provider talosconfig.Provider, kind string) bool {
	for _, doc := range provider.Documents() {
		if doc.Kind() == kind {
			return true
		}
	}
	return false
}

// patchKubernetesImageDocuments sets the Kubernetes images in the Kube*Config
// documents that Talos v1.14 configs keep them in. Setting them in the v1alpha1
// document as well would make Talos reject the config.
func patchKubernetesImageDocuments(provider talosconfig.Provider, targetVersion string, isControlPlane bool) (talosconfig.Provider, error) {
	images := map[string]string{
		k8sconfig.KubeletConfig: "ghcr.io/siderolabs/kubelet:" + targetVersion,
	}
	if isControlPlane {
		images[k8sconfig.KubeAPIServerConfig] = "registry.k8s.io/kube-apiserver:" + targetVersion
		images[k8sconfig.KubeControllerManagerConfig] = "registry.k8s.io/kube-controller-manager:" + targetVersion
		images[k8sconfig.KubeSchedulerConfig] = "registry.k8s.io/kube-scheduler:" + targetVersion
		images[k8sconfig.KubeProxyConfig] = "registry.k8s.io/kube-proxy:" + targetVersion
	}
	patches := make([]string, 0, len(images))
	for kind, image := range images {
		patches = append(patches, fmt.Sprintf("apiVersion: v1alpha1\nkind: %s\nimage: %s\n", kind, image))
	}
	loaded, err := configpatcher.LoadPatches(patches)
	if err != nil {
		return nil, fmt.Errorf("loading image patches: %w", err)
	}
	patched, err := configpatcher.Apply(configpatcher.WithConfig(provider), loaded)
	if err != nil {
		return nil, fmt.Errorf("applying image patches: %w", err)
	}
	return patched.Config()
}

// NodeHasKubeletImage checks if a node's active machine config already specifies
// the given kubelet image. This avoids redundant config applies when the config
// is correct but the kubelet hasn't restarted yet.
func (s *TalosClientService) NodeHasKubeletImage(
	ctx context.Context,
	tClient *talosclient.Client,
	nodeIP string,
	expectedImage string,
) bool {
	nodeCtx := talosclient.WithNode(ctx, nodeIP)
	mc, err := safe.StateGetByID[*config.MachineConfig](nodeCtx, tClient.COSI, config.ActiveID)
	if err != nil {
		return false
	}

	return kubeletImage(mc.Provider()) == expectedImage
}

// kubeletImage returns the kubelet image from either config format: the
// KubeletConfig document (Talos v1.14+ contract) or machine.kubelet.image.
func kubeletImage(cfg talosconfig.Config) string {
	kubelet := cfg.K8sKubeletConfig()
	if kubelet == nil {
		return ""
	}
	return kubelet.Image()
}

// installImage returns the installer image from either config format: the
// UnattendedInstallConfig document (Talos v1.14+) or machine.install.image.
func installImage(cfg talosconfig.Config) string {
	if unattended := cfg.UnattendedInstallConfig(); unattended != nil {
		return unattended.InstallerImage()
	}
	if cfg.Machine() == nil || cfg.Machine().Install() == nil {
		return ""
	}
	return cfg.Machine().Install().Image()
}

// patchKubernetesImages patches the config with Kubernetes component images
//
//nolint:staticcheck // v1alpha1 image fields are deprecated in Talos v1.14 but remain the only place they live in v1alpha1-format configs
func (s *TalosClientService) patchKubernetesImages(cfg *v1alpha1config.Config, targetVersion string, isControlPlane bool) error {
	// Ensure machine config exists
	if cfg.MachineConfig == nil {
		cfg.MachineConfig = &v1alpha1config.MachineConfig{}
	}
	// Ensure kubelet config exists
	if cfg.MachineConfig.MachineKubelet == nil {
		cfg.MachineConfig.MachineKubelet = &v1alpha1config.KubeletConfig{}
	}

	// Set kubelet image (all nodes)
	cfg.MachineConfig.MachineKubelet.KubeletImage = fmt.Sprintf("ghcr.io/siderolabs/kubelet:%s", targetVersion)

	// Control plane nodes also need the control plane component images
	if isControlPlane {
		// Ensure cluster config exists for control plane components
		if cfg.ClusterConfig == nil {
			cfg.ClusterConfig = &v1alpha1config.ClusterConfig{}
		}

		// Set API server image
		if cfg.ClusterConfig.APIServerConfig == nil {
			cfg.ClusterConfig.APIServerConfig = &v1alpha1config.APIServerConfig{}
		}
		cfg.ClusterConfig.APIServerConfig.ContainerImage = fmt.Sprintf("registry.k8s.io/kube-apiserver:%s", targetVersion)

		// Set controller manager image
		if cfg.ClusterConfig.ControllerManagerConfig == nil {
			cfg.ClusterConfig.ControllerManagerConfig = &v1alpha1config.ControllerManagerConfig{}
		}
		cfg.ClusterConfig.ControllerManagerConfig.ContainerImage = fmt.Sprintf("registry.k8s.io/kube-controller-manager:%s", targetVersion)

		// Set scheduler image
		if cfg.ClusterConfig.SchedulerConfig == nil {
			cfg.ClusterConfig.SchedulerConfig = &v1alpha1config.SchedulerConfig{}
		}
		cfg.ClusterConfig.SchedulerConfig.ContainerImage = fmt.Sprintf("registry.k8s.io/kube-scheduler:%s", targetVersion)

		// Set proxy image
		if cfg.ClusterConfig.ProxyConfig == nil {
			cfg.ClusterConfig.ProxyConfig = &v1alpha1config.ProxyConfig{}
		}
		cfg.ClusterConfig.ProxyConfig.ContainerImage = fmt.Sprintf("registry.k8s.io/kube-proxy:%s", targetVersion)
	}

	return nil
}

// GetTalosVersion retrieves the current Talos version running on a node.
func (s *TalosClientService) GetTalosVersion(
	ctx context.Context,
	tClient *talosclient.Client,
	nodeIP string,
) (string, error) {
	nodeCtx := talosclient.WithNode(ctx, nodeIP)

	resp, err := tClient.Version(nodeCtx)
	if err != nil {
		return "", fmt.Errorf("failed to get Talos version from node %s: %w", nodeIP, err)
	}

	for _, msg := range resp.Messages {
		if msg.Version != nil {
			return msg.Version.Tag, nil
		}
	}

	return "", fmt.Errorf("no version information returned from node %s", nodeIP)
}

// bootIDPath holds the kernel's random ID for the current boot; it changes on
// every boot, kexec included.
const bootIDPath = "/proc/sys/kernel/random/boot_id"

// GetBootID returns the node's current boot ID, the way talosctl tells that a
// node it asked to reboot really did.
func (s *TalosClientService) GetBootID(
	ctx context.Context,
	tClient *talosclient.Client,
	nodeIP string,
) (string, error) {
	r, err := tClient.Read(talosclient.WithNode(ctx, nodeIP), bootIDPath)
	if err != nil {
		return "", fmt.Errorf("failed to read boot ID from node %s: %w", nodeIP, err)
	}
	defer func() { _ = r.Close() }()

	data, err := io.ReadAll(r)
	if err != nil {
		return "", fmt.Errorf("failed to read boot ID from node %s: %w", nodeIP, err)
	}
	bootID := strings.TrimSpace(string(data))
	if bootID == "" {
		return "", fmt.Errorf("empty boot ID from node %s", nodeIP)
	}
	return bootID, nil
}

// IsMachineRunning reports whether Talos on the node has finished booting:
// machine stage Running with every readiness condition met, the state
// talosctl waits for after a reboot. When it is not, the second return value
// says what Talos is still waiting for.
func (s *TalosClientService) IsMachineRunning(
	ctx context.Context,
	tClient *talosclient.Client,
	nodeIP string,
) (bool, string, error) {
	ms, err := safe.StateGetByID[*runtime.MachineStatus](talosclient.WithNode(ctx, nodeIP), tClient.COSI, runtime.MachineStatusID)
	if err != nil {
		return false, "", fmt.Errorf("failed to get machine status from node %s: %w", nodeIP, err)
	}

	spec := ms.TypedSpec()
	if spec.Stage == runtime.MachineStageRunning && spec.Status.Ready {
		return true, "", nil
	}

	unmet := make([]string, 0, len(spec.Status.UnmetConditions))
	for _, c := range spec.Status.UnmetConditions {
		unmet = append(unmet, c.Name)
	}
	detail := "stage " + spec.Stage.String()
	if len(unmet) > 0 {
		detail += ", waiting for " + strings.Join(unmet, ", ")
	}
	return false, detail, nil
}

// GetKubernetesVersion retrieves the current Kubernetes version from a node.
// This queries the Talos Version API which includes Kubernetes version info.
func (s *TalosClientService) GetKubernetesVersion(
	ctx context.Context,
	tClient *talosclient.Client,
	nodeIP string,
) (string, error) {
	nodeCtx := talosclient.WithNode(ctx, nodeIP)

	// The Version API returns both Talos and Kubernetes versions
	resp, err := tClient.Version(nodeCtx)
	if err != nil {
		return "", fmt.Errorf("failed to get version info from node %s: %w", nodeIP, err)
	}

	// The Version API doesn't directly expose Kubernetes version
	// Kubernetes version is managed via machine config, not runtime API
	// To get the actual running K8s version, query the Kubernetes API instead
	_ = resp // suppress unused warning

	return "", fmt.Errorf("kubernetes version retrieval from Talos API needs implementation - query Kubernetes API instead")
}

// IsEtcdHealthy checks if the etcd cluster is healthy.
// This should be called before performing upgrades to ensure cluster stability.
func (s *TalosClientService) IsEtcdHealthy(
	ctx context.Context,
	tClient *talosclient.Client,
	nodeIP string,
) (bool, error) {
	nodeCtx := talosclient.WithNode(ctx, nodeIP)

	// Use the ServiceInfo API to check etcd health
	services, err := tClient.ServiceInfo(nodeCtx, "etcd")
	if err != nil {
		return false, fmt.Errorf("failed to get etcd service info: %w", err)
	}

	for _, svc := range services {
		// svc.Service is *machineapi.ServiceInfo which has Id, State, Health fields directly
		if svc.Service != nil {
			if svc.Service.Id == "etcd" || svc.Service.GetId() == "etcd" {
				health := svc.Service.GetHealth()
				state := svc.Service.GetState()
				// Check if etcd is running and healthy
				if state == "Running" && health != nil && health.Healthy {
					return true, nil
				}
				vlog.Info(fmt.Sprintf("etcd service state: node=%s state=%s healthy=%v",
					nodeIP, state, health != nil && health.Healthy))
				return false, nil
			}
		}
	}

	return false, fmt.Errorf("etcd service not found on node %s", nodeIP)
}

// GetMachineConfigYAML fetches the current machine configuration from a node and returns it as YAML.
// This is useful for syncing the stored config templates after upgrades.
// The returned YAML contains only the machine and cluster config (v1alpha1.Config),
// suitable for storage as controlplane.yaml or worker.yaml templates.
func (s *TalosClientService) GetMachineConfigYAML(
	ctx context.Context,
	tClient *talosclient.Client,
	nodeIP string,
) ([]byte, error) {
	// Use WithNode (singular) - COSI methods don't support one-to-many proxying
	nodeCtx := talosclient.WithNode(ctx, nodeIP)

	// Fetch the current full machine config from the node via COSI
	mc, err := safe.StateGetByID[*config.MachineConfig](nodeCtx, tClient.COSI, config.ActiveID)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch machine config from node %s: %w", nodeIP, err)
	}

	provider := mc.Provider()

	// Serialize the config as YAML without comments for cleaner storage
	cfgBytes, err := provider.EncodeBytes(encoder.WithComments(encoder.CommentsDisabled))
	if err != nil {
		return nil, fmt.Errorf("failed to serialize machine config: %w", err)
	}

	return cfgBytes, nil
}

// GetMachineInstallImage fetches machine.install.image from a node's active machine config.
// Equivalent to: talosctl -n <node> get machineconfig -o jsonpath='{.spec.machine.install.image}'.
// Returns "" if the field isn't set on the node.
func (s *TalosClientService) GetMachineInstallImage(
	ctx context.Context,
	tClient *talosclient.Client,
	nodeIP string,
) (string, error) {
	nodeCtx := talosclient.WithNode(ctx, nodeIP)

	mc, err := safe.StateGetByID[*config.MachineConfig](nodeCtx, tClient.COSI, config.ActiveID)
	if err != nil {
		return "", fmt.Errorf("failed to fetch machine config from node %s: %w", nodeIP, err)
	}

	return installImage(mc.Provider()), nil
}

// GetInstalledExtensions returns the names of every system extension currently
// installed on the node, as reported by Talos's ExtensionStatus COSI resource
// (the same data source as `talosctl get extensions`). Names are returned
// verbatim — typically in the form "siderolabs/<name>". The list excludes
// Talos's own kernel-modules pseudo-extensions when those are reported.
//
// Equivalent to: talosctl -n <node> get extensions -o json | jq '.[].spec.metadata.name'.
func (s *TalosClientService) GetInstalledExtensions(
	ctx context.Context,
	tClient *talosclient.Client,
	nodeIP string,
) ([]string, error) {
	nodeCtx := talosclient.WithNode(ctx, nodeIP)

	statuses, err := safe.StateListAll[*runtime.ExtensionStatus](nodeCtx, tClient.COSI)
	if err != nil {
		return nil, fmt.Errorf("failed to list ExtensionStatus on node %s: %w", nodeIP, err)
	}

	names := make([]string, 0, statuses.Len())
	for ext := range statuses.All() {
		name := ext.TypedSpec().Metadata.Name
		if name == "" {
			continue
		}
		names = append(names, name)
	}
	return names, nil
}
