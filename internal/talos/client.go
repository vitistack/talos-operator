// Package talos implements the controller's TalosUpgrader against the Talos
// gRPC API. It is stateless: the talosconfig and node IP come with every call.
package talos

import (
	"context"
	"fmt"
	"net/http"
	"time"

	talosclient "github.com/siderolabs/talos/pkg/machinery/client"
	clientconfig "github.com/siderolabs/talos/pkg/machinery/client/config"

	"github.com/vitistack/talos-operator/internal/controller/outcome"
)

// Config holds the operator-wide settings for talking to Talos nodes.
type Config struct {
	// RPCTimeout bounds every call except Upgrade, image factory requests
	// included.
	RPCTimeout time.Duration
	// InstallTimeout bounds Upgrade, which pulls the installer and installs it.
	InstallTimeout time.Duration
	// RetryAfter is how long to wait before trying an unreachable node again.
	RetryAfter time.Duration
	// HTTPClient talks to the image factory; nil means http.DefaultClient.
	HTTPClient *http.Client
}

// Client talks to Talos nodes. It is safe for concurrent use.
type Client struct {
	cfg Config
}

// NewClient returns a Client using cfg.
func NewClient(cfg Config) *Client {
	return &Client{cfg: cfg}
}

// connect dials nodeIP directly, not through apid on another node, which may
// be the one rebooting. The caller closes the client.
func connect(ctx context.Context, talosconfig []byte, nodeIP string) (*talosclient.Client, error) {
	cfg, err := clientconfig.FromBytes(talosconfig)
	if err != nil {
		return nil, &outcome.RejectedError{Message: "Talos client configuration is invalid", Err: err}
	}
	tc, err := talosclient.New(ctx, talosclient.WithConfig(cfg), talosclient.WithEndpoints(nodeIP))
	if err != nil {
		return nil, &outcome.RejectedError{Message: "Talos client configuration is invalid", Err: fmt.Errorf("creating Talos client for %s: %w", nodeIP, err)}
	}
	return tc, nil
}
