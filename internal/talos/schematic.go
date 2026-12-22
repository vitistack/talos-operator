package talos

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"time"

	"go.yaml.in/yaml/v4"

	"github.com/vitistack/talos-operator/internal/controller/outcome"
)

// schematic is the image factory's schematic, reduced to what we set.
type schematic struct {
	Customization struct {
		SystemExtensions *systemExtensions `yaml:"systemExtensions,omitempty"`
	} `yaml:"customization"`
}

type systemExtensions struct {
	OfficialExtensions []string `yaml:"officialExtensions"`
}

// maxFactoryAnswer bounds how much of the factory's answer we read.
const maxFactoryAnswer = 64 << 10

// SchematicID asks the image factory at host factory for the ID of the
// schematic with these official extensions. The factory derives the ID from
// the content, so the extensions are sorted and deduplicated first.
func (c *Client) SchematicID(ctx context.Context, factory string, extensions []string) (string, error) {
	body, err := schematicYAML(extensions)
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, c.cfg.RPCTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+factory+"/schematics", bytes.NewReader(body))
	if err != nil {
		return "", &outcome.RejectedError{Message: "Image factory address is invalid", Err: err}
	}
	req.Header.Set("Content-Type", "application/yaml")

	resp, err := cmp.Or(c.cfg.HTTPClient, http.DefaultClient).Do(req)
	if err != nil {
		return "", &outcome.RetryError{Message: "Image factory is unreachable", RetryAfter: c.cfg.RetryAfter, Err: err}
	}
	defer func() { _ = resp.Body.Close() }() // read-only body; nothing to report
	answer, err := io.ReadAll(io.LimitReader(resp.Body, maxFactoryAnswer))
	if err != nil {
		return "", &outcome.RetryError{Message: "Image factory is unreachable", RetryAfter: c.cfg.RetryAfter, Err: err}
	}
	if err := factoryStatusError(resp.StatusCode, c.cfg.RetryAfter); err != nil {
		return "", err
	}
	var created struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(answer, &created); err != nil {
		return "", fmt.Errorf("decoding image factory answer: %w", err)
	}
	if created.ID == "" {
		return "", fmt.Errorf("image factory answered without a schematic ID")
	}
	return created.ID, nil
}

// schematicYAML encodes the schematic for the sorted, deduplicated extensions.
func schematicYAML(extensions []string) ([]byte, error) {
	var s schematic
	if len(extensions) > 0 {
		sorted := slices.Compact(slices.Sorted(slices.Values(extensions)))
		s.Customization.SystemExtensions = &systemExtensions{OfficialExtensions: sorted}
	}
	body, err := yaml.Marshal(s)
	if err != nil {
		return nil, fmt.Errorf("encoding schematic: %w", err)
	}
	return body, nil
}

// factoryStatusError maps a non-success status. Only 400 means the factory
// refused the schematic; anything else may come from a proxy or a passing
// fault, so it is retried rather than recorded as permanent.
func factoryStatusError(status int, retryAfter time.Duration) error {
	switch {
	case status >= 200 && status < 300:
		return nil
	case status == http.StatusBadRequest:
		return &outcome.RejectedError{Message: "Image factory refused the extensions", Err: fmt.Errorf("image factory answered %d", status)}
	default:
		return &outcome.RetryError{Message: "Image factory is unavailable", RetryAfter: retryAfter, Err: fmt.Errorf("image factory answered %d", status)}
	}
}
