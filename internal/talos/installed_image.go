package talos

import (
	"context"

	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/siderolabs/talos/pkg/machinery/constants"
	"github.com/siderolabs/talos/pkg/machinery/resources/runtime"
)

// InstalledImage is the image a node booted from.
type InstalledImage struct {
	// SchematicID is the image factory schematic, or "" when the node was not
	// installed from an image factory image.
	SchematicID string
	// Platform is the Talos platform, e.g. nocloud.
	Platform string
}

// InstalledImage reads the schematic and platform of the image the node runs.
// The image factory adds the schematic as an extension named "schematic"
// whose version is the schematic ID.
func (c *Client) InstalledImage(ctx context.Context, talosconfig []byte, nodeIP string) (InstalledImage, error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.RPCTimeout)
	defer cancel()

	tc, err := connect(ctx, talosconfig, nodeIP)
	if err != nil {
		return InstalledImage{}, err
	}
	defer func() { _ = tc.Close() }()

	platform, err := safe.StateGetByID[*runtime.PlatformMetadata](ctx, tc.COSI, runtime.PlatformMetadataID)
	if err != nil {
		return InstalledImage{}, c.mapError(err, "reading platform of "+nodeIP)
	}
	exts, err := safe.StateListAll[*runtime.ExtensionStatus](ctx, tc.COSI)
	if err != nil {
		return InstalledImage{}, c.mapError(err, "reading extensions of "+nodeIP)
	}

	image := InstalledImage{Platform: platform.TypedSpec().Platform}
	for ext := range exts.All() {
		if m := ext.TypedSpec().Metadata; m.Name == constants.ImageFactorySchematicExtensionName {
			image.SchematicID = m.Version
		}
	}
	return image, nil
}
