package talos

import (
	"testing"

	"github.com/siderolabs/talos/pkg/machinery/extensions"
)

const (
	testSchematicID = "abc123"
	testPlatform    = "nocloud"
)

func TestInstalledImage(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		extensions []extensions.Metadata
		want       InstalledImage
	}{
		{
			name: "image factory node",
			extensions: []extensions.Metadata{
				{Name: "iscsi-tools", Version: "v0.2.0"},
				{Name: "schematic", Version: testSchematicID},
			},
			want: InstalledImage{SchematicID: testSchematicID, Platform: testPlatform},
		},
		{
			name:       "node not installed from an image factory",
			extensions: []extensions.Metadata{{Name: "iscsi-tools", Version: "v0.2.0"}},
			want:       InstalledImage{Platform: testPlatform},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			n := runningNode()
			n.platform = testPlatform
			n.extensions = tt.extensions
			ip, tc := n.start(t)

			got, err := testClient().InstalledImage(t.Context(), tc, ip)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("InstalledImage() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestInstalledImageWithoutPlatformIsError(t *testing.T) {
	t.Parallel()
	n := runningNode()
	ip, tc := n.start(t)

	if _, err := testClient().InstalledImage(t.Context(), tc, ip); err == nil {
		t.Error("InstalledImage() err = nil, want an error for a node without platform metadata")
	}
}

func TestInstalledImageUnreachableIsRetry(t *testing.T) {
	t.Parallel()
	n := runningNode()
	_, tc := n.start(t)

	_, err := testClient().InstalledImage(t.Context(), tc, "127.0.0.1:1")
	checkErr(t, err, true, false)
}
