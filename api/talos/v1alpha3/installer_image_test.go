package v1alpha3

import (
	"slices"
	"testing"
)

const iscsiTools = "siderolabs/iscsi-tools"

func TestInstallerImageRef(t *testing.T) {
	t.Parallel()
	image := InstallerImage{Factory: "factory.example", Platform: "nocloud"}
	got := image.Ref("abc123", "v1.14.2")
	if want := "factory.example/nocloud-installer/abc123:v1.14.2"; got != want {
		t.Errorf("Ref = %q, want %q", got, want)
	}
}

func TestInstallerExtensions(t *testing.T) {
	t.Parallel()
	spec := TalosConfigTemplateSpec{
		Image: InstallerImage{Extensions: []string{iscsiTools}},
		MachineClasses: map[string]MachineClassIntent{
			"gpu": {Extensions: []string{"siderolabs/nvidia"}},
		},
	}
	tests := []struct {
		className string
		want      []string
	}{
		{className: "gpu", want: []string{iscsiTools, "siderolabs/nvidia"}},
		{className: "small", want: []string{iscsiTools}},
	}
	for _, tt := range tests {
		t.Run(tt.className, func(t *testing.T) {
			t.Parallel()
			if got := spec.InstallerExtensions(tt.className); !slices.Equal(got, tt.want) {
				t.Errorf("InstallerExtensions(%q) = %v, want %v", tt.className, got, tt.want)
			}
		})
	}
}

// TestInstallerExtensionsKeepsSpec guards against appending to the image's
// slice: a class's extensions must not leak into the template.
func TestInstallerExtensionsKeepsSpec(t *testing.T) {
	t.Parallel()
	image := make([]string, 1, 4)
	image[0] = iscsiTools
	spec := TalosConfigTemplateSpec{
		Image:          InstallerImage{Extensions: image},
		MachineClasses: map[string]MachineClassIntent{"a": {Extensions: []string{"a"}}, "b": {Extensions: []string{"b"}}},
	}
	a := spec.InstallerExtensions("a")
	_ = spec.InstallerExtensions("b")
	if !slices.Equal(a, []string{iscsiTools, "a"}) {
		t.Errorf("extensions of class a = %v after asking for class b", a)
	}
}
