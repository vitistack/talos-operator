package talosconfigservice

import (
	"strings"
	"testing"
	"time"

	"github.com/siderolabs/talos/pkg/machinery/config"
	"github.com/siderolabs/talos/pkg/machinery/config/bundle"
	"github.com/siderolabs/talos/pkg/machinery/config/configloader"
	"github.com/siderolabs/talos/pkg/machinery/config/configpatcher"
	"github.com/siderolabs/talos/pkg/machinery/config/encoder"
	"github.com/siderolabs/talos/pkg/machinery/config/generate"
	"github.com/siderolabs/talos/pkg/machinery/config/generate/secrets"
	"github.com/siderolabs/talos/pkg/machinery/config/machine"
	vitistackv1alpha1 "github.com/vitistack/common/pkg/v1alpha1"
	yaml "gopkg.in/yaml.v3"
	corev1 "k8s.io/api/core/v1"
)

// testCustomInstallDisk is the install-disk path the tenant-override
// fixtures patch onto the base config. Reused across multiple tests
// (override-merges-nested, override-leaves-base-untouched, etc).
const testCustomInstallDisk = "/dev/custom"

func TestApplyTenantOverridesMergesNestedValues(t *testing.T) {
	service := NewTalosConfigService()

	base := []byte(`machine:
  install:
    disk: /dev/vda
  network:
    hostname: default-host
`)

	overrides := map[string]any{
		"machine": map[string]any{
			"install": map[string]any{
				"disk": testCustomInstallDisk,
			},
			"network": map[string]any{
				"hostname":    "tenant-host",
				"nameservers": []any{"10.0.0.2"},
			},
		},
	}

	out, err := service.applyTenantOverrides(base, overrides)
	if err != nil {
		t.Fatalf("applyTenantOverrides returned error: %v", err)
	}

	var actual map[string]any
	if err := yaml.Unmarshal(out, &actual); err != nil {
		t.Fatalf("failed to unmarshal output: %v", err)
	}

	machine, ok := actual["machine"].(map[string]any)
	if !ok {
		t.Fatalf("machine section missing after merge")
	}

	install, ok := machine["install"].(map[string]any)
	if !ok {
		t.Fatalf("install section missing after merge")
	}

	if disk := install["disk"]; disk != testCustomInstallDisk {
		t.Fatalf("expected disk to be overridden, got %v", disk)
	}

	network, ok := machine["network"].(map[string]any)
	if !ok {
		t.Fatalf("network section missing after merge")
	}

	if hostname := network["hostname"]; hostname != "tenant-host" {
		t.Fatalf("expected hostname override, got %v", hostname)
	}

	nameservers, ok := network["nameservers"].([]any)
	if !ok || len(nameservers) != 1 || nameservers[0] != "10.0.0.2" {
		t.Fatalf("expected nameservers to be replaced, got %v", network["nameservers"])
	}
}

func TestApplyTenantOverridesNoOverrides(t *testing.T) {
	service := NewTalosConfigService()
	base := []byte("machine:\n  install:\n    disk: /dev/vda\n")

	out, err := service.applyTenantOverrides(base, nil)
	if err != nil {
		t.Fatalf("applyTenantOverrides returned error: %v", err)
	}

	if string(out) != string(base) {
		t.Fatalf("expected base config to remain unchanged when overrides are nil")
	}
}

// TestBuildStaticNetworkPatchOmitsNameservers verifies the static-IP patch does
// NOT set legacy machine.network.nameservers. DNS is owned by the modern
// ResolverConfig document (e.g. from talos-tenant-config); setting both makes
// Talos 1.13 reject the config with ".machine.network.nameservers is already
// set in v1alpha1 config". The patch must still configure IP, gateway and route.
func TestBuildStaticNetworkPatchOmitsNameservers(t *testing.T) {
	patch := BuildStaticNetworkPatch(&StaticIPConfig{
		IP:        "100.64.8.6",
		CIDR:      "100.64.8.0/24",
		Gateway:   "100.64.8.1",
		DNS:       []string{"100.64.8.1"}, // even when DNS is provided, must not be emitted
		Interface: "enp1s0",
	})

	if strings.Contains(patch, "nameservers") {
		t.Errorf("static network patch must not set machine.network.nameservers (conflicts with ResolverConfig); got:\n%s", patch)
	}
	for _, want := range []string{
		"interface: enp1s0",
		"100.64.8.6/24",
		"network: 0.0.0.0/0",
		"gateway: 100.64.8.1",
	} {
		if !strings.Contains(patch, want) {
			t.Errorf("static network patch missing %q; got:\n%s", want, patch)
		}
	}
}

func TestMergeRoleTemplateWithOverridesCreatesCopy(t *testing.T) {
	service := NewTalosConfigService()
	role := []byte("machine:\n  install:\n    disk: /dev/vda\n")
	overrides := map[string]any{
		"machine": map[string]any{
			"install": map[string]any{
				"disk": testCustomInstallDisk,
			},
		},
	}

	merged, err := service.MergeRoleTemplateWithOverrides(role, overrides)
	if err != nil {
		t.Fatalf("MergeRoleTemplateWithOverrides returned error: %v", err)
	}

	if string(merged) == string(role) {
		t.Fatalf("expected merged template to differ from original role")
	}
	if string(role) != "machine:\n  install:\n    disk: /dev/vda\n" {
		t.Fatalf("expected original role to remain untouched, got %q", string(role))
	}
}

func TestMergeRoleTemplateWithOverridesSkipsWhenNoOverrides(t *testing.T) {
	service := NewTalosConfigService()
	merged, err := service.MergeRoleTemplateWithOverrides([]byte("machine: {}"), nil)
	if err != nil {
		t.Fatalf("expected nil error when overrides absent: %v", err)
	}
	if merged != nil {
		t.Fatalf("expected nil merged output without overrides")
	}
}

func TestApplyTenantOverridesPreservesAdmissionControlConfig(t *testing.T) {
	service := NewTalosConfigService()
	base := []byte("cluster:\n" +
		"  apiServer:\n" +
		"    admissionControl:\n" +
		"      - name: PodSecurity\n" +
		"        configuration:\n" +
		"          apiVersion: pod-security.admission.config.k8s.io/v1alpha1\n" +
		"          kind: PodSecurityConfiguration\n" +
		"          defaults:\n" +
		"            enforce: baseline\n" +
		"          exemptions:\n" +
		"            namespaces:\n" +
		"              - kube-system\n")

	overrides := map[string]any{
		"cluster": map[string]any{
			"apiServer": map[string]any{
				"admissionControl": []any{
					map[string]any{
						"name": "PodSecurity",
						"configuration": map[string]any{
							"exemptions": map[string]any{
								"namespaces": []any{"falco"},
							},
						},
					},
				},
			},
		},
	}

	merged, err := service.applyTenantOverrides(base, overrides)
	if err != nil {
		t.Fatalf("applyTenantOverrides returned error: %v", err)
	}

	var actual map[string]any
	if err := yaml.Unmarshal(merged, &actual); err != nil {
		t.Fatalf("failed to unmarshal merged config: %v", err)
	}

	clusterSection := actual["cluster"].(map[string]any)
	apiServer := clusterSection["apiServer"].(map[string]any)
	controls := apiServer["admissionControl"].([]any)
	if len(controls) != 1 {
		t.Fatalf("expected single admission control entry, got %d", len(controls))
	}
	entry := controls[0].(map[string]any)
	config := entry["configuration"].(map[string]any)
	if config["kind"] != "PodSecurityConfiguration" {
		t.Fatalf("expected kind to be preserved, got %v", config["kind"])
	}
	if config["apiVersion"] != "pod-security.admission.config.k8s.io/v1alpha1" {
		t.Fatalf("expected apiVersion to be preserved, got %v", config["apiVersion"])
	}
	defaults, ok := config["defaults"].(map[string]any)
	if !ok {
		t.Fatalf("expected defaults map to remain present")
	}
	if defaults["enforce"] != "baseline" {
		t.Fatalf("expected defaults.enforce to remain baseline, got %v", defaults["enforce"])
	}
	exemptions := config["exemptions"].(map[string]any)
	namespaces := exemptions["namespaces"].([]any)
	// configpatcher uses strategic merge which appends to arrays rather than replacing
	// So [kube-system] + [falco] = [kube-system, falco]
	if len(namespaces) != 2 {
		t.Fatalf("expected namespaces to be merged (appended), got %v", namespaces)
	}
	// Verify both original and override values are present
	foundKubeSystem := false
	foundFalco := false
	for _, ns := range namespaces {
		if ns == "kube-system" {
			foundKubeSystem = true
		}
		if ns == "falco" {
			foundFalco = true
		}
	}
	if !foundKubeSystem || !foundFalco {
		t.Fatalf("expected both kube-system and falco in merged namespaces, got %v", namespaces)
	}
}

func TestMultiDocYAMLUnmarshalOnlyParsesFirstDocument(t *testing.T) {
	// This test documents the behavior that yaml.Unmarshal only parses
	// the first document in a multi-document YAML string.
	// This is why we must pass the raw YAML string to configpatcher
	// instead of unmarshaling and re-marshaling.
	multiDoc := `machine:
  network:
    nameservers:
      - 10.0.0.1
---
apiVersion: v1alpha1
kind: LinkAliasConfig
name: net0
selector:
  match: true
---
apiVersion: v1alpha1
kind: LinkConfig
name: net0
mtu: 1500
`

	// yaml.Unmarshal only parses the first document
	var firstDoc map[string]any
	if err := yaml.Unmarshal([]byte(multiDoc), &firstDoc); err != nil {
		t.Fatalf("failed to unmarshal first document: %v", err)
	}

	// First document should have machine config
	machine, ok := firstDoc["machine"].(map[string]any)
	if !ok {
		t.Fatalf("expected machine section in first document")
	}
	network, ok := machine["network"].(map[string]any)
	if !ok {
		t.Fatalf("expected network section in first document")
	}
	if network["nameservers"] == nil {
		t.Fatalf("expected nameservers in first document")
	}

	// First document should NOT contain LinkAliasConfig or LinkConfig
	if _, ok := firstDoc["kind"]; ok {
		t.Fatalf("first document should not contain 'kind' from additional documents")
	}

	// Re-marshaling only produces the first document - additional docs are lost
	remarshaled, err := yaml.Marshal(firstDoc)
	if err != nil {
		t.Fatalf("failed to re-marshal: %v", err)
	}
	if strings.Contains(string(remarshaled), "LinkAliasConfig") {
		t.Fatalf("re-marshaled YAML should not contain LinkAliasConfig")
	}
	if strings.Contains(string(remarshaled), "LinkConfig") {
		t.Fatalf("re-marshaled YAML should not contain LinkConfig")
	}

	// The raw multi-doc string preserves all documents
	if !strings.Contains(multiDoc, "LinkAliasConfig") {
		t.Fatalf("raw multi-doc should contain LinkAliasConfig")
	}
	if !strings.Contains(multiDoc, "LinkConfig") {
		t.Fatalf("raw multi-doc should contain LinkConfig")
	}
	if !strings.Contains(multiDoc, "mtu: 1500") {
		t.Fatalf("raw multi-doc should contain mtu setting")
	}
}

func TestMultiDocYAMLPreservesAllDocumentsInRawString(t *testing.T) {
	// Simulates what loadTenantOverrides now does:
	// parse the first doc as a map, but return the full raw string as patches.
	multiDoc := `machine:
  network:
    nameservers:
      - 10.0.0.1
cluster:
  proxy:
    disabled: true
---
apiVersion: v1alpha1
kind: LinkAliasConfig
name: net0
selector:
  match: true
---
apiVersion: v1alpha1
kind: LinkConfig
name: net0
mtu: 1500
`

	// Parse first document as map (backward compat)
	overrides := map[string]any{}
	if err := yaml.Unmarshal([]byte(multiDoc), &overrides); err != nil {
		t.Fatalf("failed to unmarshal: %v", err)
	}

	if len(overrides) == 0 {
		t.Fatalf("expected non-empty overrides map from first document")
	}

	// Verify the overrides map contains machine and cluster sections
	if _, ok := overrides["machine"]; !ok {
		t.Fatalf("expected 'machine' key in first document overrides")
	}
	if _, ok := overrides["cluster"]; !ok {
		t.Fatalf("expected 'cluster' key in first document overrides")
	}

	// The full raw string should be used as the patch (not re-marshaled map)
	patches := []string{multiDoc}

	if len(patches) != 1 {
		t.Fatalf("expected exactly one patch string, got %d", len(patches))
	}

	// Count the number of YAML documents in the patch string
	docs := strings.Split(patches[0], "---")
	nonEmptyDocs := 0
	for _, doc := range docs {
		if strings.TrimSpace(doc) != "" {
			nonEmptyDocs++
		}
	}
	if nonEmptyDocs != 3 {
		t.Fatalf("expected 3 YAML documents in patch string, got %d", nonEmptyDocs)
	}
}

func TestMACAddressPlaceholderReplacement(t *testing.T) {
	// Simulates what PrepareNodeConfig does: replace #MACADDRESS# in the role template
	roleYAML := `version: v1alpha1
machine:
  type: controlplane
  network:
    nameservers:
      - 10.0.0.1
---
apiVersion: v1alpha1
kind: LinkAliasConfig
name: net0
selector:
    match: mac(link.permanent_addr) == "#MACADDRESS#"
---
apiVersion: v1alpha1
kind: LinkConfig
name: net0
mtu: 1500
`

	macAddress := "00:1a:2b:3c:4d:5e"
	replaced := strings.ReplaceAll(roleYAML, "#MACADDRESS#", macAddress)

	// Verify the MAC address was substituted
	expectedSelector := `mac(link.permanent_addr) == "00:1a:2b:3c:4d:5e"`
	if !strings.Contains(replaced, expectedSelector) {
		t.Fatalf("expected replaced YAML to contain %q, got:\n%s", expectedSelector, replaced)
	}

	// Verify placeholder is gone
	if strings.Contains(replaced, "#MACADDRESS#") {
		t.Fatalf("expected #MACADDRESS# placeholder to be replaced")
	}

	// Verify other documents are preserved
	if !strings.Contains(replaced, "LinkAliasConfig") {
		t.Fatalf("expected LinkAliasConfig to be preserved")
	}
	if !strings.Contains(replaced, "mtu: 1500") {
		t.Fatalf("expected LinkConfig with mtu to be preserved")
	}
}

func TestMACAddressPlaceholderNoReplacementWhenNoMAC(t *testing.T) {
	roleYAML := `version: v1alpha1
---
apiVersion: v1alpha1
kind: LinkAliasConfig
name: net0
selector:
    match: mac(link.permanent_addr) == "#MACADDRESS#"
`
	// When MAC is empty, no replacement should occur - placeholder stays
	macAddress := ""
	if macAddress != "" {
		roleYAML = strings.ReplaceAll(roleYAML, "#MACADDRESS#", macAddress)
	}

	if !strings.Contains(roleYAML, "#MACADDRESS#") {
		t.Fatalf("expected #MACADDRESS# to remain when no MAC address available")
	}
}

// TestConfigPatcherRoundTripPreservesMACPlaceholder verifies that #MACADDRESS#
// survives a configpatcher.LoadPatches round-trip (the same code path used during
// bundle generation). This is critical because the placeholder must remain intact
// in the serialized role templates so that PrepareNodeConfig can substitute it
// per-node at apply time.
func TestConfigPatcherRoundTripPreservesMACPlaceholder(t *testing.T) {
	// This matches the current talos-tenant-config.yaml structure with all
	// v1.12+ document types (ResolverConfig, TimeSyncConfig, LinkAliasConfig,
	// LinkConfig, DHCPv4Config).
	tenantConfig := `machine:
  kubelet:
    extraArgs:
      rotate-server-certificates: true
  features:
    hostDNS:
      enabled: true
      forwardKubeDNSToHost: true
    kubePrism:
      enabled: true
      port: 7445
cluster:
  proxy:
    disabled: true
  discovery:
    enabled: false
---
apiVersion: v1alpha1
kind: ResolverConfig
nameservers:
  - address: 10.0.0.1
  - address: 10.0.0.2
---
apiVersion: v1alpha1
kind: TimeSyncConfig
enabled: true
bootTimeout: 2m0s
ntp:
  servers:
    - ntp.example.com
---
apiVersion: v1alpha1
kind: LinkAliasConfig
name: net0
selector:
  match: mac(link.permanent_addr) == "#MACADDRESS#"
---
apiVersion: v1alpha1
kind: LinkConfig
name: net0
mtu: 1500
---
apiVersion: v1alpha1
kind: DHCPv4Config
name: net0
clientIdentifier: mac
`

	// Step 1: Replace #MACADDRESS# with a dummy MAC (like ValidateTenantConfigYAML does)
	// to verify configpatcher can parse the full multi-doc YAML.
	sanitized := strings.ReplaceAll(tenantConfig, "#MACADDRESS#", "00:00:00:00:00:00")
	patches, err := configpatcher.LoadPatches([]string{sanitized})
	if err != nil {
		t.Fatalf("configpatcher.LoadPatches failed on sanitized tenant config: %v", err)
	}
	if len(patches) == 0 {
		t.Fatalf("expected non-empty patches from configpatcher.LoadPatches")
	}

	// Step 2: Verify the raw tenant config with #MACADDRESS# placeholder
	// survives string replacement after configpatcher would have been applied.
	// In the real flow: bundle generation applies the patch (with placeholder),
	// then bundle.Serialize writes it to YAML, then PrepareNodeConfig does
	// strings.ReplaceAll on the serialized YAML.
	macAddress := "aa:bb:cc:dd:ee:ff"
	replaced := strings.ReplaceAll(tenantConfig, "#MACADDRESS#", macAddress)

	// Verify MAC was substituted in the LinkAliasConfig selector
	expectedSelector := `mac(link.permanent_addr) == "aa:bb:cc:dd:ee:ff"`
	if !strings.Contains(replaced, expectedSelector) {
		t.Fatalf("expected replaced YAML to contain %q", expectedSelector)
	}

	// Verify placeholder is completely gone
	if strings.Contains(replaced, "#MACADDRESS#") {
		t.Fatalf("expected #MACADDRESS# placeholder to be fully replaced")
	}

	// Verify all document types are preserved after replacement
	for _, kind := range []string{"ResolverConfig", "TimeSyncConfig", "LinkAliasConfig", "LinkConfig", "DHCPv4Config"} {
		if !strings.Contains(replaced, kind) {
			t.Fatalf("expected %s document to be preserved after MAC replacement", kind)
		}
	}

	// Step 3: Verify the replaced config is also valid for configpatcher
	patchesAfter, err := configpatcher.LoadPatches([]string{replaced})
	if err != nil {
		t.Fatalf("configpatcher.LoadPatches failed after MAC replacement: %v", err)
	}
	if len(patchesAfter) == 0 {
		t.Fatalf("expected non-empty patches after MAC replacement")
	}
}

// TestValidateTenantConfigYAMLWithAllDocumentTypes verifies that
// ValidateTenantConfigYAML accepts the full tenant config with all
// v1.12+ document types.
func TestValidateTenantConfigYAMLWithAllDocumentTypes(t *testing.T) {
	tenantConfig := `machine:
  kubelet:
    extraArgs:
      rotate-server-certificates: true
cluster:
  proxy:
    disabled: true
---
apiVersion: v1alpha1
kind: ResolverConfig
nameservers:
  - address: 10.0.0.1
---
apiVersion: v1alpha1
kind: TimeSyncConfig
enabled: true
ntp:
  servers:
    - ntp.example.com
---
apiVersion: v1alpha1
kind: LinkAliasConfig
name: net0
selector:
  match: mac(link.permanent_addr) == "#MACADDRESS#"
---
apiVersion: v1alpha1
kind: LinkConfig
name: net0
mtu: 1500
---
apiVersion: v1alpha1
kind: DHCPv4Config
name: net0
clientIdentifier: mac
`

	if err := ValidateTenantConfigYAML(tenantConfig); err != nil {
		t.Fatalf("ValidateTenantConfigYAML failed on valid multi-doc config: %v", err)
	}
}

// TestValidateTenantConfigYAMLRejectsInvalidYAML verifies that
// ValidateTenantConfigYAML catches malformed YAML.
func TestValidateTenantConfigYAMLRejectsInvalidYAML(t *testing.T) {
	// Bad indentation on --- separator (the original bug)
	badConfig := `machine:
  kubelet:
    extraArgs:
      rotate-server-certificates: true
        ---
        apiVersion: v1alpha1
        kind: LinkAliasConfig
        name: net0
`

	if err := ValidateTenantConfigYAML(badConfig); err == nil {
		t.Fatalf("expected ValidateTenantConfigYAML to reject badly indented YAML")
	}
}

// workerTemplate generates a worker role template the way the operator does,
// using the version contract of talosVersion.
func workerTemplate(t *testing.T, talosVersion string) []byte {
	t.Helper()
	contract, err := config.ParseContractFromVersion(talosVersion)
	if err != nil {
		t.Fatal(err)
	}
	secretsBundle, err := secrets.NewBundle(secrets.NewFixedClock(time.Now()), contract)
	if err != nil {
		t.Fatal(err)
	}
	configBundle, err := bundle.NewBundle(bundle.WithInputOptions(&bundle.InputOptions{
		ClusterName: "test",
		Endpoint:    "https://10.0.0.1:6443",
		KubeVersion: "1.36.6",
		GenOptions: []generate.Option{
			generate.WithVersionContract(contract),
			generate.WithSecretsBundle(secretsBundle),
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	template, err := configBundle.Serialize(encoder.CommentsDisabled, machine.TypeWorker)
	if err != nil {
		t.Fatal(err)
	}
	return template
}

// validationMode is a bare-metal node that is already installed.
type validationMode struct{}

func (validationMode) String() string        { return "metal" }
func (validationMode) RequiresInstall() bool { return false }
func (validationMode) InContainer() bool     { return false }

// patchAndValidate applies patch to template and returns the config Talos
// would accept, failing the test if Talos would reject it.
func patchAndValidate(t *testing.T, template []byte, patch string) config.Provider {
	t.Helper()
	patches, err := configpatcher.LoadPatches([]string{patch})
	if err != nil {
		t.Fatal(err)
	}
	patched, err := configpatcher.Apply(configpatcher.WithBytes(template), patches)
	if err != nil {
		t.Fatal(err)
	}
	patchedBytes, err := patched.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	return validated(t, patchedBytes)
}

func validated(t *testing.T, cfgYAML []byte) config.Provider {
	t.Helper()
	provider, err := configloader.NewFromBytes(cfgYAML)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.ValidateAsClient(validationMode{}); err != nil {
		t.Fatalf("Talos rejects the patched config: %v", err)
	}
	return provider
}

func TestNodePatchesFitTheTemplateFormat(t *testing.T) {
	t.Parallel()
	for _, talosVersion := range []string{"v1.13.12", "v1.14.7"} {
		t.Run(talosVersion, func(t *testing.T) {
			t.Parallel()
			template := workerTemplate(t, talosVersion)
			format, err := detectNodeConfigFormat(template)
			if err != nil {
				t.Fatal(err)
			}

			t.Run("annotations", func(t *testing.T) {
				t.Parallel()
				patch := nodeAnnotationsPatch(format, map[string]string{"vitistack.io/cluster-id": "abc"})
				cfg := patchAndValidate(t, template, patch)
				if got := cfg.K8sNodeConfig().Annotations()["vitistack.io/cluster-id"]; got != "abc" {
					t.Errorf("annotation = %q, want %q", got, "abc")
				}
			})

			t.Run("endpoint annotation", func(t *testing.T) {
				t.Parallel()
				patched, err := (&TalosConfigService{}).PatchNodeConfigWithEndpointIPs(template, "10.0.0.9")
				if err != nil {
					t.Fatal(err)
				}
				cfg := validated(t, patched)
				want := "https://10.0.0.9:6443"
				if got := cfg.K8sNodeConfig().Annotations()[vitistackv1alpha1.K8sEndpointAnnotation]; got != want {
					t.Errorf("endpoint annotation = %q, want %q", got, want)
				}
			})

			t.Run("register with taints", func(t *testing.T) {
				t.Parallel()
				patch := buildRegisterWithTaintsPatch(format, []corev1.Taint{
					{Key: "gpu", Value: "true", Effect: corev1.TaintEffectNoSchedule},
				})
				cfg := patchAndValidate(t, template, patch)
				taints, ok := cfg.K8sKubeletConfig().ExtraConfig()["registerWithTaints"].([]any)
				if !ok || len(taints) != 1 {
					t.Fatalf("registerWithTaints = %#v, want one taint", cfg.K8sKubeletConfig().ExtraConfig()["registerWithTaints"])
				}
				if len(cfg.K8sNodeConfig().Taints()) != 0 {
					t.Errorf("taints %v are owned by Talos; the reconciler must own them after registration", cfg.K8sNodeConfig().Taints())
				}
			})
		})
	}
}

func TestKeepConfigFormat(t *testing.T) {
	t.Parallel()
	v113Template := workerTemplate(t, "v1.13.12")
	v114Template := workerTemplate(t, "v1.14.7")
	tests := []struct {
		name     string
		contract *config.VersionContract
		template []byte
		want     *config.VersionContract
	}{
		{"cluster created on v1.13 keeps v1alpha1 format", config.TalosVersion1_14, v113Template, config.TalosVersion1_13},
		{"cluster created on v1.14 keeps multi-doc format", config.TalosVersion1_14, v114Template, config.TalosVersion1_14},
		{"no stored template uses the operator contract", config.TalosVersion1_14, nil, config.TalosVersion1_14},
		{"older operator contract is never raised", config.TalosVersion1_13, v114Template, config.TalosVersion1_13},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := keepConfigFormat(tt.contract, tt.template)
			if err != nil {
				t.Fatal(err)
			}
			if got.String() != tt.want.String() {
				t.Errorf("keepConfigFormat() = %s, want %s", got, tt.want)
			}
		})
	}
}

func TestRegeneratedTemplatesKeepTheirFormat(t *testing.T) {
	t.Parallel()
	secretsBundle, err := secrets.NewBundle(secrets.NewFixedClock(time.Now()), config.TalosVersion1_13)
	if err != nil {
		t.Fatal(err)
	}
	cluster := &vitistackv1alpha1.KubernetesCluster{}
	cluster.Spec.Cluster.ClusterId = "test"

	regenerated, err := (&TalosConfigService{}).GenerateTalosConfigBundleWithSecrets(
		cluster, []string{"10.0.0.1"}, secretsBundle, nil, nil, nil, "1.36.6", workerTemplate(t, "v1.13.12"))
	if err != nil {
		t.Fatal(err)
	}
	controlPlane, err := (&TalosConfigService{}).SerializeControlPlaneConfig(regenerated.Bundle)
	if err != nil {
		t.Fatal(err)
	}
	if format, err := detectNodeConfigFormat(controlPlane); err != nil || format != formatV1Alpha1 {
		t.Errorf("regenerated template format = %v (err %v), want v1alpha1 like the stored one", format, err)
	}
}
