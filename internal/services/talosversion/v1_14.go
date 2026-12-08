//nolint:dupl // Each version adapter intentionally has similar structure
package talosversion

// V1_14Adapter handles Talos v1.14.x configuration
type V1_14Adapter struct {
	multiDocAdapter
}

// NewV1_14Adapter creates a new v1.14.x adapter
func NewV1_14Adapter() *V1_14Adapter {
	return &V1_14Adapter{
		multiDocAdapter: multiDocAdapter{
			baseAdapter: baseAdapter{
				config: adapterConfig{
					version:           versionV1_14,
					kubernetesVersion: "1.37.1",
					etcdVersion:       "3.7.4",
					etcdRegistry:      defaultEtcdRegistry,
					multiDoc:          true,
					grubUKICmdline:    true,
				},
			},
		},
	}
}
