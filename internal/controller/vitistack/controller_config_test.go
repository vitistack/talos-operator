package vitistack

import "testing"

func TestLoadConfigSecretPrefix(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		env  map[string]string
		want string
	}{
		{name: "unset is empty, as in v1", env: map[string]string{}, want: ""},
		{name: "set", env: map[string]string{envSecretPrefix: testSecretPrefix}, want: testSecretPrefix},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.env[envContinualPoll] = "10"
			cfg, err := LoadConfig(func(k string) (string, bool) {
				v, ok := tt.env[k]
				return v, ok
			})
			if err != nil {
				t.Fatal(err)
			}
			if cfg.SecretPrefix != tt.want {
				t.Errorf("SecretPrefix = %q, want %q", cfg.SecretPrefix, tt.want)
			}
		})
	}
}
