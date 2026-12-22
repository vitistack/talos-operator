package talos

import (
	"context"
	"sync"
)

// syncBuilder is a ConfigBuilder that a running manager can call from its
// own goroutines.
type syncBuilder struct {
	mu      sync.Mutex
	builder *fakeBuilder
}

func (s *syncBuilder) SchematicID(ctx context.Context, factory string, extensions []string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.builder.SchematicID(ctx, factory, extensions)
}

func (s *syncBuilder) Render(secretsBundle []byte, intent MachineIntent) (MachineConfig, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.builder.Render(secretsBundle, intent)
}
