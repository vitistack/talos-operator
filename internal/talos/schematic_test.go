package talos

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/vitistack/talos-operator/internal/controller/outcome"
)

// factoryServer runs an image factory that answers POST /schematics with
// status and body, recording the request body it got.
func factoryServer(t *testing.T, status int, body string) (*Client, string, *string) {
	t.Helper()
	var got string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/schematics" {
			http.NotFound(w, r)
			return
		}
		b, _ := io.ReadAll(r.Body)
		got = string(b)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	c := NewClient(Config{HTTPClient: srv.Client(), RPCTimeout: 5 * time.Second, RetryAfter: 7 * time.Second})
	return c, strings.TrimPrefix(srv.URL, "https://"), &got
}

func TestSchematicID(t *testing.T) {
	t.Parallel()
	c, factory, got := factoryServer(t, http.StatusCreated, `{"id":"`+testSchematicID+`"}`)

	id, err := c.SchematicID(t.Context(), factory, []string{"siderolabs/qemu-guest-agent", "siderolabs/iscsi-tools", "siderolabs/qemu-guest-agent"})
	if err != nil {
		t.Fatalf("SchematicID error = %v", err)
	}
	if id != testSchematicID {
		t.Errorf("SchematicID = %q, want %s", id, testSchematicID)
	}
	want := "customization:\n    systemExtensions:\n        officialExtensions:\n            - siderolabs/iscsi-tools\n            - siderolabs/qemu-guest-agent\n"
	if *got != want {
		t.Errorf("request body = %q, want %q (sorted, no duplicates)", *got, want)
	}
}

func TestSchematicIDNoExtensions(t *testing.T) {
	t.Parallel()
	c, factory, got := factoryServer(t, http.StatusCreated, `{"id":"empty"}`)

	if _, err := c.SchematicID(t.Context(), factory, nil); err != nil {
		t.Fatalf("SchematicID error = %v", err)
	}
	if want := "customization: {}\n"; *got != want {
		t.Errorf("request body = %q, want %q", *got, want)
	}
}

func TestSchematicIDErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		status     int
		body       string
		wantRetry  bool
		wantReject bool
	}{
		{name: "server error", status: http.StatusBadGateway, wantRetry: true},
		{name: "rate limited", status: http.StatusTooManyRequests, wantRetry: true},
		{name: "request timeout", status: http.StatusRequestTimeout, wantRetry: true},
		{name: "unknown extension", status: http.StatusBadRequest, body: "unknown extension", wantReject: true},
		{name: "no id in answer", status: http.StatusCreated, body: `{}`},
		{name: "answer not JSON", status: http.StatusCreated, body: `<html>`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c, factory, _ := factoryServer(t, tc.status, tc.body)

			_, err := c.SchematicID(t.Context(), factory, []string{"siderolabs/iscsi-tools"})
			if err == nil {
				t.Fatal("SchematicID error = nil, want an error")
			}
			retry, isRetry := errors.AsType[*outcome.RetryError](err)
			_, isReject := errors.AsType[*outcome.RejectedError](err)
			if isRetry != tc.wantRetry || isReject != tc.wantReject {
				t.Fatalf("SchematicID error = %v, want retry %t, rejected %t", err, tc.wantRetry, tc.wantReject)
			}
			if isRetry && retry.RetryAfter != 7*time.Second {
				t.Errorf("RetryAfter = %v, want 7s", retry.RetryAfter)
			}
		})
	}
}

func TestSchematicIDUnreachable(t *testing.T) {
	t.Parallel()
	c, factory, _ := factoryServer(t, http.StatusCreated, `{"id":"x"}`)
	c.cfg.HTTPClient = &http.Client{Transport: &http.Transport{}} // doesn't trust the test CA

	_, err := c.SchematicID(t.Context(), factory, nil)
	if _, ok := errors.AsType[*outcome.RetryError](err); !ok {
		t.Fatalf("SchematicID error = %v, want a RetryError", err)
	}
}

// A Client built without an HTTPClient must not panic: Config's zero value
// should be useful.
func TestSchematicIDWithoutHTTPClient(t *testing.T) {
	t.Parallel()
	_, factory, _ := factoryServer(t, http.StatusCreated, `{"id":"x"}`)
	c := NewClient(Config{RPCTimeout: 5 * time.Second, RetryAfter: 7 * time.Second})
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("SchematicID panicked: %v", r)
		}
	}()

	_, err := c.SchematicID(t.Context(), factory, nil)
	if _, ok := errors.AsType[*outcome.RetryError](err); !ok {
		t.Fatalf("SchematicID error = %v, want a RetryError (test CA not trusted)", err)
	}
}

// RPCTimeout bounds a factory that never answers, like every other call, so
// an HTTPClient without its own Timeout can't hang a reconcile worker.
func TestSchematicIDTimesOut(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	srv := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) }) // runs before srv.Close, which waits for the handler
	c := NewClient(Config{HTTPClient: srv.Client(), RPCTimeout: 50 * time.Millisecond, RetryAfter: 7 * time.Second})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	start := time.Now()
	_, err := c.SchematicID(ctx, strings.TrimPrefix(srv.URL, "https://"), nil)
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("SchematicID took %v, want it bounded by RPCTimeout", elapsed)
	}
	if _, ok := errors.AsType[*outcome.RetryError](err); !ok {
		t.Fatalf("SchematicID error = %v, want a RetryError", err)
	}
}
