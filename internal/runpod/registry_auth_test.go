package runpod

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
)

func registryTestServer(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	t.Setenv("RUNPOD_API_KEY", "test-key")
	s := httptest.NewServer(handler)
	old := v2EndpointURL
	v2EndpointURL = s.URL
	t.Cleanup(func() { v2EndpointURL = old; s.Close() })
	return s
}

func TestRegistryV2RejectsMalformedList(t *testing.T) {
	for _, body := range []string{"null", "{}", `{"registries":null}`, `{"registries":[{"name":"missing-id"}]}`} {
		t.Run(body, func(t *testing.T) {
			registryTestServer(t, func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(body)) })
			if _, err := listRegistryAuths(context.Background()); err == nil {
				t.Fatal("accepted malformed registry list")
			}
		})
	}
}

func TestRegistryV2DoesNotLeakCredentials(t *testing.T) {
	registryTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"title":"Forbidden","detail":"rejected"}`))
	})
	_, err := ensureRegistryAuth(context.Background(), &cloud.RegistryAuth{Host: "ghcr.io", Password: "super-secret-password"})
	if err == nil || !strings.Contains(err.Error(), "403") || strings.Contains(err.Error(), "super-secret-password") || strings.Contains(err.Error(), "test-key") {
		t.Fatalf("error = %v", err)
	}
}

func TestRegistryCreateV2(t *testing.T) {
	calls := 0
	registryTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.Path != "/registries" || r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("request: %s %s", r.Method, r.URL.Path)
		}
		switch r.Method {
		case http.MethodGet:
			_, _ = w.Write([]byte(`{"registries":[]}`))
		case http.MethodPost:
			var body map[string]string
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			if len(body) != 3 || body["name"] != "weft-ghcr-io" || body["username"] != "user" || body["password"] != "secret" {
				t.Errorf("create body = %v (must not contain registryUrl)", body)
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"new","name":"weft-ghcr-io"}`))
		default:
			t.Errorf("unexpected method %s", r.Method)
		}
	})
	id, err := ensureRegistryAuth(context.Background(), &cloud.RegistryAuth{Host: "ghcr.io", Username: "user", Password: "secret"})
	if err != nil || id != "new" || calls != 2 {
		t.Fatalf("id = %q, calls = %d, err = %v", id, calls, err)
	}
}

func TestRegistryReuseByHostName(t *testing.T) {
	calls := 0
	registryTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != http.MethodGet || r.URL.Path != "/registries" || r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("request: %s %s", r.Method, r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"registries":[{"id":"existing","name":"other"},{"id":"ra-123","name":"weft-ghcr-io"}]}`))
	})
	id, err := ensureRegistryAuth(context.Background(), &cloud.RegistryAuth{Host: "ghcr.io", Username: "user", Password: "secret"})
	if err != nil || id != "ra-123" || calls != 1 {
		t.Fatalf("id = %q, calls = %d, err = %v", id, calls, err)
	}
}
