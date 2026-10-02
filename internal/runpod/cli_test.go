package runpod

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestV2APIKeyUsesEnv(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "from-env")
	key, err := ReadAPIKey()
	if err != nil || key != "from-env" {
		t.Fatalf("key=%q err=%v", key, err)
	}
}

func TestV2APIKeyLoadsConfig(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("HOME", tmp)
	t.Setenv("RUNPOD_API_KEY", "")
	runpodDir := filepath.Join(tmp, ".runpod")
	if err := os.MkdirAll(runpodDir, 0o755); err != nil {
		t.Fatalf("mkdir .runpod: %v", err)
	}
	configPath := filepath.Join(runpodDir, "config.toml")
	if err := os.WriteFile(configPath, []byte("[default]\napi_key = \"from-config\"\n"), 0o644); err != nil {
		t.Fatalf("write config.toml: %v", err)
	}

	key, err := ReadAPIKey()
	if err != nil {
		t.Fatalf("ReadAPIKey: %v", err)
	}
	if key != "from-config" {
		t.Fatalf("ReadAPIKey = %q, want from-config", key)
	}
}

func TestV2ErrorIsProblem(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "from-env")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(401)
		_, _ = w.Write([]byte(`{"title":"Unauthorized","detail":"invalid key"}`))
	}))
	defer server.Close()
	err := v2RequestTo(context.Background(), server.URL, "GET", "account/ssh-keys", nil, nil)
	var problem *v2Problem
	if !errors.As(err, &problem) || problem.Status != 401 {
		t.Fatalf("error = %v", err)
	}
}

func TestIsOfferUnavailableErrorV2Problem(t *testing.T) {
	for _, detail := range []string{"gpu unavailable", "This machine does not have the resources to deploy your pod. Please try a different machine"} {
		if !isOfferUnavailableError(&v2Problem{Status: 400, Detail: detail}) {
			t.Fatalf("not classified: %q", detail)
		}
	}
}
