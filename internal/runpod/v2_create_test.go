package runpod

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
)

func servePodSSH(t *testing.T, payload string) {
	t.Helper()
	t.Setenv("RUNPOD_API_KEY", "test-key")
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/pods/pod-123" || r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("unexpected SSH request: %s %s", r.Method, r.URL.Path)
		}
		_, _ = w.Write([]byte(payload))
	}))
	old := v2EndpointURL
	v2EndpointURL = s.URL
	t.Cleanup(func() { v2EndpointURL = old; s.Close() })
}

func TestCreatePodV2(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	keyFile := filepath.Join(t.TempDir(), "id.pub")
	key := "ssh-ed25519 AAAAtest weft@example.org"
	if err := os.WriteFile(keyFile, []byte(key+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var puts, posts int
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("auth = %q", r.Header.Get("Authorization"))
		}
		switch r.Method + " " + r.URL.Path {
		case "GET /account/ssh-keys":
			_, _ = w.Write([]byte(`{"keys":["ssh-ed25519 AAAAexisting old"]}`))
		case "PUT /account/ssh-keys":
			puts++
			var body struct {
				Keys []string `json:"keys"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			if !reflect.DeepEqual(body.Keys, []string{"ssh-ed25519 AAAAexisting old", key}) {
				t.Errorf("keys = %q", body.Keys)
			}
			_, _ = w.Write([]byte(`{"keys":[]}`))
		case "POST /pods":
			posts++
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			gpu, ok := body["gpu"].(map[string]any)
			if !ok {
				t.Errorf("gpu missing: %v", body)
			}
			for field, want := range map[string]any{"name": "weft/c42", "cloud": "COMMUNITY", "image": "runpod/pytorch:stable", "templateId": "tpl-bootstrap", "registry": "reg-123", "startSsh": true} {
				if body[field] != want {
					t.Errorf("%s = %v want %v", field, body[field], want)
				}
			}
			if gpu["id"] != "NVIDIA A100" || gpu["count"] != float64(4) || gpu["minCudaVersion"] != "12.8" {
				t.Errorf("gpu = %v", gpu)
			}
			mounts := body["mounts"].(map[string]any)["persistent"].(map[string]any)
			if mounts["size"] != float64(120) || mounts["path"] != "/workspace" {
				t.Errorf("mounts = %v", mounts)
			}
			if !reflect.DeepEqual(body["ports"], []any{"22/tcp"}) {
				t.Errorf("ports = %v", body["ports"])
			}
			if body["env"].(map[string]any)["BUCKET"] != "test" {
				t.Errorf("env = %v", body["env"])
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"pod-123","name":"weft/c42","status":"PROVISIONING","ssh":{"direct":null,"proxy":null}}`))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(500)
		}
	}))
	defer s.Close()
	old := v2EndpointURL
	v2EndpointURL = s.URL
	t.Cleanup(func() { v2EndpointURL = old })
	c := NewCloudClient()
	opts := cloud.CreateOpts{TemplateID: "tpl-bootstrap", Image: "runpod/pytorch:stable", Label: "weft/c42", GPUCount: 4, DiskGB: 120, MinCUDAVersion: "12.8", RunpodRegistryID: "reg-123", SSHPublicKeyFile: keyFile, EnvVars: map[string]string{"BUCKET": "test"}}
	inst, err := c.CreateInstance("NVIDIA A100", opts)
	if err != nil || inst == nil || inst.ProviderID != "pod-123" || posts != 1 || puts != 1 {
		t.Fatalf("create = %+v, %v posts=%d puts=%d", inst, err, posts, puts)
	}
}

func TestCreatePodValidationAndUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name     string
		opts     cloud.CreateOpts
		fragment string
	}{
		{"no image", cloud.CreateOpts{}, "Image"},
		{"startup without template", cloud.CreateOpts{Image: "ubuntu:22.04", OnStartCmd: "echo hi"}, "startup"},
		{"small persistent volume", cloud.CreateOpts{Image: "ubuntu:22.04", DiskGB: 5}, "10 GB"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := buildCreatePodBody("RTX 4090", tc.opts)
			if err == nil || !strings.Contains(err.Error(), tc.fragment) {
				t.Fatalf("err = %v", err)
			}
		})
	}
	body, err := buildCreatePodBody("NVIDIA L4", cloud.CreateOpts{Image: cloud.DefaultRunpodImage, RunpodCloudType: cloud.RunpodCloudTypeSecure})
	if err != nil || body.TemplateID != officialRunpodUbuntuTemplateID || body.Image != "" || body.Name == "" || body.Cloud != "SECURE" {
		t.Fatalf("body = %+v, %v", body, err)
	}
	t.Setenv("RUNPOD_API_KEY", "test-key")
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"title":"Bad Request","detail":"gpu unavailable"}`))
	}))
	defer s.Close()
	old := v2EndpointURL
	v2EndpointURL = s.URL
	t.Cleanup(func() { v2EndpointURL = old })
	_, err = NewCloudClient().CreateInstance("NVIDIA L4", cloud.CreateOpts{Image: "ubuntu:22.04"})
	if !errors.Is(err, cloud.ErrOfferUnavailable) {
		t.Fatalf("unavailable = %v", err)
	}
}

func TestRegisterSSHKeyDoesNotOverwriteOnFailedList(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	keyFile := filepath.Join(t.TempDir(), "key.pub")
	if err := os.WriteFile(keyFile, []byte("ssh-ed25519 AAAAtest weft@example.org\n"), 0600); err != nil {
		t.Fatal(err)
	}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected write after failed list: %s", r.Method)
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"title":"Unavailable","detail":"try later"}`))
	}))
	defer s.Close()
	old := v2EndpointURL
	v2EndpointURL = s.URL
	t.Cleanup(func() { v2EndpointURL = old })
	if err := ensureSSHKeyV2(context.Background(), keyFile); err == nil {
		t.Fatal("expected list failure")
	}
}

func TestRegisterSSHKeyPreservesAndSkipsExisting(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	keyFile := filepath.Join(t.TempDir(), "key.pub")
	if err := os.WriteFile(keyFile, []byte("ssh-ed25519 AAAAexisting old\n"), 0600); err != nil {
		t.Fatal(err)
	}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected update %s", r.Method)
		}
		_, _ = w.Write([]byte(`{"keys":["ssh-ed25519 AAAAexisting old"]}`))
	}))
	defer s.Close()
	old := v2EndpointURL
	v2EndpointURL = s.URL
	t.Cleanup(func() { v2EndpointURL = old })
	if err := ensureSSHKeyV2(context.Background(), keyFile); err != nil {
		t.Fatal(err)
	}
}
