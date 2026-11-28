package runpod

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
)

func TestDoctorChecksV2KeyWithoutCLI(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/account/ssh-keys" || r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("request: %s %s", r.URL.Path, r.Header.Get("Authorization"))
		}
		_, _ = w.Write([]byte(`{"keys":[]}`))
	}))
	old := v2EndpointURL
	v2EndpointURL = server.URL
	t.Cleanup(func() { v2EndpointURL = old; server.Close() })
	cfg := config.DefaultConfig()
	cfg.Runpod.Enabled = config.Bool(true)
	diag, err := NewManager().Diagnose(cfg)
	if err != nil || !diag.SearchReady {
		t.Fatalf("diagnosis: %+v, %v", diag, err)
	}
}

func TestTemplateMatchesSpec(t *testing.T) {
	spec := BootstrapTemplateSpec{
		Image:        "nvidia/cuda:12.4.1-runtime-ubuntu22.04",
		StartCommand: "bash -lc bash   /tmp/bootstrap.sh",
	}
	if !templateMatchesSpec(&TemplateInfo{
		Image:          spec.Image,
		DockerStartCmd: "bash,-lc,bash /tmp/bootstrap.sh",
	}, spec) {
		t.Fatal("expected template to match spec")
	}
}

func TestNormalizeStartCommand_RunpodCSV(t *testing.T) {
	if got := normalizeStartCommand("bash,-lc,echo hi"); got != "bash -lc echo hi" {
		t.Fatalf("normalizeStartCommand = %q", got)
	}
}

func serveTemplateSetup(t *testing.T, image string) {
	t.Helper()
	t.Setenv("RUNPOD_API_KEY", "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("auth: %q", r.Header.Get("Authorization"))
		}
		switch r.Method + " " + r.URL.Path {
		case "GET /account/ssh-keys":
			_, _ = w.Write([]byte(`{"keys":[]}`))
		case "GET /templates":
			_, _ = w.Write([]byte(`{"templates":[],"pagination":{"nextCursor":null,"hasNextPage":false}}`))
		case "POST /templates":
			var body struct {
				Name         string   `json:"name"`
				Image        string   `json:"image"`
				Cmd          []string `json:"cmd"`
				StartSSH     bool     `json:"startSsh"`
				StartJupyter bool     `json:"startJupyter"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			if body.Image != image || !strings.HasPrefix(body.Name, "weft-bootstrap-") || len(body.Cmd) != 3 || !body.StartSSH || body.StartJupyter {
				t.Errorf("body: %+v", body)
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "tpl-created", "name": body.Name, "image": body.Image, "cmd": body.Cmd, "args": ""})
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(500)
		}
	}))
	old := v2EndpointURL
	v2EndpointURL = server.URL
	t.Cleanup(func() { v2EndpointURL = old; server.Close() })
}

func TestFindReusableTemplateRequiresExactNameAndConfig(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	spec := DesiredBootstrapTemplate(config.DefaultConfig())
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/templates" {
			t.Errorf("request: %s %s", r.Method, r.URL.Path)
		}
		calls++
		if r.URL.Query().Get("cursor") == "next" {
			_ = json.NewEncoder(w).Encode(map[string]any{"templates": []any{map[string]any{"id": "owned", "name": spec.Name, "image": spec.Image, "cmd": []string{"bash", "-lc", strings.TrimPrefix(spec.StartCommand, "bash -lc ")}}}, "pagination": map[string]any{"hasNextPage": false}})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"templates": []any{map[string]any{"id": "foreign", "name": "other", "image": spec.Image, "cmd": []string{"bash", "-lc", strings.TrimPrefix(spec.StartCommand, "bash -lc ")}}, map[string]any{"id": "lookalike", "name": spec.Name + "-extra", "image": spec.Image, "cmd": []string{"bash", "-lc", strings.TrimPrefix(spec.StartCommand, "bash -lc ")}}}, "pagination": map[string]any{"nextCursor": "next", "hasNextPage": true}})
	}))
	defer server.Close()
	old := v2EndpointURL
	v2EndpointURL = server.URL
	t.Cleanup(func() { v2EndpointURL = old })
	tmpl, err := NewManager().findReusableTemplate(context.Background(), spec)
	if err != nil || tmpl == nil || tmpl.ID != "owned" || calls != 2 {
		t.Fatalf("match = %+v, %v calls=%d", tmpl, err, calls)
	}
}

func TestV2TemplateNotFoundAndPartialList(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/templates/missing":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"title":"Not Found"}`))
		case "/templates":
			if r.URL.Query().Get("cursor") == "next" {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"title":"Unavailable"}`))
				return
			}
			_, _ = w.Write([]byte(`{"templates":[{"id":"first","name":"weft-bootstrap-a","image":"runpod/base","args":""}],"pagination":{"nextCursor":"next","hasNextPage":true}}`))
		default:
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer server.Close()
	old := v2EndpointURL
	v2EndpointURL = server.URL
	t.Cleanup(func() { v2EndpointURL = old })
	if _, err := NewCloudClient().getTemplate(context.Background(), "missing"); !errors.Is(err, ErrTemplateNotFound) {
		t.Fatalf("404: %v", err)
	}
	templates, err := NewCloudClient().listTemplates(context.Background())
	if err == nil || templates != nil {
		t.Fatalf("partial list: %+v, %v", templates, err)
	}
}

func TestSetupPersistsCompatibleDefaultImage(t *testing.T) {
	dir := t.TempDir()
	restore := config.SetConfigPathsForTesting(filepath.Join(dir, "config.toml"), filepath.Join(dir, "config.yaml"))
	defer restore()

	cfg := config.DefaultConfig()
	cfg.Runpod.Enabled = config.Bool(true)
	cfg.Runpod.DefaultImage = "runpod/pytorch:test"

	serveTemplateSetup(t, "runpod/pytorch:test")
	result, err := NewManager().Setup(cfg)
	if err != nil {
		t.Fatalf("Setup: %v", err)
	}
	data, err := os.ReadFile(config.ConfigPath())
	if err != nil {
		t.Fatalf("read config: %v", err)
	}
	if !strings.Contains(string(data), `default_image = "runpod/pytorch:test"`) {
		t.Fatalf("config does not contain expected default image:\n%s", string(data))
	}
	if !strings.Contains(string(data), `bootstrap_template_id = "tpl-created"`) {
		t.Fatalf("config does not contain expected template id:\n%s", string(data))
	}
	if result.Diagnosis == nil {
		t.Fatal("expected diagnosis")
	}
	if !result.Diagnosis.SearchReady {
		t.Fatalf("expected search-ready diagnosis, got %+v", result.Diagnosis)
	}
	if len(result.Diagnosis.LaunchChecks) < 2 || !result.Diagnosis.LaunchChecks[1].OK {
		t.Fatalf("expected runpod image launch check to pass, got %+v", result.Diagnosis.LaunchChecks)
	}
}

func TestSetupNormalizesIncompatibleDefaultImage(t *testing.T) {
	dir := t.TempDir()
	restore := config.SetConfigPathsForTesting(filepath.Join(dir, "config.toml"), filepath.Join(dir, "config.yaml"))
	defer restore()

	cfg := config.DefaultConfig()
	cfg.Runpod.Enabled = config.Bool(true)
	cfg.Runpod.DefaultImage = "pytorch/pytorch:2.6.0-cuda12.4-cudnn9-runtime"

	serveTemplateSetup(t, cloud.DefaultRunpodImage)
	result, err := NewManager().Setup(cfg)
	if err != nil {
		t.Fatalf("Setup: %v", err)
	}

	data, err := os.ReadFile(config.ConfigPath())
	if err != nil {
		t.Fatalf("read config: %v", err)
	}
	if !strings.Contains(string(data), `default_image = "`+cloud.DefaultRunpodImage+`"`) {
		t.Fatalf("config does not contain normalized default image:\n%s", string(data))
	}
	if !strings.Contains(string(data), `bootstrap_template_id = "tpl-created"`) {
		t.Fatalf("config does not contain expected template id:\n%s", string(data))
	}
	if result.Diagnosis == nil {
		t.Fatal("expected diagnosis")
	}
	if !result.Diagnosis.SearchReady {
		t.Fatalf("expected search-ready diagnosis, got %+v", result.Diagnosis)
	}
	if len(result.Diagnosis.LaunchChecks) < 2 || !result.Diagnosis.LaunchChecks[1].OK {
		t.Fatalf("expected runpod image launch check to pass, got %+v", result.Diagnosis.LaunchChecks)
	}
}
