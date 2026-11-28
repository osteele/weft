package llm

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/secrets"
)

func TestConfiguredOpenRouterClientFailsClosedOnBrokenReference(t *testing.T) {
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", filepath.Join(t.TempDir(), "secrets.json"))
	for _, name := range []string{"OPENROUTER_API_KEY", "CLAUDE_OPENROUTER_API_KEY", "CLAUDEM_OPENROUTER_API_KEY", "OPENROUTER_KEY"} {
		t.Setenv(name, "")
	}
	cfg := &config.Config{}
	cfg.LLM.Provider = "openrouter"
	cfg.LLM.APIKey = "secret:missing-llm"
	client, err := NewConfiguredClient(cfg)
	if err == nil || client != nil || !strings.Contains(err.Error(), "llm.api_key") {
		t.Fatalf("client = %v, err = %v; want named failure", client, err)
	}
	if err := secrets.Set("missing-llm", "configured-key"); err != nil {
		t.Fatal(err)
	}
	client, err = NewConfiguredClient(cfg)
	if err != nil || client == nil || !client.IsAvailable() {
		t.Fatalf("resolved client = %v, err = %v", client, err)
	}
	t.Setenv("OPENROUTER_API_KEY", "environment-key")
	cfg.LLM.APIKey = "secret:absent"
	client, err = NewConfiguredClient(cfg)
	if err != nil || client == nil || !client.IsAvailable() {
		t.Fatalf("environment precedence client = %v, err = %v", client, err)
	}
}
