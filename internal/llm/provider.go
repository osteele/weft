package llm

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/secrets"
)

// Generator defines the interface for LLM backends.
type Generator interface {
	IsAvailable() bool
	GenerationHash(prompt string) string
	Generate(ctx context.Context, prompt string) (string, error)
}

// NewDefaultClient selects the best available LLM backend.
// Prefers OpenRouter if OPENROUTER_API_KEY or OPENROUTER_KEY is set.
func NewDefaultClient() Generator {
	if key := firstNonEmpty(os.Getenv("OPENROUTER_API_KEY"), os.Getenv("OPENROUTER_KEY")); key != "" {
		cfg := OpenRouterConfig{
			APIKey: key,
			Model:  firstNonEmpty(os.Getenv("OPENROUTER_MODEL"), DefaultOpenRouterModel),
		}
		if baseURL := strings.TrimSpace(os.Getenv("OPENROUTER_BASE_URL")); baseURL != "" {
			cfg.BaseURL = baseURL
		}
		if ref := strings.TrimSpace(os.Getenv("OPENROUTER_APP_URL")); ref != "" {
			cfg.AppURL = ref
		}
		if title := strings.TrimSpace(os.Getenv("OPENROUTER_APP_TITLE")); title != "" {
			cfg.AppTitle = title
		}
		if cfg.AppTitle == "" {
			cfg.AppTitle = "weft"
		}
		return NewOpenRouterClient(cfg)
	}

	return NewOllamaClient(DefaultOllamaConfig())
}

// NewConfiguredClient selects an LLM backend from shared config, falling back
// to the legacy environment-driven default when no shared provider is set.
// A configured [llm] api_key reference is resolved only if no higher-priority
// environment key is selected. A broken selected reference is never treated
// as an absent key or handed to the provider literally.
func NewConfiguredClient(cfg *config.Config) (Generator, error) {
	if cfg != nil && strings.EqualFold(strings.TrimSpace(cfg.LLMProvider()), "openrouter") {
		key := firstNonEmpty(
			os.Getenv("OPENROUTER_API_KEY"),
			os.Getenv("CLAUDE_OPENROUTER_API_KEY"),
			os.Getenv("CLAUDEM_OPENROUTER_API_KEY"),
			os.Getenv("OPENROUTER_KEY"),
		)
		if key == "" {
			var err error
			key, err = secrets.ResolveRef(cfg.LLM.APIKey)
			if err != nil {
				return nil, fmt.Errorf("llm.api_key: %w", err)
			}
		}
		return NewOpenRouterClient(OpenRouterConfig{
			APIKey: key,
			Model:  cfg.LLMModelForProvider("openrouter"),
		}), nil
	}
	return NewDefaultClient(), nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
