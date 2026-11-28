package narrate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/osteele/weft/internal/secrets"
	"github.com/osteele/weft/internal/util"
)

const (
	anthropicAPIURL     = "https://api.anthropic.com/v1/messages"
	anthropicAPIVersion = "2023-06-01"
	openRouterAPIURL    = "https://openrouter.ai/api/v1/chat/completions"
	defaultTimeout      = 60 * time.Second
)

// Feature tags passed to ClientConfig.OnUsage. Bound to stable strings so
// downstream recorders (e.g. internal/llmusage) can group calls by feature
// across releases.
const (
	FeatureNarrate = "narrate"
	FeatureCompact = "compact"
)

const (
	ProviderAnthropic  = "anthropic"
	ProviderOpenRouter = "openrouter"
)

// ClientConfig configures the narrator client.
type ClientConfig struct {
	Provider        string
	APIKey          string
	Model           string
	MaxOutputTokens int
	HTTPClient      *http.Client

	// OnUsage, if set, is invoked once per API call (success or failure)
	// so observability layers can record token/latency/cost. The callback
	// is best-effort: any error it raises is ignored. err is non-nil only
	// when the call failed; usage may still carry partial data.
	OnUsage func(feature string, usage Usage, latency time.Duration, err error)
}

// Client wraps LLM API calls for narration. It deliberately keeps a minimal
// surface: narration and compaction, both returning normalized usage stats.
type Client struct {
	cfg  ClientConfig
	http *http.Client
}

// AvailabilityError marks failures where the provider could not deliver a
// usable response at all: network errors, timeouts, and non-OK HTTP statuses.
type AvailabilityError struct {
	Provider string
	Err      error
}

func (e *AvailabilityError) Error() string {
	if e == nil || e.Err == nil {
		return "provider unavailable"
	}
	return e.Provider + " provider unavailable: " + e.Err.Error()
}

func (e *AvailabilityError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func IsAvailabilityError(err error) bool {
	var target *AvailabilityError
	return errors.As(err, &target)
}

// NewClient builds a client from cfg.
func NewClient(cfg ClientConfig) *Client {
	if cfg.MaxOutputTokens <= 0 {
		cfg.MaxOutputTokens = 1600
	}
	cfg.Provider = normalizeProvider(cfg.Provider)
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: defaultTimeout}
	}
	return &Client{cfg: cfg, http: cfg.HTTPClient}
}

// IsAvailable reports whether the client has an API key.
func (c *Client) IsAvailable() bool {
	return strings.TrimSpace(c.cfg.APIKey) != ""
}

// LookupProviderAPIKey returns the configured key for provider. Environment
// variables win over structured config, which wins over the legacy
// ~/.config/weft/config KEY=VALUE file. Empty with a nil error means no
// source configures a key (the feature stays disabled). A configured key
// that cannot be read back — an unreadable config file, or a secret:NAME
// reference the store cannot serve — is returned as an error naming the
// source, never as an empty key: a broken explicit reference must not
// masquerade as an unconfigured feature.
func LookupProviderAPIKey(provider, configured string) (string, error) {
	provider = normalizeProvider(provider)
	for _, key := range providerEnvKeys(provider) {
		if v := strings.TrimSpace(os.Getenv(key)); v != "" {
			return v, nil
		}
	}
	if v := strings.TrimSpace(configured); v != "" {
		resolved, err := secrets.ResolveRef(v)
		if err != nil {
			return "", fmt.Errorf("llm.api_key: %w", err)
		}
		return resolved, nil
	}
	return lookupLegacyAPIKey(providerLegacyKeys(provider)...)
}

func providerEnvKeys(provider string) []string {
	switch normalizeProvider(provider) {
	case ProviderOpenRouter:
		return []string{"OPENROUTER_API_KEY", "CLAUDE_OPENROUTER_API_KEY", "CLAUDEM_OPENROUTER_API_KEY"}
	default:
		return []string{"ANTHROPIC_API_KEY"}
	}
}

func providerLegacyKeys(provider string) []string {
	switch normalizeProvider(provider) {
	case ProviderOpenRouter:
		return []string{"OPENROUTER_API_KEY", "CLAUDE_OPENROUTER_API_KEY", "CLAUDEM_OPENROUTER_API_KEY"}
	default:
		return []string{"ANTHROPIC_API_KEY"}
	}
}

// lookupLegacyAPIKey returns the first line among keys that configures a
// value. Empty with a nil error means no line configures any of keys. A
// present line whose value cannot be resolved is an error naming the key;
// it must not fall through to a later key or read as unset.
func lookupLegacyAPIKey(keys ...string) (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("locate legacy credential config: %w", err)
	}
	content, err := secrets.ReadCredentialFile(filepath.Join(home, ".config", "weft", "config"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		return "", fmt.Errorf("read legacy config: %w", err)
	}
	for _, line := range strings.Split(string(content), "\n") {
		for _, key := range keys {
			prefix := key + "="
			if strings.HasPrefix(line, prefix) {
				resolved, err := secrets.ResolveRef(strings.TrimSpace(strings.TrimPrefix(line, prefix)))
				if err != nil {
					return "", fmt.Errorf("legacy config %s: %w", key, err)
				}
				return resolved, nil
			}
		}
	}
	return "", nil
}

func normalizeProvider(provider string) string {
	switch strings.ToLower(strings.TrimSpace(provider)) {
	case "", ProviderAnthropic:
		return ProviderAnthropic
	case ProviderOpenRouter:
		return ProviderOpenRouter
	default:
		return strings.ToLower(strings.TrimSpace(provider))
	}
}

// Report is the structured output we extract from the model's tool call.
type Report struct {
	Narration  string `json:"narration"`
	StateRecap string `json:"state_recap"`
}

// Usage holds per-call cache statistics. Logged for cost regression detection.
type Usage struct {
	InputTokens         int `json:"input_tokens"`
	OutputTokens        int `json:"output_tokens"`
	CacheCreationTokens int `json:"cache_creation_input_tokens"`
	CacheReadTokens     int `json:"cache_read_input_tokens"`
}

// Tick payload passed to Narrate. Keeping these as separate fields rather
// than a single blob lets us place the cache breakpoint precisely.
type Tick struct {
	PriorRecap      string // accumulated <prior_state_recap> body (may be empty)
	CurrentSnapshot string // structured current-state JSON
	Delta           string // structured changes JSON
	Now             time.Time
	Since           time.Time // timestamp of the previous snapshot (basis for the changes block)
}

// Narrate calls Claude once and returns the structured report and usage stats.
func (c *Client) Narrate(ctx context.Context, tick Tick) (*Report, Usage, error) {
	if !c.IsAvailable() {
		return nil, Usage{}, fmt.Errorf("%s API key not configured", c.cfg.Provider)
	}
	if c.cfg.Provider == ProviderOpenRouter {
		return c.narrateOpenRouter(ctx, tick)
	}
	return c.narrateAnthropic(ctx, tick)
}

func narrationBlocks(tick Tick) ([]map[string]any, []map[string]any) {
	// systemText is stable across calls and marked cache_control so every
	// call after the first can read from cache.
	systemText := systemPrompt + "\n\n" + glossary
	systemBlocks := []map[string]any{
		{
			"type":          "text",
			"text":          systemText,
			"cache_control": map[string]string{"type": "ephemeral"},
		},
	}

	// The prior-recap block grows append-only inside the user message and
	// carries its own cache breakpoint, so the volatile snapshot+delta
	// after it is the only uncached tail.
	userBlocks := []map[string]any{}
	if tick.PriorRecap != "" {
		userBlocks = append(userBlocks, map[string]any{
			"type":          "text",
			"text":          "<prior_state_recap>\n" + tick.PriorRecap + "\n</prior_state_recap>\n\n",
			"cache_control": map[string]string{"type": "ephemeral"},
		})
	}
	var tail strings.Builder
	tail.WriteString("CURRENT_STATE (snapshot at ")
	tail.WriteString(util.FormatCLITime(tick.Now, "15:04:05"))
	tail.WriteString("):\n")
	tail.WriteString(tick.CurrentSnapshot)
	tail.WriteString("\n\nCHANGES (transitions since ")
	if !tick.Since.IsZero() {
		tail.WriteString(util.FormatCLITime(tick.Since, "15:04:05"))
	} else {
		tail.WriteString("the previous snapshot")
	}
	tail.WriteString("):\n")
	tail.WriteString(tick.Delta)
	tail.WriteString("\n\nCall the report tool now.")
	userBlocks = append(userBlocks, map[string]any{
		"type": "text",
		"text": tail.String(),
	})
	return systemBlocks, userBlocks
}

// narrateAnthropic calls Anthropic Messages once and returns the structured
// report and usage stats.
func (c *Client) narrateAnthropic(ctx context.Context, tick Tick) (rep *Report, usage Usage, retErr error) {
	start := time.Now()
	defer func() {
		if c.cfg.OnUsage != nil {
			c.cfg.OnUsage(FeatureNarrate, usage, time.Since(start), retErr)
		}
	}()
	systemBlocks, userBlocks := narrationBlocks(tick)

	body := map[string]any{
		"model":      c.cfg.Model,
		"max_tokens": c.cfg.MaxOutputTokens,
		"system":     systemBlocks,
		"messages": []map[string]any{
			{
				"role":    "user",
				"content": userBlocks,
			},
		},
		"tools": []map[string]any{
			{
				"name":         reportToolName,
				"description":  "Emit a narration paragraph for the operator and a terse state recap for the next tick.",
				"input_schema": reportToolSchema,
			},
		},
		"tool_choice": map[string]any{"type": "tool", "name": reportToolName},
	}

	raw, err := json.Marshal(body)
	if err != nil {
		return nil, Usage{}, err
	}

	req, err := http.NewRequestWithContext(ctx, "POST", anthropicAPIURL, bytes.NewReader(raw))
	if err != nil {
		return nil, Usage{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-api-key", c.cfg.APIKey)
	req.Header.Set("anthropic-version", anthropicAPIVersion)

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, Usage{}, &AvailabilityError{Provider: ProviderAnthropic, Err: err}
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		buf := new(bytes.Buffer)
		_, _ = buf.ReadFrom(resp.Body)
		return nil, Usage{}, &AvailabilityError{
			Provider: ProviderAnthropic,
			Err:      fmt.Errorf("API status %d: %s", resp.StatusCode, strings.TrimSpace(buf.String())),
		}
	}

	var parsed struct {
		Content []struct {
			Type  string          `json:"type"`
			Name  string          `json:"name"`
			Input json.RawMessage `json:"input"`
			Text  string          `json:"text"`
		} `json:"content"`
		Usage struct {
			InputTokens              int `json:"input_tokens"`
			OutputTokens             int `json:"output_tokens"`
			CacheCreationInputTokens int `json:"cache_creation_input_tokens"`
			CacheReadInputTokens     int `json:"cache_read_input_tokens"`
		} `json:"usage"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, Usage{}, fmt.Errorf("decode response: %w", err)
	}

	usage = Usage{
		InputTokens:         parsed.Usage.InputTokens,
		OutputTokens:        parsed.Usage.OutputTokens,
		CacheCreationTokens: parsed.Usage.CacheCreationInputTokens,
		CacheReadTokens:     parsed.Usage.CacheReadInputTokens,
	}

	for _, block := range parsed.Content {
		if block.Type == "tool_use" && block.Name == reportToolName {
			var rep Report
			if err := json.Unmarshal(block.Input, &rep); err != nil {
				return nil, usage, fmt.Errorf("decode tool input: %w", err)
			}
			return &rep, usage, nil
		}
	}
	return nil, usage, fmt.Errorf("model response did not include a %s tool call", reportToolName)
}

func (c *Client) narrateOpenRouter(ctx context.Context, tick Tick) (*Report, Usage, error) {
	systemBlocks, userBlocks := narrationBlocks(tick)
	body := map[string]any{
		"model":      c.cfg.Model,
		"max_tokens": c.cfg.MaxOutputTokens,
		"messages": []map[string]any{
			{
				"role":    "system",
				"content": systemBlocks,
			},
			{
				"role":    "user",
				"content": userBlocks,
			},
		},
		"tools": []map[string]any{
			{
				"type": "function",
				"function": map[string]any{
					"name":        reportToolName,
					"description": "Emit a narration paragraph for the operator and a terse state recap for the next tick.",
					"parameters":  reportToolSchema,
				},
			},
		},
		"tool_choice": map[string]any{
			"type": "function",
			"function": map[string]string{
				"name": reportToolName,
			},
		},
	}

	raw, err := json.Marshal(body)
	if err != nil {
		return nil, Usage{}, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", openRouterAPIURL, bytes.NewReader(raw))
	if err != nil {
		return nil, Usage{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, Usage{}, &AvailabilityError{Provider: ProviderOpenRouter, Err: err}
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		buf := new(bytes.Buffer)
		_, _ = buf.ReadFrom(resp.Body)
		return nil, Usage{}, &AvailabilityError{
			Provider: ProviderOpenRouter,
			Err:      fmt.Errorf("API status %d: %s", resp.StatusCode, strings.TrimSpace(buf.String())),
		}
	}

	var parsed openRouterResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, Usage{}, fmt.Errorf("decode response: %w", err)
	}
	usage := parsed.usage()
	for i, choice := range parsed.Choices {
		for _, call := range choice.Message.ToolCalls {
			if call.Function.Name != reportToolName {
				continue
			}
			rep, err := c.decodeOpenRouterReport(call.Function.Arguments, openRouterChoiceMeta{
				ChoiceIndex:        i,
				FinishReason:       choice.FinishReason,
				NativeFinishReason: choice.NativeFinishReason,
				Usage:              usage,
			})
			if err != nil {
				return nil, usage, err
			}
			return rep, usage, nil
		}
	}
	return nil, usage, fmt.Errorf("model response did not include a %s tool call (%s)", reportToolName, openRouterChoicesSummary(parsed, usage))
}

type openRouterChoiceMeta struct {
	ChoiceIndex        int
	FinishReason       string
	NativeFinishReason string
	Usage              Usage
}

func (c *Client) decodeOpenRouterReport(arguments string, meta openRouterChoiceMeta) (*Report, error) {
	arguments = strings.TrimSpace(arguments)
	if arguments == "" {
		return nil, fmt.Errorf("openrouter model %s returned empty %s tool arguments (%s)", c.cfg.Model, reportToolName, openRouterToolDebug(arguments, meta))
	}
	var rep Report
	if err := json.Unmarshal([]byte(arguments), &rep); err != nil {
		return nil, fmt.Errorf("openrouter model %s returned invalid %s tool arguments: %w (%s)", c.cfg.Model, reportToolName, err, openRouterToolDebug(arguments, meta))
	}
	return &rep, nil
}

func openRouterToolDebug(arguments string, meta openRouterChoiceMeta) string {
	parts := []string{
		fmt.Sprintf("choice=%d", meta.ChoiceIndex),
		fmt.Sprintf("finish_reason=%q", meta.FinishReason),
		fmt.Sprintf("native_finish_reason=%q", meta.NativeFinishReason),
		fmt.Sprintf("arguments_bytes=%d", len(arguments)),
		fmt.Sprintf("output_tokens=%d", meta.Usage.OutputTokens),
	}
	if suffix := debugSuffix(arguments, 160); suffix != "" {
		parts = append(parts, fmt.Sprintf("arguments_suffix=%q", suffix))
	}
	return strings.Join(parts, " ")
}

func openRouterChoicesSummary(resp openRouterResponse, usage Usage) string {
	parts := make([]string, 0, len(resp.Choices)+1)
	parts = append(parts, fmt.Sprintf("choices=%d output_tokens=%d", len(resp.Choices), usage.OutputTokens))
	for i, choice := range resp.Choices {
		parts = append(parts, fmt.Sprintf("choice[%d]: finish_reason=%q native_finish_reason=%q tool_calls=%d content_bytes=%d",
			i, choice.FinishReason, choice.NativeFinishReason, len(choice.Message.ToolCalls), len(choice.Message.Content)))
	}
	return strings.Join(parts, "; ")
}

func debugSuffix(s string, limit int) string {
	s = strings.TrimSpace(s)
	if limit <= 0 || len(s) <= limit {
		return s
	}
	return s[len(s)-limit:]
}

// CompactRecaps is a one-shot call that summarizes a chain of prior recaps
// into a fresh "story so far" block. Used when the recap budget is exceeded.
func (c *Client) CompactRecaps(ctx context.Context, priorRecap string) (string, Usage, error) {
	if !c.IsAvailable() {
		return "", Usage{}, fmt.Errorf("%s API key not configured", c.cfg.Provider)
	}
	if c.cfg.Provider == ProviderOpenRouter {
		return c.compactRecapsOpenRouter(ctx, priorRecap)
	}
	return c.compactRecapsAnthropic(ctx, priorRecap)
}

func (c *Client) compactRecapsAnthropic(ctx context.Context, priorRecap string) (out string, usage Usage, retErr error) {
	start := time.Now()
	defer func() {
		if c.cfg.OnUsage != nil {
			c.cfg.OnUsage(FeatureCompact, usage, time.Since(start), retErr)
		}
	}()
	system := "You compact a chain of weft operations recaps into a single fresh recap. Output one terse bulleted recap that preserves all open threads and current state. Do not invent. No prose."
	user := "<prior_state_recap>\n" + priorRecap + "\n</prior_state_recap>\n\nReturn only the compacted recap text."

	body := map[string]any{
		"model":      c.cfg.Model,
		"max_tokens": 800,
		"system":     []map[string]any{{"type": "text", "text": system}},
		"messages": []map[string]any{
			{"role": "user", "content": []map[string]any{{"type": "text", "text": user}}},
		},
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return "", Usage{}, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", anthropicAPIURL, bytes.NewReader(raw))
	if err != nil {
		return "", Usage{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-api-key", c.cfg.APIKey)
	req.Header.Set("anthropic-version", anthropicAPIVersion)
	resp, err := c.http.Do(req)
	if err != nil {
		return "", Usage{}, &AvailabilityError{Provider: ProviderAnthropic, Err: err}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		buf := new(bytes.Buffer)
		_, _ = buf.ReadFrom(resp.Body)
		return "", Usage{}, &AvailabilityError{
			Provider: ProviderAnthropic,
			Err:      fmt.Errorf("API status %d: %s", resp.StatusCode, strings.TrimSpace(buf.String())),
		}
	}
	var parsed struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		Usage struct {
			InputTokens              int `json:"input_tokens"`
			OutputTokens             int `json:"output_tokens"`
			CacheCreationInputTokens int `json:"cache_creation_input_tokens"`
			CacheReadInputTokens     int `json:"cache_read_input_tokens"`
		} `json:"usage"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return "", Usage{}, err
	}
	usage = Usage{
		InputTokens:         parsed.Usage.InputTokens,
		OutputTokens:        parsed.Usage.OutputTokens,
		CacheCreationTokens: parsed.Usage.CacheCreationInputTokens,
		CacheReadTokens:     parsed.Usage.CacheReadInputTokens,
	}
	for _, block := range parsed.Content {
		if block.Type == "text" {
			return strings.TrimSpace(block.Text), usage, nil
		}
	}
	return "", usage, fmt.Errorf("compaction response was empty")
}

func (c *Client) compactRecapsOpenRouter(ctx context.Context, priorRecap string) (string, Usage, error) {
	system := "You compact a chain of weft operations recaps into a single fresh recap. Output one terse bulleted recap that preserves all open threads and current state. Do not invent. No prose."
	user := "<prior_state_recap>\n" + priorRecap + "\n</prior_state_recap>\n\nReturn only the compacted recap text."
	body := map[string]any{
		"model":      c.cfg.Model,
		"max_tokens": 800,
		"messages": []map[string]string{
			{"role": "system", "content": system},
			{"role": "user", "content": user},
		},
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return "", Usage{}, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", openRouterAPIURL, bytes.NewReader(raw))
	if err != nil {
		return "", Usage{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	resp, err := c.http.Do(req)
	if err != nil {
		return "", Usage{}, &AvailabilityError{Provider: ProviderOpenRouter, Err: err}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		buf := new(bytes.Buffer)
		_, _ = buf.ReadFrom(resp.Body)
		return "", Usage{}, &AvailabilityError{
			Provider: ProviderOpenRouter,
			Err:      fmt.Errorf("API status %d: %s", resp.StatusCode, strings.TrimSpace(buf.String())),
		}
	}
	var parsed openRouterResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return "", Usage{}, err
	}
	usage := parsed.usage()
	for _, choice := range parsed.Choices {
		if text := strings.TrimSpace(choice.Message.Content); text != "" {
			return text, usage, nil
		}
	}
	return "", usage, fmt.Errorf("compaction response was empty")
}

type openRouterResponse struct {
	Choices []struct {
		FinishReason       string `json:"finish_reason"`
		NativeFinishReason string `json:"native_finish_reason"`
		Message            struct {
			Content   string `json:"content"`
			ToolCalls []struct {
				Type     string `json:"type"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"message"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
		PromptDetails    struct {
			CachedTokens              int `json:"cached_tokens"`
			CacheWriteTokens          int `json:"cache_write_tokens"`
			CacheCreationInputTokens  int `json:"cache_creation_input_tokens"`
			CacheReadInputTokens      int `json:"cache_read_input_tokens"`
			CacheCreationOutputTokens int `json:"cache_creation_output_tokens"`
		} `json:"prompt_tokens_details"`
	} `json:"usage"`
}

func (r openRouterResponse) usage() Usage {
	return Usage{
		InputTokens:         r.Usage.PromptTokens,
		OutputTokens:        r.Usage.CompletionTokens,
		CacheCreationTokens: firstNonZero(r.Usage.PromptDetails.CacheWriteTokens, r.Usage.PromptDetails.CacheCreationInputTokens),
		CacheReadTokens:     firstNonZero(r.Usage.PromptDetails.CachedTokens, r.Usage.PromptDetails.CacheReadInputTokens),
	}
}

func firstNonZero(values ...int) int {
	for _, value := range values {
		if value != 0 {
			return value
		}
	}
	return 0
}
