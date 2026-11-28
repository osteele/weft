package config

import (
	"fmt"

	"github.com/osteele/weft/internal/secrets"
)

// Credential fields in config.toml accept secret:NAME references alongside
// literal values. References are resolved only at the boundaries that consume
// the credential (provider clients, rclone deploys, edge transports, LLM
// clients); Load, display, and TOML serialization always keep the reference so
// no resolved value can be written back to disk.

// resolveCredentialRef resolves one credential field. The field name identifies
// the config path in errors; errors never carry the stored value.
func resolveCredentialRef(field, value string) (string, error) {
	resolved, err := secrets.ResolveRef(value)
	if err != nil {
		return "", fmt.Errorf("%s: %w", field, err)
	}
	return resolved, nil
}

// Resolved returns a copy of r with secret:NAME references in its credential
// fields replaced by their stored values. Non-credential fields (account_id,
// bucket) and literal values pass through unchanged. A reference the store
// cannot serve is an error naming the field, never a silent fallback to
// another credential.
func (r R2Config) Resolved() (R2Config, error) {
	out := r
	fields := []struct {
		name  string
		value *string
	}{
		{"r2.access_key_id", &out.AccessKeyID},
		{"r2.secret_access_key", &out.SecretAccessKey},
		{"r2.rental.access_key_id", &out.Rental.AccessKeyID},
		{"r2.rental.secret_access_key", &out.Rental.SecretAccessKey},
		{"r2.inventory.access_key_id", &out.Inventory.AccessKeyID},
		{"r2.inventory.secret_access_key", &out.Inventory.SecretAccessKey},
	}
	for _, f := range fields {
		if !secrets.IsRef(*f.value) {
			continue
		}
		resolved, err := resolveCredentialRef(f.name, *f.value)
		if err != nil {
			return R2Config{}, err
		}
		*f.value = resolved
	}
	return out, nil
}

// ResolvedLLMAPIKey returns [llm] api_key with a secret:NAME reference
// replaced by the stored value. Literal values pass through unchanged.
func (c *Config) ResolvedLLMAPIKey() (string, error) {
	if c == nil {
		return "", nil
	}
	return resolveCredentialRef("llm.api_key", c.LLM.APIKey)
}

// Resolved returns a copy of the edge view config with credential references resolved.
func (c EdgeViewConfig) Resolved() (EdgeViewConfig, error) {
	out := c
	var err error
	if secrets.IsRef(out.AccessKeyID) {
		out.AccessKeyID, err = resolveCredentialRef("edge.view.access_key_id", out.AccessKeyID)
		if err != nil {
			return EdgeViewConfig{}, err
		}
	}
	if secrets.IsRef(out.SecretAccessKey) {
		out.SecretAccessKey, err = resolveCredentialRef("edge.view.secret_access_key", out.SecretAccessKey)
		if err != nil {
			return EdgeViewConfig{}, err
		}
	}
	return out, nil
}
