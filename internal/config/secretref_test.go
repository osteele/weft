package config

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/secrets"
)

func useSecretRefStore(t *testing.T) {
	t.Helper()
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", filepath.Join(t.TempDir(), "secrets.json"))
}

func TestR2ResolvedResolvesLauncherRentalAndInventoryRefs(t *testing.T) {
	useSecretRefStore(t)
	for name, value := range map[string]string{
		"r2-access-key-id":            "launcher-key",
		"r2-secret-access-key":        "launcher-secret",
		"r2-rental-access-key-id":     "rental-key",
		"r2-rental-secret-access-key": "rental-secret",
		"r2-inventory-access-key-id":  "inventory-key",
	} {
		if err := secrets.Set(name, value); err != nil {
			t.Fatalf("Set %s: %v", name, err)
		}
	}
	r2 := R2Config{
		AccountID:       "acct",
		Bucket:          "weft",
		AccessKeyID:     "secret:r2-access-key-id",
		SecretAccessKey: "secret:r2-secret-access-key",
		Rental: R2Credentials{
			AccessKeyID:     "secret:r2-rental-access-key-id",
			SecretAccessKey: "secret:r2-rental-secret-access-key",
		},
		Inventory: R2Credentials{
			AccessKeyID:     "secret:r2-inventory-access-key-id",
			SecretAccessKey: "inventory-secret-literal",
		},
	}
	resolved, err := r2.Resolved()
	if err != nil {
		t.Fatalf("Resolved: %v", err)
	}
	if resolved.AccessKeyID != "launcher-key" || resolved.SecretAccessKey != "launcher-secret" {
		t.Fatalf("launcher pair = %q/%q", resolved.AccessKeyID, resolved.SecretAccessKey)
	}
	if resolved.Rental.AccessKeyID != "rental-key" || resolved.Rental.SecretAccessKey != "rental-secret" {
		t.Fatalf("rental pair = %q/%q", resolved.Rental.AccessKeyID, resolved.Rental.SecretAccessKey)
	}
	if resolved.Inventory.AccessKeyID != "inventory-key" || resolved.Inventory.SecretAccessKey != "inventory-secret-literal" {
		t.Fatalf("inventory pair = %q/%q", resolved.Inventory.AccessKeyID, resolved.Inventory.SecretAccessKey)
	}
	// The original keeps its references so nothing resolved can be written
	// back to config.toml.
	if r2.AccessKeyID != "secret:r2-access-key-id" {
		t.Fatalf("receiver mutated: %q", r2.AccessKeyID)
	}
}

func TestToCloudR2ConfigResolvedFailsClosedOnMissingSecret(t *testing.T) {
	useSecretRefStore(t)
	r2 := R2Config{
		Bucket:          "weft",
		AccessKeyID:     "secret:absent-key",
		SecretAccessKey: "secret:absent-secret",
	}
	_, err := r2.ToCloudR2Config()
	if err == nil {
		t.Fatal("expected an error for a missing referenced secret")
	}
	if !errors.Is(err, secrets.ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
	if !strings.Contains(err.Error(), "r2.access_key_id") {
		t.Fatalf("error %q does not name the config field", err)
	}
}

func TestToCloudR2ConfigCarriesResolvedRentalPair(t *testing.T) {
	useSecretRefStore(t)
	if err := secrets.Set("r2-rental-access-key-id", "rental-key"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := secrets.Set("r2-rental-secret-access-key", "rental-secret"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := secrets.Set("r2-access-key-id", "launcher-key"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := secrets.Set("r2-secret-access-key", "launcher-secret"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	r2 := R2Config{
		AccountID:       "acct",
		Bucket:          "weft",
		AccessKeyID:     "secret:r2-access-key-id",
		SecretAccessKey: "secret:r2-secret-access-key",
		Rental: R2Credentials{
			AccessKeyID:     "secret:r2-rental-access-key-id",
			SecretAccessKey: "secret:r2-rental-secret-access-key",
		},
	}
	cloud, err := r2.ToCloudR2Config()
	if err != nil {
		t.Fatalf("ToCloudR2ConfigResolved: %v", err)
	}
	id, secret, err := cloud.InstanceCredentials()
	if err != nil {
		t.Fatalf("InstanceCredentials: %v", err)
	}
	// Rentals get the resolved rental pair, never the launcher's values.
	if id != "rental-key" || secret != "rental-secret" {
		t.Fatalf("instance credentials = %q/%q, want the resolved rental pair", id, secret)
	}
	if strings.Contains(id, "secret:") || strings.Contains(secret, "secret:") {
		t.Fatalf("instance credentials carry unresolved references: %q/%q", id, secret)
	}
}

func TestToCloudR2ConfigResolvedFailsClosedOnMissingRentalSecret(t *testing.T) {
	useSecretRefStore(t)
	r2 := R2Config{
		AccessKeyID:     "launcher-key",
		SecretAccessKey: "launcher-secret",
		Rental: R2Credentials{
			AccessKeyID:     "secret:absent-rental-key",
			SecretAccessKey: "secret:absent-rental-secret",
		},
	}
	_, err := r2.ToCloudR2Config()
	if err == nil {
		t.Fatal("expected an error for a missing rental secret")
	}
	if !strings.Contains(err.Error(), "r2.rental.access_key_id") {
		t.Fatalf("error %q does not name the rental field", err)
	}
}

func TestEdgeViewResolvedResolvesRefs(t *testing.T) {
	useSecretRefStore(t)
	if err := secrets.Set("edge-view-access-key-id", "view-key"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	view := EdgeViewConfig{
		Bucket:      "weft-view",
		AccessKeyID: "secret:edge-view-access-key-id",
	}
	resolved, err := view.Resolved()
	if err != nil {
		t.Fatalf("Resolved: %v", err)
	}
	if resolved.AccessKeyID != "view-key" {
		t.Fatalf("access key = %q", resolved.AccessKeyID)
	}
}

func TestResolvedLLMAPIKey(t *testing.T) {
	useSecretRefStore(t)
	if err := secrets.Set("openrouter_api_key", "or-key"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	var nilCfg *Config
	if value, err := nilCfg.ResolvedLLMAPIKey(); err != nil || value != "" {
		t.Fatalf("nil config = %q, %v", value, err)
	}
	cfg := &Config{}
	cfg.LLM.APIKey = "secret:openrouter_api_key"
	value, err := cfg.ResolvedLLMAPIKey()
	if err != nil || value != "or-key" {
		t.Fatalf("value = %q, %v", value, err)
	}
	cfg.LLM.APIKey = "secret:absent"
	if _, err := cfg.ResolvedLLMAPIKey(); err == nil {
		t.Fatal("expected an error for a missing llm.api_key secret")
	}
}

func TestToCloudR2ConfigWrapperDegradesFailClosed(t *testing.T) {
	useSecretRefStore(t)
	r2 := R2Config{
		AccountID:       "acct",
		Bucket:          "weft",
		AccessKeyID:     "secret:absent-key",
		SecretAccessKey: "secret:absent-secret",
	}
	// A broken explicit reference must fail at the consuming boundary, not
	// masquerade as an unset credential pair.
	_, err := r2.ToCloudR2Config()
	if err == nil || !strings.Contains(err.Error(), "r2.access_key_id") {
		t.Fatalf("broken reference error = %v, want named resolution error", err)
	}
}

func TestLoadKeepsSecretReferencesUnresolved(t *testing.T) {
	useSecretRefStore(t)
	cfg, err := loadTOMLConfig(t, `
[r2]
bucket = "weft"
access_key_id = "secret:r2-access-key-id"
secret_access_key = "secret:r2-secret-access-key"

[llm]
provider = "openrouter"
api_key = "secret:openrouter_api_key"
`)
	if err != nil {
		t.Fatal(err)
	}
	// Load never resolves: what the user wrote is what Load reports and what
	// any serialization would write back.
	r2 := cfg.R2Settings()
	if r2.AccessKeyID != "secret:r2-access-key-id" {
		t.Fatalf("loaded access_key_id = %q, want the reference", r2.AccessKeyID)
	}
	if cfg.LLM.APIKey != "secret:openrouter_api_key" {
		t.Fatalf("loaded api_key = %q, want the reference", cfg.LLM.APIKey)
	}
}
