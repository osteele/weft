package config

import (
	"strings"
	"testing"
)

func TestR2TopLevelParsesWithScopedKeys(t *testing.T) {
	cfg, err := loadTOMLConfig(t, `
[r2]
account_id = "acct"
access_key_id = "launcher-key"
secret_access_key = "launcher-secret"
bucket = "weft"
deletable_prefixes = ["scratch/", "history-speedtest/"]

[r2.rental]
access_key_id = "rental-key"
secret_access_key = "rental-secret"

[r2.inventory]
access_key_id = "inventory-key"
secret_access_key = "inventory-secret"
`)
	if err != nil {
		t.Fatal(err)
	}
	if len(UnknownTOMLKeys) != 0 {
		t.Fatalf("r2 keys reported unknown: %v", UnknownTOMLKeys)
	}
	if len(ConfigWarnings) != 0 {
		t.Fatalf("unexpected config warnings: %v", ConfigWarnings)
	}
	if got := strings.Join(cfg.R2.DeletablePrefixes, ","); got != "scratch/,history-speedtest/" {
		t.Fatalf("deletable_prefixes = %q, want scratch/,history-speedtest/", got)
	}
	r2 := cfg.R2Settings()
	if r2.AccountID != "acct" || r2.AccessKeyID != "launcher-key" ||
		r2.SecretAccessKey != "launcher-secret" || r2.Bucket != "weft" {
		t.Fatalf("R2Settings = %+v", r2)
	}
	cloudCfg, err := r2.ToCloudR2Config()
	if err != nil {
		t.Fatal(err)
	}
	id, secret, err := cloudCfg.InstanceCredentials()
	if err != nil {
		t.Fatal(err)
	}
	if id != "rental-key" || secret != "rental-secret" {
		t.Fatalf("instance credentials = %q/%q, want the rental pair", id, secret)
	}
	id, secret, err = cloudCfg.InventoryCredentials()
	if err != nil {
		t.Fatal(err)
	}
	if id != "inventory-key" || secret != "inventory-secret" {
		t.Fatalf("inventory credentials = %q/%q, want the inventory pair", id, secret)
	}
}

func TestR2LegacyVastaiLocationStillRead(t *testing.T) {
	cfg, err := loadTOMLConfig(t, `
[vastai.r2]
account_id = "acct"
access_key_id = "legacy-key"
secret_access_key = "legacy-secret"
bucket = "legacy-bucket"
`)
	if err != nil {
		t.Fatal(err)
	}
	if len(ConfigWarnings) != 0 {
		t.Fatalf("legacy-only config produced warnings: %v", ConfigWarnings)
	}
	r2 := cfg.R2Settings()
	if r2.AccountID != "acct" || r2.AccessKeyID != "legacy-key" ||
		r2.SecretAccessKey != "legacy-secret" || r2.Bucket != "legacy-bucket" {
		t.Fatalf("R2Settings = %+v, want the legacy [vastai.r2] values", r2)
	}
}

func TestR2TopLevelWinsOverLegacyAndWarns(t *testing.T) {
	cfg, err := loadTOMLConfig(t, `
[r2]
account_id = "acct"
access_key_id = "launcher-key"
secret_access_key = "launcher-secret"
bucket = "weft"

[vastai.r2]
account_id = "old-acct"
access_key_id = "legacy-key"
secret_access_key = "legacy-secret"
bucket = "legacy-bucket"
`)
	if err != nil {
		t.Fatal(err)
	}
	r2 := cfg.R2Settings()
	if r2.AccessKeyID != "launcher-key" || r2.Bucket != "weft" {
		t.Fatalf("R2Settings = %+v, want the top-level [r2] values", r2)
	}
	if len(ConfigWarnings) != 1 {
		t.Fatalf("ConfigWarnings = %v, want one dual-location warning", ConfigWarnings)
	}
	warning := ConfigWarnings[0]
	if !strings.Contains(warning, "[r2]") || !strings.Contains(warning, "[vastai.r2]") {
		t.Fatalf("warning %q does not name both sections", warning)
	}
}

func TestR2SettingsEmptyWhenUnset(t *testing.T) {
	cfg, err := loadTOMLConfig(t, "")
	if err != nil {
		t.Fatal(err)
	}
	r2 := cfg.R2Settings()
	if r2.AccountID != "" || r2.AccessKeyID != "" || r2.SecretAccessKey != "" ||
		r2.Bucket != "" || len(r2.DeletablePrefixes) != 0 ||
		r2.Rental != (R2Credentials{}) || r2.Inventory != (R2Credentials{}) {
		t.Fatalf("R2Settings = %+v, want zero value", r2)
	}
	if len(ConfigWarnings) != 0 {
		t.Fatalf("unexpected config warnings: %v", ConfigWarnings)
	}
}

func TestR2DeletablePrefixesDefaultAndExplicitEmpty(t *testing.T) {
	if got := strings.Join(DefaultConfig().R2.DeletablePrefixes, ","); got != "scratch/" {
		t.Fatalf("default deletable_prefixes = %q, want scratch/", got)
	}
	cfg, err := loadTOMLConfig(t, "[r2]\ndeletable_prefixes = []\n")
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.R2.DeletablePrefixes) != 0 {
		t.Fatalf("explicit empty deletable_prefixes = %v, want empty", cfg.R2.DeletablePrefixes)
	}
}
