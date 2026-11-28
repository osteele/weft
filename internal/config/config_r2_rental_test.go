package config

import (
	"slices"
	"testing"
)

func TestR2RentalCredentialsParseIntoCloudConfig(t *testing.T) {
	cfg, err := loadTOMLConfig(t, `
[vastai.r2]
account_id = "acct"
access_key_id = "launcher-key"
secret_access_key = "launcher-secret"
bucket = "weft"

[vastai.r2.rental]
access_key_id = "rental-key"
secret_access_key = "rental-secret"
`)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(UnknownTOMLKeys, "vastai.r2.rental.access_key_id") {
		t.Fatalf("rental key reported as unknown: %v", UnknownTOMLKeys)
	}
	r2, err := cfg.Vastai.R2.ToCloudR2Config()
	if err != nil {
		t.Fatal(err)
	}
	if r2.AccessKeyID != "launcher-key" || r2.SecretAccessKey != "launcher-secret" {
		t.Fatalf("launcher key = %q/%q", r2.AccessKeyID, r2.SecretAccessKey)
	}
	id, secret, err := r2.InstanceCredentials()
	if err != nil {
		t.Fatal(err)
	}
	if id != "rental-key" || secret != "rental-secret" {
		t.Fatalf("instance credentials = %q/%q, want the rental pair", id, secret)
	}
}
