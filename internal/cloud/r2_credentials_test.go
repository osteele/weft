package cloud

import (
	"strings"
	"testing"
)

func TestInventoryCredentials(t *testing.T) {
	launcher := R2Config{
		AccountID:       "acct",
		AccessKeyID:     "launcher-key",
		SecretAccessKey: "launcher-secret",
		Bucket:          "weft",
	}

	t.Run("inventory pair when fully configured", func(t *testing.T) {
		full := launcher
		full.InventoryAccessKeyID = "inventory-key"
		full.InventorySecretAccessKey = "inventory-secret"
		id, secret, err := full.InventoryCredentials()
		if err != nil {
			t.Fatal(err)
		}
		if id != "inventory-key" || secret != "inventory-secret" {
			t.Fatalf("credentials = %q/%q, want the inventory pair", id, secret)
		}
	})

	t.Run("half-configured pair is an error", func(t *testing.T) {
		half := launcher
		half.InventoryAccessKeyID = "inventory-key"
		id, secret, err := half.InventoryCredentials()
		if err == nil {
			t.Fatal("half-configured inventory pair accepted")
		}
		if id != "" || secret != "" {
			t.Fatalf("credentials = %q/%q, want empty on error", id, secret)
		}
		if !strings.Contains(err.Error(), "[r2.inventory]") {
			t.Fatalf("error %q does not name [r2.inventory]", err)
		}
	})

	t.Run("unset falls back to the launcher key", func(t *testing.T) {
		id, secret, err := launcher.InventoryCredentials()
		if err != nil {
			t.Fatal(err)
		}
		if id != "launcher-key" || secret != "launcher-secret" {
			t.Fatalf("credentials = %q/%q, want the launcher pair", id, secret)
		}
	})
}
