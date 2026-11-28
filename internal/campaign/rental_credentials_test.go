package campaign

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/secrets"
)

func useFileSecretStore(t *testing.T) {
	t.Helper()
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", filepath.Join(t.TempDir(), "secrets.json"))
}

func launcherR2() cloud.R2Config {
	return cloud.R2Config{
		AccountID:       "acct",
		AccessKeyID:     "launcher-key",
		SecretAccessKey: "launcher-secret",
		Bucket:          "weft",
	}
}

func TestRentalR2EnvUsesRentalKeyWhenConfigured(t *testing.T) {
	cfg := launcherR2()
	cfg.RentalAccessKeyID = "rental-key"
	cfg.RentalSecretAccessKey = "rental-secret"
	env, err := rentalR2Env(cfg, "https://acct.r2.example")
	if err != nil {
		t.Fatal(err)
	}
	if env["R2_ACCESS_KEY_ID"] != "rental-key" || env["R2_SECRET_ACCESS_KEY"] != "rental-secret" {
		t.Fatalf("env carries %q/%q, want the rental pair", env["R2_ACCESS_KEY_ID"], env["R2_SECRET_ACCESS_KEY"])
	}
	for _, v := range env {
		if strings.Contains(v, "launcher") {
			t.Fatalf("launcher credential leaked into rental env: %v", env)
		}
	}
	if env["R2_BUCKET"] != "weft" || env["R2_ENDPOINT"] != "https://acct.r2.example" {
		t.Fatalf("bucket/endpoint = %q/%q", env["R2_BUCKET"], env["R2_ENDPOINT"])
	}
}

func TestRentalR2EnvFallsBackToLauncherKeyWhenUnset(t *testing.T) {
	env, err := rentalR2Env(launcherR2(), "e")
	if err != nil {
		t.Fatal(err)
	}
	if env["R2_ACCESS_KEY_ID"] != "launcher-key" {
		t.Fatalf("R2_ACCESS_KEY_ID = %q, want launcher key", env["R2_ACCESS_KEY_ID"])
	}
}

func TestRentalR2EnvRejectsHalfConfiguredRentalKey(t *testing.T) {
	cfg := launcherR2()
	cfg.RentalAccessKeyID = "rental-key"
	if _, err := rentalR2Env(cfg, "e"); err == nil {
		t.Fatal("expected an error for a rental key without its secret, not a fallback to the launcher key")
	}
}

func TestRentalVastAPIKeyReadsStoredSecret(t *testing.T) {
	useFileSecretStore(t)
	if key, err := rentalVastAPIKey(); err != nil || key != "" {
		t.Fatalf("with no stored key: key=%q err=%v, want empty and nil", key, err)
	}
	if err := secrets.Set(RentalVastKeySecret, "vast-rental-key"); err != nil {
		t.Fatal(err)
	}
	if key, err := rentalVastAPIKey(); err != nil || key != "vast-rental-key" {
		t.Fatalf("key=%q err=%v", key, err)
	}
}

func TestDonorInstanceEnvCarriesHFTokenOnlyForHFDownloads(t *testing.T) {
	useFileSecretStore(t)
	t.Setenv("HF_TOKEN", "ambient-token")
	if err := secrets.Set(hfSecret, "rental-hf-token"); err != nil {
		t.Fatal(err)
	}

	env, err := donorInstanceEnv(launcherR2(), "e", &DonorConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := env["HF_TOKEN"]; ok {
		t.Fatalf("donor without HF downloads received HF_TOKEN: %v", env)
	}

	env, err = donorInstanceEnv(launcherR2(), "e", &DonorConfig{HFModels: []string{"org/model"}})
	if err != nil {
		t.Fatal(err)
	}
	if env["HF_TOKEN"] != "rental-hf-token" || env["HUGGING_FACE_HUB_TOKEN"] != "rental-hf-token" {
		t.Fatalf("donor HF env = %q/%q, want the stored hf secret, never the ambient token", env["HF_TOKEN"], env["HUGGING_FACE_HUB_TOKEN"])
	}
	env, err = donorInstanceEnv(launcherR2(), "e", &DonorConfig{HFFiles: []string{"org/model@0123456789abcdef0123456789abcdef01234567/config.json"}})
	if err != nil {
		t.Fatal(err)
	}
	if env["HF_TOKEN"] != "rental-hf-token" || env["HUGGING_FACE_HUB_TOKEN"] != "rental-hf-token" {
		t.Fatalf("donor HF file env = %q/%q, want the stored hf secret", env["HF_TOKEN"], env["HUGGING_FACE_HUB_TOKEN"])
	}
}

// A rental must receive the rental credentials and nothing broader: not the
// launcher's R2 key, not the Vast account key in ~/.config/vastai, and not an
// HF_TOKEN that happens to be set in the launcher's environment.
func TestLaunchInstanceSendsOnlyRentalCredentials(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	if err := os.MkdirAll(filepath.Join(home, ".config", "vastai"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, ".config", "vastai", "vast_api_key"), []byte("vast-account-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HF_TOKEN", "ambient-hf-token")
	useFileSecretStore(t)
	if err := secrets.Set(RentalVastKeySecret, "vast-rental-key"); err != nil {
		t.Fatal(err)
	}

	database := setupTestDB(t)
	defer database.Close()
	store := newBootstrapTestStore(t, "")
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo creds", "creds", "")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	r2Cfg := cloud.R2Config{
		Bucket: "test", AccessKeyID: "launcher-key", SecretAccessKey: "launcher-secret",
		RentalAccessKeyID: "rental-key", RentalSecretAccessKey: "rental-secret",
	}
	var launchID int64
	created := false
	client := &bootstrapPublicationClient{MockClient: &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		CreateInstanceFunc: func(_ string, opts cloud.CreateOpts) (*cloud.Instance, error) {
			created = true
			if opts.EnvVars["R2_ACCESS_KEY_ID"] != "rental-key" || opts.EnvVars["R2_SECRET_ACCESS_KEY"] != "rental-secret" {
				t.Errorf("R2 env = %q/%q, want the rental pair", opts.EnvVars["R2_ACCESS_KEY_ID"], opts.EnvVars["R2_SECRET_ACCESS_KEY"])
			}
			for k, v := range opts.EnvVars {
				for _, leaked := range []string{"launcher-key", "launcher-secret", "vast-account-key", "ambient-hf-token"} {
					if strings.Contains(v, leaked) {
						t.Errorf("instance env %s carries %q", k, leaked)
					}
				}
			}
			manifest := string(store.object(r2keys.CampaignManifest(launchID)))
			if strings.Contains(manifest, "vast-account-key") {
				t.Error("manifest carries the Vast account key")
			}
			if !strings.Contains(manifest, "vast-rental-key") {
				t.Error("manifest self-destruct lacks the rental Vast key fallback")
			}
			return &cloud.Instance{ProviderID: "created-instance", Provider: cloud.ProviderVastai, Status: cloud.ProviderStatusRunning}, nil
		},
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return &cloud.Instance{ProviderID: id, Provider: cloud.ProviderVastai, Status: cloud.ProviderStatusRunning}, nil
		},
	}}
	_, err = LaunchInstance(context.Background(), client, []cloud.Client{client}, database, nil,
		InstanceGroup{Jobs: []*db.Job{job}}, cloud.Offer{Provider: cloud.ProviderVastai, ProviderID: "offer", CostPerHour: .25},
		LaunchOpts{}, r2Cfg, cloud.CreateOpts{Image: cloud.DefaultImage},
		R2Assets{Client: store.client, AgentR2Key: "agents/test"}, nil, nil, func(id int64) { launchID = id })
	if err != nil {
		t.Fatalf("LaunchInstance: %v", err)
	}
	if !created {
		t.Fatal("provider create never ran")
	}
}
