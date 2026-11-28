package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/secretprobe"
	"github.com/osteele/weft/internal/secrets"
)

func useDoctorStore(t *testing.T) {
	t.Helper()
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", filepath.Join(t.TempDir(), "secrets.json"))
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(t.TempDir(), "xdg"))
}

type doctorProbeLog struct {
	calls []string
}

func doctorFakeProbers() (probers, *doctorProbeLog) {
	log := &doctorProbeLog{}
	return probers{
		hf: func(token string) secretprobe.Outcome {
			log.calls = append(log.calls, "hf")
			if token == "current-token" {
				return secretprobe.Outcome{Status: secretprobe.StatusValid, Detail: "whoami-v2: octocat"}
			}
			return secretprobe.Outcome{Status: secretprobe.StatusInvalid, Detail: "HTTP 401: token rejected by the Hub"}
		},
		vast: func(key string) secretprobe.Outcome {
			log.calls = append(log.calls, "vast")
			return secretprobe.Outcome{Status: secretprobe.StatusValid, Detail: "current-user endpoint accepted the key"}
		},
		openrouter: func(key string) secretprobe.Outcome {
			log.calls = append(log.calls, "openrouter")
			return secretprobe.Outcome{Status: secretprobe.StatusUnknown, Detail: "probe: request failed: dial timeout"}
		},
		fly: func(token string) secretprobe.Outcome {
			log.calls = append(log.calls, "fly")
			return secretprobe.Outcome{Status: secretprobe.StatusValid, Detail: "Current user: octocat"}
		},
		r2Pair: func(_ context.Context, cfg r2.Config) secretprobe.Outcome {
			log.calls = append(log.calls, "r2pair:"+cfg.Bucket)
			if cfg.AccessKeyID == "r2-id" && cfg.SecretAccessKey == "r2-secret" {
				return secretprobe.Outcome{Status: secretprobe.StatusValid, Detail: "bucket listing succeeded with this key pair"}
			}
			return secretprobe.Outcome{Status: secretprobe.StatusUnknown, Detail: "listing returned HTTP 500"}
		},
		jobEnvRefs: func() (map[string]int, error) {
			// wandb must stay unreferenced so the test can observe the
			// unused verdict; deploy_key carries the job-ref scan coverage.
			return map[string]int{"deploy_key": 2}, nil
		},
	}, log
}

func pinDoctorConfig(t *testing.T, path string) {
	t.Helper()
	restore := config.SetConfigPathsForTesting(path, "")
	t.Cleanup(restore)
}

func TestDoctorClassifiesValidInvalidUnknownUnvalidatedAndUnused(t *testing.T) {
	useDoctorStore(t)
	for name, value := range map[string]string{
		"hf":              "current-token",
		"hf_token":        "stale-token",
		"vast-rental":     "rental-key",
		"r2-access-key":   "r2-id",
		"r2-secret-key":   "r2-secret",
		"openrouter_key2": "or-key",
		"wandb":           "wkey",
		"deploy_key":      "dkey",
	} {
		if err := secrets.Set(name, value); err != nil {
			t.Fatalf("Set %s: %v", name, err)
		}
	}
	configDir := filepath.Join(t.TempDir(), "weft")
	if err := os.MkdirAll(configDir, 0o700); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(configDir, "config.toml")
	body := `
[r2]
account_id = "acct"
bucket = "weft"
access_key_id = "secret:r2-access-key"
secret_access_key = "secret:r2-secret-key"

[llm]
provider = "openrouter"
api_key = "secret:openrouter_key2"
`
	if err := os.WriteFile(configPath, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	pinDoctorConfig(t, configPath)

	probes, log := doctorFakeProbers()
	report, err := buildDoctorReport(probes)
	if err != nil {
		t.Fatalf("buildDoctorReport: %v", err)
	}

	byName := map[string]doctorCredential{}
	for _, cred := range report.Credentials {
		byName[cred.Name] = cred
	}
	if got := byName["hf"]; got.Validation != "valid" || !got.Used {
		t.Fatalf("hf = %+v", got)
	}
	if got := byName["hf_token"]; got.Validation != "invalid" {
		t.Fatalf("hf_token = %+v, want invalid", got)
	}
	// hf_token is flagged as an alias of hf, and neither is deleted.
	if !strings.Contains(byName["hf_token"].Note, "differs from") {
		t.Fatalf("hf_token note does not mention the alias: %q", byName["hf_token"].Note)
	}
	if got := byName["vast-rental"]; got.Validation != "valid" || !got.Used {
		t.Fatalf("vast-rental = %+v", got)
	}
	if got := byName["r2-access-key"]; got.Validation != "valid" || !got.Used {
		t.Fatalf("r2-access-key = %+v", got)
	}
	if got := byName["r2-secret-key"]; got.Validation != "valid" {
		t.Fatalf("r2-secret-key = %+v, want the pair verdict", got)
	}
	// The openrouter key was probed; the injected unknown stays unknown.
	if got := byName["openrouter_key2"]; got.Validation != "unknown" {
		t.Fatalf("openrouter_key2 = %+v, want unknown", got)
	}
	// The custom job secret is explicitly unvalidated, flagged unused, and
	// never marked successful.
	if got := byName["wandb"]; got.Validation != "unvalidated" || got.Used {
		t.Fatalf("wandb = %+v", got)
	}
	if !strings.Contains(byName["wandb"].Note, "unused") {
		t.Fatalf("wandb note = %q, want an unused note", byName["wandb"].Note)
	}
	// The secret referenced by recent job env shows up as used through the
	// job scan, and reads as unvalidated like every unknown provider.
	if got := byName["deploy_key"]; !got.Used || got.Validation != "unvalidated" {
		t.Fatalf("deploy_key = %+v, want used and unvalidated", got)
	}
	if !strings.Contains(strings.Join(byName["deploy_key"].Usage, "; "), "2 recent job") {
		t.Fatalf("deploy_key usage = %v, want the job env ref entry", byName["deploy_key"].Usage)
	}
	// A network "unknown" is not a problem; invalid is.
	if report.Problems != 1 {
		t.Fatalf("problems = %d, want 1 for the invalid token", report.Problems)
	}
	if len(log.calls) == 0 {
		t.Fatal("no probes ran")
	}
}

func TestDoctorReportsMissingReferencedSecret(t *testing.T) {
	useDoctorStore(t)
	configDir := filepath.Join(t.TempDir(), "weft")
	if err := os.MkdirAll(configDir, 0o700); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(configDir, "config.toml")
	if err := os.WriteFile(configPath, []byte(`
[r2]
bucket = "weft"
access_key_id = "secret:r2-absent"
secret_access_key = "secret:r2-absent2"
`), 0o644); err != nil {
		t.Fatal(err)
	}
	pinDoctorConfig(t, configPath)

	probes, _ := doctorFakeProbers()
	probes.jobEnvRefs = func() (map[string]int, error) { return map[string]int{}, nil }
	report, err := buildDoctorReport(probes)
	if err != nil {
		t.Fatalf("buildDoctorReport: %v", err)
	}
	validations := map[string]string{}
	for _, cred := range report.Credentials {
		validations[cred.Name] = cred.Validation
	}
	if validations["r2-absent"] != "missing" || validations["r2-absent2"] != "missing" {
		t.Fatalf("missing refs = %v", validations)
	}
	if report.Problems != 2 {
		t.Fatalf("problems = %d, want 2", report.Problems)
	}
}

func TestDoctorLegacyAndBuilderReferencesAndScope(t *testing.T) {
	useDoctorStore(t)
	if err := secrets.Set("anthropic_key2", "ak-token"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := secrets.Set("weft_fly_builder_token", "fly-token"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	xdg := t.TempDir()
	weftDir := filepath.Join(xdg, "weft")
	if err := os.MkdirAll(weftDir, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XDG_CONFIG_HOME", xdg)
	if err := os.WriteFile(filepath.Join(weftDir, "config"), []byte("ANTHROPIC_API_KEY=secret:anthropic_key2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(weftDir, "fly-builder.env"), []byte("WEFT_FLY_BUILDER_TOKEN=secret:weft_fly_builder_token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	pinDoctorConfig(t, "")

	probes, _ := doctorFakeProbers()
	report, err := buildDoctorReport(probes)
	if err != nil {
		t.Fatalf("buildDoctorReport: %v", err)
	}
	byName := map[string]doctorCredential{}
	for _, cred := range report.Credentials {
		byName[cred.Name] = cred
	}
	anthro := byName["anthropic_key2"]
	if !anthro.Used || len(anthro.Usage) != 1 || !strings.Contains(anthro.Usage[0], "ANTHROPIC_API_KEY") {
		t.Fatalf("anthropic_key2 = %+v", anthro)
	}
	// An Anthropic key has no read-only probe; it must not read as valid.
	if anthro.Validation != "unvalidated" {
		t.Fatalf("anthropic_key2 validation = %q, want unvalidated", anthro.Validation)
	}
	fly := byName["weft_fly_builder_token"]
	if !fly.Used || fly.Validation != "valid" {
		t.Fatalf("weft_fly_builder_token = %+v", fly)
	}
}

func TestDoctorCommandJSONAndExitStatus(t *testing.T) {
	useDoctorStore(t)
	if err := secrets.Set("hf", "current-token"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := secrets.Set("hf_token", "stale-token"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	pinDoctorConfig(t, "")

	probes, _ := doctorFakeProbers()
	probes.jobEnvRefs = func() (map[string]int, error) { return map[string]int{}, nil }
	origProbers := secretDoctorProbers
	secretDoctorProbers = func() probers { return probes }
	defer func() { secretDoctorProbers = origProbers }()
	origJSON := secretDoctorJSON
	secretDoctorJSON = true
	defer func() { secretDoctorJSON = origJSON }()

	buf := &bytes.Buffer{}
	cmd := secretDoctorCmd
	cmd.SetOut(buf)
	cmd.SetErr(buf)

	// With one invalid token the command reports the problem through its
	// exit status while still printing the versioned JSON.
	err := cmd.RunE(cmd, nil)
	var decoded doctorReport
	if jerr := json.Unmarshal(buf.Bytes(), &decoded); jerr != nil {
		t.Fatalf("decode doctor JSON: %v (run err: %v)", jerr, err)
	}
	if decoded.Version != doctorReportVersion {
		t.Fatalf("version = %d, want %d", decoded.Version, doctorReportVersion)
	}
	if decoded.Backend != "file" {
		t.Fatalf("backend = %q", decoded.Backend)
	}
	if decoded.Problems != 1 {
		t.Fatalf("problems = %d", decoded.Problems)
	}
	var hfCred *doctorCredential
	for i := range decoded.Credentials {
		if decoded.Credentials[i].Name == "hf_token" {
			hfCred = &decoded.Credentials[i]
		}
	}
	if hfCred == nil || hfCred.Validation != "invalid" {
		t.Fatalf("hf_token in JSON = %+v", hfCred)
	}
	if err == nil {
		t.Fatal("expected the command to fail with problems present")
	}
	if decoded.Backend == "" || decoded.StorePath == "" || decoded.UsageScan == "" {
		t.Fatalf("report fields incomplete: %+v", decoded)
	}
}

func TestDoctorAllHealthyExitsZero(t *testing.T) {
	useDoctorStore(t)
	if err := secrets.Set("hf", "current-token"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	pinDoctorConfig(t, "")

	probes, _ := doctorFakeProbers()
	probes.jobEnvRefs = func() (map[string]int, error) { return map[string]int{}, nil }
	origProbers := secretDoctorProbers
	secretDoctorProbers = func() probers { return probes }
	defer func() { secretDoctorProbers = origProbers }()

	buf := &bytes.Buffer{}
	cmd := secretDoctorCmd
	cmd.SetOut(buf)
	cmd.SetErr(buf)
	if err := cmd.RunE(cmd, nil); err != nil {
		t.Fatalf("healthy store should exit clean, got %v", err)
	}
	if !strings.Contains(buf.String(), "hf") {
		t.Fatalf("human output missing credentials:\n%s", buf.String())
	}
}

func TestDoctorEmptyStoreReportsNoMissingOptionalCredentials(t *testing.T) {
	useDoctorStore(t)
	pinDoctorConfig(t, "")

	probes, log := doctorFakeProbers()
	probes.jobEnvRefs = func() (map[string]int, error) { return map[string]int{}, nil }
	report, err := buildDoctorReport(probes)
	if err != nil {
		t.Fatalf("buildDoctorReport: %v", err)
	}
	if len(report.Credentials) != 0 {
		t.Fatalf("empty store reported credentials: %+v", report.Credentials)
	}
	if report.Problems != 0 {
		t.Fatalf("problems = %d, want 0 for a fresh store", report.Problems)
	}
	for _, call := range log.calls {
		if call == "hf" || call == "vast" {
			t.Fatalf("optional builtin probed despite nothing stored: %q", call)
		}
	}
}

func TestDoctorOptionalBuiltinsAppearOnlyWhenStored(t *testing.T) {
	useDoctorStore(t)
	// A Runpod-only setup: one unrelated provider key, no HF or Vast usage.
	if err := secrets.Set("openrouter_api_key", "or-key"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	pinDoctorConfig(t, "")

	probes, log := doctorFakeProbers()
	probes.jobEnvRefs = func() (map[string]int, error) { return map[string]int{}, nil }
	report, err := buildDoctorReport(probes)
	if err != nil {
		t.Fatalf("buildDoctorReport: %v", err)
	}
	names := map[string]doctorCredential{}
	for _, cred := range report.Credentials {
		names[cred.Name] = cred
	}
	for _, optional := range []string{"hf", "hf_token", "vast", "vast-rental"} {
		if cred, ok := names[optional]; ok {
			t.Fatalf("optional builtin %q reported without being stored: %+v", optional, cred)
		}
	}
	if got := names["openrouter_api_key"]; !got.Stored || got.Validation != "unknown" {
		t.Fatalf("openrouter_api_key = %+v, want stored and probed", got)
	}
	for _, call := range log.calls {
		if call == "hf" || call == "vast" {
			t.Fatalf("optional builtin probed despite nothing stored: %q", call)
		}
	}
}

func TestDoctorExplicitReferenceToAbsentNameIsStillMissing(t *testing.T) {
	useDoctorStore(t)
	configDir := filepath.Join(t.TempDir(), "weft")
	if err := os.MkdirAll(configDir, 0o700); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(configDir, "config.toml")
	if err := os.WriteFile(configPath, []byte(`
[llm]
provider = "openrouter"
api_key = "secret:absent-llm"
`), 0o644); err != nil {
		t.Fatal(err)
	}
	pinDoctorConfig(t, configPath)

	probes, _ := doctorFakeProbers()
	probes.jobEnvRefs = func() (map[string]int, error) { return map[string]int{}, nil }
	report, err := buildDoctorReport(probes)
	if err != nil {
		t.Fatalf("buildDoctorReport: %v", err)
	}
	byName := map[string]doctorCredential{}
	for _, cred := range report.Credentials {
		byName[cred.Name] = cred
	}
	if got := byName["absent-llm"]; got.Validation != "missing" {
		t.Fatalf("absent-llm = %+v, want missing for an explicit reference", got)
	}
	// The absent optional builtins stay unreported even beside a missing ref.
	if _, ok := byName["vast"]; ok {
		t.Fatal("optional builtin vast invented as a requirement")
	}
	if report.Problems != 1 {
		t.Fatalf("problems = %d, want 1", report.Problems)
	}
}

func TestDoctorScansLegacyYAMLReferences(t *testing.T) {
	useDoctorStore(t)
	dir := t.TempDir()
	yamlPath := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(yamlPath, []byte(`# weft legacy yaml
r2:
  bucket: weft
  access_key_id: secret:yaml-r2-id
  secret_access_key: secret:yaml-r2-secret

llm:
  provider: openrouter
  api_key: secret:yaml-llm
`), 0o644); err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{
		"yaml-r2-id":     "r2-id",
		"yaml-r2-secret": "r2-secret",
		"yaml-llm":       "or-key",
	} {
		if err := secrets.Set(name, value); err != nil {
			t.Fatalf("Set %s: %v", name, err)
		}
	}
	restore := config.SetConfigPathsForTesting(filepath.Join(dir, "config.toml"), yamlPath)
	defer restore()

	probes, log := doctorFakeProbers()
	report, err := buildDoctorReport(probes)
	if err != nil {
		t.Fatalf("buildDoctorReport: %v", err)
	}
	byName := map[string]doctorCredential{}
	for _, cred := range report.Credentials {
		byName[cred.Name] = cred
	}
	if got := byName["yaml-r2-id"]; !got.Used || !strings.Contains(strings.Join(got.Usage, "; "), "config.yaml r2.access_key_id") {
		t.Fatalf("yaml-r2-id = %+v, want a config.yaml usage label", got)
	}
	if got := byName["yaml-llm"]; got.Validation != "unknown" {
		t.Fatalf("yaml-llm = %+v, want the openrouter probe verdict", got)
	}
	// The YAML pair is probed through the active-config pair scan.
	sawYAMLPair := false
	for _, call := range log.calls {
		if call == "r2pair:weft" {
			sawYAMLPair = true
		}
	}
	if !sawYAMLPair {
		t.Fatalf("YAML pair not probed; calls = %v", log.calls)
	}
}

func TestDoctorUnavailableJobScanNarrowsTheUnusedClaim(t *testing.T) {
	useDoctorStore(t)
	if err := secrets.Set("lonely", "value"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	pinDoctorConfig(t, "")

	probes, _ := doctorFakeProbers()
	probes.jobEnvRefs = func() (map[string]int, error) {
		return nil, errors.New("database locked")
	}
	report, err := buildDoctorReport(probes)
	if err != nil {
		t.Fatalf("buildDoctorReport: %v", err)
	}
	if len(report.Notes) == 0 || !strings.Contains(strings.Join(report.Notes, " "), "not scanned") {
		t.Fatalf("notes = %v, want the unavailable-scan note", report.Notes)
	}
	for _, cred := range report.Credentials {
		if cred.Name != "lonely" {
			continue
		}
		if !strings.Contains(cred.Note, "could not be scanned") {
			t.Fatalf("unused note does not disclose the narrowed scan: %q", cred.Note)
		}
	}
}

// A referenced scoped pair (rental/inventory) holds only a key pair in
// config; its endpoint is the parent R2 table's account and bucket. The
// doctor must probe it against that inherited endpoint — never against an
// empty one, and never against another family's endpoint.
func TestDoctorScopedR2PairProbesInheritedEndpoint(t *testing.T) {
	t.Run("canonical r2.rental inherits the r2 endpoint in TOML", func(t *testing.T) {
		useDoctorStore(t)
		for name, value := range map[string]string{
			"rental-access": "rental-id",
			"rental-secret": "rental-secret",
		} {
			if err := secrets.Set(name, value); err != nil {
				t.Fatalf("Set %s: %v", name, err)
			}
		}
		configPath := filepath.Join(t.TempDir(), "config.toml")
		if err := os.WriteFile(configPath, []byte(`
[r2]
account_id = "acct-parent"
bucket = "weft-results"

[r2.rental]
access_key_id = "secret:rental-access"
secret_access_key = "secret:rental-secret"
`), 0o644); err != nil {
			t.Fatal(err)
		}
		pinDoctorConfig(t, configPath)

		var probed []r2.Config
		probes := probers{
			r2Pair: func(_ context.Context, cfg r2.Config) secretprobe.Outcome {
				probed = append(probed, cfg)
				if cfg.AccessKeyID == "rental-id" && cfg.SecretAccessKey == "rental-secret" &&
					cfg.AccountID == "acct-parent" && cfg.Bucket == "weft-results" {
					return secretprobe.Outcome{Status: secretprobe.StatusValid, Detail: "bucket listing succeeded with this key pair"}
				}
				return secretprobe.Outcome{Status: secretprobe.StatusUnknown, Detail: "listing returned HTTP 500"}
			},
			jobEnvRefs: func() (map[string]int, error) { return nil, nil },
		}
		report, err := buildDoctorReport(probes)
		if err != nil {
			t.Fatalf("buildDoctorReport: %v", err)
		}
		if len(probed) != 1 {
			t.Fatalf("r2 pair probe calls = %d, want 1", len(probed))
		}
		if probed[0].AccountID != "acct-parent" || probed[0].Bucket != "weft-results" {
			t.Fatalf("scoped pair probed without the inherited endpoint: %+v", probed[0])
		}
		byName := map[string]doctorCredential{}
		for _, cred := range report.Credentials {
			byName[cred.Name] = cred
		}
		for _, name := range []string{"rental-access", "rental-secret"} {
			if got := byName[name]; got.Validation != "valid" {
				t.Fatalf("%s = %+v, want a valid classification from the inherited endpoint", name, got)
			}
		}
	})

	t.Run("legacy vastai.r2.inventory inherits the vastai.r2 endpoint in YAML", func(t *testing.T) {
		useDoctorStore(t)
		for name, value := range map[string]string{
			"inv-access": "inv-id",
			"inv-secret": "inv-secret",
		} {
			if err := secrets.Set(name, value); err != nil {
				t.Fatalf("Set %s: %v", name, err)
			}
		}
		dir := t.TempDir()
		yamlPath := filepath.Join(dir, "config.yaml")
		if err := os.WriteFile(yamlPath, []byte(`
vastai:
  r2:
    account_id: "acct-legacy"
    bucket: "legacy-bucket"
    inventory:
      access_key_id: secret:inv-access
      secret_access_key: secret:inv-secret
`), 0o644); err != nil {
			t.Fatal(err)
		}
		restore := config.SetConfigPathsForTesting(filepath.Join(dir, "config.toml"), yamlPath)
		t.Cleanup(restore)

		var probed []r2.Config
		probes := probers{
			r2Pair: func(_ context.Context, cfg r2.Config) secretprobe.Outcome {
				probed = append(probed, cfg)
				if cfg.AccessKeyID == "inv-id" && cfg.SecretAccessKey == "inv-secret" &&
					cfg.AccountID == "acct-legacy" && cfg.Bucket == "legacy-bucket" {
					return secretprobe.Outcome{Status: secretprobe.StatusValid, Detail: "bucket listing succeeded with this key pair"}
				}
				return secretprobe.Outcome{Status: secretprobe.StatusUnknown, Detail: "listing returned HTTP 500"}
			},
			jobEnvRefs: func() (map[string]int, error) { return nil, nil },
		}
		report, err := buildDoctorReport(probes)
		if err != nil {
			t.Fatalf("buildDoctorReport: %v", err)
		}
		if len(probed) != 1 {
			t.Fatalf("r2 pair probe calls = %d, want 1", len(probed))
		}
		if probed[0].AccountID != "acct-legacy" || probed[0].Bucket != "legacy-bucket" {
			t.Fatalf("legacy scoped pair probed without the inherited endpoint: %+v", probed[0])
		}
		byName := map[string]doctorCredential{}
		for _, cred := range report.Credentials {
			byName[cred.Name] = cred
		}
		for _, name := range []string{"inv-access", "inv-secret"} {
			if got := byName[name]; got.Validation != "valid" {
				t.Fatalf("%s = %+v, want a valid classification from the inherited endpoint", name, got)
			}
		}
	})

	t.Run("a scoped pair is never joined to another family's endpoint", func(t *testing.T) {
		useDoctorStore(t)
		for name, value := range map[string]string{
			"orphan-inv-access": "orphan-inv-id",
			"orphan-inv-secret": "orphan-inv-secret",
		} {
			if err := secrets.Set(name, value); err != nil {
				t.Fatalf("Set %s: %v", name, err)
			}
		}
		configPath := filepath.Join(t.TempDir(), "config.toml")
		if err := os.WriteFile(configPath, []byte(`
[r2]
account_id = "acct-main"
bucket = "main-bucket"

[vastai.r2.inventory]
access_key_id = "secret:orphan-inv-access"
secret_access_key = "secret:orphan-inv-secret"
`), 0o644); err != nil {
			t.Fatal(err)
		}
		pinDoctorConfig(t, configPath)

		var probed []r2.Config
		probes := probers{
			r2Pair: func(_ context.Context, cfg r2.Config) secretprobe.Outcome {
				probed = append(probed, cfg)
				return secretprobe.Outcome{Status: secretprobe.StatusUnknown, Detail: "no endpoint resolved for this pair"}
			},
			jobEnvRefs: func() (map[string]int, error) { return nil, nil },
		}
		if _, err := buildDoctorReport(probes); err != nil {
			t.Fatalf("buildDoctorReport: %v", err)
		}
		if len(probed) != 1 {
			t.Fatalf("r2 pair probe calls = %d, want 1", len(probed))
		}
		if probed[0].AccountID != "" || probed[0].Bucket != "" {
			t.Fatalf("keys from the vastai.r2 family were probed against another family's endpoint: %+v", probed[0])
		}
	})
}

func TestDoctorLLMProviderRoleNeverLeaksAnthropicKeyToOpenRouter(t *testing.T) {
	for _, tc := range []struct{ name, ext, provider, want string }{
		{"explicit anthropic TOML", ".toml", "provider = \"anthropic\"\n", "unvalidated"},
		{"default anthropic TOML", ".toml", "", "unvalidated"},
		{"explicit anthropic YAML", ".yaml", "  provider: anthropic\n", "unvalidated"},
		{"default anthropic YAML", ".yaml", "", "unvalidated"},
		{"openrouter TOML", ".toml", "provider = \"openrouter\"\n", "valid"},
		{"openrouter YAML", ".yaml", "  provider: openrouter\n", "valid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			useDoctorStore(t)
			if err := secrets.Set("openrouter_api_key", "anthropic-secret-of-arbitrary-format"); err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			path := filepath.Join(dir, "config"+tc.ext)
			body := "[llm]\n" + tc.provider + "api_key = \"secret:openrouter_api_key\"\n"
			if tc.ext == ".yaml" {
				body = "llm:\n" + tc.provider + "  api_key: secret:openrouter_api_key\n"
			}
			if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			tomlPath, yamlPath := path, filepath.Join(dir, "missing.yaml")
			if tc.ext == ".yaml" {
				tomlPath, yamlPath = filepath.Join(dir, "missing.toml"), path
			}
			restore := config.SetConfigPathsForTesting(tomlPath, yamlPath)
			defer restore()
			p, log := doctorFakeProbers()
			p.jobEnvRefs = func() (map[string]int, error) { return nil, nil }
			p.openrouter = func(key string) secretprobe.Outcome {
				log.calls = append(log.calls, "openrouter")
				if tc.want != "valid" {
					t.Fatalf("Anthropic key sent to OpenRouter: %q", key)
				}
				return secretprobe.Outcome{Status: secretprobe.StatusValid, Detail: "key accepted"}
			}
			report, err := buildDoctorReport(p)
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, cred := range report.Credentials {
				if cred.Name == "openrouter_api_key" {
					found = true
					if cred.Validation != tc.want {
						t.Fatalf("credential = %+v, want %s", cred, tc.want)
					}
				}
			}
			if !found {
				t.Fatal("configured key missing from report")
			}
			if tc.want != "valid" {
				for _, call := range log.calls {
					if call == "openrouter" {
						t.Fatal("Anthropic credential probed on OpenRouter")
					}
				}
			}
		})
	}
}

func TestDoctorDoesNotPrintEchoedArbitraryCredential(t *testing.T) {
	useDoctorStore(t)
	pinDoctorConfig(t, "")
	value := "arbitrary secret string  ~ !"
	if err := secrets.Set("hf", value); err != nil {
		t.Fatal(err)
	}
	p, _ := doctorFakeProbers()
	p.hf = func(token string) secretprobe.Outcome {
		return secretprobe.Outcome{Status: secretprobe.StatusUnknown, Detail: "provider echoed " + token}
	}
	p.jobEnvRefs = func() (map[string]int, error) { return nil, nil }
	report, err := buildDoctorReport(p)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), value) {
		t.Fatalf("credential echoed in JSON: %s", encoded)
	}
}

func TestDoctorSharedLegacyNameDoesNotProbeEitherProvider(t *testing.T) {
	useDoctorStore(t)
	key := "shared-key"
	if err := secrets.Set(key, "arbitrary shared value"); err != nil {
		t.Fatal(err)
	}
	xdg := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", xdg)
	dir := filepath.Join(xdg, "weft")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config"), []byte("ANTHROPIC_API_KEY=secret:shared-key\nOPENROUTER_API_KEY=secret:shared-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	pinDoctorConfig(t, "")
	p, log := doctorFakeProbers()
	p.jobEnvRefs = func() (map[string]int, error) { return nil, nil }
	report, err := buildDoctorReport(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, call := range log.calls {
		if call == "openrouter" {
			t.Fatal("ambiguous shared credential sent to OpenRouter")
		}
	}
	for _, cred := range report.Credentials {
		if cred.Name == key {
			if cred.Validation != "unvalidated" {
				t.Fatalf("shared credential = %+v", cred)
			}
			return
		}
	}
	t.Fatal("shared credential omitted")
}
