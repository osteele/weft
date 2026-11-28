package agentdeploy

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/secrets"
)

func writeEnvFile(t *testing.T, body string) string {
	t.Helper()
	// config.ConfigDirFromEnv resolves $XDG_CONFIG_HOME/weft, so the fixture
	// lives in the weft subdirectory of a temp XDG root.
	path := filepath.Join(t.TempDir(), "weft", "fly-builder.env")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestParseEnvFileLinesPreservesOrderAndQuotes(t *testing.T) {
	path := writeEnvFile(t, "# comment\n"+
		"WEFT_A=1\n"+
		"export WEFT_B=\"two words\"\n"+
		"\n"+
		"WEFT_C='three'\n"+
		"NOTWEFT_D=4\n"+
		"export WEFT_E=5\n")
	lines, err := ParseEnvFileLines(path)
	if err != nil {
		t.Fatalf("ParseEnvFileLines: %v", err)
	}
	want := []EnvLine{
		{"WEFT_A", "1"},
		{"WEFT_B", "two words"},
		{"WEFT_C", "three"},
		{"NOTWEFT_D", "4"},
		{"WEFT_E", "5"},
	}
	if len(lines) != len(want) {
		t.Fatalf("lines = %+v", lines)
	}
	for i := range want {
		if lines[i] != want[i] {
			t.Fatalf("line %d = %+v, want %+v", i, lines[i], want[i])
		}
	}
}

func TestParseEnvFileLinesMissingFileIsNotAnError(t *testing.T) {
	lines, err := ParseEnvFileLines(filepath.Join(t.TempDir(), "absent"))
	if err != nil || lines != nil {
		t.Fatalf("lines = %v, err = %v", lines, err)
	}
}

func TestParseEnvFileKeepsWEFTFilter(t *testing.T) {
	path := writeEnvFile(t, "WEFT_A=1\nFLY_TOKEN=x\n")
	vars, err := parseEnvFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(vars) != 1 || vars["WEFT_A"] != "1" {
		t.Fatalf("vars = %v", vars)
	}
}

func TestLoadConfigEnvVarsResolvesSecretReferences(t *testing.T) {
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", filepath.Join(t.TempDir(), "secrets.json"))
	if err := secrets.Set("weft_fly_builder_token", "stored-token"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	path := writeEnvFile(t, "WEFT_FLY_BUILDER_TOKEN=secret:weft_fly_builder_token\nWEFT_FLY_BUILDER_APP=app\n")
	t.Setenv("XDG_CONFIG_HOME", filepath.Dir(filepath.Dir(path)))

	vars, err := loadConfigEnvVars()
	if err != nil {
		t.Fatal(err)
	}
	if vars["WEFT_FLY_BUILDER_TOKEN"] != "stored-token" {
		t.Fatalf("token = %q, want the resolved value", vars["WEFT_FLY_BUILDER_TOKEN"])
	}
	if vars["WEFT_FLY_BUILDER_APP"] != "app" {
		t.Fatalf("app = %q", vars["WEFT_FLY_BUILDER_APP"])
	}
	if strings.Contains(vars["WEFT_FLY_BUILDER_TOKEN"], "secret:") {
		t.Fatalf("token still carries the reference: %q", vars["WEFT_FLY_BUILDER_TOKEN"])
	}
}

func TestLoadConfigEnvVarsFailsOnBrokenReference(t *testing.T) {
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", filepath.Join(t.TempDir(), "secrets.json"))
	path := writeEnvFile(t, "WEFT_FLY_BUILDER_TOKEN=secret:absent\nWEFT_FLY_BUILDER_APP=app\n")
	t.Setenv("XDG_CONFIG_HOME", filepath.Dir(filepath.Dir(path)))
	_, err := loadConfigEnvVars()
	if err == nil || !strings.Contains(err.Error(), "WEFT_FLY_BUILDER_TOKEN") {
		t.Fatalf("broken configured reference error = %v, want named error", err)
	}
}
