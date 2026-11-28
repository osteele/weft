package config

import (
	"os"
	"path/filepath"
	"testing"
)

// [agent_build.codesign] is read from the TOML config file, and is empty when
// the file does not mention it.
func TestLoadReadsAgentBuildCodeSign(t *testing.T) {
	for _, tc := range []struct {
		name       string
		toml       string
		identity   string
		identifier string
	}{
		{name: "unset", toml: "[sync]\nexclude_dirs = [\"data\"]\n"},
		{
			name:       "configured",
			toml:       "[agent_build.codesign]\nidentity = \"Developer ID Application: Example (TEAMID1234)\"\nidentifier = \"com.example.weft-agent\"\n",
			identity:   "Developer ID Application: Example (TEAMID1234)",
			identifier: "com.example.weft-agent",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.toml")
			if err := os.WriteFile(path, []byte(tc.toml), 0o644); err != nil {
				t.Fatal(err)
			}
			origPath, origLegacy := configPath, legacyConfigPath
			configPath, legacyConfigPath = path, filepath.Join(t.TempDir(), "config.yaml")
			t.Cleanup(func() { configPath, legacyConfigPath = origPath, origLegacy })

			cfg, err := Load()
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			got := cfg.AgentBuild.CodeSign
			if got.Identity != tc.identity || got.Identifier != tc.identifier {
				t.Fatalf("CodeSign = %+v, want identity %q identifier %q", got, tc.identity, tc.identifier)
			}
		})
	}
}
