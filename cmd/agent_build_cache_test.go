package cmd

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func retainedAgentCensusFixture(t *testing.T) map[string]any {
	t.Helper()
	root := t.TempDir()
	executable := filepath.Join(root, "weft")
	if err := os.WriteFile(executable, []byte("retained CLI fixture"), 0o700); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(executable)
	if err != nil {
		t.Fatal(err)
	}
	identity := map[string]any{
		"schema_version": 3, "agent_version": "0123456789ab", "prepared_targets": []string{"darwin-arm64", "linux-amd64"},
		"recorded_at": 1, "executable_size": info.Size(), "executable_mod_time_unix_nano": info.ModTime().UnixNano(),
	}
	body, err := json.Marshal(identity)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(executable+".agent-version.json", body, 0o600); err != nil {
		t.Fatal(err)
	}
	return map[string]any{
		"schema":   "agent-host-sync.releases-gc/v1",
		"evidence": map[string]any{"processes": map[string]any{"state": "complete"}, "files": map[string]any{"state": "complete"}},
		"stores":   []any{map[string]any{"tool": "weft", "status": "collected", "errors": []string{}, "kept": []any{map[string]any{"path": root}}}},
	}
}

func TestRetainedAgentCensusRequiresCompleteExecutableBoundProof(t *testing.T) {
	for _, mode := range []string{"valid", "missing-store", "partial-census", "wrong-schema", "stale-sidecar"} {
		t.Run(mode, func(t *testing.T) {
			report := retainedAgentCensusFixture(t)
			switch mode {
			case "missing-store":
				report["stores"] = []any{}
			case "partial-census":
				report["evidence"] = map[string]any{"processes": map[string]any{"state": "partial"}, "files": map[string]any{"state": "complete"}}
			case "wrong-schema":
				report["schema"] = "agent-host-sync.releases-gc/v999"
			case "stale-sidecar":
				store := report["stores"].([]any)[0].(map[string]any)
				root := store["kept"].([]any)[0].(map[string]any)["path"].(string)
				if err := os.WriteFile(filepath.Join(root, "weft"), []byte("replaced CLI with different bytes and size"), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			body, err := json.Marshal(report)
			if err != nil {
				t.Fatal(err)
			}
			keeps, err := parseRetainedAgentCacheIdentities(body)
			if mode != "valid" {
				if err == nil {
					t.Fatalf("%s authorized removal without complete bound identities: %+v", mode, keeps)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, target := range []string{"darwin-arm64", "linux-amd64"} {
				if len(keeps[target]) != 1 || keeps[target][0].Version != "0123456789ab" {
					t.Fatalf("retained CLI identity omitted for %s: %+v", target, keeps)
				}
			}
		})
	}
}
