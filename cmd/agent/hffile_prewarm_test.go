package main

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestHFFileAgentPrewarmRealHub(t *testing.T) {
	if os.Getenv("WEFT_HF_FILE_SMOKE") != "1" {
		t.Skip("set WEFT_HF_FILE_SMOKE=1 for the bounded public-Hub smoke")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	if output, err := exec.CommandContext(ctx, "python3", "-c", "import huggingface_hub").CombinedOutput(); err != nil {
		t.Fatalf("smoke needs a prepared temporary Hugging Face tool environment: %v\n%s", err, output)
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("HF_HOME", filepath.Join(home, "hf"))
	t.Setenv("HF_HUB_CACHE", filepath.Join(home, "hf", "hub"))
	t.Setenv("HF_TOKEN", "")
	t.Setenv("HF_HUB_OFFLINE", "1")
	t.Setenv("TRANSFORMERS_OFFLINE", "1")
	t.Setenv("HF_DATASETS_OFFLINE", "1")
	const revision = "5f91d94bd9cd7190a9f3216ff93cd1dd95f2c7be"
	ref := "hf-file:sshleifer/tiny-gpt2@" + revision + "/config.json"
	script := hfDownloadScript(hfInputAssets([]string{ref}))
	for run := range 2 {
		if output, err := exec.CommandContext(ctx, "bash", "-c", script).CombinedOutput(); err != nil {
			t.Fatalf("agent prewarm run %d: %v\n%s", run+1, err, output)
		}
	}
	snapshot := filepath.Join(home, "hf", "hub", "models--sshleifer--tiny-gpt2", "snapshots", revision)
	entries, err := os.ReadDir(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "config.json" || entries[0].IsDir() {
		t.Fatalf("agent prewarm downloaded more than the selected file: %v", entries)
	}
	data, err := os.ReadFile(filepath.Join(snapshot, "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	var config struct {
		ModelType string `json:"model_type"`
	}
	if err := json.Unmarshal(data, &config); err != nil || config.ModelType != "gpt2" {
		t.Fatalf("selected config is not the pinned GPT-2 config: model_type=%q error=%v", config.ModelType, err)
	}
	t.Logf("agent prewarm staged only %s (%d bytes), twice with inherited offline flags", ref, len(data))
}
