package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/campaign"
)

func TestSidecarProgressTrees(t *testing.T) {
	base := t.TempDir()
	hf := filepath.Join(base, "hf")
	uv := filepath.Join(base, "uv")
	logs := filepath.Join(base, "logs")
	prewarm := filepath.Join(base, setupPrewarmLogDir)
	for _, dir := range []string{hf, uv, logs, prewarm} {
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("HF_HOME", hf)
	t.Setenv("HF_HUB_CACHE", filepath.Join(hf, "hub"))
	t.Setenv("HF_XET_CACHE", filepath.Join(hf, "xet"))
	t.Setenv("UV_CACHE_DIR", uv)
	t.Setenv("TMPDIR", base)
	start := time.Unix(100000, 0)
	p := newSidecarProgress(filepath.Join(logs, "phase"), start)
	if got := p.observe(start); !got.Equal(start) {
		t.Fatalf("initial progress = %v", got)
	}
	for i, dir := range []string{hf, uv, prewarm, logs} {
		at := start.Add(time.Duration(i+1) * time.Minute)
		if err := os.WriteFile(filepath.Join(dir, "work"), []byte("some bytes"), 0o644); err != nil {
			t.Fatal(err)
		}
		if got := p.observe(at); !got.Equal(at) {
			t.Fatalf("%s growth: progress = %v, want %v", dir, got, at)
		}
		if got := p.observe(at.Add(30 * time.Second)); !got.Equal(at) {
			t.Fatalf("%s unchanged: progress = %v, want %v", dir, got, at)
		}
	}
	// A vanished tree cannot make its previous bytes disappear and then
	// reappear as spurious progress when the tree becomes readable again.
	if err := os.Rename(uv, uv+"-away"); err != nil {
		t.Fatal(err)
	}
	at := start.Add(5 * time.Minute)
	if got := p.observe(at); !got.Equal(start.Add(4 * time.Minute)) {
		t.Fatalf("unreadable tree moved progress to %v", got)
	}
	if err := os.Rename(uv+"-away", uv); err != nil {
		t.Fatal(err)
	}
	if got := p.observe(at.Add(time.Minute)); !got.Equal(start.Add(4 * time.Minute)) {
		t.Fatalf("restored tree moved progress to %v", got)
	}
}

func TestHeartbeatProgressJSONRoundTrip(t *testing.T) {
	for _, value := range []int64{0, 1234567} {
		original := HeartbeatSample{Phase: "setup:9", ProgressAt: &value}
		data, err := json.Marshal(original)
		if err != nil {
			t.Fatal(err)
		}
		var decoded campaign.HeartbeatSample
		if err := json.Unmarshal(data, &decoded); err != nil {
			t.Fatal(err)
		}
		if decoded.ProgressAt == nil || *decoded.ProgressAt != value {
			t.Fatalf("decoded progress = %v from %s", decoded.ProgressAt, data)
		}
		data, err = json.Marshal(decoded)
		if err != nil {
			t.Fatal(err)
		}
		var again HeartbeatSample
		if err := json.Unmarshal(data, &again); err != nil {
			t.Fatal(err)
		}
		if again.ProgressAt == nil || *again.ProgressAt != value {
			t.Fatalf("roundtrip progress = %v", again.ProgressAt)
		}
	}
	var legacy campaign.HeartbeatSample
	if err := json.Unmarshal([]byte(`{"phase":"starting"}`), &legacy); err != nil {
		t.Fatal(err)
	}
	if legacy.ProgressAt != nil {
		t.Fatalf("legacy progress unexpectedly present: %v", legacy.ProgressAt)
	}
}

// The operations log grows while the job loop is wedged (failed heartbeat
// uploads on wi8040, wb186). Its growth is not progress.
func TestSidecarProgressIgnoresOperationsLog(t *testing.T) {
	logDir := t.TempDir()
	phaseFile := filepath.Join(logDir, "instance-phase.txt")
	if err := os.WriteFile(phaseFile, []byte("setup:1"), 0o644); err != nil {
		t.Fatal(err)
	}
	start := time.Unix(1_790_000_000, 0)
	p := newSidecarProgress(phaseFile, start)
	p.hfBytes = func() int64 { return 0 }
	p.dirs[0], p.dirs[1] = t.TempDir(), t.TempDir()
	p.observe(start)

	ops := filepath.Join(logDir, agentOpslogFile)
	if err := os.WriteFile(ops, []byte(`{"op":"r2.put","err":"signal: killed"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if at := p.observe(start.Add(time.Minute)); !at.Equal(start) {
		t.Fatalf("operations-log growth counted as progress at %s", at)
	}

	if err := os.WriteFile(filepath.Join(logDir, "1.log"), []byte("job output\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if at := p.observe(start.Add(2 * time.Minute)); !at.Equal(start.Add(2 * time.Minute)) {
		t.Fatalf("job log growth not counted as progress: %s", at)
	}
}

// The agent's heartbeat reporter and the sidecar write the same R2 key, so
// the reporter must carry the sidecar's progress time; a missing or zero
// value is no evidence and is omitted.
func TestSupervisorProgressAtSharedThroughMarkerFile(t *testing.T) {
	supervisorMarkerDir = t.TempDir()
	t.Cleanup(func() { supervisorMarkerDir = "/var/run" })
	if got := readSupervisorProgressAt(); got != nil {
		t.Fatalf("progress before any write = %d", *got)
	}
	writeSupervisorProgressAt(1_790_000_123)
	got := readSupervisorProgressAt()
	if got == nil || *got != 1_790_000_123 {
		t.Fatalf("progress = %v", got)
	}
	writeSupervisorProgressAt(0)
	if got := readSupervisorProgressAt(); got != nil {
		t.Fatalf("zero progress read as evidence: %d", *got)
	}
}
