package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
)

// The subprocess consumes a persisted include manifest with a real C compiler.
// Headers belong to the Python environment, not the generated-kernel cache.
// A shared manifest therefore breaks after the preceding attempt is removed.
func TestFlashInferWorkspaceManifestConsumer(t *testing.T) {
	if os.Getenv("WEFT_FLASHINFER_MANIFEST_CHILD") == "1" {
		workDir, err := os.Getwd()
		if err != nil {
			t.Fatal(err)
		}
		includeRoot := filepath.Join(workDir, ".venv", "include")
		header := filepath.Join(includeRoot, "flashinfer", "attention", "prefill.cuh")
		if err := os.MkdirAll(filepath.Dir(header), 0o755); err != nil {
			t.Fatal(err)
		}
		expected := workDir + ":" + os.Getenv("WEFT_FLASHINFER_PHASE")
		if err := os.WriteFile(header, []byte(fmt.Sprintf("#define ATTEMPT_PATH %q\n", expected)), 0o644); err != nil {
			t.Fatal(err)
		}
		base := os.Getenv("FLASHINFER_WORKSPACE_BASE")
		if base == "" {
			base, err = os.UserHomeDir()
			if err != nil {
				t.Fatal(err)
			}
		}
		workspace := filepath.Join(base, ".cache", "flashinfer", "0.6.6", "80")
		manifest := filepath.Join(workspace, "ninja-includes.manifest")
		if _, err := os.Stat(manifest); os.IsNotExist(err) {
			if err := os.MkdirAll(workspace, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(manifest, []byte(includeRoot+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		data, err := os.ReadFile(manifest)
		if err != nil {
			t.Fatal(err)
		}
		source := filepath.Join(workDir, "consumer.c")
		if err := os.WriteFile(source, []byte("#include <stdio.h>\n#include <flashinfer/attention/prefill.cuh>\nint main(void) { puts(ATTEMPT_PATH); return 0; }\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		binary := filepath.Join(workDir, "consumer")
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		compile := exec.CommandContext(ctx, os.Getenv("WEFT_FLASHINFER_CONSUMER_CC"), "-I", strings.TrimSpace(string(data)), source, "-o", binary)
		if output, err := compile.CombinedOutput(); err != nil {
			t.Fatalf("cached include manifest cannot compile this attempt's header: %v\n%s", err, output)
		}
		output, err := exec.CommandContext(ctx, binary).CombinedOutput()
		if err != nil || strings.TrimSpace(string(output)) != expected {
			t.Fatalf("compiled consumer used a foreign environment: output=%q want=%q err=%v", output, expected, err)
		}
		return
	}

	compiler, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("C compiler required for the generated-header consumer")
	}
	base := t.TempDir()
	shared := filepath.Join(base, "shared-flashinfer")
	t.Setenv("FLASHINFER_WORKSPACE_BASE", shared)
	first := isolationAttempt(base, 61, 610)
	retry := isolationAttempt(base, 61, 611)
	next := isolationAttempt(base, 62, 620)
	for _, job := range []*cloud.AgentJob{&first, &retry, &next} {
		if err := os.MkdirAll(job.Dir, 0o755); err != nil {
			t.Fatal(err)
		}
		job.Env = []string{"FLASHINFER_WORKSPACE_BASE=" + shared}
		if err := os.WriteFile(filepath.Join(job.Dir, ".env"), []byte("FLASHINFER_WORKSPACE_BASE="+shared+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	run := func(job cloud.AgentJob, phase string) {
		t.Helper()
		env := append(os.Environ(), appendAgentJobEnv(nil, job)...)
		env = append(env, "WEFT_FLASHINFER_MANIFEST_CHILD=1", "WEFT_FLASHINFER_PHASE="+phase, "WEFT_FLASHINFER_CONSUMER_CC="+compiler)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFlashInferWorkspaceManifestConsumer$")
		cmd.Dir = job.Dir
		cmd.Env = env
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("attempt %d/%d %s manifest consumer: %v\n%s", job.ID, job.RunID, phase, err, output)
		}
	}
	run(first, "prewarm")
	run(first, "runtime")
	if err := os.RemoveAll(attemptTreeRoot(first)); err != nil {
		t.Fatal(err)
	}
	run(retry, "prewarm")
	run(retry, "runtime")
	if err := os.RemoveAll(attemptTreeRoot(retry)); err != nil {
		t.Fatal(err)
	}
	run(next, "prewarm")
	run(next, "runtime")
}
