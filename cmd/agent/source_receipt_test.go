package main

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/runner"
)

func TestCloudAdmissionProducesTokenBoundNativeSourceReceipt(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	installRetainedPublicationFakes(t)
	resetSourceUpdateState(t)
	workDir := t.TempDir()
	if err := os.WriteFile(workDir+"/project.txt", []byte("pinned\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mount := cloud.SourceMount{RemoteDir: workDir, R2Key: "sources/project.tar.gz"}
	sources.record(mount.RemoteDir, mount.R2Key)
	manifestSHA := strings.Repeat("a", 64)
	job := cloud.AgentJob{
		ID: 7301, RunID: 88, Command: "true", Dir: workDir, SetupPolicy: "none",
		SourceMounts: []cloud.SourceMount{mount}, SourceManifestSHA256: manifestSHA, SourceRootCount: 1,
	}
	oldVersion := version
	version = "cloud-source-test"
	t.Cleanup(func() { version = oldVersion })

	cfg := jobSequenceConfig{
		LogDir: t.TempDir(), StartTime: time.Now(),
		DisableJobPolling: true, SkipWorkdirDeletion: true,
	}
	result := runJobSequence([]cloud.AgentJob{job}, cfg)
	if result.AnyFailed || result.StartedJobCount != 1 {
		t.Fatalf("native job sequence failed: %+v", result)
	}

	paths := runner.NewJobPaths(cfg.LogDir, job.ID)
	meta, err := os.ReadFile(paths.Meta)
	if err != nil {
		t.Fatal(err)
	}
	completion, err := runner.ReadCompletionRecord(paths)
	if err != nil {
		t.Fatal(err)
	}
	token := readJobCompletionTokenMust(t, paths.Meta)
	if completion.RunID != job.RunID || completion.CompletionToken != token || token == "" {
		t.Fatalf("completion capture is not attempt/token bound: %+v token=%q", completion, token)
	}
	for _, field := range []string{
		"source_dispatch_mode=pinned_cloud_manifest\n",
		"source_identity_kind=" + db.SourceIdentityManifestV2 + "\n",
		"source_dispatched_sha256=" + manifestSHA + "\n",
		"source_verified_sha256=" + manifestSHA + "\n",
		"source_verification=verified\n",
		"source_root_count=1\n",
		"agent_version=cloud-source-test\n",
	} {
		if !strings.Contains(string(meta), field) {
			t.Fatalf("native source receipt missing %q:\n%s", field, meta)
		}
	}
}

func readJobCompletionTokenMust(t *testing.T, path string) string {
	t.Helper()
	token, err := readJobCompletionToken(path)
	if err != nil {
		t.Fatal(err)
	}
	return token
}
