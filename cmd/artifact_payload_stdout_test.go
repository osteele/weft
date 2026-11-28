package cmd

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/ops"
)

// executeArtifactRetrievalCLI runs one artifact retrieval through the root
// command and returns its exact stdout and stderr streams.
func executeArtifactRetrievalCLI(t *testing.T, verb string, args ...string) ([]byte, string, error) {
	t.Helper()
	previousArgs := rootCmd.Flags().Args()
	previousOut, previousErr := rootCmd.OutOrStdout(), rootCmd.ErrOrStderr()
	previousOutput, previousAll, previousTag, previousAttempt := artifactOutput, artifactAll, artifactTag, artifactAttempt
	t.Cleanup(func() {
		rootCmd.SetArgs(previousArgs)
		rootCmd.SetOut(previousOut)
		rootCmd.SetErr(previousErr)
		artifactOutput, artifactAll, artifactTag, artifactAttempt = previousOutput, previousAll, previousTag, previousAttempt
	})
	// Unset writers resolve to os.Stdout/os.Stderr at write time, so the
	// captured process streams are what the command actually writes to.
	rootCmd.SetOut(nil)
	rootCmd.SetErr(nil)
	artifactOutput, artifactAll, artifactTag, artifactAttempt = "", false, nil, 0
	rootCmd.SetArgs(append([]string{"artifact", verb}, args...))
	var runErr error
	var stdout, stderr string
	stderr = captureStderr(t, func() {
		stdout = captureStdout(t, func() {
			_, runErr = rootCmd.ExecuteC()
		})
	})
	return []byte(stdout), stderr, runErr
}

// TestArtifactGetPayloadDashStreamsExactBytesToStdout is the wb252
// regression: `weft artifact get wjN payload:NAME -o -` writes exactly the
// verified payload bytes to stdout, never a literal ./- file, while a named
// destination and size/SHA-256 verification keep working.
func TestArtifactGetPayloadDashStreamsExactBytesToStdout(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	content := make([]byte, 0, 3*256)
	for range 3 {
		for b := range 256 {
			content = append(content, byte(b)) // NUL, newlines, invalid UTF-8
		}
	}
	source := filepath.Join(t.TempDir(), "final.py")
	if err := os.WriteFile(source, content, 0o600); err != nil {
		t.Fatal(err)
	}
	stored, size, digest := seedLegacyPayload(t, source)
	r2Key := "assets/" + digest
	database := db.SetupTestDB(t)
	jobID, err := ops.RecordQueuedJob(database, ops.QueueJobParams{
		Host: "host-alpha", WorkingDir: "/tmp/project", Command: "python final.py",
		Payloads: []db.JobPayload{{Name: "final.py", StoredPath: stored, SizeBytes: size, SHA256: digest, R2Key: r2Key}},
	})
	if err != nil {
		t.Fatal(err)
	}
	cachePath, err := artifacts.LocalPathFromStored(stored)
	if err != nil {
		t.Fatal(err)
	}
	job := ids.FormatJobID(jobID)
	token := "payload:final.py"
	workDir := t.TempDir()
	t.Chdir(workDir)
	requireNoDashFile := func(stage string) {
		t.Helper()
		if _, err := os.Lstat(filepath.Join(workDir, "-")); !os.IsNotExist(err) {
			t.Fatalf("%s: created literal ./- file (lstat err=%v)", stage, err)
		}
	}
	requireExactStdout := func(stage string, got []byte) {
		t.Helper()
		if !bytes.Equal(got, content) {
			t.Fatalf("%s: stdout is %d bytes (prefix %q), want exactly the %d payload bytes", stage, len(got), got[:min(len(got), 32)], len(content))
		}
		if sum := fmt.Sprintf("%x", sha256.Sum256(got)); sum != digest {
			t.Fatalf("%s: stdout sha256 = %s, want %s", stage, sum, digest)
		}
	}

	// Verified local cache to stdout.
	stdout, _, err := executeArtifactRetrievalCLI(t, "get", job, token, "-o", "-")
	if err != nil {
		t.Fatalf("artifact get -o -: %v", err)
	}
	requireExactStdout("cached", stdout)
	requireNoDashFile("cached")

	// A named destination writes verified bytes to a file, not stdout.
	named := filepath.Join(t.TempDir(), "retrieved.py")
	stdout, _, err = executeArtifactRetrievalCLI(t, "get", job, token, "-o", named)
	if err != nil {
		t.Fatalf("artifact get -o %s: %v", named, err)
	}
	if gotFile, err := os.ReadFile(named); err != nil || !bytes.Equal(gotFile, content) {
		t.Fatalf("named destination bytes differ (err=%v)", err)
	}
	if bytes.Contains(stdout, content) {
		t.Fatal("named destination leaked payload bytes to stdout")
	}

	// A corrupted cache without a configured store is unavailable, not served.
	if err := os.Remove(cachePath); err != nil {
		t.Fatal(err)
	}
	tampered := append([]byte("tampered"), content[8:]...)
	if err := os.WriteFile(cachePath, tampered, 0o600); err != nil {
		t.Fatal(err)
	}
	previousBuild := buildArtifactR2Client
	t.Cleanup(func() { buildArtifactR2Client = previousBuild })
	buildArtifactR2Client = func() cloudOutputStore { return nil }
	stdout, _, err = executeArtifactRetrievalCLI(t, "get", job, token, "-o", "-")
	if err == nil {
		t.Fatal("corrupted cache without R2 was accepted")
	}
	if len(stdout) != 0 {
		t.Fatalf("corrupted cache without R2 wrote %d bytes to stdout", len(stdout))
	}
	requireNoDashFile("corrupted cache without R2")

	// A store object that fails verification is rejected before any byte is
	// written, and does not replace the cache.
	badStore := &fakeCloudArtifactStore{objects: map[string][]byte{r2Key: append([]byte("forged!!"), content[8:]...)}}
	buildArtifactR2Client = func() cloudOutputStore { return badStore }
	stdout, _, err = executeArtifactRetrievalCLI(t, "get", job, token, "-o", "-")
	if err == nil {
		t.Fatal("forged R2 object was accepted")
	}
	if len(stdout) != 0 {
		t.Fatalf("forged R2 object wrote %d bytes to stdout", len(stdout))
	}
	requireNoDashFile("forged R2 object")

	// A verified store object streams exact bytes. Retrieval is transient
	// staging, not a cache: it neither rewrites the local body into a
	// permanent data-root copy nor leaves its download stage behind.
	stagingBefore := payloadStagingNames(t)
	goodStore := &fakeCloudArtifactStore{objects: map[string][]byte{r2Key: content}}
	buildArtifactR2Client = func() cloudOutputStore { return goodStore }
	stdout, _, err = executeArtifactRetrievalCLI(t, "get", job, token, "-o", "-")
	if err != nil {
		t.Fatalf("artifact get -o - via R2: %v", err)
	}
	requireExactStdout("R2 download", stdout)
	requireNoDashFile("R2 download")
	if local, err := os.ReadFile(cachePath); err != nil || !bytes.Equal(local, tampered) {
		t.Fatalf("retrieval rewrote the recorded local body (err=%v)", err)
	}
	if after := payloadStagingNames(t); !slices.Equal(after, stagingBefore) {
		t.Fatalf("R2 retrieval left staging residue: before %v, after %v", stagingBefore, after)
	}
}

func payloadStagingNames(t *testing.T) []string {
	t.Helper()
	root, err := artifacts.LocalArtifactsDir()
	if err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(filepath.Join(root, "payloads", "staging"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}
