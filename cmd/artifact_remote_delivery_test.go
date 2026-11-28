package cmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/runner"
	"github.com/spf13/cobra"
)

func remoteDeliveryCommand() *cobra.Command {
	cmd := &cobra.Command{}
	cmd.SetContext(context.Background())
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	return cmd
}

// A named cloud selection with a recorded digest must not publish unverified
// bytes over the caller's destination.
func TestNamedCloudSelectionRejectsRecordedDigestMismatch(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, 0, 0)
	database := db.SetupTestDB(t)
	job, runID := setupCompletedCloudJobAttempt(t, database)
	const rel = "output/named.bin"
	key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + rel
	known := []byte("good")
	store := &fakeCloudArtifactStore{objects: map[string][]byte{key: []byte("evil")}}
	art := resolvedArtifact{
		Name: "named", RelPath: rel, RunID: &runID, Source: artifactSourceCloud,
		SizeBytes: int64(len(known)), sizeKnown: true,
		SHA256:    fmt.Sprintf("%x", sha256.Sum256(known)),
		cloudFile: &runner.OutputFile{RelPath: rel, R2Key: key, SizeBytes: int64(len(known))},
	}
	dest := filepath.Join(t.TempDir(), "named.bin")
	original := []byte("existing destination")
	if err := os.WriteFile(dest, original, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := deliverCloudArtifactAndCache(remoteDeliveryCommand(), database, store, job, art, dest); err == nil {
		t.Fatal("mismatched selected digest was delivered")
	}
	if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, original) {
		t.Fatalf("destination changed after failed verification: %q, %v", got, err)
	}
}

// Final output bytes can supersede a pre-end snapshot, but only a still-matching
// exact-attempt cache owner authorizes replacement of an existing local body.
func TestFinalCloudDeliveryRefreshesOnlyVerifiedOwnedCacheBody(t *testing.T) {
	for _, tc := range []struct {
		name, local string
		tracked     bool
		refresh     bool
	}{
		{name: "tracked snapshot", local: "snapshot", tracked: true, refresh: true},
		{name: "untracked body", local: "untracked"},
		{name: "modified snapshot", local: "modified", tracked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			t.Setenv("XDG_DATA_HOME", t.TempDir())
			setCacheConfig(t, 0, 128)
			database := db.SetupTestDB(t)
			job, runID := setupCompletedCloudJobAttempt(t, database)
			const rel = "output/final.bin"
			stored := artifacts.LocalAttemptStoredPath(job.ID, runID, rel)
			local := filepath.Join(mustArtifactCacheDir(t), stored)
			oldBody := []byte("snapshot")
			if tc.tracked {
				source := filepath.Join(t.TempDir(), "snapshot.bin")
				if err := os.WriteFile(source, oldBody, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, rel, source); err != nil {
					t.Fatal(err)
				}
			} else if err := os.MkdirAll(filepath.Dir(local), 0o755); err != nil {
				t.Fatal(err)
			}
			if !tc.refresh {
				if err := os.WriteFile(local, []byte(tc.local), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			final := []byte("final published output")
			key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + rel
			store := &fakeCloudArtifactStore{objects: map[string][]byte{key: final}}
			// A final listing has no snapshot digest: imposing the old row's
			// digest would incorrectly reject the newly published object.
			art := resolvedArtifact{
				RelPath: rel, RunID: &runID, Source: artifactSourceCloud,
				SizeBytes: int64(len(final)), sizeKnown: true,
				cloudFile: &runner.OutputFile{RelPath: rel, R2Key: key, SizeBytes: int64(len(final))},
			}
			dest := filepath.Join(t.TempDir(), "requested.bin")
			if err := deliverCloudArtifactAndCache(remoteDeliveryCommand(), database, store, job, art, dest); err != nil {
				t.Fatalf("final delivery: %v", err)
			}
			if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, final) {
				t.Fatalf("requested final output: %q, %v", got, err)
			}
			wantLocal := []byte(tc.local)
			if tc.refresh {
				wantLocal = final
			}
			if got, err := os.ReadFile(local); err != nil || !bytes.Equal(got, wantLocal) {
				t.Fatalf("local body after delivery: %q, %v; want %q", got, err, wantLocal)
			}
			rows, err := db.ListArtifactsByRun(database, runID)
			if err != nil {
				t.Fatal(err)
			}
			if !tc.tracked {
				if len(rows) != 0 {
					t.Fatalf("untracked body falsely gained cache lineage: %+v", rows)
				}
				return
			}
			wantHash, wantSize := fmt.Sprintf("%x", sha256.Sum256(oldBody)), int64(len(oldBody))
			if tc.refresh {
				wantHash, wantSize = fmt.Sprintf("%x", sha256.Sum256(final)), int64(len(final))
			}
			if len(rows) != 1 || rows[0].StoredPath != stored || rows[0].SHA256 != wantHash || rows[0].SizeBytes != wantSize {
				t.Fatalf("snapshot cache identity changed incorrectly: %+v", rows)
			}
		})
	}
}

func TestRecordedCloudMismatchKeepsExplicitDestination(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, 0, 0)
	database := db.SetupTestDB(t)
	job, runID := setupCompletedCloudJobAttempt(t, database)
	const rel = "outputs/checkpoint.bin"
	key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + rel
	knownHash := fmt.Sprintf("%x", sha256.Sum256([]byte("good")))
	entry := db.Artifact{JobID: job.ID, JobRunID: &runID, Name: "checkpoint", Path: rel, SizeBytes: 4, SHA256: knownHash}
	if err := db.UpsertArtifactExact(database, entry); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordArtifactRemoteCopy(database, db.ArtifactRemoteCopy{JobID: job.ID, AttemptID: runID, Path: rel, Name: entry.Name, R2Key: key, SizeBytes: 4}); err != nil {
		t.Fatal(err)
	}
	store := &fakeCloudArtifactStore{objects: map[string][]byte{key: []byte("evil")}}
	dest := filepath.Join(t.TempDir(), "checkpoint.bin")
	original := []byte("existing user data")
	if err := os.WriteFile(dest, original, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := deliverRecordedArtifactCopy(remoteDeliveryCommand(), database, store, job, &entry, func(string) (string, error) { return dest, nil }, os.ErrNotExist); err == nil {
		t.Fatal("recorded SHA mismatch delivered corrupt body")
	}
	body, err := os.ReadFile(dest)
	if err != nil || !bytes.Equal(body, original) {
		t.Fatalf("explicit destination lost: %q, %v", body, err)
	}
	kept, err := db.FindArtifactByRunPath(database, job.ID, &runID, rel, entry.Name)
	if err != nil || kept == nil || kept.SHA256 != knownHash || kept.SizeBytes != 4 || kept.StoredPath != "" {
		t.Fatalf("known identity changed: %+v, %v", kept, err)
	}
}

func TestMissingRecordedLocatorRecoversOnlyExactAttemptBacking(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		legacy, files, absent bool
	}{
		{name: "older outputs"},
		{name: "older artifact files", files: true},
		{name: "older absent", absent: true},
		{name: "legacy run zero", legacy: true},
		{name: "legacy absent", legacy: true, absent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			t.Setenv("XDG_DATA_HOME", t.TempDir())
			setCacheConfig(t, 0, 0)
			database := db.SetupTestDB(t)
			job, oldRun := setupCompletedCloudJobAttempt(t, database)
			newRun, err := db.CreateAttempt(database, job.ID, "vastai:new", nil, db.StatusCompleted)
			if err != nil {
				t.Fatal(err)
			}
			job, err = db.GetJobByID(database, job.ID)
			if err != nil {
				t.Fatal(err)
			}
			const rel = "outputs/attempt.bin"
			var attempt *int64
			backingRun := oldRun
			if tc.legacy {
				backingRun = 0
			} else {
				attempt = &oldRun
			}
			entry := db.Artifact{JobID: job.ID, JobRunID: attempt, Name: "attempt", Path: rel, SizeBytes: -1}
			if err := db.UpsertArtifactExact(database, entry); err != nil {
				t.Fatal(err)
			}
			if locator, err := db.ArtifactRemoteCopyForPath(database, job.ID, backingRun, rel); err != nil || locator != nil {
				t.Fatalf("unexpected locator fixture: %+v, %v", locator, err)
			}
			oldKey := r2keys.JobAttemptOutputsPrefix(job.ID, backingRun) + rel
			if tc.files {
				oldKey = r2keys.JobAttemptArtifactFilesPrefix(job.ID, backingRun) + rel
			}
			oldBody := []byte("physical old bytes")
			store := &fakeCloudArtifactStore{objects: map[string][]byte{
				r2keys.JobAttemptOutputsPrefix(job.ID, newRun) + rel:       []byte("new attempt bytes"),
				r2keys.JobAttemptArtifactFilesPrefix(job.ID, newRun) + rel: []byte("new artifact bytes"),
			}}
			if tc.legacy {
				store.objects[r2keys.JobAttemptOutputsPrefix(job.ID, oldRun)+rel] = []byte("older positive run bytes")
			}
			if !tc.absent {
				store.objects[oldKey] = oldBody
			}
			dest := filepath.Join(t.TempDir(), "attempt.bin")
			original := []byte("user destination")
			if err := os.WriteFile(dest, original, 0o600); err != nil {
				t.Fatal(err)
			}
			err = deliverRecordedArtifactCopy(remoteDeliveryCommand(), database, store, job, &entry, func(string) (string, error) { return dest, nil }, os.ErrNotExist)
			body, readErr := os.ReadFile(dest)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if tc.absent {
				var recovery *recordedArtifactCopyError
				if !errors.As(err, &recovery) || !bytes.Equal(body, original) {
					t.Fatalf("missing exact backing: error %v, destination %q", err, body)
				}
			} else if err != nil || !bytes.Equal(body, oldBody) {
				t.Fatalf("exact backing: %q, %v; want %q", body, err, oldBody)
			}
			kept, lookupErr := db.FindArtifactByRunPath(database, job.ID, attempt, rel, entry.Name)
			if lookupErr != nil || kept == nil || (tc.legacy && kept.JobRunID != nil) || (!tc.legacy && (kept.JobRunID == nil || *kept.JobRunID != oldRun)) {
				t.Fatalf("physical attribution changed: %+v, %v", kept, lookupErr)
			}
			if _, err := db.FindArtifactByRunPath(database, job.ID, &newRun, rel, entry.Name); !errors.Is(err, sql.ErrNoRows) {
				t.Fatalf("newer attempt gained old artifact: %v", err)
			}
		})
	}
}

func TestRecordedHostDirectoryVerifiedBeforePublishing(t *testing.T) {
	for _, mode := range []string{"valid", "digest mismatch", "size mismatch"} {
		t.Run(mode, func(t *testing.T) {
			mismatch := mode != "valid"
			t.Setenv("HOME", t.TempDir())
			t.Setenv("XDG_DATA_HOME", t.TempDir())
			database := db.SetupTestDB(t)
			job, runID := setupCompletedCloudJobAttempt(t, database)
			const rel = "outputs/tree"
			source := filepath.Join(t.TempDir(), "source")
			if err := os.MkdirAll(filepath.Join(source, "nested"), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(source, "nested", "part.txt"), []byte("frozen"), 0o600); err != nil {
				t.Fatal(err)
			}
			identity, err := dataloc.DigestPath(source)
			if err != nil {
				t.Fatal(err)
			}
			entry := db.Artifact{JobID: job.ID, JobRunID: &runID, Name: "tree", Path: rel, SHA256: identity.Hash, SizeBytes: identity.SizeBytes}
			if err := db.UpsertArtifactExact(database, entry); err != nil {
				t.Fatal(err)
			}
			locator := db.ArtifactRemoteCopy{JobID: job.ID, AttemptID: runID, Name: entry.Name, Path: rel, Host: "host-alpha", RemotePath: "~/.cache/weft/artifacts/JOB/RUN/outputs/tree", SizeBytes: identity.SizeBytes}
			if err := db.RecordArtifactRemoteCopy(database, locator); err != nil {
				t.Fatal(err)
			}
			previous := copyHostArtifact
			t.Cleanup(func() { copyHostArtifact = previous })
			copyHostArtifact = func(remotePath, host, staged string) error {
				if remotePath != locator.RemotePath || host != locator.Host {
					return fmt.Errorf("unexpected custody source %s:%s", host, remotePath)
				}
				if err := os.MkdirAll(filepath.Join(staged, "nested"), 0o700); err != nil {
					return err
				}
				body := []byte("frozen")
				if mode == "digest mismatch" {
					body = []byte("mutant")
				} else if mode == "size mismatch" {
					body = []byte("truncated")
				}
				return os.WriteFile(filepath.Join(staged, "nested", "part.txt"), body, 0o600)
			}
			dest := filepath.Join(t.TempDir(), "tree")
			if err := os.MkdirAll(dest, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dest, "keep.txt"), []byte("preexisting"), 0o600); err != nil {
				t.Fatal(err)
			}
			err = deliverRecordedHostCopy(remoteDeliveryCommand(), database, &entry, &locator, func(string) (string, error) { return dest, nil })
			if (mismatch && err == nil) || (!mismatch && err != nil) {
				t.Fatalf("host directory delivery: %v (mismatch=%t)", err, mismatch)
			}
			keep, readErr := os.ReadFile(filepath.Join(dest, "keep.txt"))
			if readErr != nil || string(keep) != "preexisting" {
				t.Fatalf("pre-existing member lost: %q, %v", keep, readErr)
			}
			member, memberErr := os.ReadFile(filepath.Join(dest, "nested", "part.txt"))
			if mismatch {
				if !os.IsNotExist(memberErr) {
					t.Fatalf("unverified member published: %q, %v", member, memberErr)
				}
			} else if memberErr != nil || string(member) != "frozen" {
				t.Fatalf("verified member missing: %q, %v", member, memberErr)
			}
			kept, lookupErr := db.FindArtifactByRunPath(database, job.ID, &runID, rel, entry.Name)
			if lookupErr != nil || kept == nil || kept.SHA256 != identity.Hash || kept.SizeBytes != identity.SizeBytes || kept.StoredPath != "" {
				t.Fatalf("directory identity/cache changed: %+v, %v", kept, lookupErr)
			}
			cacheRoot := mustArtifactCacheDir(t)
			if _, statErr := os.Stat(filepath.Join(cacheRoot, artifacts.LocalAttemptStoredPath(job.ID, runID, rel))); !os.IsNotExist(statErr) {
				t.Fatalf("explicit directory created central cache body: %v", statErr)
			}
		})
	}
}

func TestRecordedHostStreamFailureAfterBytesKeepsIdentity(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	job, runID := setupCompletedCloudJobAttempt(t, database)
	completeBody := []byte("full-content")
	entry := db.Artifact{JobID: job.ID, JobRunID: &runID, Name: "part", Path: "outputs/part.txt", SHA256: fmt.Sprintf("%x", sha256.Sum256(completeBody)), SizeBytes: int64(len(completeBody))}
	if err := db.UpsertArtifactExact(database, entry); err != nil {
		t.Fatal(err)
	}
	locator := db.ArtifactRemoteCopy{JobID: job.ID, AttemptID: runID, Name: entry.Name, Path: entry.Path, Host: "host-alpha", RemotePath: "/retained/part.txt", SizeBytes: 12}
	if err := db.RecordArtifactRemoteCopy(database, locator); err != nil {
		t.Fatal(err)
	}
	previous := streamHostArtifact
	t.Cleanup(func() { streamHostArtifact = previous })
	streamHostArtifact = func(_, _ string, out, _ io.Writer) error {
		_, _ = out.Write([]byte("partial"))
		return errors.New("transport stopped")
	}
	var output bytes.Buffer
	cmd := remoteDeliveryCommand()
	cmd.SetOut(&output)
	store := &fakeCloudArtifactStore{objects: map[string][]byte{
		r2keys.JobAttemptOutputsPrefix(job.ID, runID) + entry.Path: completeBody,
	}}
	err := deliverRecordedArtifactCopy(cmd, database, store, job, &entry, func(string) (string, error) { return "-", nil }, os.ErrNotExist)
	var recovery *recordedArtifactCopyError
	if !errors.As(err, &recovery) || output.String() != "partial" {
		t.Fatalf("stream error after partial body = %v, stdout %q", err, output.String())
	}
	kept, lookupErr := db.FindArtifactByRunPath(database, job.ID, &runID, entry.Path, entry.Name)
	if lookupErr != nil || kept == nil || kept.SHA256 != entry.SHA256 || kept.SizeBytes != entry.SizeBytes || kept.StoredPath != "" {
		t.Fatalf("partial stream changed identity: %+v, %v", kept, lookupErr)
	}
}
