package cmd

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/spf13/cobra"
)

type fakeSourceStore struct {
	objects map[string][]byte
}

func (s *fakeSourceStore) GetObject(_ context.Context, key string) ([]byte, error) {
	data, ok := s.objects[key]
	if !ok {
		return nil, &types.NoSuchKey{}
	}
	return append([]byte(nil), data...), nil
}

func (s *fakeSourceStore) GetObjectReader(_ context.Context, key string) (io.ReadCloser, error) {
	data, ok := s.objects[key]
	if !ok {
		return nil, &types.NoSuchKey{}
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

// recordingSourceStore records every key consumers fetch, so tests can prove
// that a known file never triggers unrelated object reads.
type recordingSourceStore struct {
	*fakeSourceStore
	fetched []string
}

func (s *recordingSourceStore) GetObject(ctx context.Context, key string) ([]byte, error) {
	s.fetched = append(s.fetched, key)
	return s.fakeSourceStore.GetObject(ctx, key)
}

func (s *recordingSourceStore) GetObjectReader(ctx context.Context, key string) (io.ReadCloser, error) {
	s.fetched = append(s.fetched, key)
	return s.fakeSourceStore.GetObjectReader(ctx, key)
}

func (s *recordingSourceStore) fetchedKeys() []string {
	return append([]string(nil), s.fetched...)
}

func setTestSourceStore(t *testing.T, store sourceObjectStore) {
	t.Helper()
	previous := newSourceStore
	newSourceStore = func() (sourceObjectStore, error) { return store, nil }
	t.Cleanup(func() { newSourceStore = previous })
}

func resetSourceFlags(t *testing.T) {
	t.Helper()
	prevAttempt, prevA, prevB, prevJSON := sourceAttempt, sourceAttemptA, sourceAttemptB, sourceJSON
	t.Cleanup(func() {
		sourceAttempt, sourceAttemptA, sourceAttemptB, sourceJSON = prevAttempt, prevA, prevB, prevJSON
	})
	sourceAttempt, sourceAttemptA, sourceAttemptB, sourceJSON = 0, 0, 0, false
}

func recordPinnedJob(t *testing.T, database *sql.DB, host, command string, pin *db.JobSourcePinMetadata) int64 {
	t.Helper()
	jobID, err := db.RecordQueued(database, host, "/Users/example/code/proj", command, "pinned source")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Source: &db.JobSourceMetadata{Pin: pin}}); err != nil {
		t.Fatalf("SetJobMetadata: %v", err)
	}
	return jobID
}

func manifestPin(hash string, roots ...db.JobSourcePinRootMetadata) *db.JobSourcePinMetadata {
	return &db.JobSourcePinMetadata{Hash: hash, Roots: roots}
}

func pinnedRoot(mountRel, basename, r2Key string, blobs ...dataplane.SourceBlob) db.JobSourcePinRootMetadata {
	return db.JobSourcePinRootMetadata{MountRel: mountRel, MountBasename: basename, R2Key: r2Key, Blobs: blobs}
}

func sha256HexOf(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func deterministicBytes(t *testing.T, n int) []byte {
	t.Helper()
	out := make([]byte, n)
	if _, err := rand.New(rand.NewSource(15592)).Read(out); err != nil {
		t.Fatalf("deterministicBytes: %v", err)
	}
	return out
}

func TestParseBootstrapSources(t *testing.T) {
	script := `
rclone copyto "r2:$R2_BUCKET/sources/aaa.tar.gz" /tmp/src.tar.gz && tar xzf /tmp/src.tar.gz -C "/workspace/proj-a" && rm -f /tmp/src.tar.gz
rclone copyto "r2:$R2_BUCKET/sources/bbb.tar.gz" /tmp/src.tar.gz && tar xzf /tmp/src.tar.gz -C "/workspace/proj b" && rm -f /tmp/src.tar.gz
rclone copyto "r2:$R2_BUCKET/sources/v2/sha256/ccc.tar.gz" /tmp/src.tar.gz && tar xzf /tmp/src.tar.gz -C "/workspace/proj-c" && rm -f /tmp/src.tar.gz
`
	got, err := parseBootstrapSources(script)
	if err != nil {
		t.Fatalf("parseBootstrapSources: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("len = %d, want 3", len(got))
	}
	if got[0].R2Key != "sources/aaa.tar.gz" || got[0].RemoteDir != "/workspace/proj-a" {
		t.Fatalf("first mapping = %+v", got[0])
	}
	if got[1].R2Key != "sources/bbb.tar.gz" || got[1].RemoteDir != "/workspace/proj b" {
		t.Fatalf("second mapping = %+v", got[1])
	}
	if got[2].R2Key != "sources/v2/sha256/ccc.tar.gz" || got[2].RemoteDir != "/workspace/proj-c" {
		t.Fatalf("third mapping = %+v", got[2])
	}
}

func TestResolveJobSource_MatchesManifestDirectory(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/Users/example/code/proj-b", "uv run python scripts/train.py", "source")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "runpod"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	attempts, err := db.ListAttempts(database, jobID)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	runID := attempts[0].ID

	store := &fakeSourceStore{objects: map[string][]byte{
		r2keys.BootstrapScript(launchID): []byte(`
rclone copyto "r2:$R2_BUCKET/sources/proj-a.tar.gz" /tmp/src.tar.gz && tar xzf /tmp/src.tar.gz -C "/workspace/proj-a" && rm -f /tmp/src.tar.gz
rclone copyto "r2:$R2_BUCKET/sources/proj-b.tar.gz" /tmp/src.tar.gz && tar xzf /tmp/src.tar.gz -C "/workspace/proj-b" && rm -f /tmp/src.tar.gz
`),
		r2keys.CampaignManifest(launchID): []byte(`{"jobs":[{"id":` + itoa64(jobID) + `,"run_id":` + itoa64(runID) + `,"cmd":"uv run python scripts/train.py","dir":"/workspace/proj-b"}]}`),
	}}

	source, err := resolveJobSource(context.Background(), database, store, jobID, 0)
	if err != nil {
		t.Fatalf("resolveJobSource: %v", err)
	}
	if source.Mapping.R2Key != "sources/proj-b.tar.gz" {
		t.Fatalf("R2Key = %q, want proj-b tarball", source.Mapping.R2Key)
	}
}

func TestResolveJobSource_RejectsNonCloudAttempt(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "cool30", "/tmp/project", "python train.py", "source")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}

	_, err = resolveJobSource(context.Background(), database, &fakeSourceStore{}, jobID, 0)
	if err == nil {
		t.Fatal("resolveJobSource returned nil error, want non-cloud failure")
	}
	if !strings.Contains(err.Error(), "source inspection is only available for cloud attempts") {
		t.Fatalf("error = %q", err)
	}
}

func TestSourceCatPrefersRecordedPinOverBootstrap(t *testing.T) {
	database := db.SetupTestDB(t)
	resetSourceFlags(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/Users/example/code/proj", "python scripts/train.py", "cloud job")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "runpod"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	pinnedTar := makeSourceTarball(t, map[string]string{"scripts/train.py": "print('pinned')\n"})
	store := &recordingSourceStore{fakeSourceStore: &fakeSourceStore{objects: map[string][]byte{
		"sources/v2/sha256/pinned.tar.gz": pinnedTar,
		r2keys.BootstrapScript(launchID):  []byte(`rclone copyto "r2:$R2_BUCKET/sources/decoy.tar.gz" /tmp/src.tar.gz && tar xzf /tmp/src.tar.gz -C "/workspace/proj" && rm -f /tmp/src.tar.gz`),
	}}}
	setTestSourceStore(t, store)

	pin := manifestPin("pin-hash", pinnedRoot(".", "proj", "sources/v2/sha256/pinned.tar.gz"))
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Source: &db.JobSourceMetadata{Pin: pin}}); err != nil {
		t.Fatalf("SetJobMetadata: %v", err)
	}

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := runSourceCat(cmd, []string{ids.FormatJobID(jobID), "scripts/train.py"}); err != nil {
		t.Fatalf("runSourceCat: %v", err)
	}
	if out.String() != "print('pinned')\n" {
		t.Fatalf("cat = %q, want recorded pin bytes rather than bootstrap source", out.String())
	}
	for _, key := range store.fetchedKeys() {
		if key == r2keys.BootstrapScript(launchID) || key == r2keys.CampaignManifest(launchID) {
			t.Fatalf("bootstrap data fetched despite pin: %v", store.fetchedKeys())
		}
	}
}

func TestSourceCatReadsRecordedPinWithoutLaunchOrBootstrap(t *testing.T) {
	database := db.SetupTestDB(t)
	resetSourceFlags(t)
	projectTar := makeSourceTarball(t, map[string]string{
		"README.md":        "readme\n",
		"scripts/train.py": "print('pinned v1')\n",
	})
	siblingTar := makeSourceTarball(t, map[string]string{"lib.txt": "sibling\n"})
	store := &recordingSourceStore{fakeSourceStore: &fakeSourceStore{objects: map[string][]byte{
		"sources/v2/sha256/root-main.tar.gz": projectTar,
		"sources/v2/sha256/root-lib.tar.gz":  siblingTar,
	}}}
	setTestSourceStore(t, store)

	pin := manifestPin("6486d976", pinnedRoot(".", "proj", "sources/v2/sha256/root-main.tar.gz"),
		pinnedRoot("../lib", "lib", "sources/v2/sha256/root-lib.tar.gz"))
	jobID := recordPinnedJob(t, database, "host-alpha", "python scripts/train.py", pin)

	attempts, err := db.ListAttempts(database, jobID)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	if len(attempts) != 1 || attempts[0].LaunchID != nil {
		t.Fatalf("attempts = %+v, want one attempt with no launch", attempts)
	}

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := runSourceCat(cmd, []string{ids.FormatJobID(jobID), "scripts/train.py"}); err != nil {
		t.Fatalf("runSourceCat: %v", err)
	}
	if out.String() != "print('pinned v1')\n" {
		t.Fatalf("cat output = %q, want pinned root bytes", out.String())
	}
	if fetched := store.fetchedKeys(); !slices.Equal(fetched, []string{"sources/v2/sha256/root-main.tar.gz"}) {
		t.Fatalf("fetched %v, want only the containing root", fetched)
	}
}

func TestSourceCatPinnedDraftUsesJobPinAndInfersCommandPath(t *testing.T) {
	database := db.SetupTestDB(t)
	resetSourceFlags(t)
	tarball := makeSourceTarball(t, map[string]string{"scripts/train.py": "print('draft pin')\n"})
	store := &fakeSourceStore{objects: map[string][]byte{"sources/v2/sha256/draft.tar.gz": tarball}}
	setTestSourceStore(t, store)

	jobID, err := db.RecordDraftJob(database, "", "/Users/example/code/proj", "python scripts/train.py", "draft job", "", "")
	if err != nil {
		t.Fatalf("RecordDraftJob: %v", err)
	}
	pin := manifestPin("draft-hash", pinnedRoot(".", "proj", "sources/v2/sha256/draft.tar.gz"))
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Source: &db.JobSourceMetadata{Pin: pin}}); err != nil {
		t.Fatalf("SetJobMetadata: %v", err)
	}
	attempts, err := db.ListAttempts(database, jobID)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	if len(attempts) != 0 {
		t.Fatalf("draft job unexpectedly has %d attempts", len(attempts))
	}

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := runSourceCat(cmd, []string{ids.FormatJobID(jobID)}); err != nil {
		t.Fatalf("runSourceCat: %v", err)
	}
	if out.String() != "print('draft pin')\n" {
		t.Fatalf("cat output = %q, want inferred pinned path bytes", out.String())
	}
}

func TestSourceCatPinnedDetachedBlobStreamsBytesWithoutRootFetch(t *testing.T) {
	database := db.SetupTestDB(t)
	resetSourceFlags(t)
	weights := []byte("weights-bytes\n")
	rootTar := makeSourceTarball(t, map[string]string{"data/weights.bin": "decoy inside tarball\n"})
	store := &recordingSourceStore{fakeSourceStore: &fakeSourceStore{objects: map[string][]byte{
		"sources/v2/sha256/root-main.tar.gz": rootTar,
		"blobs/sha256/w1":                    weights,
	}}}
	setTestSourceStore(t, store)

	pin := manifestPin("hash", pinnedRoot(".", "proj", "sources/v2/sha256/root-main.tar.gz",
		dataplane.SourceBlob{R2Key: "blobs/sha256/w1", RelPath: "data/weights.bin", SHA256: sha256HexOf(weights)}))
	jobID := recordPinnedJob(t, database, "host-alpha", "python scripts/train.py", pin)

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := runSourceCat(cmd, []string{ids.FormatJobID(jobID), "data/weights.bin"}); err != nil {
		t.Fatalf("runSourceCat: %v", err)
	}
	if out.String() != "weights-bytes\n" {
		t.Fatalf("blob cat = %q, want detached blob bytes", out.String())
	}
	if fetched := store.fetchedKeys(); !slices.Equal(fetched, []string{"blobs/sha256/w1"}) {
		t.Fatalf("fetched %v, want only the blob key", fetched)
	}

	store.objects["blobs/sha256/w1"] = []byte("tampered\n")
	out.Reset()
	err := runSourceCat(cmd, []string{ids.FormatJobID(jobID), "data/weights.bin"})
	if err == nil || !strings.Contains(err.Error(), "SHA-256") {
		t.Fatalf("err = %v, want blob hash mismatch", err)
	}
}

func TestSourceCatPinnedMissingPathsAndObjectsFailExplicitly(t *testing.T) {
	database := db.SetupTestDB(t)
	resetSourceFlags(t)
	rootKey := "sources/v2/sha256/root-main.tar.gz"
	tarball := makeSourceTarball(t, map[string]string{"scripts/train.py": "print('ok')\n"})
	store := &fakeSourceStore{objects: map[string][]byte{rootKey: tarball}}
	setTestSourceStore(t, store)

	pin := manifestPin("hash", pinnedRoot(".", "proj", rootKey,
		dataplane.SourceBlob{R2Key: "blobs/sha256/gone", RelPath: "data/weights.bin", SHA256: sha256HexOf([]byte("w\n"))}))
	jobID := recordPinnedJob(t, database, "host-alpha", "python scripts/train.py", pin)

	cmd := &cobra.Command{}
	cmd.SetOut(io.Discard)

	err := runSourceCat(cmd, []string{ids.FormatJobID(jobID), "nope/missing.py"})
	if err == nil || !strings.Contains(err.Error(), `source path "nope/missing.py" not found`) {
		t.Fatalf("err = %v, want missing path failure", err)
	}

	err = runSourceCat(cmd, []string{ids.FormatJobID(jobID), "data/weights.bin"})
	if err == nil || !strings.Contains(err.Error(), "blobs/sha256/gone") {
		t.Fatalf("err = %v, want missing blob key failure", err)
	}

	setTestSourceStore(t, &fakeSourceStore{objects: map[string][]byte{}})
	err = runSourceCat(cmd, []string{ids.FormatJobID(jobID), "scripts/train.py"})
	if err == nil || !strings.Contains(err.Error(), "fetch pinned source root from R2 key "+rootKey) {
		t.Fatalf("err = %v, want missing root key failure", err)
	}
}

func TestSourceCatPinnedInferenceConflictStillFails(t *testing.T) {
	database := db.SetupTestDB(t)
	resetSourceFlags(t)
	tarball := makeSourceTarball(t, map[string]string{"a.py": "a\n", "b.py": "b\n"})
	store := &fakeSourceStore{objects: map[string][]byte{"sources/v2/sha256/two.tar.gz": tarball}}
	setTestSourceStore(t, store)

	pin := manifestPin("hash", pinnedRoot(".", "proj", "sources/v2/sha256/two.tar.gz"))
	jobID := recordPinnedJob(t, database, "host-alpha", "python a.py b.py", pin)

	cmd := &cobra.Command{}
	cmd.SetOut(io.Discard)
	err := runSourceCat(cmd, []string{ids.FormatJobID(jobID)})
	if err == nil || !strings.Contains(err.Error(), "command references multiple source files") {
		t.Fatalf("err = %v, want inference conflict", err)
	}
}

func TestSourceCatHistoricalAttemptUsesOnlyItsOwnPin(t *testing.T) {
	database := db.SetupTestDB(t)
	resetSourceFlags(t)
	v1 := makeSourceTarball(t, map[string]string{"scripts/train.py": "print('v1')\n"})
	v2 := makeSourceTarball(t, map[string]string{"scripts/train.py": "print('v2')\n"})
	store := &fakeSourceStore{objects: map[string][]byte{
		"sources/v2/sha256/attempt1.tar.gz": v1,
		"sources/v2/sha256/attempt2.tar.gz": v2,
	}}
	setTestSourceStore(t, store)

	jobID, err := db.RecordQueued(database, "host-alpha", "/Users/example/code/proj", "python scripts/train.py", "attempts")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	pinForKey := func(key string) *db.JobSourceMetadata {
		return &db.JobSourceMetadata{Pin: manifestPin(key, pinnedRoot(".", "proj", key))}
	}
	attempts, err := db.ListAttempts(database, jobID)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	if err := db.SetJobAttemptMetadata(database, jobID, attempts[0].ID, &db.JobMetadata{Source: pinForKey("sources/v2/sha256/attempt1.tar.gz")}); err != nil {
		t.Fatalf("SetJobAttemptMetadata: %v", err)
	}
	if err := db.MarkAttemptQueuedByID(database, jobID); err != nil {
		t.Fatalf("MarkAttemptQueuedByID: %v", err)
	}
	attempts, err = db.ListAttempts(database, jobID)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	if attempts[0].AttemptNumber != 2 {
		t.Fatalf("latest attempt = #%d, want #2", attempts[0].AttemptNumber)
	}
	if err := db.SetJobAttemptMetadata(database, jobID, attempts[0].ID, &db.JobMetadata{Source: pinForKey("sources/v2/sha256/attempt2.tar.gz")}); err != nil {
		t.Fatalf("SetJobAttemptMetadata: %v", err)
	}

	label := ids.FormatJobID(jobID)
	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	sourceAttempt = 1
	if err := runSourceCat(cmd, []string{label, "scripts/train.py"}); err != nil {
		t.Fatalf("historical runSourceCat: %v", err)
	}
	if out.String() != "print('v1')\n" {
		t.Fatalf("historical cat = %q, want attempt 1 bytes", out.String())
	}

	// A later attempt without its own pin must not silently inherit another
	// attempt's pin or the job-level record.
	if err := db.SetJobAttemptMetadata(database, jobID, attempts[0].ID, &db.JobMetadata{Source: &db.JobSourceMetadata{}}); err != nil {
		t.Fatalf("SetJobAttemptMetadata: %v", err)
	}
	sourceAttempt = 2
	out.Reset()
	err = runSourceCat(cmd, []string{label, "scripts/train.py"})
	if err == nil || !strings.Contains(err.Error(), "source inspection is only available for cloud attempts") {
		t.Fatalf("err = %v, want pinless-attempt refusal", err)
	}
}

func TestSourceLsListsRecordedPinWithoutLaunch(t *testing.T) {
	database := db.SetupTestDB(t)
	resetSourceFlags(t)
	weights := []byte("weights-bytes\n")
	projectTar := makeSourceTarball(t, map[string]string{"README.md": "readme\n", "scripts/train.py": "print('ok')\n"})
	siblingTar := makeSourceTarball(t, map[string]string{"lib.txt": "sibling\n"})
	store := &recordingSourceStore{fakeSourceStore: &fakeSourceStore{objects: map[string][]byte{
		"sources/v2/sha256/root-main.tar.gz": projectTar,
		"sources/v2/sha256/root-lib.tar.gz":  siblingTar,
		"blobs/sha256/aaaa":                  weights,
	}}}
	setTestSourceStore(t, store)

	jobID, err := db.RecordDraftJob(database, "", "/Users/example/code/proj", "python scripts/train.py", "draft", "", "")
	if err != nil {
		t.Fatalf("RecordDraftJob: %v", err)
	}
	pin := manifestPin("hash",
		pinnedRoot(".", "proj", "sources/v2/sha256/root-main.tar.gz",
			dataplane.SourceBlob{R2Key: "blobs/sha256/aaaa", RelPath: "data/weights.bin", SHA256: sha256HexOf(weights)}),
		pinnedRoot("../lib", "lib", "sources/v2/sha256/root-lib.tar.gz"))
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Source: &db.JobSourceMetadata{Pin: pin}}); err != nil {
		t.Fatalf("SetJobMetadata: %v", err)
	}

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := runSourceLs(cmd, []string{ids.FormatJobID(jobID)}); err != nil {
		t.Fatalf("runSourceLs: %v", err)
	}
	got := strings.Split(strings.TrimSpace(out.String()), "\n")
	want := []string{"../lib/lib.txt", "README.md", "data/weights.bin", "scripts/train.py"}
	if !slices.Equal(got, want) {
		t.Fatalf("listing = %v, want %v", got, want)
	}
	if fetched := store.fetchedKeys(); !slices.Equal(fetched, []string{"sources/v2/sha256/root-main.tar.gz", "sources/v2/sha256/root-lib.tar.gz"}) {
		t.Fatalf("fetched %v; blob names must come from the pin without blob fetches", fetched)
	}

	out.Reset()
	if err := runSourceLs(cmd, []string{ids.FormatJobID(jobID), "scripts"}); err != nil {
		t.Fatalf("runSourceLs prefix: %v", err)
	}
	if got := strings.Split(strings.TrimSpace(out.String()), "\n"); !slices.Equal(got, []string{"scripts/train.py"}) {
		t.Fatalf("prefix listing = %v", got)
	}
}

func TestSourceRoutesRejectUnusablePins(t *testing.T) {
	database := db.SetupTestDB(t)
	resetSourceFlags(t)
	store := &fakeSourceStore{objects: map[string][]byte{}}
	setTestSourceStore(t, store)

	jobID, err := db.RecordQueued(database, "host-alpha", "/Users/example/code/proj", "python scripts/train.py", "pin")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	setPin := func(pin *db.JobSourcePinMetadata) {
		t.Helper()
		if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Source: &db.JobSourceMetadata{Pin: pin}}); err != nil {
			t.Fatalf("SetJobMetadata: %v", err)
		}
	}
	label := ids.FormatJobID(jobID)
	cmd := &cobra.Command{}
	cmd.SetOut(io.Discard)

	setPin(manifestPin("hash"))
	err = runSourceLs(cmd, []string{label})
	if err == nil || !strings.Contains(err.Error(), "pinned source manifest with no roots") {
		t.Fatalf("err = %v, want empty-roots refusal", err)
	}

	setPin(manifestPin("hash", pinnedRoot(".", "proj", "a.tar.gz"), pinnedRoot("../lib", "proj", "b.tar.gz")))
	err = runSourceLs(cmd, []string{label})
	if err == nil || !strings.Contains(err.Error(), "duplicates mount basename") {
		t.Fatalf("err = %v, want duplicate basename refusal", err)
	}

	setPin(manifestPin("hash", pinnedRoot(".", "", "a.tar.gz")))
	err = runSourceCat(cmd, []string{label, "scripts/train.py"})
	if err == nil || !strings.Contains(err.Error(), "unsafe mount basename") {
		t.Fatalf("err = %v, want unsafe basename refusal", err)
	}
}

func TestSourceDiffPinnedAttemptsComparesRecordedRoots(t *testing.T) {
	database := db.SetupTestDB(t)
	resetSourceFlags(t)
	v1 := makeSourceTarball(t, map[string]string{"scripts/train.py": "print('v1')\n"})
	v2 := makeSourceTarball(t, map[string]string{"scripts/train.py": "print('v2')\n"})
	store := &recordingSourceStore{fakeSourceStore: &fakeSourceStore{objects: map[string][]byte{
		"sources/v2/sha256/attempt1.tar.gz": v1,
		"sources/v2/sha256/attempt2.tar.gz": v2,
	}}}
	setTestSourceStore(t, store)

	jobID, err := db.RecordQueued(database, "host-alpha", "/Users/example/code/proj", "python scripts/train.py", "attempts")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	pinForKey := func(key string) *db.JobSourceMetadata {
		return &db.JobSourceMetadata{Pin: manifestPin(key, pinnedRoot(".", "proj", key))}
	}
	attempts, err := db.ListAttempts(database, jobID)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	if err := db.SetJobAttemptMetadata(database, jobID, attempts[0].ID, &db.JobMetadata{Source: pinForKey("sources/v2/sha256/attempt1.tar.gz")}); err != nil {
		t.Fatalf("SetJobAttemptMetadata: %v", err)
	}
	if err := db.MarkAttemptQueuedByID(database, jobID); err != nil {
		t.Fatalf("MarkAttemptQueuedByID: %v", err)
	}
	attempts, err = db.ListAttempts(database, jobID)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	if err := db.SetJobAttemptMetadata(database, jobID, attempts[0].ID, &db.JobMetadata{Source: pinForKey("sources/v2/sha256/attempt2.tar.gz")}); err != nil {
		t.Fatalf("SetJobAttemptMetadata: %v", err)
	}

	label := ids.FormatJobID(jobID)
	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	sourceAttemptA, sourceAttemptB = 1, 2
	if err := runSourceDiff(cmd, []string{label, label}); err != nil {
		t.Fatalf("runSourceDiff: %v", err)
	}
	got := out.String()
	for _, want := range []string{"-print('v1')", "+print('v2')"} {
		if !strings.Contains(got, want) {
			t.Fatalf("diff missing %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "No source differences.") {
		t.Fatalf("diff reported no differences:\n%s", got)
	}
	fetched := store.fetchedKeys()
	if !slices.Contains(fetched, "sources/v2/sha256/attempt1.tar.gz") || !slices.Contains(fetched, "sources/v2/sha256/attempt2.tar.gz") {
		t.Fatalf("fetched %v, want both attempts' recorded roots", fetched)
	}

	out.Reset()
	if err := runSourceDiff(cmd, []string{label, label, "scripts/train.py"}); err != nil {
		t.Fatalf("runSourceDiff target: %v", err)
	}
	if !strings.Contains(out.String(), label+"/scripts/train.py") {
		t.Fatalf("targeted diff missing job label:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "-print('v1')") || !strings.Contains(out.String(), "+print('v2')") {
		t.Fatalf("targeted diff lost content meaning:\n%s", out.String())
	}

	// The latest attempt is its own recorded root: attempt 2 against the
	// default (latest) selection must be identical.
	out.Reset()
	sourceAttemptA, sourceAttemptB = 2, 0
	if err := runSourceDiff(cmd, []string{label, label}); err != nil {
		t.Fatalf("runSourceDiff same attempt: %v", err)
	}
	if !strings.Contains(out.String(), "No source differences.") {
		t.Fatalf("attempt 2 vs latest reported differences:\n%s", out.String())
	}
}

func TestSourceDiffWholeTreeUsesLogicalRoots(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		for _, changed := range []bool{false, true} {
			t.Run(fmt.Sprintf("legacy=%t/changed=%t", legacy, changed), func(t *testing.T) {
				database := db.SetupTestDB(t)
				resetSourceFlags(t)
				rightText := "original\n"
				if changed {
					rightText = "changed\n"
				}
				store := &fakeSourceStore{objects: map[string][]byte{
					"roots/left.tar.gz":  makeSourceTarball(t, map[string]string{"main.py": "original\n"}),
					"roots/right.tar.gz": makeSourceTarball(t, map[string]string{"main.py": rightText}),
				}}
				setTestSourceStore(t, store)
				leftID := recordPinnedJob(t, database, "host-alpha", "python main.py",
					manifestPin("left", pinnedRoot(".", "checkout-name", "roots/left.tar.gz")))
				var rightID int64
				if legacy {
					var err error
					rightID, err = db.RecordQueued(database, "", "/tmp/legacy-project", "python main.py", "legacy")
					if err != nil {
						t.Fatal(err)
					}
					launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "runpod"})
					if err != nil {
						t.Fatal(err)
					}
					if err := db.SetJobLaunchID(database, rightID, launchID); err != nil {
						t.Fatal(err)
					}
					attempts, err := db.ListAttempts(database, rightID)
					if err != nil {
						t.Fatal(err)
					}
					store.objects[r2keys.BootstrapScript(launchID)] = []byte(`rclone copyto "r2:$R2_BUCKET/roots/right.tar.gz" /tmp/src.tar.gz && tar xzf /tmp/src.tar.gz -C "/workspace/legacy-project" && rm -f /tmp/src.tar.gz`)
					store.objects[r2keys.CampaignManifest(launchID)] = []byte(fmt.Sprintf(`{"jobs":[{"id":%d,"run_id":%d,"cmd":"python main.py","dir":"/workspace/legacy-project"}]}`, rightID, attempts[0].ID))
				} else {
					rightID = recordPinnedJob(t, database, "host-alpha", "python main.py",
						manifestPin("right", pinnedRoot(".", "different-checkout-name", "roots/right.tar.gz")))
				}
				var out bytes.Buffer
				cmd := &cobra.Command{}
				cmd.SetOut(&out)
				if err := runSourceDiff(cmd, []string{ids.FormatJobID(leftID), ids.FormatJobID(rightID)}); err != nil {
					t.Fatal(err)
				}
				var edits []string
				for _, line := range strings.Split(out.String(), "\n") {
					if (strings.HasPrefix(line, "-") && !strings.HasPrefix(line, "---")) ||
						(strings.HasPrefix(line, "+") && !strings.HasPrefix(line, "+++")) {
						edits = append(edits, line)
					}
				}
				if changed {
					if !slices.Equal(edits, []string{"-original", "+changed"}) {
						t.Fatalf("whole-tree diff lost the content change or invented a rename: %q\n%s", edits, out.String())
					}
				} else if len(edits) != 0 {
					t.Fatalf("identical logical roots produced content edits: %q\n%s", edits, out.String())
				}
			})
		}
	}
}

func TestSourceDiffUncoveredTargetReportsJobWithoutDiffOutput(t *testing.T) {
	database := db.SetupTestDB(t)
	resetSourceFlags(t)
	setTestSourceStore(t, &fakeSourceStore{objects: map[string][]byte{
		"roots/project.tar.gz": makeSourceTarball(t, map[string]string{"main.py": "main\n"}),
		"roots/lib.tar.gz":     makeSourceTarball(t, map[string]string{"lib.py": "library\n"}),
	}})
	projectID := recordPinnedJob(t, database, "host-alpha", "python main.py",
		manifestPin("project", pinnedRoot(".", "project", "roots/project.tar.gz")))
	libID := recordPinnedJob(t, database, "host-alpha", "python lib.py",
		manifestPin("lib", pinnedRoot("../lib", "lib", "roots/lib.tar.gz")))
	project, uncovered := ids.FormatJobID(projectID), ids.FormatJobID(libID)
	for _, pair := range [][2]string{{project, uncovered}, {uncovered, project}} {
		var out bytes.Buffer
		cmd := &cobra.Command{}
		cmd.SetOut(&out)
		err := runSourceDiff(cmd, []string{pair[0], pair[1], "main.py"})
		if err == nil || !strings.Contains(err.Error(), uncovered) {
			t.Fatalf("uncovered target did not identify its source job: %v", err)
		}
		if out.Len() != 0 {
			t.Fatalf("uncovered target emitted a misleading diff before refusal:\n%s", out.String())
		}
	}
}

func TestSourceDiffPinnedMaterializesSiblingRootsAndBlobs(t *testing.T) {
	database := db.SetupTestDB(t)
	resetSourceFlags(t)
	projTar := makeSourceTarball(t, map[string]string{"main.py": "print('same')\n"})
	libV1 := makeSourceTarball(t, map[string]string{"lib.txt": "lib-v1\n"})
	libV2 := makeSourceTarball(t, map[string]string{"lib.txt": "lib-v2\n"})
	w1, w2 := []byte("weights-v1\n"), []byte("weights-v2\n")
	store := &fakeSourceStore{objects: map[string][]byte{
		"sources/v2/sha256/proj.tar.gz":   projTar,
		"sources/v2/sha256/lib-v1.tar.gz": libV1,
		"sources/v2/sha256/lib-v2.tar.gz": libV2,
		"blobs/sha256/w1":                 w1,
		"blobs/sha256/w2":                 w2,
	}}
	setTestSourceStore(t, store)

	pinFor := func(libKey, blobKey string, blob []byte) *db.JobSourcePinMetadata {
		lib := pinnedRoot("../lib", "lib", libKey,
			dataplane.SourceBlob{R2Key: blobKey, RelPath: "assets/weights.bin", SHA256: sha256HexOf(blob)})
		return manifestPin(libKey, pinnedRoot(".", "proj", "sources/v2/sha256/proj.tar.gz"), lib)
	}
	aID := recordPinnedJob(t, database, "host-alpha", "python main.py", pinFor("sources/v2/sha256/lib-v1.tar.gz", "blobs/sha256/w1", w1))
	bID := recordPinnedJob(t, database, "host-alpha", "python main.py", pinFor("sources/v2/sha256/lib-v2.tar.gz", "blobs/sha256/w2", w2))

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := runSourceDiff(cmd, []string{ids.FormatJobID(aID), ids.FormatJobID(bID)}); err != nil {
		t.Fatalf("runSourceDiff: %v", err)
	}
	got := out.String()
	for _, want := range []string{"-lib-v1", "+lib-v2", "-weights-v1", "+weights-v2"} {
		if !strings.Contains(got, want) {
			t.Fatalf("diff missing %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "main.py") {
		t.Fatalf("identical primary root leaked into diff:\n%s", got)
	}

	// A targeted diff fetches only the root that provides the target; sibling
	// roots and blobs stay untouched.
	recording := &recordingSourceStore{fakeSourceStore: store}
	setTestSourceStore(t, recording)
	out.Reset()
	if err := runSourceDiff(cmd, []string{ids.FormatJobID(aID), ids.FormatJobID(bID), "main.py"}); err != nil {
		t.Fatalf("runSourceDiff target: %v", err)
	}
	if !strings.Contains(out.String(), "No source differences.") {
		t.Fatalf("targeted diff of an identical file reported differences:\n%s", out.String())
	}
	fetched := recording.fetchedKeys()
	if len(fetched) != 2 || fetched[0] != "sources/v2/sha256/proj.tar.gz" || fetched[1] != "sources/v2/sha256/proj.tar.gz" {
		t.Fatalf("targeted diff fetched %v, want only the primary root per side", fetched)
	}
}

func TestSourceDiffPinnedMissingRootFailsExplicitly(t *testing.T) {
	database := db.SetupTestDB(t)
	resetSourceFlags(t)
	projTar := makeSourceTarball(t, map[string]string{"main.py": "print('ok')\n"})
	store := &fakeSourceStore{objects: map[string][]byte{
		"sources/v2/sha256/proj.tar.gz": projTar,
	}}
	setTestSourceStore(t, store)

	aID := recordPinnedJob(t, database, "host-alpha", "python main.py",
		manifestPin("a", pinnedRoot(".", "proj", "sources/v2/sha256/proj.tar.gz")))
	missingKey := "sources/v2/sha256/absent.tar.gz"
	bID := recordPinnedJob(t, database, "host-alpha", "python main.py",
		manifestPin("b", pinnedRoot(".", "proj", missingKey)))

	cmd := &cobra.Command{}
	cmd.SetOut(io.Discard)
	err := runSourceDiff(cmd, []string{ids.FormatJobID(aID), ids.FormatJobID(bID)})
	if err == nil || !strings.Contains(err.Error(), "fetch pinned source root from R2 key "+missingKey) {
		t.Fatalf("err = %v, want missing root failure", err)
	}
}

func TestSourceCatLegacyBootstrapRouteStillServed(t *testing.T) {
	database := db.SetupTestDB(t)
	resetSourceFlags(t)
	jobID, err := db.RecordQueued(database, "", "/Users/example/code/proj-b", "uv run python scripts/train.py", "legacy")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "runpod"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	attempts, err := db.ListAttempts(database, jobID)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	runID := attempts[0].ID
	tarball := makeSourceTarball(t, map[string]string{"scripts/train.py": "print('legacy')\n"})
	store := &fakeSourceStore{objects: map[string][]byte{
		r2keys.BootstrapScript(launchID):  []byte(`rclone copyto "r2:$R2_BUCKET/sources/legacy.tar.gz" /tmp/src.tar.gz && tar xzf /tmp/src.tar.gz -C "/workspace/proj-b" && rm -f /tmp/src.tar.gz`),
		r2keys.CampaignManifest(launchID): []byte(`{"jobs":[{"id":` + itoa64(jobID) + `,"run_id":` + itoa64(runID) + `,"cmd":"uv run python scripts/train.py","dir":"/workspace/proj-b"}]}`),
		"sources/legacy.tar.gz":           tarball,
	}}
	setTestSourceStore(t, store)

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := runSourceCat(cmd, []string{ids.FormatJobID(jobID), "scripts/train.py"}); err != nil {
		t.Fatalf("runSourceCat: %v", err)
	}
	if out.String() != "print('legacy')\n" {
		t.Fatalf("cat output = %q, want legacy tarball bytes", out.String())
	}
}

func TestListPinnedSourceIncludesRootsAndBlobs(t *testing.T) {
	projectTar := makeSourceTarball(t, map[string]string{
		"README.md":        "readme\n",
		"scripts/train.py": "print('ok')\n",
	})
	siblingTar := makeSourceTarball(t, map[string]string{
		"pyproject.toml": "[project]\n",
	})
	store := &fakeSourceStore{objects: map[string][]byte{
		"roots/project.tar.gz": projectTar,
		"roots/lib.tar.gz":     siblingTar,
	}}
	pin := &db.JobSourcePinMetadata{Roots: []db.JobSourcePinRootMetadata{
		{MountRel: ".", MountBasename: "project", R2Key: "roots/project.tar.gz"},
		{MountRel: "../lib", MountBasename: "lib", R2Key: "roots/lib.tar.gz", Blobs: []dataplane.SourceBlob{{RelPath: "weights.bin"}}},
	}}
	var out bytes.Buffer
	if err := listPinnedSource(context.Background(), store, pin, "", &out); err != nil {
		t.Fatal(err)
	}
	got := strings.Split(strings.TrimSpace(out.String()), "\n")
	want := []string{"../lib/pyproject.toml", "../lib/weights.bin", "README.md", "scripts/train.py"}
	if !slices.Equal(got, want) {
		t.Fatalf("listing = %v, want %v", got, want)
	}
}

func TestPinnedRootForPathPrefersDeepestMount(t *testing.T) {
	pin := &db.JobSourcePinMetadata{Roots: []db.JobSourcePinRootMetadata{
		{MountRel: ".", MountBasename: "proj"},
		{MountRel: "../lib", MountBasename: "lib"},
		{MountRel: "vendor/lib", MountBasename: "vendor"},
	}}

	root, rel, ok := pinnedRootForPath(pin, "vendor/lib/x.py")
	if !ok || root.MountBasename != "vendor" || rel != "x.py" {
		t.Fatalf("vendor path → root=%+v rel=%q ok=%v", root, rel, ok)
	}
	root, rel, ok = pinnedRootForPath(pin, "../lib/weights/x.bin")
	if !ok || root.MountBasename != "lib" || rel != "weights/x.bin" {
		t.Fatalf("sibling path → root=%+v rel=%q ok=%v", root, rel, ok)
	}
	root, rel, ok = pinnedRootForPath(pin, "README.md")
	if !ok || root.MountBasename != "proj" || rel != "README.md" {
		t.Fatalf("primary path → root=%+v rel=%q ok=%v", root, rel, ok)
	}
	root, rel, ok = pinnedRootForPath(pin, "../lib")
	if !ok || root.MountBasename != "lib" || rel != "" {
		t.Fatalf("mount point itself → root=%+v rel=%q ok=%v", root, rel, ok)
	}
	if _, _, ok := pinnedRootForPath(pin, ""); ok {
		t.Fatal("empty path resolved to a root")
	}
}

func TestExtractPinnedSourceSnapshotRejectsUnsafeBlobs(t *testing.T) {
	store := &fakeSourceStore{objects: map[string][]byte{
		"roots/proj.tar.gz": makeSourceTarball(t, map[string]string{"main.py": "print('same')\n"}),
	}}
	pin := manifestPin("hash", pinnedRoot(".", "proj", "roots/proj.tar.gz",
		dataplane.SourceBlob{R2Key: "blobs/sha256/evil", RelPath: "../escape.bin", SHA256: sha256HexOf([]byte("x"))}))
	if err := extractPinnedSourceSnapshot(context.Background(), store, pin, t.TempDir()); err == nil {
		t.Fatal("unsafe blob escaped its source root")
	}
}

func TestInspectSourceMetadataComparesMatchingIdentityKinds(t *testing.T) {
	pin := &db.JobSourcePinMetadata{Hash: "manifest-a", Roots: []db.JobSourcePinRootMetadata{{MountRel: ".", Hash: "root-a", R2Key: "root.tar.gz"}}}
	attempt := db.JobAttempt{AttemptNumber: 2}
	source := &db.JobSourceMetadata{Pin: pin, Execution: &db.JobSourceExecutionMetadata{
		IdentityKind: db.SourceIdentityManifestV2, DispatchedSHA256: "manifest-a", VerifiedSHA256: "manifest-a", Verification: db.SourceVerificationVerified,
	}}
	got := inspectSourceMetadata(42, attempt, source)
	if got.APIVersion != "weft.source.inspect.v1" || got.Verdict != db.SourceVerificationVerified || len(got.Roots) != 1 {
		t.Fatalf("inspection = %+v", got)
	}

	source.Execution.IdentityKind = db.SourceIdentityCanonicalTar
	got = inspectSourceMetadata(42, attempt, source)
	if got.Verdict != db.SourceVerificationLegacyUnverifiable {
		t.Fatalf("cross-kind verdict = %q, want legacy-unverifiable", got.Verdict)
	}
}

func TestPinnedSourceInspectionWaitsForReceiptAfterCompletion(t *testing.T) {
	hash := strings.Repeat("a", 64)
	for _, status := range []string{db.StatusQueued, db.StatusCompleted, db.StatusFailed} {
		t.Run(status, func(t *testing.T) {
			source := &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{Hash: hash}}
			attempt := db.JobAttempt{AttemptNumber: 1, Status: status}
			before := inspectSourceMetadata(42, attempt, source)
			if before.Verdict != db.SourceVerificationPending || before.Execution != nil {
				t.Fatalf("missing worker receipt became a legacy verdict: %+v", before)
			}
			source.Execution = &db.JobSourceExecutionMetadata{
				IdentityKind:     db.SourceIdentityManifestV2,
				DispatchedSHA256: hash, VerifiedSHA256: hash,
				Verification: db.SourceVerificationVerified, VerifiedAt: 100,
			}
			after := inspectSourceMetadata(42, attempt, source)
			if after.Verdict != db.SourceVerificationVerified {
				t.Fatalf("matching later worker receipt did not establish verification: %+v", after)
			}
		})
	}
}

func TestListSourceTarball_Prefix(t *testing.T) {
	tarball := makeSourceTarball(t, map[string]string{
		"scripts/train.py":  "print('ok')\n",
		"scripts2/skip.py":  "skip\n",
		"README.md":         "readme\n",
		"scripts/nested.sh": "echo ok\n",
	})
	var out bytes.Buffer
	if err := listSourceTarball(bytes.NewReader(tarball), "scripts", &out); err != nil {
		t.Fatalf("listSourceTarball: %v", err)
	}
	got := strings.Split(strings.TrimSpace(out.String()), "\n")
	want := []string{"scripts/train.py", "scripts/nested.sh"}
	slices.Sort(got)
	slices.Sort(want)
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestCatSourceTarballFile(t *testing.T) {
	tarball := makeSourceTarball(t, map[string]string{
		"scripts/train.py": "print('ok')\n",
	})
	var out bytes.Buffer
	if err := catSourceTarballFile(bytes.NewReader(tarball), "./scripts/train.py", &out); err != nil {
		t.Fatalf("catSourceTarballFile: %v", err)
	}
	if out.String() != "print('ok')\n" {
		t.Fatalf("out = %q", out.String())
	}
}

func TestCatSourceTarballFileStopsReadingAfterTarget(t *testing.T) {
	tarball := makeSourceTarballInOrder(t, []string{"first.py", "big.bin"}, map[string]string{
		"first.py": "print('first')\n",
		"big.bin":  string(deterministicBytes(t, 512*1024)),
	})
	cr := &countingReader{r: bytes.NewReader(tarball)}
	var out bytes.Buffer
	if err := catSourceTarballFile(cr, "first.py", &out); err != nil {
		t.Fatalf("catSourceTarballFile: %v", err)
	}
	if out.String() != "print('first')\n" {
		t.Fatalf("out = %q", out.String())
	}
	if cr.n*2 >= int64(len(tarball)) {
		t.Fatalf("read %d of %d bytes; streaming the target should stop the scan early", cr.n, len(tarball))
	}
}

func TestInferCommandSourcePaths(t *testing.T) {
	got := inferCommandSourcePaths(`CUDA_VISIBLE_DEVICES=0 uv run python -u scripts/train.py --device cuda && bash scripts/post.sh`)
	want := []string{"scripts/train.py", "scripts/post.sh"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestExtractSourceSnapshotRejectsTraversal(t *testing.T) {
	tarball := makeSourceTarball(t, map[string]string{
		"../escape.py": "bad\n",
	})
	store := &fakeSourceStore{objects: map[string][]byte{"src.tar.gz": tarball}}
	err := extractSourceSnapshot(context.Background(), store, "src.tar.gz", t.TempDir())
	if err == nil {
		t.Fatal("expected traversal error")
	}
	if !strings.Contains(err.Error(), "escapes extraction root") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestRunRecursiveDiff(t *testing.T) {
	dir := t.TempDir()
	left := filepath.Join(dir, "left")
	right := filepath.Join(dir, "right")
	if err := os.MkdirAll(left, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(right, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(left, "train.py"), []byte("print('a')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(right, "train.py"), []byte("print('b')\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	if err := runRecursiveDiff(&out, left, right, "wj1", "wj2", ""); err != nil {
		t.Fatalf("runRecursiveDiff: %v", err)
	}
	got := out.String()
	if !strings.Contains(got, "wj1/train.py") || !strings.Contains(got, "wj2/train.py") {
		t.Fatalf("diff did not use job labels: %s", got)
	}
	if !strings.Contains(got, "print('a')") || !strings.Contains(got, "print('b')") {
		t.Fatalf("diff missing content: %s", got)
	}
}

func makeSourceTarball(t *testing.T, files map[string]string) []byte {
	t.Helper()
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	slices.Sort(names)
	return makeSourceTarballInOrder(t, names, files)
}

func makeSourceTarballInOrder(t *testing.T, names []string, files map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)
	for _, name := range names {
		data := []byte(files[name])
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(data))}); err != nil {
			t.Fatalf("WriteHeader(%s): %v", name, err)
		}
		if _, err := tw.Write(data); err != nil {
			t.Fatalf("Write(%s): %v", name, err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("Close tar: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("Close gzip: %v", err)
	}
	return buf.Bytes()
}

func itoa64(v int64) string {
	return strconv.FormatInt(v, 10)
}
