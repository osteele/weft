package cmd

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/spf13/cobra"
)

// memoryPayloadStore is an in-memory stand-in for the external R2 store.
// HEAD reports a single-part (MD5) ETag unless the key is marked multipart.
type memoryPayloadStore struct {
	mu        sync.Mutex
	objects   map[string][]byte
	multipart map[string]bool
	headErr   map[string]error
	putErr    error
	puts      []string
	gets      int
}

func (s *memoryPayloadStore) HeadObject(_ context.Context, key string) (*r2.ObjectInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.headErr[key]; err != nil {
		return nil, err
	}
	data, ok := s.objects[key]
	if !ok {
		return nil, fmt.Errorf("head object %s: %w", key, &types.NotFound{})
	}
	etag := fmt.Sprintf("\"%x\"", md5.Sum(data))
	if s.multipart[key] {
		etag = "\"" + strings.Repeat("e", 32) + "-4\""
	}
	return &r2.ObjectInfo{Key: key, SizeBytes: int64(len(data)), ETag: etag}, nil
}

func (s *memoryPayloadStore) GetObjectReader(_ context.Context, key string) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.objects[key]
	if !ok {
		return nil, fmt.Errorf("get object %s: %w", key, &types.NoSuchKey{})
	}
	s.gets++
	return io.NopCloser(bytes.NewReader(append([]byte(nil), data...))), nil
}

func (s *memoryPayloadStore) PutObject(_ context.Context, key string, body io.Reader, _ string) error {
	data, err := io.ReadAll(body)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		return err
	}
	if s.putErr != nil {
		return s.putErr
	}
	s.puts = append(s.puts, key)
	s.objects[key] = data
	return nil
}

func usePayloadStore(t *testing.T, store *memoryPayloadStore) {
	t.Helper()
	previous := buildRunPayloadObjectStore
	buildRunPayloadObjectStore = func() (runPayloadObjectStore, error) { return store, nil }
	t.Cleanup(func() { buildRunPayloadObjectStore = previous })
}

// requireNoPayloadStaging asserts that no stage body or lease remains.
func requireNoPayloadStaging(t *testing.T) {
	t.Helper()
	root, err := artifacts.LocalArtifactsDir()
	if err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(filepath.Join(root, "payloads", "staging"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	for _, entry := range entries {
		t.Errorf("payload staging residue: %s", entry.Name())
	}
}

// requireNoPayloadBodies asserts the payload namespace holds no bytes other
// than the collector's own bookkeeping files.
func requireNoPayloadBodies(t *testing.T) {
	t.Helper()
	requireNoPayloadStaging(t)
	root, err := artifacts.LocalArtifactsDir()
	if err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(filepath.Join(root, "payloads"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	for _, entry := range entries {
		switch entry.Name() {
		case "staging", ".sweep.lock", ".sweep-cursor":
		default:
			t.Errorf("payload namespace residue: %s", entry.Name())
		}
	}
}

func TestParseRunPayloadDeclarations(t *testing.T) {
	got, err := parseRunPayloadDeclarations([]string{"config=/tmp/a", "token=relative.bin"})
	if err != nil || len(got) != 2 || got[0].Name != "config" || got[1].Path != "relative.bin" {
		t.Fatalf("parse = %+v, %v", got, err)
	}
	for _, values := range [][]string{{"missing-equals"}, {"bad/name=x"}, {"dup=a", "dup=b"}, {"empty="}} {
		if _, err := parseRunPayloadDeclarations(values); err == nil {
			t.Errorf("parse %v succeeded", values)
		}
	}
}

func TestCapturedPayloadPublishesThenReleasesLocalStage(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	store := &memoryPayloadStore{objects: make(map[string][]byte)}
	usePayloadStore(t, store)

	source := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(source, []byte("stable bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	database := db.SetupTestDB(t)
	payloads, err := captureRunPayloads(context.Background(), database, io.Discard, []runPayloadDeclaration{{Name: "secret", Path: source}})
	if err != nil {
		t.Fatal(err)
	}
	requireNoPayloadBodies(t)
	jobID, err := ops.RecordQueuedJob(database, ops.QueueJobParams{Host: "host-alpha", WorkingDir: "/tmp/project", Command: "true", Payloads: payloads})
	if err != nil {
		t.Fatal(err)
	}
	if len(store.objects) != 1 || string(store.objects[r2keys.NamedAsset(payloads[0].SHA256)]) != "stable bytes" {
		t.Fatalf("published object = %#v", store.objects)
	}
	stored, err := artifacts.LocalPathFromStored(payloads[0].StoredPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stored); !os.IsNotExist(err) {
		t.Fatalf("successful upload retained local stage: stat err=%v", err)
	}
	if err := os.Remove(source); err != nil {
		t.Fatal(err)
	}
	if err := db.RequeueByID(database, jobID); err != nil {
		t.Fatal(err)
	}
	row, err := db.GetJobPayload(database, jobID, "secret")
	if err != nil || row.StoredPath == "" || row.R2Key == "" {
		t.Fatalf("payload custody metadata = %+v, %v", row, err)
	}
}

func TestPayloadReceiptInfoAndArtifactCatExposeMetadataNotContents(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	content := []byte("do-not-print-this-secret")
	source := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(source, content, 0o600); err != nil {
		t.Fatal(err)
	}
	stored, size, digest := seedLegacyPayload(t, source)
	database := db.SetupTestDB(t)
	jobID, err := ops.RecordQueuedJob(database, ops.QueueJobParams{
		Host: "host-alpha", WorkingDir: "/tmp/project", Command: "true",
		Payloads: []db.JobPayload{{Name: "config", StoredPath: stored, SizeBytes: size, SHA256: digest, R2Key: "assets/" + digest}},
	})
	if err != nil {
		t.Fatal(err)
	}
	job, _ := db.GetJobByID(database, jobID)
	receipt, err := runReceiptForJob(database, job, "queued", false, false, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(receipt.Payloads) != 1 || receipt.Payloads[0].Name != "config" || receipt.Payloads[0].SizeBytes != int64(len(content)) || receipt.Payloads[0].SHA256 != digest {
		t.Fatalf("receipt payloads = %+v", receipt.Payloads)
	}
	var info bytes.Buffer
	if err := printJobPayloads(&info, database, jobID); err != nil {
		t.Fatal(err)
	}
	infoText := info.String()
	for _, want := range []string{"config", fmt.Sprintf("%d bytes", len(content)), digest, "artifact get", "payload:config"} {
		if !strings.Contains(infoText, want) {
			t.Errorf("info missing %q: %s", want, infoText)
		}
	}
	if strings.Contains(infoText, string(content)) {
		t.Fatalf("info leaked payload contents: %s", infoText)
	}

	var cat bytes.Buffer
	command := &cobra.Command{}
	command.SetOut(&cat)
	if err := deliverArtifactToken(command, database, jobID, job, "payload:config", false, true); err != nil {
		t.Fatalf("artifact cat payload: %v", err)
	}
	if !bytes.Equal(cat.Bytes(), content) {
		t.Fatalf("cat bytes = %q", cat.Bytes())
	}
	getPath := filepath.Join(t.TempDir(), "retrieved-config")
	previousOutput := artifactOutput
	artifactOutput = getPath
	t.Cleanup(func() { artifactOutput = previousOutput })
	var getOutput bytes.Buffer
	getCommand := &cobra.Command{}
	getCommand.SetOut(&getOutput)
	if err := deliverArtifactToken(getCommand, database, jobID, job, "payload:config", false, false); err != nil {
		t.Fatalf("artifact get payload: %v", err)
	}
	gotFile, err := os.ReadFile(getPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotFile, content) {
		t.Fatalf("get bytes = %q", gotFile)
	}
	wantDigest := fmt.Sprintf("%x", sha256.Sum256(content))
	if digest != wantDigest {
		t.Fatalf("digest = %s, want %s", digest, wantDigest)
	}
}

func TestQueueJobDependencyPathPersistsPayload(t *testing.T) {
	database := db.SetupTestDB(t)
	digest := strings.Repeat("a", 64)
	payload := db.JobPayload{
		Name: "config", StoredPath: "payloads/" + digest, SizeBytes: 7,
		SHA256: digest, R2Key: "assets/" + digest,
	}
	result, err := queueJob(database, queueJobOptions{
		Host: "host-alpha", WorkingDir: t.TempDir(), Command: "true",
		Payloads: []db.JobPayload{payload},
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := db.ListJobPayloads(context.Background(), database, result.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Name != payload.Name || got[0].SHA256 != digest {
		t.Fatalf("persisted payloads = %+v", got)
	}
}

func TestRunRunPersistsPayloadForDependencyJob(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordQueuedWithGPUAndID(database, 123, "host-alpha", "/tmp/dependency", "true", "", ""); err != nil {
		t.Fatal(err)
	}
	database.Close()
	inventory.UseTestHosts(t)

	dir := t.TempDir()
	source := filepath.Join(dir, "prompt.txt")
	if err := os.WriteFile(source, []byte("review this"), 0o600); err != nil {
		t.Fatal(err)
	}
	resetRunGlobals(t)
	runDir = dir
	runHost = "host-alpha"
	runAfterRaw = []string{"123"}
	runNoSync = true
	runPayloads = []string{"prompt=" + source}
	store := &memoryPayloadStore{objects: make(map[string][]byte)}
	previousStore := buildRunPayloadObjectStore
	previousProbe := validateRentalJobImageFunc
	buildRunPayloadObjectStore = func() (runPayloadObjectStore, error) { return store, nil }
	validateRentalJobImageFunc = func(context.Context, *config.Config, string, string) error { return nil }
	t.Cleanup(func() {
		buildRunPayloadObjectStore = previousStore
		validateRentalJobImageFunc = previousProbe
	})

	command := newRunTestCommand()
	var output bytes.Buffer
	command.SetOut(&output)
	command.SetErr(&output)
	if err := runRun(command, []string{"python train.py"}); err != nil {
		t.Fatalf("runRun: %v\noutput:\n%s", err, output.String())
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer readDB.Close()
	var jobID int64
	if err := readDB.QueryRow(`SELECT job_id FROM job_payloads WHERE name = 'prompt'`).Scan(&jobID); err != nil {
		t.Fatalf("read payload job: %v", err)
	}
	payloads, err := db.ListJobPayloads(context.Background(), readDB, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if len(payloads) != 1 || payloads[0].Name != "prompt" {
		t.Fatalf("payloads = %+v", payloads)
	}
}

func writePayloadSource(t *testing.T, name string, content []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func requireSourceIntact(t *testing.T, path string, content []byte) {
	t.Helper()
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, content) {
		t.Fatalf("source %s disturbed: %v", path, err)
	}
}

// A duplicate upload reuses the existing object only after proving its
// identity, and its stage is released exactly like a new upload's.
func TestDuplicatePayloadUploadVerifiesIdentityAndReleasesStage(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	content := []byte("already published bytes")
	digest := fmt.Sprintf("%x", sha256.Sum256(content))
	key := r2keys.NamedAsset(digest)
	source := writePayloadSource(t, "dup", content)
	declarations := []runPayloadDeclaration{{Name: "dup", Path: source}}

	for _, multipart := range []bool{false, true} {
		store := &memoryPayloadStore{objects: map[string][]byte{key: append([]byte(nil), content...)}, multipart: map[string]bool{key: multipart}}
		usePayloadStore(t, store)
		payloads, err := captureRunPayloads(context.Background(), nil, io.Discard, declarations)
		if err != nil {
			t.Fatalf("multipart=%v: %v", multipart, err)
		}
		if len(store.puts) != 0 {
			t.Fatalf("multipart=%v: verified duplicate was re-uploaded: %v", multipart, store.puts)
		}
		if multipart && store.gets == 0 {
			t.Fatal("a multipart ETag was trusted without reading the object")
		}
		if len(payloads) != 1 || payloads[0].SHA256 != digest || payloads[0].R2Key != key {
			t.Fatalf("payloads = %+v", payloads)
		}
		requireNoPayloadBodies(t)
	}

	// Existence is not identity: an object at the content key holding other
	// bytes (same size or not) is replaced with the verified capture.
	for _, existing := range [][]byte{bytes.Repeat([]byte{'z'}, len(content)), []byte("short")} {
		store := &memoryPayloadStore{objects: map[string][]byte{key: existing}}
		usePayloadStore(t, store)
		if _, err := captureRunPayloads(context.Background(), nil, io.Discard, declarations); err != nil {
			t.Fatal(err)
		}
		if len(store.puts) != 1 || !bytes.Equal(store.objects[key], content) {
			t.Fatalf("corrupt existing object not replaced: puts=%v object=%q", store.puts, store.objects[key])
		}
		requireNoPayloadBodies(t)
	}
	requireSourceIntact(t, source, content)
}

func TestPayloadFailuresBeforeAcceptanceLeaveNoStage(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	content := []byte("never accepted")
	source := writePayloadSource(t, "input", content)
	key := r2keys.NamedAsset(fmt.Sprintf("%x", sha256.Sum256(content)))

	store := &memoryPayloadStore{objects: map[string][]byte{}, putErr: errors.New("connection reset by peer")}
	usePayloadStore(t, store)
	_, err := captureRunPayloads(context.Background(), nil, io.Discard, []runPayloadDeclaration{{Name: "input", Path: source}})
	if err == nil || !strings.Contains(err.Error(), `upload payload "input"`) || !strings.Contains(err.Error(), "connection reset") {
		t.Fatalf("upload failure = %v", err)
	}
	requireNoPayloadBodies(t)

	store = &memoryPayloadStore{objects: map[string][]byte{}, headErr: map[string]error{key: errors.New("503 slow down")}}
	usePayloadStore(t, store)
	_, err = captureRunPayloads(context.Background(), nil, io.Discard, []runPayloadDeclaration{{Name: "input", Path: source}})
	if err == nil || !strings.Contains(err.Error(), `check payload "input" in R2`) || len(store.puts) != 0 {
		t.Fatalf("undecidable identity check = %v (puts %v)", err, store.puts)
	}
	requireNoPayloadBodies(t)

	// A later declaration's failure releases every earlier stage too.
	store = &memoryPayloadStore{objects: map[string][]byte{}}
	usePayloadStore(t, store)
	_, err = captureRunPayloads(context.Background(), nil, io.Discard, []runPayloadDeclaration{
		{Name: "first", Path: source},
		{Name: "second", Path: filepath.Join(t.TempDir(), "missing")},
	})
	if err == nil || !strings.Contains(err.Error(), "capture --payload second=") {
		t.Fatalf("later declaration failure = %v", err)
	}
	requireNoPayloadBodies(t)
	requireSourceIntact(t, source, content)
}

func TestConcurrentEqualContentPayloadSubmissionsAreIsolated(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	content := []byte("same bytes from several submitters")
	source := writePayloadSource(t, "shared", content)
	store := &memoryPayloadStore{objects: map[string][]byte{}}
	usePayloadStore(t, store)
	const n = 5
	results := make([][]db.JobPayload, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = captureRunPayloads(context.Background(), nil, io.Discard, []runPayloadDeclaration{{Name: "shared", Path: source}})
		}()
	}
	wg.Wait()
	locators := map[string]bool{}
	for i := range n {
		if errs[i] != nil {
			t.Fatalf("submission %d: %v", i, errs[i])
		}
		if locators[results[i][0].StoredPath] {
			t.Fatalf("two submissions shared staging %s", results[i][0].StoredPath)
		}
		locators[results[i][0].StoredPath] = true
	}
	if got := store.objects[r2keys.NamedAsset(results[0][0].SHA256)]; !bytes.Equal(got, content) {
		t.Fatalf("published object = %q", got)
	}
	requireNoPayloadBodies(t)
	requireSourceIntact(t, source, content)
}

// recordRemoteOnlyPayload records an accepted job whose packet lives only in
// R2: its locator names staging that was released after publication.
func recordRemoteOnlyPayload(t *testing.T, database *sql.DB, name string, content []byte) (int64, string) {
	t.Helper()
	digest := fmt.Sprintf("%x", sha256.Sum256(content))
	key := r2keys.NamedAsset(digest)
	jobID, err := ops.RecordQueuedJob(database, ops.QueueJobParams{
		Host: "host-alpha", WorkingDir: "/tmp/project", Command: "true",
		Payloads: []db.JobPayload{{Name: name, StoredPath: filepath.Join("payloads", "staging", "p-released"), SizeBytes: int64(len(content)), SHA256: digest, R2Key: key}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return jobID, key
}

func TestRemotePayloadRetrievalIsExactAndLeavesNoDownload(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	binary := make([]byte, 0, 512)
	for range 2 {
		for b := range 256 {
			binary = append(binary, byte(b))
		}
	}
	binaryJob, binaryKey := recordRemoteOnlyPayload(t, database, "blob", binary)
	emptyJob, emptyKey := recordRemoteOnlyPayload(t, database, "empty", nil)
	store := &fakeCloudArtifactStore{objects: map[string][]byte{binaryKey: binary, emptyKey: {}}}
	previousBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = previousBuild })
	previousOutput := artifactOutput
	t.Cleanup(func() { artifactOutput = previousOutput })

	for _, tc := range []struct {
		jobID   int64
		name    string
		content []byte
	}{{binaryJob, "blob", binary}, {emptyJob, "empty", []byte{}}} {
		job, err := db.GetJobByID(database, tc.jobID)
		if err != nil {
			t.Fatal(err)
		}
		var cat bytes.Buffer
		command := &cobra.Command{}
		command.SetOut(&cat)
		command.SetErr(io.Discard)
		if err := deliverArtifactToken(command, database, tc.jobID, job, "payload:"+tc.name, false, true); err != nil {
			t.Fatalf("cat %s: %v", tc.name, err)
		}
		if !bytes.Equal(cat.Bytes(), tc.content) {
			t.Fatalf("cat %s: %d bytes, want %d exact bytes", tc.name, cat.Len(), len(tc.content))
		}
		dest := filepath.Join(t.TempDir(), tc.name+".out")
		artifactOutput = dest
		getCommand := &cobra.Command{}
		getCommand.SetOut(io.Discard)
		getCommand.SetErr(io.Discard)
		if err := deliverArtifactToken(getCommand, database, tc.jobID, job, "payload:"+tc.name, false, false); err != nil {
			t.Fatalf("get %s: %v", tc.name, err)
		}
		if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, tc.content) {
			t.Fatalf("get %s wrote %d bytes (err=%v), want exact %d", tc.name, len(got), err, len(tc.content))
		}
		requireNoPayloadBodies(t)
	}
}

func TestCorruptRemotePayloadWritesNoBytes(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	content := []byte("the genuine packet bytes")
	jobID, key := recordRemoteOnlyPayload(t, database, "packet", content)
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	previousBuild := buildArtifactR2Client
	t.Cleanup(func() { buildArtifactR2Client = previousBuild })
	previousOutput := artifactOutput
	t.Cleanup(func() { artifactOutput = previousOutput })
	for _, forged := range [][]byte{
		bytes.Repeat([]byte{'#'}, len(content)), // same size, wrong bytes
		append(append([]byte(nil), content...), " plus more"...),
		content[:4],
	} {
		store := &fakeCloudArtifactStore{objects: map[string][]byte{key: forged}}
		buildArtifactR2Client = func() cloudOutputStore { return store }
		var cat bytes.Buffer
		command := &cobra.Command{}
		command.SetOut(&cat)
		command.SetErr(io.Discard)
		if err := deliverArtifactToken(command, database, jobID, job, "payload:packet", false, true); err == nil || !strings.Contains(err.Error(), "verification") {
			t.Fatalf("forged object (%d bytes) accepted: %v", len(forged), err)
		}
		if cat.Len() != 0 {
			t.Fatalf("forged object wrote %d bytes to stdout", cat.Len())
		}
		dest := filepath.Join(t.TempDir(), "packet.out")
		artifactOutput = dest
		if err := deliverArtifactToken(command, database, jobID, job, "payload:packet", false, false); err == nil {
			t.Fatal("forged object written to a file destination")
		}
		for _, path := range []string{dest, dest + ".part"} {
			if _, err := os.Lstat(path); !os.IsNotExist(err) {
				t.Fatalf("forged object created %s (lstat err=%v)", path, err)
			}
		}
		requireNoPayloadBodies(t)
	}
}

// An accepted packet whose only copy is local (an older client's capture)
// is still served, and serving it never removes or rewrites it.
func TestAcceptedPacketSoleLocalCopyIsServedAndKept(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	content := []byte{0, '\n', 0xfe, 'x'}
	source := writePayloadSource(t, "packet", content)
	stored, size, digest := seedLegacyPayload(t, source)
	database := db.SetupTestDB(t)
	jobID, err := ops.RecordQueuedJob(database, ops.QueueJobParams{
		Host: "host-alpha", WorkingDir: "/tmp/project", Command: "true",
		Payloads: []db.JobPayload{{Name: "packet", StoredPath: stored, SizeBytes: size, SHA256: digest, R2Key: "assets/" + digest}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(source); err != nil {
		t.Fatal(err)
	}
	previousBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return nil }
	t.Cleanup(func() { buildArtifactR2Client = previousBuild })
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	var cat bytes.Buffer
	command := &cobra.Command{}
	command.SetOut(&cat)
	if err := deliverArtifactToken(command, database, jobID, job, "payload:packet", false, true); err != nil {
		t.Fatalf("sole local packet not served: %v", err)
	}
	if !bytes.Equal(cat.Bytes(), content) {
		t.Fatalf("served %q", cat.Bytes())
	}
	local, err := artifacts.LocalPathFromStored(stored)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(local); err != nil || !bytes.Equal(got, content) {
		t.Fatalf("retrieval disturbed the sole local packet: %v", err)
	}
}

// seedLegacyPayload creates a historical accepted packet for reader tests;
// production submissions use owned stages and publish before admission.
func seedLegacyPayload(t *testing.T, source string) (string, int64, string) {
	t.Helper()
	content, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(content))
	stored := filepath.Join("payloads", digest)
	local, err := artifacts.LocalPathFromStored(stored)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(local), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(local, content, 0o600); err != nil {
		t.Fatal(err)
	}
	return stored, int64(len(content)), digest
}

func TestRunFromInheritsPayloadByVerifiedReference(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	const donorID int64 = 123
	if err := db.RecordQueuedWithGPUAndID(database, donorID, "host-alpha", t.TempDir(), `uv run --locked python -u -- "$WEFT_PAYLOAD_DIR/diag.py"`, "", ""); err != nil {
		t.Fatal(err)
	}
	content := []byte("immutable donor payload")
	digest := fmt.Sprintf("%x", sha256.Sum256(content))
	key := r2keys.NamedAsset(digest)
	stored := "payloads/" + digest
	donorPayload := db.JobPayload{JobID: donorID, Name: "diag.py", StoredPath: stored, SizeBytes: int64(len(content)), SHA256: digest, R2Key: key}
	if err := db.InsertJobPayload(database, donorPayload); err != nil {
		t.Fatal(err)
	}
	database.Close()
	inventory.UseTestHosts(t)
	store := &memoryPayloadStore{objects: map[string][]byte{key: content}}
	usePayloadStore(t, store)
	resetRunGlobals(t)
	runFromRaw = "wj123"
	runNoSync = true
	cmd := newRunTestCommand()
	var output bytes.Buffer
	cmd.SetOut(&output)
	cmd.SetErr(&output)
	if err := runRun(cmd, nil); err != nil {
		t.Fatalf("runRun --from: %v\noutput:\n%s", err, output.String())
	}
	if !strings.Contains(output.String(), "skipped inherited payload entrypoint(s) diag.py") {
		t.Fatalf("inherited payload entrypoint was not visibly skipped by local pre-submit hooks: %s", output.String())
	}
	readDB, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer readDB.Close()
	var derivedID int64
	if err := readDB.QueryRow(`SELECT id FROM jobs WHERE id <> ? ORDER BY id DESC LIMIT 1`, donorID).Scan(&derivedID); err != nil {
		t.Fatal(err)
	}
	got, err := db.ListJobPayloads(context.Background(), readDB, derivedID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Name != donorPayload.Name || got[0].SizeBytes != donorPayload.SizeBytes || got[0].SHA256 != donorPayload.SHA256 || got[0].R2Key != donorPayload.R2Key || got[0].StoredPath != donorPayload.StoredPath {
		t.Fatalf("derived payloads = %+v, want donor identity by reference %+v", got, donorPayload)
	}
	if len(store.puts) != 0 {
		t.Fatalf("inherited payload was re-uploaded: puts=%v", store.puts)
	}
}

func TestRunFromExplicitPayloadReplacesInheritedPayloads(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	const donorID int64 = 123
	if err := db.RecordQueuedWithGPUAndID(database, donorID, "host-alpha", t.TempDir(), "true", "", ""); err != nil {
		t.Fatal(err)
	}
	donorBytes := []byte("donor")
	donorDigest := fmt.Sprintf("%x", sha256.Sum256(donorBytes))
	donorKey := r2keys.NamedAsset(donorDigest)
	if err := db.InsertJobPayload(database, db.JobPayload{JobID: donorID, Name: "old", StoredPath: "payloads/" + donorDigest, SizeBytes: int64(len(donorBytes)), SHA256: donorDigest, R2Key: donorKey}); err != nil {
		t.Fatal(err)
	}
	database.Close()
	inventory.UseTestHosts(t)
	newBytes := []byte("explicit replacement")
	newPath := writePayloadSource(t, "replacement", newBytes)
	newDigest := fmt.Sprintf("%x", sha256.Sum256(newBytes))
	newKey := r2keys.NamedAsset(newDigest)
	store := &memoryPayloadStore{objects: map[string][]byte{donorKey: donorBytes}}
	usePayloadStore(t, store)
	resetRunGlobals(t)
	runFromRaw = "wj123"
	runNoSync = true
	runPayloads = []string{"new=" + newPath}
	cmd := newRunTestCommand()
	var output bytes.Buffer
	cmd.SetOut(&output)
	cmd.SetErr(&output)
	if err := runRun(cmd, nil); err != nil {
		t.Fatalf("runRun --from --payload: %v\n%s", err, output.String())
	}
	readDB, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer readDB.Close()
	var derivedID int64
	if err := readDB.QueryRow(`SELECT id FROM jobs WHERE id <> ? ORDER BY id DESC LIMIT 1`, donorID).Scan(&derivedID); err != nil {
		t.Fatal(err)
	}
	got, err := db.ListJobPayloads(context.Background(), readDB, derivedID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Name != "new" || got[0].SHA256 != newDigest || got[0].R2Key != newKey {
		t.Fatalf("derived payloads = %+v, want explicit replacement", got)
	}
}

func TestRunFromRefusesUnreadableDonorPayload(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	const donorID int64 = 123
	if err := db.RecordQueuedWithGPUAndID(database, donorID, "host-alpha", t.TempDir(), "true", "", ""); err != nil {
		t.Fatal(err)
	}
	content := []byte("missing remote object")
	digest := fmt.Sprintf("%x", sha256.Sum256(content))
	key := r2keys.NamedAsset(digest)
	if err := db.InsertJobPayload(database, db.JobPayload{JobID: donorID, Name: "missing", StoredPath: "payloads/" + digest, SizeBytes: int64(len(content)), SHA256: digest, R2Key: key}); err != nil {
		t.Fatal(err)
	}
	database.Close()
	inventory.UseTestHosts(t)
	usePayloadStore(t, &memoryPayloadStore{objects: map[string][]byte{}})
	resetRunGlobals(t)
	runFromRaw = "wj123"
	runNoSync = true
	cmd := newRunTestCommand()
	var output bytes.Buffer
	cmd.SetOut(&output)
	cmd.SetErr(&output)
	err := runRun(cmd, nil)
	if err == nil || !strings.Contains(err.Error(), `donor job 123 payload "missing"`) || !strings.Contains(err.Error(), "absent") {
		t.Fatalf("runRun error = %v, want clear missing donor payload refusal", err)
	}
	readDB, openErr := db.Open()
	if openErr != nil {
		t.Fatal(openErr)
	}
	defer readDB.Close()
	var count int
	if err := readDB.QueryRow(`SELECT COUNT(*) FROM jobs WHERE id <> ?`, donorID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("created %d derived job(s) despite unreadable donor payload", count)
	}
}
