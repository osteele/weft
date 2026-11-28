package cmd

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

// headBlockingStore stalls ObjectSize until its context is done, recording how
// the probe ended, so tests can prove the artifact-get resolution bounds its
// metadata probes and treats an aborted probe as an unknown size rather than
// confirmed object absence.
type headBlockingStore struct {
	*fakeCloudArtifactStore
	probeErrs chan error
}

func (s *headBlockingStore) ObjectSize(ctx context.Context, key string) (int64, error) {
	if _, ok := ctx.Deadline(); !ok {
		err := errors.New("metadata probe ran without a deadline")
		s.probeErrs <- err
		return 0, err
	}
	<-ctx.Done()
	err := ctx.Err()
	s.probeErrs <- err
	return 0, err
}

// An aborted HEAD behind the ready-publication fast path must keep the row's
// key with an unknown size — never confirmed absence (no fast path via -1),
// never a trusted zero size — and the bound must interrupt a HEAD that never
// answers.
func TestDirectCloudArtifactForToken_HeadProbeBoundKeepsPublicationRow(t *testing.T) {
	const relPath = "output/final.bin"
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())
	job, attemptID := setupCompletedCloudJobAttempt(t, database)
	key := r2keys.JobAttemptOutputsPrefix(job.ID, attemptID) + relPath
	if _, err := database.Exec(`
		INSERT INTO attempt_publication_artifacts
			(attempt_id, name, path, state, ready_at, payload_key, detail, sequence)
		VALUES (?, ?, ?, ?, ?, ?, '', 1)`,
		attemptID, "final", relPath, db.PublicationStateReady, time.Now().Unix(), key); err != nil {
		t.Fatalf("insert attempt_publication_artifacts: %v", err)
	}

	store := &headBlockingStore{
		fakeCloudArtifactStore: &fakeCloudArtifactStore{objects: map[string][]byte{key: []byte("never probed")}},
		probeErrs:              make(chan error, 1),
	}
	restored := artifactTimeout
	artifactTimeout = 250 * time.Millisecond
	defer func() { artifactTimeout = restored }()

	start := time.Now()
	art, ok := directCloudArtifactForToken(database, store, job, "final")
	elapsed := time.Since(start)

	if !ok {
		t.Fatal("aborted HEAD probe removed the publication fast path; want the key kept with an unknown size")
	}
	if art.Source != artifactSourceCloud || art.cloudFile == nil {
		t.Fatalf("resolved row = %+v; want a cloud row carrying a retrieval handle", art)
	}
	if art.cloudFile.R2Key != key {
		t.Fatalf("R2Key = %q, want %q", art.cloudFile.R2Key, key)
	}
	if art.sizeKnown {
		t.Fatalf("size reported as known (%d) after an aborted HEAD; want unknown", art.SizeBytes)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("resolution returned after %s; want the metadata bound to interrupt it", elapsed)
	}
	select {
	case probeErr := <-store.probeErrs:
		if !errors.Is(probeErr, context.DeadlineExceeded) {
			t.Fatalf("HEAD probe ended with %v; want the configured deadline to interrupt it", probeErr)
		}
	default:
		t.Fatal("HEAD probe was never issued")
	}
}

// The declared-key branch must bound its HEAD probe too: an aborted probe
// declines the fast path promptly (normal resolution still runs) instead of
// parking the get or reporting the object confirmed-absent.
func TestDirectCloudArtifactForToken_DeclaredKeyProbeBoundDeclinesFastPath(t *testing.T) {
	const declared = "output/final.bin"
	runID := int64(7)
	job := &db.Job{ID: 42, LatestRunID: &runID, Outputs: []string{declared}}

	store := &headBlockingStore{
		fakeCloudArtifactStore: &fakeCloudArtifactStore{},
		probeErrs:              make(chan error, 1),
	}
	restored := artifactTimeout
	artifactTimeout = 250 * time.Millisecond
	defer func() { artifactTimeout = restored }()

	start := time.Now()
	_, ok := directCloudArtifactForToken(nil, store, job, declared)
	elapsed := time.Since(start)

	if ok {
		t.Fatal("aborted HEAD probe produced a declared-key fast path; want it declined")
	}
	if elapsed > 5*time.Second {
		t.Fatalf("resolution returned after %s; want the metadata bound to interrupt it", elapsed)
	}
	select {
	case probeErr := <-store.probeErrs:
		if !errors.Is(probeErr, context.DeadlineExceeded) {
			t.Fatalf("HEAD probe ended with %v; want the configured deadline to interrupt it", probeErr)
		}
	default:
		t.Fatal("HEAD probe was never issued")
	}
}

// delayedReaderStore stalls GetObjectReader until its context is done,
// recording how the fetch ended.
type delayedReaderStore struct {
	*fakeCloudArtifactStore
	readerErrs chan error
}

func (s *delayedReaderStore) GetObjectReader(ctx context.Context, key string) (io.ReadCloser, error) {
	<-ctx.Done()
	err := ctx.Err()
	s.readerErrs <- err
	return nil, err
}

// The body watchdog cannot observe the wait for the first response: a reader
// that never produces headers must be interrupted by the idle bound, with the
// cancellation reaching the blocked fetch.
func TestCopyCloudObjectToWriterWithIdleTimeout_FirstResponseBoundInterruptsDelayedReader(t *testing.T) {
	store := &delayedReaderStore{
		fakeCloudArtifactStore: &fakeCloudArtifactStore{},
		readerErrs:             make(chan error, 1),
	}

	start := time.Now()
	_, err := copyCloudObjectToWriterWithIdleTimeout(store, "jobs/42/runs/7/output/final.bin", io.Discard, 300*time.Millisecond)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected the delayed reader to fail the copy, got nil error")
	}
	if elapsed > 5*time.Second {
		t.Fatalf("copy returned after %s; want the idle bound to interrupt the reader wait", elapsed)
	}
	select {
	case readerErr := <-store.readerErrs:
		if !errors.Is(readerErr, context.Canceled) {
			t.Fatalf("reader ended with %v; want the cancellation to reach it", readerErr)
		}
	default:
		t.Fatal("reader was never started")
	}
}

// trickleReaderStore returns a body that drips in one chunk at a time.
type trickleReaderStore struct {
	*fakeCloudArtifactStore
	chunks []string
	gap    time.Duration
}

func (s *trickleReaderStore) GetObjectReader(ctx context.Context, key string) (io.ReadCloser, error) {
	pr, pw := io.Pipe()
	go func() {
		defer pw.Close()
		for _, chunk := range s.chunks {
			select {
			case <-ctx.Done():
				pw.CloseWithError(ctx.Err())
				return
			default:
			}
			if _, err := pw.Write([]byte(chunk)); err != nil {
				return
			}
			time.Sleep(s.gap)
		}
	}()
	return pr, nil
}

// An explicit zero timeout must keep its disabled semantics: a slow body whose
// total duration exceeds any idle interval still copies completely, because
// with 0 there is no watchdog at all.
func TestCopyCloudObjectToWriterWithIdleTimeout_ZeroTimeoutStillCopiesSlowBody(t *testing.T) {
	chunks := []string{"zero-", "timeout-", "copies-", "slowly"}
	full := strings.Join(chunks, "")
	store := &trickleReaderStore{
		fakeCloudArtifactStore: &fakeCloudArtifactStore{},
		chunks:                 chunks,
		gap:                    60 * time.Millisecond,
	}

	var got bytes.Buffer
	n, err := copyCloudObjectToWriterWithIdleTimeout(store, "jobs/42/runs/7/output/final.bin", &got, 0)
	if err != nil {
		t.Fatalf("disabled-timeout copy failed: %v", err)
	}
	if n != int64(len(full)) {
		t.Fatalf("copied %d bytes, want %d", n, len(full))
	}
	if got.String() != full {
		t.Fatalf("copied %q, want %q", got.String(), full)
	}
}

// newArtifactHTTPR2Client builds a real R2 client against a local S3-compatible
// fixture, so download paths are exercised through the wire protocol.
func newArtifactHTTPR2Client(t *testing.T, handler http.Handler) *r2.Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := r2.New(r2.Config{
		Endpoint:        server.URL,
		Bucket:          "test-bucket",
		AccessKeyID:     "access",
		SecretAccessKey: "secret",
	})
	if err != nil {
		t.Fatalf("build r2 client: %v", err)
	}
	return client
}

// A transfer that keeps making progress must outlive one idle interval and
// publish the exact bytes at the destination: the header bound is withdrawn
// once headers arrive, and each write resets the idle clock — the timeout is
// never a total walltime cap.
func TestDownloadCloudObjectToPathAtomic_ProgressingBodyPublishesExactBytes(t *testing.T) {
	chunk := strings.Repeat("weft-atomic-progress;", 1<<10)
	const chunkCount = 8
	full := strings.Repeat(chunk, chunkCount)
	client := newArtifactHTTPR2Client(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(full)))
		for i := 0; i < chunkCount; i++ {
			if _, err := io.WriteString(w, chunk); err != nil {
				return
			}
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			// Total body time (chunkCount*80ms = 640ms) exceeds one idle
			// interval, while every inter-chunk gap stays well inside it.
			time.Sleep(80 * time.Millisecond)
		}
	}))

	dest := filepath.Join(t.TempDir(), "final.bin")
	n, err := downloadCloudObjectToPathAtomic(client, "jobs/42/runs/7/output/final.bin", dest, nil, 500*time.Millisecond)
	if err != nil {
		t.Fatalf("progressing transfer failed: %v", err)
	}
	if n != int64(len(full)) {
		t.Fatalf("wrote %d bytes, want %d", n, len(full))
	}
	published, readErr := os.ReadFile(dest)
	if readErr != nil {
		t.Fatalf("read published destination: %v", readErr)
	}
	if string(published) != full {
		t.Fatalf("published bytes differ from the object (got %d bytes, want %d)", len(published), len(full))
	}
}

// A stalled body must fail the download, and the failed attempt must leave the
// destination directory empty: no destination file, no leftover .part sibling.
func TestDownloadCloudObjectToPathAtomic_StalledBodyLeavesNoPartialDestination(t *testing.T) {
	requestAborted := make(chan struct{})
	var abortOnce sync.Once
	client := newArtifactHTTPR2Client(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(64<<10))
		if _, err := io.WriteString(w, "first-bytes-"); err != nil {
			return
		}
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-r.Context().Done()
		abortOnce.Do(func() { close(requestAborted) })
	}))

	dir := t.TempDir()
	dest := filepath.Join(dir, "final.bin")
	_, err := downloadCloudObjectToPathAtomic(client, "jobs/42/runs/7/output/final.bin", dest, nil, 300*time.Millisecond)
	if err == nil {
		t.Fatal("expected the stalled body to fail the download")
	}
	entries, readErr := os.ReadDir(dir)
	if readErr != nil {
		t.Fatalf("read destination dir: %v", readErr)
	}
	if len(entries) != 0 {
		var names []string
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Fatalf("failed download left files behind: %v", names)
	}
	select {
	case <-requestAborted:
	case <-time.After(5 * time.Second):
		t.Fatal("stall cancellation never reached the blocked request")
	}
}
