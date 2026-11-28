package r2

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

// The idle watchdog in copyWithIdleTimeout only observes body progress, so a
// GET whose response headers never arrive would previously park the download
// forever, before any watchdog was watching. The header wait must be
// interrupted by the idle interval, and the interruption must reach the
// blocked request.
func TestDownloadObjectToWriterWithIdleTimeout_DelayedResponseHeadersInterrupted(t *testing.T) {
	requestAborted := make(chan struct{})
	var abortOnce sync.Once
	client := newTestS3Client(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
		abortOnce.Do(func() { close(requestAborted) })
	}))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	_, err := client.DownloadObjectToWriterWithIdleTimeout(ctx, "results/wj16112/output/final.bin", io.Discard, 300*time.Millisecond)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected the delayed first response to fail the download, got nil error")
	}
	if elapsed > 3*time.Second {
		t.Fatalf("first-response wait returned after %s; want interruption near the idle interval", elapsed)
	}
	select {
	case <-requestAborted:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout cancellation never reached the blocked request")
	}
}

// The header-wait deadline must be withdrawn once headers arrive: a transfer
// that keeps making progress is allowed to run far longer than one idle
// interval, and must deliver the exact bytes — the bound is idle-based, never
// a total walltime cap.
func TestDownloadObjectToWriterWithIdleTimeout_ProgressingBodyOutlivesIdleInterval(t *testing.T) {
	chunk := bytes.Repeat([]byte("weft-idle-progress;"), 1<<11)
	const chunkCount = 10
	full := make([]byte, 0, len(chunk)*chunkCount)
	for range chunkCount {
		full = append(full, chunk...)
	}
	const idleTimeout = 500 * time.Millisecond

	client := newTestS3Client(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(full)))
		for i := 0; i < chunkCount; i++ {
			if _, err := w.Write(chunk); err != nil {
				return
			}
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			// Total body time (chunkCount*90ms = 900ms) exceeds one idle
			// interval, while every inter-chunk gap stays well inside it.
			time.Sleep(90 * time.Millisecond)
		}
	}))

	var got bytes.Buffer
	n, err := client.DownloadObjectToWriterWithIdleTimeout(context.Background(), "results/wj2/output/final.bin", &got, idleTimeout)
	if err != nil {
		t.Fatalf("progressing transfer failed: %v", err)
	}
	if n != int64(len(full)) {
		t.Fatalf("transferred %d bytes, want %d", n, len(full))
	}
	if !bytes.Equal(got.Bytes(), full) {
		t.Fatalf("transferred bytes differ from the object body (got %d bytes)", got.Len())
	}
}

// A body that stalls mid-transfer must fail, and the failed download must
// leave the destination unpublished: no destination file and no leftover temp
// sibling.
func TestDownloadObjectToFileWithIdleTimeout_StalledBodyFailsWithoutPublishing(t *testing.T) {
	requestAborted := make(chan struct{})
	var abortOnce sync.Once
	client := newTestS3Client(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(64<<10))
		if _, err := w.Write([]byte("first-bytes-")); err != nil {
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
	_, err := client.DownloadObjectToFileWithIdleTimeout(context.Background(), "results/wj3/output/final.bin", dest, 300*time.Millisecond)
	if err == nil {
		t.Fatal("expected the stalled body to fail the download")
	}
	if _, statErr := os.Stat(dest); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("destination published despite stall: %v", statErr)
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
		t.Fatalf("partial download left files behind: %v", names)
	}
	select {
	case <-requestAborted:
	case <-time.After(5 * time.Second):
		t.Fatal("stall cancellation never reached the blocked request")
	}
}

// Parent cancellation must reach a request that is still waiting for its
// first response bytes, independent of the idle timer.
func TestDownloadObjectToWriterWithIdleTimeout_ParentCancelReachesBlockedRequest(t *testing.T) {
	handlerEntered := make(chan struct{})
	var enterOnce sync.Once
	requestAborted := make(chan struct{})
	var abortOnce sync.Once
	client := newTestS3Client(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		enterOnce.Do(func() { close(handlerEntered) })
		<-r.Context().Done()
		abortOnce.Do(func() { close(requestAborted) })
	}))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		// The idle bound is a full minute: only the parent cancellation can
		// end this download.
		_, err := client.DownloadObjectToWriterWithIdleTimeout(ctx, "results/wj4/output/final.bin", io.Discard, time.Minute)
		errCh <- err
	}()

	select {
	case <-handlerEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("GET never reached the test server")
	}
	cancel()

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected canceled parent to fail the download")
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want context.Canceled in its chain", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("download did not return after parent cancellation")
	}
	select {
	case <-requestAborted:
	case <-time.After(5 * time.Second):
		t.Fatal("parent cancellation never reached the blocked request")
	}
}

// A HEAD that never answers must be interruptible by the caller's deadline,
// and the aborted probe must surface as an error — never as confirmed absence
// (-1) or an authoritative size. Callers treat only (size >= 0, nil) as known
// and only (size == -1, nil) as confirmed absence; every failure stays
// "status unknown".
func TestObjectSize_AbortedHeadIsErrorNotConfirmedAbsence(t *testing.T) {
	client := newTestS3Client(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	size, err := client.ObjectSize(ctx, "results/wj5/output/final.bin")
	elapsed := time.Since(start)

	if err == nil {
		t.Fatalf("aborted HEAD returned size %d with nil error; want failure", size)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("HEAD returned after %s despite its %s deadline; want interruption near the deadline", elapsed, 300*time.Millisecond)
	}
}
