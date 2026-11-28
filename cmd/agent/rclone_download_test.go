package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
)

// These regressions drive the real rclone binary. An isolated RCLONE_CONFIG
// defines the agent's "r2" remote as rclone's http backend pointed at a local
// httptest server that serves one exact object key with server-controlled
// streaming, so no production R2 is involved. Transport policy comes only
// from rclone's standard environment configuration (RCLONE_TIMEOUT and
// friends); the agent passes no timeout flag of its own.

const transportTestBucket = "weft-results"

// transportBarrier bounds every wait on a server/client handshake. It is a
// failure deadline for a hung transfer, not an expected duration.
const transportBarrier = 60 * time.Second

const slowNeedKey = "jobs/7001/runs/4/outputs/output/values.bin"

func requireRealRclone(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("rclone"); err != nil {
		if os.Getenv("WEFT_REQUIRE_RCLONE") == "1" {
			t.Fatalf("WEFT_REQUIRE_RCLONE=1 but rclone is not on PATH: %v", err)
		}
		t.Skip("rclone is not installed; set WEFT_REQUIRE_RCLONE=1 to make its absence a failure")
	}
}

// objectServer serves exactly one key of transportTestBucket. HEAD reports
// the object's size; GET bodies come from serve. Requests for any other path
// (a wrong or rewritten key) are refused and recorded.
type objectServer struct {
	*httptest.Server
	gets       atomic.Int32
	mu         sync.Mutex
	unexpected []string
}

type objectBodyFunc func(w http.ResponseWriter, r *http.Request, release <-chan struct{})

func startObjectServer(t *testing.T, key string, size int, serve objectBodyFunc) *objectServer {
	t.Helper()
	s := &objectServer{}
	release := make(chan struct{})
	wantPath := "/" + transportTestBucket + "/" + key
	modTime := time.Date(2026, 11, 10, 11, 8, 33, 0, time.UTC).Format(http.TimeFormat)
	// A whole-object range is served as the whole object (servers may ignore
	// Range); any other range would be a resumed or split transfer, which
	// these single-stream scenarios must not need.
	wholeObject := func(rangeHeader string) bool {
		return rangeHeader == "" || rangeHeader == "bytes=0-" || rangeHeader == fmt.Sprintf("bytes=0-%d", size-1)
	}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != wantPath || !wholeObject(r.Header.Get("Range")) {
			s.mu.Lock()
			s.unexpected = append(s.unexpected, fmt.Sprintf("%s %s range=%q", r.Method, r.URL.Path, r.Header.Get("Range")))
			s.mu.Unlock()
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(size))
		w.Header().Set("Last-Modified", modTime)
		switch r.Method {
		case http.MethodHead:
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			s.gets.Add(1)
			serve(w, r, release)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(func() {
		close(release)
		s.CloseClientConnections()
		s.Close()
	})
	return s
}

func (s *objectServer) assertExactKeyOnly(t *testing.T) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.unexpected) > 0 {
		t.Fatalf("transfer requested something other than the exact key: %v", s.unexpected)
	}
}

// useIsolatedRcloneRemote points the "r2" remote at serverURL through a
// private RCLONE_CONFIG and clears every inherited RCLONE_* setting. Each
// rclone invocation makes a single try (RCLONE_RETRIES and
// RCLONE_LOW_LEVEL_RETRIES are 1), so every weft-level attempt is exactly
// one GET and a fired idle timeout cannot hide behind a resumed stream.
func useIsolatedRcloneRemote(t *testing.T, serverURL string, settings map[string]string) {
	t.Helper()
	for _, entry := range os.Environ() {
		name, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(name, "RCLONE_") {
			t.Setenv(name, "")
			if err := os.Unsetenv(name); err != nil {
				t.Fatal(err)
			}
		}
	}
	config := filepath.Join(t.TempDir(), "rclone.conf")
	content := fmt.Sprintf("[r2]\ntype = http\nurl = %s/\n", serverURL)
	if err := os.WriteFile(config, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RCLONE_CONFIG", config)
	t.Setenv("RCLONE_RETRIES", "1")
	t.Setenv("RCLONE_LOW_LEVEL_RETRIES", "1")
	for name, value := range settings {
		t.Setenv(name, value)
	}
}

func useRealCloudNeedCopy(t *testing.T) {
	t.Helper()
	previous := copyCloudNeedFromR2Func
	copyCloudNeedFromR2Func = copyCloudNeedFromR2
	t.Cleanup(func() { copyCloudNeedFromR2Func = previous })
}

func flushResponse(w http.ResponseWriter) {
	_ = http.NewResponseController(w).Flush()
}

func patternedBytes(n int) []byte {
	data := make([]byte, n)
	for i := range data {
		data[i] = byte(i*31 + i/251)
	}
	return data
}

func slowNeed() cloud.CloudNeed {
	return cloud.CloudNeed{
		Spec:  "output/values.bin:7001",
		Path:  "output/values.bin",
		R2Key: slowNeedKey,
	}
}

func writePriorDestination(t *testing.T, workDir string, need cloud.CloudNeed, content []byte) string {
	t.Helper()
	destination := filepath.Join(workDir, filepath.FromSlash(need.Path))
	if err := os.MkdirAll(filepath.Dir(destination), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(destination, content, 0o644); err != nil {
		t.Fatal(err)
	}
	return destination
}

func waitForSignal(t *testing.T, signal <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(transportBarrier):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func waitForStage(t *testing.T, done <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(transportBarrier):
		t.Fatalf("%s did not return", what)
		return nil
	}
}

// A valid transfer that keeps delivering bytes runs past rclone's configured
// idle interval — and past any duration that interval could be mistaken
// for — and installs the exact recorded bytes. Only stalls end a transfer.
func TestCloudNeedSlowProgressingTransferOutlastsIdleTimeout(t *testing.T) {
	requireRealRclone(t)
	useRealCloudNeedCopy(t)
	const (
		idle   = 2 * time.Second
		chunks = 12
		gap    = idle / 8
	)
	payload := patternedBytes(chunks * 4096)
	span := make(chan time.Duration, 1)
	server := startObjectServer(t, slowNeedKey, len(payload), func(w http.ResponseWriter, r *http.Request, release <-chan struct{}) {
		chunk := len(payload) / chunks
		started := time.Now()
		for i := range chunks {
			if i > 0 {
				select {
				case <-time.After(gap):
				case <-r.Context().Done():
					return
				case <-release:
					return
				}
			}
			if _, err := w.Write(payload[i*chunk : (i+1)*chunk]); err != nil {
				return
			}
			flushResponse(w)
		}
		select {
		case span <- time.Since(started):
		default:
		}
	})
	useIsolatedRcloneRemote(t, server.URL, map[string]string{"RCLONE_TIMEOUT": idle.String()})

	workDir := t.TempDir()
	need := slowNeed()
	destination := writePriorDestination(t, workDir, need, []byte("prior attempt bytes\n"))
	done := make(chan error, 1)
	go func() {
		done <- stageCloudNeeds(context.Background(), transportTestBucket, 7002, workDir, []cloud.CloudNeed{need})
	}()
	if err := waitForStage(t, done, "slow progressing staging"); err != nil {
		t.Fatalf("slow but progressing transfer failed: %v", err)
	}

	got, err := os.ReadFile(destination)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("installed %d bytes, want the exact %d recorded bytes", len(got), len(payload))
	}
	if gets := server.gets.Load(); gets != 1 {
		t.Fatalf("GET requests = %d, want one uninterrupted stream", gets)
	}
	select {
	case elapsed := <-span:
		if elapsed <= idle {
			t.Fatalf("stream lasted %s, want longer than the %s idle interval", elapsed, idle)
		}
	default:
		t.Fatal("server did not finish streaming the object")
	}
	server.assertExactKeyOnly(t)
}

// A transfer that stops delivering bytes is ended by rclone's own configured
// idle I/O timeout, with no caller deadline and no weft elapsed limit, and
// nothing is published.
func TestSourceDownloadIdleTransferEndsUnderRcloneIdleTimeout(t *testing.T) {
	requireRealRclone(t)
	const key = "sources/stalled.tar.gz"
	const size = 64 * 1024
	stalled := make(chan struct{})
	var stallOnce sync.Once
	server := startObjectServer(t, key, size, func(w http.ResponseWriter, r *http.Request, release <-chan struct{}) {
		if _, err := w.Write(make([]byte, size/4)); err != nil {
			return
		}
		flushResponse(w)
		stallOnce.Do(func() { close(stalled) })
		select {
		case <-r.Context().Done():
		case <-release:
		}
	})
	useIsolatedRcloneRemote(t, server.URL, map[string]string{"RCLONE_TIMEOUT": "1s"})

	cachePath := filepath.Join(t.TempDir(), "cache", "stalled.tar.gz")
	done := make(chan error, 1)
	go func() {
		done <- downloadSourceToCache(context.Background(), transportTestBucket, key, cachePath)
	}()
	waitForSignal(t, stalled, "the server to stall mid-object")
	err := waitForStage(t, done, "idle source download (rclone's idle timeout should end it)")
	if err == nil {
		t.Fatal("stalled download reported success")
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("idle transfer ended by a context, want rclone's idle I/O policy: %v", err)
	}
	if _, statErr := os.Stat(cachePath); !os.IsNotExist(statErr) {
		t.Fatalf("partial source download published at %s: %v", cachePath, statErr)
	}
	if gets := server.gets.Load(); gets != 1 {
		t.Fatalf("GET requests = %d, want 1", gets)
	}
	server.assertExactKeyOnly(t)
}

// Cancelling the caller ends a blocked transfer promptly: the rclone child
// is terminated (its connection closes), no further attempt starts, the
// error reports the caller's cause, and the destination keeps its prior
// verified bytes with no staging residue.
func TestCloudNeedCancellationStopsBlockedTransferWithoutRetryOrPublish(t *testing.T) {
	requireRealRclone(t)
	useRealCloudNeedCopy(t)
	const size = 256 * 1024
	streaming := make(chan struct{})
	disconnected := make(chan struct{})
	var streamOnce, disconnectOnce sync.Once
	server := startObjectServer(t, slowNeedKey, size, func(w http.ResponseWriter, r *http.Request, release <-chan struct{}) {
		if _, err := w.Write(bytes.Repeat([]byte{'n'}, size/2)); err != nil {
			return
		}
		flushResponse(w)
		streamOnce.Do(func() { close(streaming) })
		select {
		case <-r.Context().Done():
			disconnectOnce.Do(func() { close(disconnected) })
		case <-release:
		}
	})
	// rclone's idle timeout is far beyond the test, so only the caller's
	// cancellation can end this transfer.
	useIsolatedRcloneRemote(t, server.URL, map[string]string{"RCLONE_TIMEOUT": "1h"})

	workDir := t.TempDir()
	need := slowNeed()
	prior := []byte("prior verified bytes\n")
	destination := writePriorDestination(t, workDir, need, prior)
	errCallerStopped := errors.New("caller stopped preparation")
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	done := make(chan error, 1)
	go func() {
		done <- stageCloudNeeds(ctx, transportTestBucket, 7002, workDir, []cloud.CloudNeed{need})
	}()
	waitForSignal(t, streaming, "the transfer to start streaming")
	cancel(errCallerStopped)

	err := waitForStage(t, done, "cancelled staging")
	if err == nil {
		t.Fatal("cancelled staging reported success")
	}
	if !errors.Is(err, context.Canceled) || !errors.Is(err, errCallerStopped) {
		t.Fatalf("error = %v, want the caller's cancellation and cause", err)
	}
	waitForSignal(t, disconnected, "the cancelled rclone child to close its connection")
	if gets := server.gets.Load(); gets != 1 {
		t.Fatalf("GET requests = %d, want 1: a cancelled caller must not retry", gets)
	}
	got, readErr := os.ReadFile(destination)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if !bytes.Equal(got, prior) {
		t.Fatalf("destination = %q, want the prior verified bytes", got)
	}
	entries, readErr := os.ReadDir(filepath.Dir(destination))
	if readErr != nil {
		t.Fatal(readErr)
	}
	if len(entries) != 1 || entries[0].Name() != filepath.Base(destination) {
		names := make([]string, 0, len(entries))
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Fatalf("staging left residue beside the destination: %v", names)
	}
	server.assertExactKeyOnly(t)
}

// A caller that stops after a failed attempt gets no further attempt: the
// retry schedule (5s, then 15s) never outlives the caller.
func TestCloudNeedCancellationAfterFailedAttemptSkipsRetry(t *testing.T) {
	requireRealRclone(t)
	attempted := make(chan struct{})
	var attemptOnce sync.Once
	server := startObjectServer(t, slowNeedKey, 1024, func(w http.ResponseWriter, _ *http.Request, _ <-chan struct{}) {
		w.Header().Del("Content-Length")
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
		attemptOnce.Do(func() { close(attempted) })
	})
	useIsolatedRcloneRemote(t, server.URL, nil)

	target := filepath.Join(t.TempDir(), "values.bin")
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	errCallerStopped := errors.New("caller stopped preparation")
	done := make(chan error, 1)
	go func() {
		done <- copyCloudNeedFromR2(ctx, transportTestBucket, slowNeedKey, target)
	}()
	waitForSignal(t, attempted, "the first attempt")
	cancel(errCallerStopped)

	err := waitForStage(t, done, "copy cancelled after a failed attempt")
	if !errors.Is(err, context.Canceled) || !errors.Is(err, errCallerStopped) {
		t.Fatalf("error = %v, want the caller's cancellation and cause", err)
	}
	if gets := server.gets.Load(); gets != 1 {
		t.Fatalf("GET requests = %d, want 1: no retry after the caller stopped", gets)
	}
	if _, statErr := os.Stat(target); !os.IsNotExist(statErr) {
		t.Fatalf("failed copy left bytes at %s: %v", target, statErr)
	}
	server.assertExactKeyOnly(t)
}
