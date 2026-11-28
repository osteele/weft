package artifacts

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/osteele/weft/internal/r2"
)

// memoryPayloadRemote is an in-memory stand-in for the external R2 store.
type memoryPayloadRemote struct {
	mu        sync.Mutex
	objects   map[string][]byte
	multipart map[string]bool  // HEAD reports a multipart (non-digest) ETag
	headErr   map[string]error // HEAD fails with this error
	readBytes int64
}

func newMemoryPayloadRemote() *memoryPayloadRemote {
	return &memoryPayloadRemote{objects: map[string][]byte{}, multipart: map[string]bool{}, headErr: map[string]error{}}
}

func (m *memoryPayloadRemote) HeadObject(_ context.Context, key string) (*r2.ObjectInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.headErr[key]; err != nil {
		return nil, err
	}
	data, ok := m.objects[key]
	if !ok {
		return nil, fmt.Errorf("head object %s: %w", key, &types.NotFound{})
	}
	etag := fmt.Sprintf("\"%x\"", md5.Sum(data))
	if m.multipart[key] {
		etag = "\"" + strings.Repeat("f", 32) + "-3\""
	}
	return &r2.ObjectInfo{Key: key, SizeBytes: int64(len(data)), ETag: etag}, nil
}

func (m *memoryPayloadRemote) GetObjectReader(_ context.Context, key string) (io.ReadCloser, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.objects[key]
	if !ok {
		return nil, fmt.Errorf("get object %s: %w", key, &types.NoSuchKey{})
	}
	m.readBytes += int64(len(data))
	return io.NopCloser(bytes.NewReader(append([]byte(nil), data...))), nil
}

// simulateCrash drops the stage's lease descriptor without removing any
// file: exactly what the kernel does when the owning process dies.
func (s *PayloadStage) simulateCrash() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.done = true
	if s.lease != nil {
		_ = s.lease.Close()
		s.lease = nil
	}
}

func newTestStage(t *testing.T, kind PayloadStageKind, id string, content []byte) *PayloadStage {
	t.Helper()
	stage, body, err := beginPayloadStage(kind, id)
	if err != nil {
		t.Fatalf("begin stage %q: %v", id, err)
	}
	if _, err := body.Write(content); err != nil {
		t.Fatal(err)
	}
	if err := body.Close(); err != nil {
		t.Fatal(err)
	}
	stage.Size = int64(len(content))
	stage.SHA256 = fmt.Sprintf("%x", sha256.Sum256(content))
	return stage
}

func stagingEntries(t *testing.T) []string {
	t.Helper()
	_, staging, err := payloadDirs()
	if err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(staging)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func TestCapturePayloadStageReleaseLeavesNoStaging(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	source := filepath.Join(t.TempDir(), "input.bin")
	if err := os.WriteFile(source, []byte("bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	stage, err := CapturePayloadStage(source)
	if err != nil {
		t.Fatal(err)
	}
	if stage.SHA256 != fmt.Sprintf("%x", sha256.Sum256([]byte("bytes"))) || stage.MD5 != fmt.Sprintf("%x", md5.Sum([]byte("bytes"))) || stage.Size != 5 {
		t.Fatalf("stage identity = %+v", stage.Identity())
	}
	if info, err := os.Stat(stage.Path); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("stage body not private: %v %v", info, err)
	}
	if err := stage.Release(); err != nil {
		t.Fatal(err)
	}
	if err := stage.Release(); err != nil {
		t.Fatalf("second Release: %v", err)
	}
	if left := stagingEntries(t); len(left) != 0 {
		t.Fatalf("released stage left %v", left)
	}
	if got, err := os.ReadFile(source); err != nil || string(got) != "bytes" {
		t.Fatalf("source disturbed: %q %v", got, err)
	}
}

func TestConcurrentEqualContentStagesAreIsolated(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	source := filepath.Join(t.TempDir(), "same.bin")
	content := []byte("identical content captured twice")
	if err := os.WriteFile(source, content, 0o600); err != nil {
		t.Fatal(err)
	}
	const n = 6
	stages := make([]*PayloadStage, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			stages[i], errs[i] = CapturePayloadStage(source)
		}()
	}
	wg.Wait()
	seen := map[string]bool{}
	for i := range n {
		if errs[i] != nil {
			t.Fatalf("capture %d: %v", i, errs[i])
		}
		if seen[stages[i].Path] {
			t.Fatalf("two captures share %s", stages[i].Path)
		}
		seen[stages[i].Path] = true
	}
	// Releasing one capture never disturbs a concurrent equal-content one.
	if err := stages[0].Release(); err != nil {
		t.Fatal(err)
	}
	for _, stage := range stages[1:] {
		if got, err := os.ReadFile(stage.Path); err != nil || !bytes.Equal(got, content) {
			t.Fatalf("competing stage %s damaged: %v", stage.Path, err)
		}
	}
	for _, stage := range stages[1:] {
		if err := stage.Release(); err != nil {
			t.Fatal(err)
		}
	}
	if left := stagingEntries(t); len(left) != 0 {
		t.Fatalf("stages left %v", left)
	}
}

func TestVerifyRemotePayloadRequiresIdentityNotExistence(t *testing.T) {
	ctx := context.Background()
	content := []byte("the recorded bytes")
	want := PayloadIdentity{Size: int64(len(content)), SHA256: fmt.Sprintf("%x", sha256.Sum256(content)), MD5: fmt.Sprintf("%x", md5.Sum(content))}
	remote := newMemoryPayloadRemote()

	if state, _, err := VerifyRemotePayload(ctx, remote, "assets/x", want, 0); state != RemotePayloadAbsent || err != nil {
		t.Fatalf("absent object: %s %v", state, err)
	}

	remote.objects["assets/x"] = content
	if state, n, err := VerifyRemotePayload(ctx, remote, "assets/x", want, 0); state != RemotePayloadVerified || n != 0 || err != nil {
		t.Fatalf("single-part ETag match: %s read=%d %v", state, n, err)
	}

	// An existing object of the same size with other bytes is not the
	// payload, whichever ETag form the store reports.
	forged := bytes.Repeat([]byte{'x'}, len(content))
	remote.objects["assets/x"] = forged
	if state, _, err := VerifyRemotePayload(ctx, remote, "assets/x", want, 0); state != RemotePayloadMismatch || err != nil {
		t.Fatalf("forged single-part object: %s %v", state, err)
	}
	remote.multipart["assets/x"] = true
	if state, _, err := VerifyRemotePayload(ctx, remote, "assets/x", want, 0); state != RemotePayloadMismatch || err != nil {
		t.Fatalf("forged multipart object: %s %v", state, err)
	}

	// A multipart ETag is decided by the streamed SHA-256.
	remote.objects["assets/x"] = content
	if state, n, err := VerifyRemotePayload(ctx, remote, "assets/x", want, 0); state != RemotePayloadVerified || n != int64(len(content)) || err != nil {
		t.Fatalf("multipart verified: %s read=%d %v", state, n, err)
	}
	if state, _, err := VerifyRemotePayload(ctx, remote, "assets/x", want, 4); state != RemotePayloadUnknown || !errors.Is(err, ErrPayloadReadBudget) {
		t.Fatalf("read budget: %s %v", state, err)
	}

	remote.objects["assets/x"] = append(append([]byte(nil), content...), '!')
	if state, _, _ := VerifyRemotePayload(ctx, remote, "assets/x", want, 0); state != RemotePayloadMismatch {
		t.Fatalf("size mismatch: %s", state)
	}

	remote.headErr["assets/x"] = errors.New("connection reset")
	if state, _, err := VerifyRemotePayload(ctx, remote, "assets/x", want, 0); state != RemotePayloadUnknown || err == nil || !strings.Contains(err.Error(), "connection reset") {
		t.Fatalf("unreachable store: %s %v", state, err)
	}
}

func TestOpenVerifiedPayloadBodyServesOnlyVerifiedNamespaceBodies(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	content := []byte{0, 1, 2, '\n', 0xff}
	digest := fmt.Sprintf("%x", sha256.Sum256(content))
	root, err := LocalArtifactsDir()
	if err != nil {
		t.Fatal(err)
	}
	legacy := filepath.Join(root, "payloads", digest)
	if err := os.MkdirAll(filepath.Dir(legacy), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(legacy, content, 0o600); err != nil {
		t.Fatal(err)
	}
	file, state := OpenVerifiedPayloadBody(filepath.Join("payloads", digest), int64(len(content)), digest)
	if file == nil {
		t.Fatalf("verified legacy body refused: %s", state)
	}
	got, _ := io.ReadAll(file)
	file.Close()
	if !bytes.Equal(got, content) {
		t.Fatalf("served %q", got)
	}
	if _, err := os.Stat(legacy); err != nil {
		t.Fatalf("reading removed the accepted packet: %v", err)
	}
	for _, stored := range []string{"../outside", "system/x/sha256/" + digest, "/etc/passwd", "payloads"} {
		if file, _ := OpenVerifiedPayloadBody(stored, int64(len(content)), digest); file != nil {
			file.Close()
			t.Fatalf("stored path %q escaped the payload namespace", stored)
		}
	}
	if file, state := OpenVerifiedPayloadBody(filepath.Join("payloads", digest), int64(len(content)), strings.Repeat("0", 64)); file != nil || !strings.Contains(state, "SHA-256") {
		t.Fatalf("digest mismatch served (state %q)", state)
	}
}
