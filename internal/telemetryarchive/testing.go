package telemetryarchive

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/osteele/weft/internal/r2"
)

// MemoryStore is an in-memory R2 stand-in for tests of raw telemetry
// publication and retrieval. It assigns S3-compatible single-request ETags,
// honors create-only writes, reports missing keys with the SDK's not-found
// types, and injects transport faults. Production code never constructs it.
type MemoryStore struct {
	mu      sync.Mutex
	objects map[string][]byte
	etags   map[string]string

	// PutErr fails every write before any byte is stored.
	PutErr error
	// PutErrAfterStore stores the object, then reports this error, so the
	// caller cannot tell whether the bytes landed.
	PutErrAfterStore error
	// HeadErr fails every metadata request.
	HeadErr error
	// GetErr fails every body request.
	GetErr error
	// CorruptOnPut stores altered bytes while acknowledging the write, as a
	// faulty transport would.
	CorruptOnPut bool

	Puts int
	Gets int
}

// ErrSimulatedTransport is a convenience transport failure for tests.
var ErrSimulatedTransport = errors.New("simulated R2 transport failure")

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{objects: map[string][]byte{}, etags: map[string]string{}}
}

// Seed stores bytes as another producer would. An empty etag derives the
// single-request MD5 ETag.
func (s *MemoryStore) Seed(key string, data []byte, etag string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if etag == "" {
		etag = memoryETag(data)
	}
	s.objects[key] = append([]byte(nil), data...)
	s.etags[key] = etag
}

// Object returns a copy of the stored bytes.
func (s *MemoryStore) Object(key string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.objects[key]
	return append([]byte(nil), data...), ok
}

// Corrupt alters an object's bytes but keeps its size and ETag, so only a
// digest check detects it.
func (s *MemoryStore) Corrupt(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if data := s.objects[key]; len(data) > 0 {
		data[0] ^= 0xff
	}
}

func (s *MemoryStore) HeadObject(_ context.Context, key string) (*r2.ObjectInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.HeadErr != nil {
		return nil, s.HeadErr
	}
	data, ok := s.objects[key]
	if !ok {
		return nil, fmt.Errorf("head object %s: %w", key, &types.NotFound{})
	}
	return &r2.ObjectInfo{Key: key, SizeBytes: int64(len(data)), LastModified: time.Unix(0, 0), ETag: s.etags[key]}, nil
}

func (s *MemoryStore) PutObjectConditional(_ context.Context, key string, body io.Reader, _ string, ifMatch, ifNoneMatch string) (string, error) {
	data, err := io.ReadAll(body)
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Puts++
	if s.PutErr != nil {
		return "", s.PutErr
	}
	_, exists := s.objects[key]
	if ifNoneMatch == "*" && exists {
		return "", r2.ErrPreconditionFailed
	}
	if ifMatch != "" && (!exists || s.etags[key] != ifMatch) {
		return "", r2.ErrPreconditionFailed
	}
	stored := append([]byte(nil), data...)
	if s.CorruptOnPut && len(stored) > 0 {
		stored[0] ^= 0xff
	}
	s.objects[key] = stored
	s.etags[key] = memoryETag(stored)
	if s.PutErrAfterStore != nil {
		return "", s.PutErrAfterStore
	}
	// A faulty transport acknowledges the bytes it was sent.
	return memoryETag(data), nil
}

func (s *MemoryStore) GetObjectReader(_ context.Context, key string) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Gets++
	if s.GetErr != nil {
		return nil, s.GetErr
	}
	data, ok := s.objects[key]
	if !ok {
		return nil, fmt.Errorf("get object %s: %w", key, &types.NoSuchKey{})
	}
	return io.NopCloser(bytes.NewReader(append([]byte(nil), data...))), nil
}

func memoryETag(data []byte) string {
	sum := md5.Sum(data)
	return `"` + hex.EncodeToString(sum[:]) + `"`
}
