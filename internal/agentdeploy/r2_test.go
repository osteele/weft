package agentdeploy

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"
)

type fakeAgentObjectStore struct {
	exists   bool
	putCalls int
	putKey   string
}

func (s *fakeAgentObjectStore) ObjectExists(context.Context, string) (bool, error) {
	return s.exists, nil
}

func (s *fakeAgentObjectStore) PutObject(_ context.Context, key string, _ io.Reader, _ string) error {
	s.putCalls++
	s.putKey = key
	return nil
}

func TestEnsureAgentInR2BuildFailureDoesNotUseStaleArtifact(t *testing.T) {
	store := &fakeAgentObjectStore{}
	var phases []string
	key, err := ensureAgentInR2WithProgress(
		context.Background(), store, "requested-version", "linux", "amd64", io.Discard,
		func(phase string) { phases = append(phases, phase) },
		func(context.Context, string, string, string, io.Writer, EnsureAgentProgressFunc) (string, error) {
			return "", errors.New("builders unavailable")
		},
	)
	if err == nil {
		t.Fatal("ensureAgentInR2WithProgress succeeded, want exact-version build failure")
	}
	if key != "" {
		t.Fatalf("key = %q, want no fallback artifact", key)
	}
	if !strings.Contains(err.Error(), "requested-version") || !strings.Contains(err.Error(), "builders unavailable") {
		t.Fatalf("error = %q, want requested version and builder diagnostic", err)
	}
	if store.putCalls != 0 {
		t.Fatalf("PutObject calls = %d, want 0", store.putCalls)
	}
	for _, phase := range phases {
		if phase == "ready" || phase == "using stale cached agent" {
			t.Fatalf("phases = %v, must not report a failed exact artifact as ready", phases)
		}
	}
}

func TestEnsureAgentInR2UploadsWhenObjectAbsent(t *testing.T) {
	store := &fakeAgentObjectStore{}
	path := t.TempDir() + "/agent"
	if err := os.WriteFile(path, []byte("agent-binary"), 0o600); err != nil {
		t.Fatal(err)
	}
	key, err := ensureAgentInR2WithProgress(
		context.Background(), store, "version-1", "linux", "amd64", io.Discard, nil,
		func(context.Context, string, string, string, io.Writer, EnsureAgentProgressFunc) (string, error) {
			return path, nil
		},
	)
	if err != nil {
		t.Fatalf("ensureAgentInR2WithProgress: %v", err)
	}
	if key != "agents/version-1/linux-amd64" || store.putCalls != 1 || store.putKey != key {
		t.Fatalf("key=%q putCalls=%d putKey=%q", key, store.putCalls, store.putKey)
	}
}

func TestEnsureAgentInR2SkipsExistingObject(t *testing.T) {
	store := &fakeAgentObjectStore{exists: true}
	buildCalls := 0
	key, err := ensureAgentInR2WithProgress(
		context.Background(), store, "version-1", "linux", "amd64", io.Discard, nil,
		func(context.Context, string, string, string, io.Writer, EnsureAgentProgressFunc) (string, error) {
			buildCalls++
			return "", errors.New("must not build")
		},
	)
	if err != nil {
		t.Fatalf("ensureAgentInR2WithProgress: %v", err)
	}
	if key != "agents/version-1/linux-amd64" || store.putCalls != 0 || buildCalls != 0 {
		t.Fatalf("key=%q putCalls=%d buildCalls=%d", key, store.putCalls, buildCalls)
	}
}

func TestEnsureAgentInR2BuildHonorsCallerDeadline(t *testing.T) {
	store := &fakeAgentObjectStore{}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	marker := t.TempDir() + "/finished"
	key, err := ensureAgentInR2WithProgress(
		ctx, store, "version-1", "linux", "amd64", io.Discard, nil,
		func(ctx context.Context, _, _, _ string, _ io.Writer, _ EnsureAgentProgressFunc) (string, error) {
			_, err := runCommandCapture(ctx, "", nil, "sh", "-c", `sleep 0.2; printf done > "$1"`, "sh", marker)
			return "", err
		},
	)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ensureAgentInR2WithProgress error = %v, want deadline exceeded", err)
	}
	if key != "" || store.putCalls != 0 {
		t.Fatalf("key=%q putCalls=%d, want no published object", key, store.putCalls)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("builder subprocess continued after deadline: marker stat error = %v", err)
	}
}
