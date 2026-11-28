package dataloc

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestHFFileUnqualifiedRepoMetadataIdentity(t *testing.T) {
	sizes := map[string]int64{"gpt2": 17, "openai-community/gpt2": 29}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
			http.Error(w, "invalid form", http.StatusBadRequest)
			return
		}
		for repo, size := range sizes {
			if r.Method == http.MethodPost && r.URL.Path == "/api/models/"+repo+"/paths-info/"+testHFFileRevision && r.Form.Get("paths") == "config.json" {
				fmt.Fprintf(w, `[{"type":"file","path":"config.json","size":%d}]`, size)
				return
			}
		}
		t.Errorf("unexpected exact-file request: %s %s %v", r.Method, r.URL.Path, r.Form)
		http.NotFound(w, r)
	}))
	defer server.Close()
	setupHFFileTestServer(t, server)

	for _, repo := range []string{"openai-community/gpt2", "gpt2"} {
		ref, err := ParseHFFileRef(repo + "@" + testHFFileRevision + "/config.json")
		if err != nil {
			t.Fatal(err)
		}
		size, err := FetchHFFileSize(t.Context(), ref)
		if err != nil || size != sizes[repo] {
			t.Fatalf("metadata for %s = (%d, %v), want %d without aliasing the repository", repo, size, err, sizes[repo])
		}
	}
}

func TestHFFileUnqualifiedRepoCacheIdentity(t *testing.T) {
	cache := t.TempDir()
	t.Setenv("HF_HUB_CACHE", cache)
	useLocalHFFilePresence(t)
	qualified, err := ParseHFFileRef("openai-community/gpt2@" + testHFFileRevision + "/config.json")
	if err != nil {
		t.Fatal(err)
	}
	qualifiedPath := filepath.Join(cache, qualified.CacheRepoDirName(), filepath.FromSlash(qualified.CacheSnapshotRelPath()))
	if err := os.MkdirAll(filepath.Dir(qualifiedPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(qualifiedPath, []byte("qualified"), 0o600); err != nil {
		t.Fatal(err)
	}
	presence, err := VerifyHFFileOnHost(t.Context(), "host-alpha", qualified)
	if err != nil || !presence.Present || presence.SizeBytes != 9 {
		t.Fatalf("qualified positive control = (%+v, %v)", presence, err)
	}

	ref, err := ParseHFFileRef("gpt2@" + testHFFileRevision + "/config.json")
	if err != nil {
		t.Fatal(err)
	}
	presence, err = VerifyHFFileOnHost(t.Context(), "host-alpha", ref)
	if err != nil || presence.Present || presence.Status != "absent" {
		t.Fatalf("a qualified alias must not satisfy the unqualified cache: (%+v, %v)", presence, err)
	}
	file := filepath.Join(cache, "models--gpt2", "snapshots", testHFFileRevision, "config.json")
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("unqualified"), 0o600); err != nil {
		t.Fatal(err)
	}
	presence, err = VerifyHFFileOnHost(t.Context(), "host-alpha", ref)
	if err != nil || !presence.Present || presence.SizeBytes != 11 || presence.Path != file {
		t.Fatalf("unqualified exact-file cache = (%+v, %v), want its own models--gpt2 file", presence, err)
	}
}
