package dataloc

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
	"strings"
	"testing"
	"time"
)

const (
	testHFFileRepo     = "google/gemma-scope-9b-it-res"
	testHFFileRevision = "e86af97a5b6fbbccca28ab654f2fda1b0768f770"
	testHFFileSize     = int64(469908696)
)

func testHFFileRef(layer int, l0 string) string {
	return fmt.Sprintf("%s@%s/layer_%d/width_16k/average_l0_%s/params.npz",
		testHFFileRepo, testHFFileRevision, layer, l0)
}

func TestParseHFFileRef(t *testing.T) {
	ref, err := ParseHFFileRef(testHFFileRef(9, "88"))
	if err != nil {
		t.Fatalf("ParseHFFileRef: %v", err)
	}
	if ref.RepoID != testHFFileRepo {
		t.Errorf("RepoID = %q, want %q", ref.RepoID, testHFFileRepo)
	}
	if ref.Revision != testHFFileRevision {
		t.Errorf("Revision = %q, want %q", ref.Revision, testHFFileRevision)
	}
	if ref.Path != "layer_9/width_16k/average_l0_88/params.npz" {
		t.Errorf("Path = %q", ref.Path)
	}
	wantID := testHFFileRepo + "@" + testHFFileRevision + "/layer_9/width_16k/average_l0_88/params.npz"
	if ref.ID() != wantID {
		t.Errorf("ID = %q, want %q", ref.ID(), wantID)
	}
	if ref.Ref() != "hf-file:"+wantID {
		t.Errorf("Ref = %q, want hf-file:%q", ref.Ref(), wantID)
	}
	if ref.CacheRepoDirName() != "models--google--gemma-scope-9b-it-res" {
		t.Errorf("CacheRepoDirName = %q", ref.CacheRepoDirName())
	}
	if ref.CacheSnapshotRelPath() != "snapshots/"+testHFFileRevision+"/layer_9/width_16k/average_l0_88/params.npz" {
		t.Errorf("CacheSnapshotRelPath = %q", ref.CacheSnapshotRelPath())
	}
}

func TestParseHFFileRef_NormalizesRevisionHex(t *testing.T) {
	upper := "ORG/Repo@" + strings.ToUpper(testHFFileRevision) + "/weights.npz"
	ref, err := ParseHFFileRef(upper)
	if err != nil {
		t.Fatalf("ParseHFFileRef: %v", err)
	}
	if ref.Revision != testHFFileRevision {
		t.Fatalf("Revision = %q, want lowercase %q (hex case is not identity)", ref.Revision, testHFFileRevision)
	}
	if ref.ID() != "ORG/Repo@"+testHFFileRevision+"/weights.npz" {
		t.Errorf("canonical ID = %q", ref.ID())
	}
	// Canonical form is a fixed point.
	again, err := ParseHFFileRef(ref.ID())
	if err != nil || again.ID() != ref.ID() {
		t.Fatalf("canonical ID did not round-trip: %v %q", err, again.ID())
	}
}

func TestParseHFFileRef_AtSignInPath(t *testing.T) {
	// The revision is split before the path, so '@' inside a filename is
	// unambiguous and must not truncate or reject the ref.
	ok, err := ParseHFFileRef("org/repo@" + testHFFileRevision + "/dir/model@2x.bin")
	if err != nil {
		t.Fatalf("'@' inside the file path must parse: %v", err)
	}
	if ok.Path != "dir/model@2x.bin" {
		t.Errorf("Path = %q, want dir/model@2x.bin", ok.Path)
	}
}

func TestParseHFFileRef_Malformed(t *testing.T) {
	cases := []struct {
		name string
		id   string
	}{
		{"missing at", testHFFileRepo + "/weights.npz"},
		{"missing path", testHFFileRepo + "@" + testHFFileRevision},
		{"branch revision", testHFFileRepo + "@main/weights.npz"},
		{"tag revision", testHFFileRepo + "@v1.0/weights.npz"},
		{"short sha", testHFFileRepo + "@e86af97/weights.npz"},
		{"41 chars", testHFFileRepo + "@" + testHFFileRevision + "0/weights.npz"},
		{"non-hex revision", testHFFileRepo + "@zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz/weights.npz"},
		{"bare cache namespace separator", "openai-community--gpt2@" + testHFFileRevision + "/weights.npz"},
		{"repo with two slashes", "org/sub/repo@" + testHFFileRevision + "/weights.npz"},
		{"empty org", "/repo@" + testHFFileRevision + "/weights.npz"},
		{"empty repo", "org/@" + testHFFileRevision + "/weights.npz"},
		{"traversal", "org/repo@" + testHFFileRevision + "/../secrets.txt"},
		{"dot segment", "org/repo@" + testHFFileRevision + "./weights.npz"},
		{"dotdot segment", "org/repo@" + testHFFileRevision + "/a/../b.npz"},
		{"absolute path", testHFFileRepo + "@" + testHFFileRevision + "//etc/passwd"},
		{"double slash", "org/repo@" + testHFFileRevision + "//weights.npz"},
		{"trailing slash", "org/repo@" + testHFFileRevision + "/dir/"},
		{"empty path", "org/repo@" + testHFFileRevision + "/"},
		{"leading dash", "org/repo@" + testHFFileRevision + "/-o/params.npz"},
		{"nul", "org/repo@" + testHFFileRevision + "/weig\x00hts.npz"},
		{"newline", "org/repo@" + testHFFileRevision + "/wei\nghts.npz"},
		{"backslash", "org/repo@" + testHFFileRevision + "/dir\\weights.npz"},
		{"double quote", "org/repo@" + testHFFileRevision + "/wei\"ghts.npz"},
		{"dollar", "org/repo@" + testHFFileRevision + "/we$ights.npz"},
		{"backtick", "org/repo@" + testHFFileRevision + "/we`ights.npz"},
		{"space", "org/repo@" + testHFFileRevision + "/we ights.npz"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParseHFFileRef(tc.id); err == nil {
				t.Fatalf("ParseHFFileRef(%q) = nil error, want actionable rejection", tc.id)
			}
		})
	}
}

func TestParseAssetRef_HFFile(t *testing.T) {
	canonical := "hf-file:" + testHFFileRef(20, "91")
	asset, ok := ParseAssetRef(canonical)
	if !ok {
		t.Fatal("ParseAssetRef(hf-file ref) = false, want true")
	}
	if asset.Kind != AssetHFFile {
		t.Fatalf("Kind = %q, want %q", asset.Kind, AssetHFFile)
	}
	if asset.Ref() != canonical {
		t.Fatalf("Ref() = %q, want canonical round-trip %q", asset.Ref(), canonical)
	}
	// Uppercase hex input parses to the same canonical identity.
	upperAsset, okUpper := ParseAssetRef("hf-file:" + testHFFileRepo + "@" + strings.ToUpper(testHFFileRevision) + "/layer_20/width_16k/average_l0_91/params.npz")
	if !okUpper || upperAsset.ID != asset.ID {
		t.Fatalf("uppercase hex must canonicalize to the same asset identity: %+v ok=%v", upperAsset, okUpper)
	}

	// A malformed payload is still recognized as the hf-file kind — it must
	// never degrade into a local file path.
	malformed := ParseInputRef("hf-file:" + testHFFileRepo + "@main/weights.npz")
	if !malformed.IsAsset() {
		t.Fatal("malformed hf-file ref degraded to a file path; it must stay a recognized asset for validation")
	}
	if malformed.Asset.Kind != AssetHFFile {
		t.Fatalf("malformed payload Kind = %q, want %q", malformed.Asset.Kind, AssetHFFile)
	}
}

func TestValidateExplicitHFInputs_HFFile(t *testing.T) {
	if err := ValidateExplicitHFInputs([]string{"hf-file:" + testHFFileRef(31, "76")}, nil); err != nil {
		t.Fatalf("valid hf-file ref rejected: %v", err)
	}
	err := ValidateExplicitHFInputs([]string{"hf-file:" + testHFFileRepo + "@main/params.npz"}, nil)
	if err == nil {
		t.Fatal("malformed hf-file ref accepted at ingress")
	}
	// Whole-repo contracts remain legitimate and unchanged.
	if err := ValidateExplicitHFInputs([]string{"hf:" + testHFFileRepo, "hf-dataset:wikitext", "checkpoint:x"}, nil); err != nil {
		t.Fatalf("existing kinds must stay accepted: %v", err)
	}
}

// setupHFFileTestServer overrides the file-size URL template so requests hit
// the test server, mirroring setupHFTestServer.
func setupHFFileTestServer(t *testing.T, server *httptest.Server) {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	ClearHFModelSizeCache()
	origClient := hfHTTPClient
	hfHTTPClient = server.Client()
	t.Cleanup(func() { hfHTTPClient = origClient })
	origFileURL := fetchHFFileSizeURL
	fetchHFFileSizeURL = server.URL + "/api/models/%s/paths-info/%s"
	t.Cleanup(func() { fetchHFFileSizeURL = origFileURL })
}

func TestFetchHFFileSize(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if err := r.ParseForm(); err != nil {
			t.Error(err)
			http.Error(w, "invalid form", http.StatusBadRequest)
			return
		}
		if r.Method != http.MethodPost || r.URL.Path != "/api/models/"+testHFFileRepo+"/paths-info/"+testHFFileRevision ||
			r.Form.Get("paths") != "layer_9/width_16k/average_l0_88/params.npz" {
			t.Errorf("wrong pinned file request: %s %s %v", r.Method, r.URL.Path, r.Form)
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer test-token" {
			t.Error("metadata request lost HF authentication")
		}
		fmt.Fprintf(w, `[{"type":"file","path":"layer_9/width_16k/average_l0_88/params.npz","size":134,"lfs":{"size":%d}}]`, testHFFileSize)
	}))
	defer server.Close()
	setupHFFileTestServer(t, server)
	t.Setenv("HF_TOKEN", "test-token")

	ref, err := ParseHFFileRef(testHFFileRef(9, "88"))
	if err != nil {
		t.Fatal(err)
	}
	size, err := FetchHFFileSize(context.Background(), ref)
	if err != nil || size != testHFFileSize {
		t.Fatalf("file size = (%d, %v), want LFS payload size %d", size, err, testHFFileSize)
	}
	size2, err := FetchHFFileSize(context.Background(), ref)
	if err != nil || size2 != size || requests != 1 {
		t.Fatalf("cached file size = (%d, %v), requests=%d", size2, err, requests)
	}
}

func TestFetchHFFileSize_RevisionIsPartOfIdentity(t *testing.T) {
	other := strings.Repeat("a", 40)
	requested := map[string]int64{
		testHFFileRevision: testHFFileSize,
		other:              12345,
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for rev, size := range requested {
			if strings.HasSuffix(r.URL.Path, "/paths-info/"+rev) {
				fmt.Fprintf(w, `[{"type":"file","path":"layer_20/width_16k/average_l0_91/params.npz","size":%d}]`, size)
				return
			}
		}
		http.NotFound(w, r)
	}))
	defer server.Close()
	setupHFFileTestServer(t, server)

	pinned, _ := ParseHFFileRef(testHFFileRef(20, "91"))
	otherRef := HFFileRef{RepoID: testHFFileRepo, Revision: other, Path: "layer_20/width_16k/average_l0_91/params.npz"}

	s1, err := FetchHFFileSize(context.Background(), pinned)
	if err != nil {
		t.Fatalf("FetchHFFileSize(pinned): %v", err)
	}
	s2, err := FetchHFFileSize(context.Background(), otherRef)
	if err != nil {
		t.Fatalf("FetchHFFileSize(other revision): %v", err)
	}
	if s1 != testHFFileSize || s2 != 12345 {
		t.Fatalf("sizes = (%d, %d); distinct pinned revisions must not share a cache key", s1, s2)
	}
	// Reverse order confirms the keys stay distinct.
	if again, _ := FetchHFFileSize(context.Background(), pinned); again != testHFFileSize {
		t.Fatalf("pinned size changed to %d after fetching another revision", again)
	}
}

func TestFetchHFFileSize_Errors(t *testing.T) {
	cases := []struct {
		name    string
		status  int
		body    string
		wantErr error
	}{
		{"not found", http.StatusNotFound, `{"error":"Entry not found"}`, ErrHFFileNotFound},
		{"gated", http.StatusUnauthorized, "unauthorized", ErrHFAuthRequired},
		{"forbidden", http.StatusForbidden, "forbidden", ErrHFAuthRequired},
		{"directory", http.StatusOK, `[{"type":"directory","path":"params.npz","size":0}]`, ErrHFFileNotFound},
		{"missing size", http.StatusOK, `[{"type":"file","path":"params.npz"}]`, ErrHFFileSizeUnknown},
		{"negative size", http.StatusOK, `[{"type":"file","path":"params.npz","size":-1}]`, ErrHFFileSizeUnknown},
		{"missing lfs size", http.StatusOK, `[{"type":"file","path":"params.npz","size":134,"lfs":{}}]`, ErrHFFileSizeUnknown},
		{"absent path", http.StatusOK, `[]`, ErrHFFileNotFound},
		{"null response", http.StatusOK, `null`, ErrHFFileSizeUnknown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				w.Write([]byte(tc.body))
			}))
			defer server.Close()
			setupHFFileTestServer(t, server)

			_, err := FetchHFFileSize(context.Background(), HFFileRef{RepoID: testHFFileRepo, Revision: testHFFileRevision, Path: "params.npz"})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestFetchHFFileSize_KnownEmptyFileRemainsResolved(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `[{"type":"file","path":"empty.txt","size":0}]`)
	}))
	defer server.Close()
	setupHFFileTestServer(t, server)
	ref := HFFileRef{RepoID: testHFFileRepo, Revision: testHFFileRevision, Path: "empty.txt"}
	total, unresolved, err := ResolveInputSizes(t.Context(), []string{ref.Ref()}, nil)
	if err != nil || total != 0 || len(unresolved) != 0 {
		t.Fatalf("known empty file = (%d, %v, %v), want resolved zero bytes", total, unresolved, err)
	}
	ClearHFModelSizeCache()
	if size, known := LookupCachedHFFileSize(ref.ID()); !known || size != 0 {
		t.Fatalf("persistent empty-file size = (%d, %v), want known zero", size, known)
	}
}

func TestResolveInputSizes_HFFileSumsExactFiles(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
			http.Error(w, "invalid form", http.StatusBadRequest)
			return
		}
		fmt.Fprintf(w, `[{"type":"file","path":%q,"size":134,"lfs":{"size":%d}}]`, r.Form.Get("paths"), testHFFileSize)
	}))
	defer server.Close()
	setupHFFileTestServer(t, server)

	inputs := []string{
		"hf-file:" + testHFFileRef(9, "88"),
		"hf-file:" + testHFFileRef(20, "91"),
		"hf-file:" + testHFFileRef(31, "76"),
	}
	total, unresolved, err := ResolveInputSizes(context.Background(), inputs, nil)
	if err != nil {
		t.Fatalf("ResolveInputSizes: %v", err)
	}
	if len(unresolved) != 0 {
		t.Fatalf("unresolved = %v, want none", unresolved)
	}
	if want := 3 * testHFFileSize; total != want {
		t.Fatalf("total = %d, want the three pinned files summed (%d) before any floors", total, want)
	}
}

func TestResolveInputSizes_HFFilePartialFailureAndPhantom(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
			http.Error(w, "invalid form", http.StatusBadRequest)
			return
		}
		if strings.Contains(r.Form.Get("paths"), "average_l0_88") {
			fmt.Fprintf(w, `[{"type":"file","path":"layer_9/width_16k/average_l0_88/params.npz","size":%d}]`, testHFFileSize)
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()
	setupHFFileTestServer(t, server)

	inputs := []string{
		"hf-file:" + testHFFileRef(9, "88"),
		"hf-file:" + testHFFileRef(9, "89"),              // well-formed but missing on the Hub
		"hf-file:" + testHFFileRepo + "@main/params.npz", // phantom: never downloadable
	}
	total, unresolved, err := ResolveInputSizes(context.Background(), inputs, nil)
	if err == nil {
		t.Fatal("expected an error naming the failing refs")
	}
	if total != testHFFileSize {
		t.Fatalf("total = %d, want only the resolved file's bytes", total)
	}
	phantomUnresolved, missingUnresolved := false, false
	for _, u := range unresolved {
		switch {
		case strings.Contains(u, "@main/"):
			phantomUnresolved = true
		case strings.Contains(u, "average_l0_89"):
			missingUnresolved = true
		}
	}
	if phantomUnresolved {
		t.Fatalf("malformed hf-file ref must not receive the unknown-size fallback; unresolved = %v", unresolved)
	}
	if !missingUnresolved {
		t.Fatalf("well-formed ref that the Hub cannot size stays in unresolved for the conservative fallback: %v", unresolved)
	}
}

func TestEstimateAssetBytes_HFFile(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, `[{"type":"file","path":"layer_31/width_16k/average_l0_76/params.npz","size":%d}]`, testHFFileSize)
	}))
	defer server.Close()
	setupHFFileTestServer(t, server)

	asset, _ := ParseAssetRef("hf-file:" + testHFFileRef(31, "76"))
	got, err := estimateAssetBytes(asset)
	if err != nil {
		t.Fatalf("estimateAssetBytes: %v", err)
	}
	if got != testHFFileSize {
		t.Fatalf("estimate = %d, want %d", got, testHFFileSize)
	}
	malformed := DataAsset{Kind: AssetHFFile, ID: testHFFileRepo + "@main/x.npz"}
	if _, err := estimateAssetBytes(malformed); err == nil {
		t.Fatal("malformed hf-file ref must error, never estimate zero")
	}
}

func TestBuildHFFileDownloadCommand_TokenGoesToSecretEnv(t *testing.T) {
	t.Setenv("HF_TOKEN", "secret-token")
	ref, _ := ParseHFFileRef(testHFFileRef(9, "88"))
	cmd, _, err := buildHFFileDownloadCommand(ref)
	if err != nil {
		t.Fatalf("buildHFFileDownloadCommand: %v", err)
	}
	if strings.Contains(cmd, "secret-token") {
		t.Fatal("token leaked into the retained command text")
	}
}

func TestParseHFFilePresenceOutput(t *testing.T) {
	cases := []struct {
		line      string
		present   bool
		sizeBytes int64
		status    string
		path      string
		wantErr   bool
	}{
		{line: "PRESENT 469908696 /h/.cache/huggingface/hub/models--o--r/snapshots/" + testHFFileRevision + "/p.npz", present: true, sizeBytes: 469908696, status: "ok", path: "/h/.cache/huggingface/hub/models--o--r/snapshots/" + testHFFileRevision + "/p.npz"},
		{line: "ABSENT -", present: false, status: "absent"},
		{line: "PARTIAL -", present: false, status: "partial"},
		{line: "PRESENT 0 /cache with spaces/empty.txt", present: true, sizeBytes: 0, status: "ok", path: "/cache with spaces/empty.txt"},
		{line: "UNREADABLE -", present: false, status: "unreadable"},
		{line: "GARBAGE", wantErr: true},
		{line: "", wantErr: true},
		{line: "PRESENT -1 /cache/file", wantErr: true},
		{line: "PRESENT 7", wantErr: true},
	}
	for _, tc := range cases {
		got, err := parseHFFilePresenceOutput(tc.line + "\n")
		if tc.wantErr {
			if err == nil {
				t.Fatalf("parseHFFilePresenceOutput(%q) = %+v, want error", tc.line, got)
			}
			continue
		}
		if err != nil {
			t.Fatalf("parseHFFilePresenceOutput(%q): %v", tc.line, err)
		}
		if got.Present != tc.present || got.SizeBytes != tc.sizeBytes || got.Status != tc.status || got.Path != tc.path {
			t.Fatalf("parseHFFilePresenceOutput(%q) = %+v, want present=%v size=%d status=%s path=%s",
				tc.line, got, tc.present, tc.sizeBytes, tc.status, tc.path)
		}
	}
}

func useLocalHFFilePresence(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("Python 3 is required for HF cache verification")
	}
	original := hostCommandRunner
	t.Cleanup(func() { hostCommandRunner = original })
	hostCommandRunner = func(ctx context.Context, _ string, command string) (string, string, error) {
		if !strings.Contains(command, `python3 - "$_f"`) {
			return "", "", fmt.Errorf("unexpected non-presence transport command")
		}
		output, err := exec.CommandContext(ctx, "sh", "-c", command).CombinedOutput()
		if err != nil {
			return "", string(output), err
		}
		return string(output), "", nil
	}
}

func TestVerifyHFFileOnHost_CacheTransitions(t *testing.T) {
	cache := filepath.Join(t.TempDir(), "cache with spaces")
	t.Setenv("HF_HUB_CACHE", cache)
	useLocalHFFilePresence(t)
	ref, _ := ParseHFFileRef(testHFFileRef(20, "91"))
	file := filepath.Join(cache, ref.CacheRepoDirName(), filepath.FromSlash(ref.CacheSnapshotRelPath()))
	presence, err := VerifyHFFileOnHost(t.Context(), "host-alpha", ref)
	if err != nil || presence.Present || presence.Status != "absent" {
		t.Fatalf("missing file = (%+v, %v)", presence, err)
	}
	partial := filepath.Join(cache, ref.CacheRepoDirName(), "blobs", "payload.incomplete")
	for _, dir := range []string{filepath.Dir(file), filepath.Dir(partial)} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	content := []byte("pinned file payload")
	if err := os.WriteFile(partial, content, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(partial, file); err != nil {
		t.Fatal(err)
	}
	presence, err = VerifyHFFileOnHost(t.Context(), "host-alpha", ref)
	if err != nil || presence.Present || presence.Status != "partial" {
		t.Fatalf("incomplete blob = (%+v, %v)", presence, err)
	}
	complete := strings.TrimSuffix(partial, ".incomplete")
	if err := os.Rename(partial, complete); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(complete, file); err != nil {
		t.Fatal(err)
	}
	entry, err := DownloadAssetToHost(t.Context(), "host-alpha", ref.Asset(), "", testDetachedRunID)
	if err != nil || entry.SizeBytes != int64(len(content)) || entry.Path != file {
		t.Fatalf("complete cached file = (%+v, %v), want target bytes and exact path", entry, err)
	}
	empty := HFFileRef{RepoID: ref.RepoID, Revision: ref.Revision, Path: "empty.txt"}
	emptyPath := filepath.Join(cache, empty.CacheRepoDirName(), filepath.FromSlash(empty.CacheSnapshotRelPath()))
	if err := os.WriteFile(emptyPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	entry, err = DownloadAssetToHost(t.Context(), "host-alpha", empty.Asset(), "", testDetachedRunID)
	if err != nil || entry.SizeBytes != 0 || entry.Path != emptyPath {
		t.Fatalf("complete empty file = (%+v, %v)", entry, err)
	}
	unreachable := errors.New("transport unavailable")
	hostCommandRunner = func(context.Context, string, string) (string, string, error) {
		return "", "", unreachable
	}
	presence, err = VerifyHFFileOnHost(t.Context(), "host-alpha", ref)
	if !errors.Is(err, unreachable) || presence.Present {
		t.Fatalf("unobserved host = (%+v, %v), want transport error", presence, err)
	}
}

func TestDownloadAssetToHost_HFFile_RejectsUnverifiedCompletion(t *testing.T) {
	ref, _ := ParseHFFileRef(testHFFileRef(9, "88"))
	t.Setenv("HF_HUB_CACHE", t.TempDir())
	t.Setenv("HF_TOKEN", "fixture-token")
	useLocalHFFilePresence(t)
	localPresence := hostCommandRunner
	sizeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, `[{"type":"file","path":%q,"size":%d}]`, ref.Path, testHFFileSize)
	}))
	defer sizeServer.Close()
	setupHFFileTestServer(t, sizeServer)
	originalInterval := detachedPollInterval
	detachedPollInterval = time.Millisecond
	t.Cleanup(func() { detachedPollInterval = originalInterval })
	hostCommandRunner = func(ctx context.Context, host, command string) (string, string, error) {
		switch {
		case strings.Contains(command, `python3 - "$_f"`):
			return localPresence(ctx, host, command)
		case strings.Contains(command, "df -Pk"):
			return "999999999\n", "", nil
		case strings.Contains(command, "nohup") && strings.Contains(command, "cmd.sh"):
			return "OK\n", "", nil
		case strings.Contains(command, `if [ -f "$D/status" ]`):
			return "STATUS=0\n---STDERR---\n", "", nil
		default:
			return "", "", fmt.Errorf("unexpected transport command")
		}
	}
	if entry, err := DownloadAssetToHost(t.Context(), "host-alpha", ref.Asset(), "", testDetachedRunID); err == nil || entry.Path != "" {
		t.Fatalf("successful downloader without the pinned file = (%+v, %v), want refusal", entry, err)
	}
}

func TestStoreRoundTrip_HFFileKindIsDistinctFromWholeRepo(t *testing.T) {
	database := setupTestDB(t)
	ref, _ := ParseHFFileRef(testHFFileRef(9, "88"))
	entry := HostDataEntry{
		Host:      "host-alpha",
		Asset:     ref.Asset(),
		Path:      "/cache/" + ref.CacheRepoDirName() + "/snapshots/" + ref.Revision + "/" + ref.Path,
		SizeBytes: testHFFileSize,
		LastSeen:  time.Now(),
	}
	if err := RecordAsset(database, entry); err != nil {
		t.Fatalf("RecordAsset: %v", err)
	}

	// The exact-file ref resolves to its own row.
	hosts, err := FindAssetHosts(context.Background(), database, ref.Asset())
	if err != nil || len(hosts) != 1 || hosts[0].SizeBytes != testHFFileSize {
		t.Fatalf("FindAssetHosts(hf-file) = (%v, %v), want one exact row", hosts, err)
	}

	// A whole-repo row (or lookup) must not certify the file, and vice
	// versa: the kinds stay distinct in the inventory.
	broad := DataAsset{Kind: AssetHFModel, ID: testHFFileRepo}
	if hosts, err := FindAssetHosts(context.Background(), database, broad); err != nil || len(hosts) != 0 {
		t.Fatalf("hf-file rows leaked into the unrestricted hf: repo lookup: (%v, %v)", hosts, err)
	}
}

func TestFindAssetsNotUsedSince_MatchesHFFileInputs(t *testing.T) {
	database := setupTestDB(t)
	if _, err := database.Exec(`CREATE TABLE jobs (host TEXT, inputs TEXT, start_time INTEGER)`); err != nil {
		t.Fatal(err)
	}
	ref, _ := ParseHFFileRef(testHFFileRef(31, "76"))
	now := time.Now()
	if err := RecordAsset(database, HostDataEntry{Host: "host-alpha", Asset: ref.Asset(), Path: "/c/x", SizeBytes: testHFFileSize, LastSeen: now}); err != nil {
		t.Fatal(err)
	}
	_, err := database.Exec(`INSERT INTO jobs (host, inputs, start_time) VALUES ('host-alpha', ?, ?)`,
		`["hf-file:`+ref.ID()+`"]`, now.Add(-time.Hour).Unix())
	if err != nil {
		t.Fatal(err)
	}

	entries, err := FindAssetsNotUsedSince(database, "", now.Add(-24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Asset.Kind == AssetHFFile {
			t.Fatalf("recently used hf-file input surfaced as evictable: %+v", e.HostDataEntry)
		}
	}
	// With the job usage before the cutoff, the entry is a real candidate.
	entries, err = FindAssetsNotUsedSince(database, "", now.Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, e := range entries {
		if e.Asset.Kind == AssetHFFile && e.Asset.ID == ref.ID() {
			found = true
		}
	}
	if !found {
		t.Fatal("hf-file entry missing from eviction candidates")
	}
}

// ===========================================================================
// Whole-repository readiness must survive exact-file staging.
//
// These regressions execute the exact generated production Python the same
// way the detached and bootstrap/agent wrappers invoke it (python3 -c
// <hfFileDownloadPython> REPO FILENAME REVISION) against real fixture caches,
// and judge readiness with the real scan command. Only the external
// boundary is faked: a stub huggingface_hub package on PYTHONPATH stands in
// for the external library, mirroring hf_hub_download's blob/symlink cache
// layout without network. No Weft code is faked.
// ===========================================================================

// testEnvWith returns os.Environ() with the given KEY=VALUE entries replacing
// any inherited duplicates, so a host PYTHONPATH or HF_HUB_CACHE cannot leak
// across the stub boundary.
func testEnvWith(overrides ...string) []string {
	drop := make(map[string]bool, len(overrides))
	for _, kv := range overrides {
		drop[strings.SplitN(kv, "=", 2)[0]] = true
	}
	env := make([]string, 0, len(os.Environ())+len(overrides))
	for _, kv := range os.Environ() {
		if !drop[strings.SplitN(kv, "=", 2)[0]] {
			env = append(env, kv)
		}
	}
	return append(env, overrides...)
}

// writeStubHuggingfaceHub materializes a network-free stand-in for the
// external huggingface_hub library and returns the directory to put on
// PYTHONPATH. Its hf_hub_download mirrors the real client's cache layout —
// a content-addressed blob plus a snapshot symlink at the pinned revision —
// and returns that snapshot path, so byte-level cache assertions stay
// meaningful.
func writeStubHuggingfaceHub(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 is required to execute the generated staging helper")
	}
	pkg := filepath.Join(t.TempDir(), "huggingface_hub")
	if err := os.MkdirAll(pkg, 0o755); err != nil {
		t.Fatal(err)
	}
	constants := `import os


def _hub_cache():
    if os.environ.get("HF_HUB_CACHE"):
        return os.path.expanduser(os.environ["HF_HUB_CACHE"])
    if os.environ.get("HF_HOME"):
        return os.path.join(os.path.expanduser(os.environ["HF_HOME"]), "hub")
    return os.path.join(os.path.expanduser("~"), ".cache", "huggingface", "hub")


HF_HUB_CACHE = _hub_cache()
`
	download := `import hashlib
import os

from .constants import HF_HUB_CACHE


def hf_hub_download(repo_id=None, filename=None, revision=None, **kwargs):
    if not repo_id or not filename or not revision:
        raise ValueError("repo_id, filename and revision are required")
    repo_dir = os.path.join(HF_HUB_CACHE, "models--" + repo_id.replace("/", "--"))
    blob_dir = os.path.join(repo_dir, "blobs")
    snap_dir = os.path.join(repo_dir, "snapshots", revision)
    os.makedirs(blob_dir, exist_ok=True)
    os.makedirs(os.path.dirname(os.path.join(snap_dir, filename)), exist_ok=True)
    payload = ("stub-hub:%s@%s/%s\n" % (repo_id, revision, filename)).encode()
    blob = os.path.join(blob_dir, hashlib.sha256(payload).hexdigest())
    if not os.path.exists(blob):
        with open(blob, "wb") as handle:
            handle.write(payload)
    target = os.path.join(snap_dir, filename)
    if os.path.lexists(target):
        os.remove(target)
    os.symlink(blob, target)
    return target
`
	if err := os.WriteFile(filepath.Join(pkg, "constants.py"), []byte(constants), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pkg, "__init__.py"), []byte(download), 0o644); err != nil {
		t.Fatal(err)
	}
	return filepath.Dir(pkg)
}

// runHFFileStagingPython executes the exact generated staging Python with the
// wrapper's argv and offline toggles, and returns the staged snapshot path.
func runHFFileStagingPython(t *testing.T, stubHub string, ref HFFileRef) string {
	t.Helper()
	cmd := exec.Command("python3", "-c", hfFileDownloadPython, ref.RepoID, ref.Path, ref.Revision)
	cmd.Env = testEnvWith("PYTHONPATH="+stubHub, "HF_HUB_OFFLINE=0", "TRANSFORMERS_OFFLINE=0", "HF_DATASETS_OFFLINE=0")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("generated hf-file staging python failed: %v\n%s", err, out)
	}
	return strings.TrimSpace(string(out))
}

// seedWholeRepositorySnapshot materializes a whole-repository staged cache
// the way a successful hf download leaves it: content-addressed blobs,
// snapshot symlinks at one revision, and refs/main — with no file-only
// scope marker.
func seedWholeRepositorySnapshot(t *testing.T, hub, repoID, revision string, files map[string]string) string {
	t.Helper()
	repoDir := filepath.Join(hub, "models--"+strings.ReplaceAll(repoID, "/", "--"))
	snapDir := filepath.Join(repoDir, "snapshots", revision)
	if err := os.MkdirAll(filepath.Join(repoDir, "blobs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(snapDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(repoDir, "refs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "refs", "main"), []byte(revision+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for name, content := range files {
		blob := filepath.Join(repoDir, "blobs", revision+"-"+name)
		if err := os.WriteFile(blob, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(blob, filepath.Join(snapDir, name)); err != nil {
			t.Fatal(err)
		}
	}
	return repoDir
}

// runLocalHFCacheScan executes the real scan command against a local fixture
// cache and parses its results.
func runLocalHFCacheScan(t *testing.T, hub string) []hfScanResult {
	t.Helper()
	cmd := exec.Command("sh", "-c", hfCacheScanCommand())
	cmd.Env = testEnvWith("HF_HUB_CACHE=" + hub)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("HF cache scan failed: %v\n%s", err, out)
	}
	return parseHFCacheDetailedOutput(string(out))
}

// assertWholeRepoReadiness judges the fixture cache the way the host scan
// does: a file-only (or otherwise malformed) entry is dropped and never
// certifies whole-repository readiness; a ready cache is a status-"ok" entry.
func assertWholeRepoReadiness(t *testing.T, hub, repoID string, want bool) {
	t.Helper()
	results := runLocalHFCacheScan(t, hub)
	var got *hfScanResult
	for i := range results {
		if results[i].Asset.Kind == AssetHFModel && results[i].Asset.ID == repoID {
			got = &results[i]
		}
	}
	if !want {
		if got == nil {
			return // dropped by the scan: never whole-repository readiness
		}
		if hfScanPresenceOf(got.Status) != hfScanAbsent {
			t.Fatalf("file-only cache for %s certified whole-repository readiness (status %q)", repoID, got.Status)
		}
		return
	}
	if got == nil {
		t.Fatalf("whole-repository readiness lost for %s; scan = %+v", repoID, results)
	}
	if got.Status != "ok" || hfScanPresenceOf(got.Status) != hfScanPresent {
		t.Fatalf("whole-repository status = %q for %s, want a ready (ok) entry; scan = %+v", got.Status, repoID, results)
	}
}

// TestHFFileDownloadPython_PreservesWholeRepositoryReadiness executes the
// generated staging Python against a pre-existing ready full cache of a
// different cached revision. The pinned file must land at its snapshot path
// with exact bytes, the prior snapshot must stay intact, the file-only scope
// marker must not appear, and the real scan must keep certifying
// whole-repository readiness.
func TestHFFileDownloadPython_PreservesWholeRepositoryReadiness(t *testing.T) {
	const (
		repoID    = "org/selected"
		fullRev   = "1111111111111111111111111111111111111111"
		pinnedRev = "2222222222222222222222222222222222222222"
	)
	fullFiles := map[string]string{
		"config.json":       "{\n  \"model_type\": \"stub\"\n}\n",
		"model.safetensors": "whole-repo weights\n",
	}
	hub := t.TempDir()
	t.Setenv("HF_HUB_CACHE", hub)
	repoDir := seedWholeRepositorySnapshot(t, hub, repoID, fullRev, fullFiles)
	stubHub := writeStubHuggingfaceHub(t)

	// Baseline: the scan certifies the full cache before file staging.
	assertWholeRepoReadiness(t, hub, repoID, true)

	ref := HFFileRef{RepoID: repoID, Revision: pinnedRev, Path: "config.json"}
	staged := runHFFileStagingPython(t, stubHub, ref)
	wantPath := filepath.Join(hub, ref.CacheRepoDirName(), ref.CacheSnapshotRelPath())
	if staged != wantPath {
		t.Fatalf("staged path = %q, want the pinned snapshot path %q", staged, wantPath)
	}
	data, err := os.ReadFile(wantPath)
	if err != nil {
		t.Fatal(err)
	}
	if want := []byte("stub-hub:" + repoID + "@" + pinnedRev + "/config.json\n"); !bytes.Equal(data, want) {
		t.Fatalf("staged bytes = %q, want %q", data, want)
	}
	for name, content := range fullFiles {
		got, err := os.ReadFile(filepath.Join(repoDir, "snapshots", fullRev, name))
		if err != nil || string(got) != content {
			t.Fatalf("prior full-cache file %s = (%q, %v), want untouched %q", name, got, err, content)
		}
	}
	if _, err := os.Lstat(filepath.Join(repoDir, hfFileOnlyMarker)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("exact-file staging marked a ready full cache file-only: %v", err)
	}
	assertWholeRepoReadiness(t, hub, repoID, true)
}

// TestHFFileDownloadPython_FreshCacheStaysFileOnly stages into an empty
// cache: the fresh repo entry must carry the file-only scope marker — it is
// never whole-repository evidence — while the pinned file itself is
// verifiably present for the exact-file input.
func TestHFFileDownloadPython_FreshCacheStaysFileOnly(t *testing.T) {
	const repoID = "org/fresh"
	rev := strings.Repeat("3", 40)
	hub := t.TempDir()
	t.Setenv("HF_HUB_CACHE", hub)
	stubHub := writeStubHuggingfaceHub(t)

	ref := HFFileRef{RepoID: repoID, Revision: rev, Path: "adapter.safetensors"}
	staged := runHFFileStagingPython(t, stubHub, ref)
	wantPath := filepath.Join(hub, ref.CacheRepoDirName(), ref.CacheSnapshotRelPath())
	if staged != wantPath {
		t.Fatalf("staged path = %q, want the pinned snapshot path %q", staged, wantPath)
	}
	data, err := os.ReadFile(wantPath)
	if err != nil {
		t.Fatal(err)
	}
	if want := []byte("stub-hub:" + repoID + "@" + rev + "/adapter.safetensors\n"); !bytes.Equal(data, want) {
		t.Fatalf("staged bytes = %q, want %q", data, want)
	}
	if _, err := os.Lstat(filepath.Join(hub, ref.CacheRepoDirName(), hfFileOnlyMarker)); err != nil {
		t.Fatalf("fresh exact-file cache must carry the file-only scope marker: %v", err)
	}
	// The snapshot exists, but the marker keeps the repo out of
	// whole-repository readiness.
	assertWholeRepoReadiness(t, hub, repoID, false)
	// The pinned input itself is verifiably present on the cache.
	useLocalHFFilePresence(t)
	presence, err := VerifyHFFileOnHost(t.Context(), "host-alpha", ref)
	if err != nil || !presence.Present || presence.SizeBytes != int64(len(data)) || presence.Path != wantPath {
		t.Fatalf("pinned file presence = (%+v, %v), want the staged bytes at %q", presence, err, wantPath)
	}
}

// TestHFFileDownloadPython_PreservesExistingFileOnlyMarker stages a second
// pinned file into a cache that earlier exact-file staging created. The
// existing marker must survive untouched — snapshots/ alone never upgrades a
// file-only cache to whole-repository readiness.
func TestHFFileDownloadPython_PreservesExistingFileOnlyMarker(t *testing.T) {
	const repoID = "org/fileonly"
	firstRev := strings.Repeat("4", 40)
	secondRev := strings.Repeat("5", 40)
	hub := t.TempDir()
	t.Setenv("HF_HUB_CACHE", hub)
	stubHub := writeStubHuggingfaceHub(t)
	repoDir := filepath.Join(hub, "models--"+strings.ReplaceAll(repoID, "/", "--"))

	first := HFFileRef{RepoID: repoID, Revision: firstRev, Path: "config.json"}
	runHFFileStagingPython(t, stubHub, first) // fresh cache: marker created
	marker := filepath.Join(repoDir, hfFileOnlyMarker)
	if _, err := os.Lstat(marker); err != nil {
		t.Fatalf("marker missing after the first exact-file staging: %v", err)
	}

	second := HFFileRef{RepoID: repoID, Revision: secondRev, Path: "tokenizer.json"}
	runHFFileStagingPython(t, stubHub, second)
	info, err := os.Stat(marker)
	if err != nil {
		t.Fatalf("existing file-only marker was removed by exact-file staging: %v", err)
	}
	if info.Size() != 0 {
		t.Fatalf("existing file-only marker changed size to %d", info.Size())
	}
	// Both pinned files are present; the repo still is not whole-repository ready.
	for _, ref := range []HFFileRef{first, second} {
		if _, err := os.ReadFile(filepath.Join(hub, ref.CacheRepoDirName(), ref.CacheSnapshotRelPath())); err != nil {
			t.Fatalf("pinned file %s missing after the second staging: %v", ref.Path, err)
		}
	}
	assertWholeRepoReadiness(t, hub, repoID, false)
}

func TestHFFileStagingWithExternallyManagedPython(t *testing.T) {
	realPython, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is required for the external SDK fixture")
	}
	// Resolve manager shims before putting the fixture's python3 first on PATH.
	// Otherwise the shim can select that fixture again instead of Python.
	probeCtx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	resolved, err := exec.CommandContext(probeCtx, realPython, "-I", "-c", "import sys; print(sys.executable)").Output()
	if err != nil {
		t.Fatalf("resolve external SDK fixture interpreter: %v", err)
	}
	realPython = strings.TrimSpace(string(resolved))
	if !filepath.IsAbs(realPython) {
		t.Fatalf("external SDK fixture interpreter is not absolute: %q", realPython)
	}
	stubHub := writeStubHuggingfaceHub(t)
	const revision = "2222222222222222222222222222222222222222"
	ref := HFFileRef{RepoID: "org/selected", Revision: revision, Path: "config.json"}
	for _, producer := range []string{"shared", "detached"} {
		t.Run(producer, func(t *testing.T) {
			dir := t.TempDir()
			bin, hub := filepath.Join(dir, "bin"), filepath.Join(dir, "hub")
			if err := os.MkdirAll(bin, 0o755); err != nil {
				t.Fatal(err)
			}
			pythonShim := `#!/bin/sh
if [ "$1" = "-c" ] && [ "$2" = "import huggingface_hub" ]; then exit 1; fi
if [ "$1" = "-m" ] && [ "$2" = pip ]; then
  echo 'error: externally-managed-environment' >&2
  exit 1
fi
exec "$WEFT_TEST_HF_REAL_PYTHON" "$@"
`
			uvShim := `#!/bin/sh
while [ "$#" -gt 0 ]; do
  case "$1" in
    run|--no-config|--no-project) shift ;;
    --with|--python) shift 2 ;;
    python3) shift; exec "$WEFT_TEST_HF_REAL_PYTHON" "$@" ;;
    *) echo "unsupported fixture uv invocation" >&2; exit 64 ;;
  esac
done
exit 64
`
			for name, script := range map[string]string{"python3": pythonShim, "uv": uvShim} {
				if err := os.WriteFile(filepath.Join(bin, name), []byte(script), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			t.Setenv("HOME", dir)
			t.Setenv("HF_TOKEN", "")
			t.Setenv("HF_HUB_CACHE", hub)
			command := HFFileDownloadShellFunc() + "\nhf_file_download " +
				ShellQuoteSingle(ref.RepoID) + " " + ShellQuoteSingle(ref.Path) + " " + ShellQuoteSingle(ref.Revision)
			if producer == "detached" {
				command, _, err = buildHFFileDownloadCommand(ref)
				if err != nil {
					t.Fatal(err)
				}
			}
			cmd := exec.CommandContext(t.Context(), "bash", "-c", command)
			cmd.Env = testEnvWith(
				"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
				"PYTHONPATH="+stubHub,
				"WEFT_TEST_HF_REAL_PYTHON="+realPython,
			)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("exact-file staging on externally managed Python: %v\n%s", err, out)
			}
			path := filepath.Join(hub, ref.CacheRepoDirName(), ref.CacheSnapshotRelPath())
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if want := "stub-hub:" + ref.RepoID + "@" + revision + "/" + ref.Path + "\n"; string(data) != want {
				t.Fatalf("staged bytes = %q, want %q", data, want)
			}
			assertWholeRepoReadiness(t, hub, ref.RepoID, false)
		})
	}
}
