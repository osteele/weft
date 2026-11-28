package agentdeploy

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestEnsureBuilt_CacheHit(t *testing.T) {
	newBundleTestEnv(t)
	version := "test-cache-hit-" + t.Name()
	path := CachePath(version, "linux", "amd64")

	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("fake-binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(filepath.Dir(filepath.Dir(path))) })

	got, err := EnsureBuilt(version, "linux", "amd64")
	if err != nil {
		t.Fatalf("EnsureBuilt: %v", err)
	}
	if got != path {
		t.Errorf("got %s, want %s", got, path)
	}
}

func TestEnsureBuiltWithProgress_CacheHitReportsLocalCache(t *testing.T) {
	newBundleTestEnv(t)
	version := "test-progress-cache-hit-" + t.Name()
	path := CachePath(version, "linux", "amd64")

	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("fake-binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(filepath.Dir(filepath.Dir(path))) })

	var phases []string
	got, err := EnsureBuiltWithProgress(version, "linux", "amd64", nil, func(phase string) {
		phases = append(phases, phase)
	})
	if err != nil {
		t.Fatalf("EnsureBuiltWithProgress: %v", err)
	}
	if got != path {
		t.Errorf("got %s, want %s", got, path)
	}
	want := []string{"checking local agent cache", "using local agent cache"}
	if strings.Join(phases, "|") != strings.Join(want, "|") {
		t.Fatalf("phases = %v, want %v", phases, want)
	}
}

func TestEnsureBuildVersionMatchesInstalledIdentityRejectsDifferentSource(t *testing.T) {
	err := ensureBuildVersionMatchesInstalledIdentity(
		"installed123",
		"linux",
		"arm64",
		func() (string, error) { return "installed123", nil },
		func() (string, error) { return "source456", nil },
	)
	if !errors.Is(err, errAgentIdentityMismatch) {
		t.Fatalf("error = %v, want errAgentIdentityMismatch", err)
	}
	if errors.Is(err, ErrAgentNotAvailable) {
		t.Fatalf("identity mismatch must not trigger native fallback: %v", err)
	}
	if !strings.Contains(err.Error(), "cannot label a linux/arm64 build") ||
		!strings.Contains(err.Error(), "source checkout has agent version source456") ||
		!strings.Contains(err.Error(), "--from-source --record-installed-identity") {
		t.Fatalf("error = %v", err)
	}
}

func TestEnsureBuilt_CacheHit_SkipsExtract(t *testing.T) {
	newBundleTestEnv(t)
	version := "test-skip-extract-" + t.Name()
	path := CachePath(version, "linux", "amd64")

	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	content := []byte("sentinel-value")
	if err := os.WriteFile(path, content, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(filepath.Dir(filepath.Dir(path))) })

	got, err := EnsureBuilt(version, "linux", "amd64")
	if err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(got)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "sentinel-value" {
		t.Error("cache hit should return existing file without extracting")
	}
}

func TestEnsureBuilt_ConcurrentCalls_SingleExtraction(t *testing.T) {
	fixture := foreignAgentFixture(t)
	newBundleTestEnv(t)
	var extractCalls int32
	cleanup := SetExtractFunc(func(version, goos, goarch, outputPath string) error {
		atomic.AddInt32(&extractCalls, 1)
		// Keep extraction slow enough to force concurrent overlap.
		time.Sleep(120 * time.Millisecond)
		return os.WriteFile(outputPath, fixture, 0o755)
	})
	defer cleanup()

	version := "test-concurrent-build-" + t.Name()
	path := CachePath(version, foreignFixtureGOOS, foreignFixtureGOARCH)

	const workers = 6
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	results := make(chan string, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := EnsureBuilt(version, foreignFixtureGOOS, foreignFixtureGOARCH)
			if err != nil {
				errs <- err
				return
			}
			results <- got
		}()
	}
	wg.Wait()
	close(errs)
	close(results)

	for err := range errs {
		if err != nil {
			t.Fatalf("EnsureBuilt concurrent call failed: %v", err)
		}
	}
	for got := range results {
		if got != path {
			t.Fatalf("result path = %q, want %q", got, path)
		}
	}
	if calls := atomic.LoadInt32(&extractCalls); calls != 1 {
		t.Fatalf("extract called %d times, want 1", calls)
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, fixture) {
		t.Fatalf("published agent differs from the single extraction: err=%v", err)
	}
}

func TestEnsureBuilt_ExtractFromFilesystem(t *testing.T) {
	fixture := foreignAgentFixture(t)
	newBundleTestEnv(t)
	originalRepoRoot := buildRepoRootFunc
	t.Cleanup(func() {
		buildRepoRootFunc = originalRepoRoot
	})

	root := t.TempDir()
	binDir := filepath.Join(root, "internal", "agentdeploy", "binaries")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}

	version := "test-filesystem-extract-" + t.Name()
	if err := os.WriteFile(filepath.Join(binDir, "VERSION"), []byte(version+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	bundledName := "weft-agent-" + foreignFixtureGOOS + "-" + foreignFixtureGOARCH
	if err := os.WriteFile(filepath.Join(binDir, bundledName), fixture, 0o755); err != nil {
		t.Fatal(err)
	}

	buildRepoRootFunc = func() (string, error) {
		return root, nil
	}

	got, err := EnsureBuilt(version, foreignFixtureGOOS, foreignFixtureGOARCH)
	if err != nil {
		t.Fatalf("EnsureBuilt: %v", err)
	}

	info, err := os.Stat(got)
	if err != nil {
		t.Fatalf("stat extracted binary: %v", err)
	}
	if info.Mode()&0o111 == 0 {
		t.Error("extracted binary is not executable")
	}
	if data, err := os.ReadFile(got); err != nil || !bytes.Equal(data, fixture) {
		t.Fatalf("published agent differs from the bundled binary: err=%v", err)
	}
}

func TestLocalAgentVersion_HashFormatAndStability(t *testing.T) {
	version1, err := LocalAgentVersionForTarget("linux", "amd64")
	if err != nil {
		t.Fatalf("LocalAgentVersion: %v", err)
	}
	version2, err := LocalAgentVersionForTarget("linux", "amd64")
	if err != nil {
		t.Fatalf("LocalAgentVersion second call: %v", err)
	}
	if version1 != version2 {
		t.Fatalf("LocalAgentVersion changed between calls: %q != %q", version1, version2)
	}
	if !regexp.MustCompile(`^[0-9a-f]{12}$`).MatchString(version1) {
		t.Fatalf("LocalAgentVersion = %q, want 12 lowercase hex chars", version1)
	}
}

func TestAgentVersionKindOf(t *testing.T) {
	for _, tc := range []struct {
		version string
		want    AgentVersionKind
	}{
		{version: "", want: AgentVersionAbsent},
		{version: "   ", want: AgentVersionAbsent},
		{version: "ebcd26823c30", want: AgentVersionSourceHash},
		{version: "vcs-78ce3e6cd135", want: AgentVersionRevisionFallback},
	} {
		if got := AgentVersionKindOf(tc.version); got != tc.want {
			t.Fatalf("AgentVersionKindOf(%q) = %v, want %v", tc.version, got, tc.want)
		}
	}
}

// The identities are compared across processes with different environments.
// One that cannot run `go list` names a revision instead of hashing the source,
// and that identity disagrees with the source hash of the same tree. Treating
// the disagreement as staleness overwrote a verified deployment on studio and
// re-execed its runner, so a fallback must decide nothing.
func TestDecideAgentDeployRefusesToJudgeSourceBuildFromRevisionIdentity(t *testing.T) {
	for _, tc := range []struct {
		name          string
		local, remote string
		want          agentDeployDecision
	}{
		{name: "identical source hashes", local: "ebcd26823c30", remote: "ebcd26823c30", want: agentDeployUpToDate},
		{name: "identical revisions", local: "vcs-78ce3e6cd135", remote: "vcs-78ce3e6cd135", want: agentDeployUpToDate},
		{name: "source hash supersedes revision", local: "ebcd26823c30", remote: "vcs-78ce3e6cd135", want: agentDeployProceed},
		{name: "revision cannot judge source hash", local: "vcs-78ce3e6cd135", remote: "ebcd26823c30", want: agentDeployIndeterminate},
		{name: "differing source hashes", local: "ebcd26823c30", remote: "fa0161f3224d", want: agentDeployProceed},
		{name: "differing revisions", local: "vcs-78ce3e6cd135", remote: "vcs-0008db9dc5f2", want: agentDeployProceed},
		{name: "nothing installed", local: "vcs-78ce3e6cd135", remote: "", want: agentDeployProceed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := decideAgentDeploy(tc.local, tc.remote); got != tc.want {
				t.Fatalf("decideAgentDeploy(%q, %q) = %v, want %v", tc.local, tc.remote, got, tc.want)
			}
		})
	}
}

// The marking has to survive the real fallback path: a repo root where the
// source hash cannot be computed must yield an identity that later comparisons
// can recognize as a revision.
func TestAgentVersionFromRepoRootMarksRevisionFallback(t *testing.T) {
	repoRoot := t.TempDir()
	for _, args := range [][]string{
		{"init"},
		{"-c", "user.email=test@example.com", "-c", "user.name=test", "commit", "--allow-empty", "-m", "empty"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = repoRoot
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Skipf("git unavailable for revision-fallback coverage: %v\n%s", err, out)
		}
	}

	version, err := agentVersionFromRepoRoot(repoRoot)
	if err != nil {
		t.Fatalf("agentVersionFromRepoRoot: %v", err)
	}
	if AgentVersionKindOf(version) != AgentVersionRevisionFallback {
		t.Fatalf("fallback identity %q is indistinguishable from a source hash", version)
	}
}

func TestResolveLocalAgentVersionPrefersInstalledSidecarOutsideRepo(t *testing.T) {
	repoRoot, err := RepoRoot()
	if err != nil {
		t.Fatalf("RepoRoot: %v", err)
	}
	executable := writeTestExecutable(t, "binary")
	path := installedAgentIdentityPathForExecutable(executable)
	const version = "installed123"
	if err := recordInstalledAgentIdentityAt(path, executable, version, []string{"darwin-arm64", "linux-amd64"}, time.Unix(1_700_000_000, 0)); err != nil {
		t.Fatalf("recordInstalledAgentIdentityAt: %v", err)
	}

	for _, target := range []string{"darwin-arm64", "linux-amd64"} {
		t.Run(target, func(t *testing.T) {
			got, err := resolveLocalAgentVersionForTarget(repoRoot, nil, executable, nil, target)
			if err != nil {
				t.Fatalf("installedAgentVersionFallbackForTarget: %v", err)
			}
			if got != version {
				t.Fatalf("version = %q, want installed identity %q", got, version)
			}
		})
	}

	if _, err := installedAgentVersionFallbackForTarget(
		errors.New("weft source tree not found"), executable, nil, "linux-arm64",
	); err == nil || !strings.Contains(err.Error(), "no prepared target linux-arm64") {
		t.Fatalf("unprepared target error = %v, want fail-closed refusal", err)
	}
}

func TestResolveLocalAgentVersionUsesSourceForUnpreparedTarget(t *testing.T) {
	repoRoot, err := RepoRoot()
	if err != nil {
		t.Fatalf("RepoRoot: %v", err)
	}
	want, err := agentVersionFromRepoRoot(repoRoot)
	if err != nil {
		t.Fatalf("agentVersionFromRepoRoot: %v", err)
	}
	executable := writeTestExecutable(t, "binary")
	path := installedAgentIdentityPathForExecutable(executable)
	if err := recordInstalledAgentIdentityAt(path, executable, "installed123", []string{"linux-amd64"}, time.Unix(1_700_000_000, 0)); err != nil {
		t.Fatalf("recordInstalledAgentIdentityAt: %v", err)
	}

	got, err := resolveLocalAgentVersionForTarget(repoRoot, nil, executable, nil, "linux-arm64")
	if err != nil {
		t.Fatalf("resolveLocalAgentVersionForTarget: %v", err)
	}
	if got != want {
		t.Fatalf("version = %q, want source version %q", got, want)
	}
}

func TestInstalledAgentVersionFallbackReadsVersionedSidecar(t *testing.T) {
	executable := writeTestExecutable(t, "binary")
	path := installedAgentIdentityPathForExecutable(executable)
	const version = "abc123def456"
	if err := recordInstalledAgentIdentityAt(path, executable, version, []string{"linux-amd64"}, time.Unix(1_700_000_000, 0)); err != nil {
		t.Fatalf("recordInstalledAgentIdentityAt: %v", err)
	}

	got, err := installedAgentVersionFallbackForTarget(
		errors.New("weft source tree not found"),
		executable,
		nil,
		"linux-amd64",
	)
	if err != nil {
		t.Fatalf("installedAgentVersionFallback: %v", err)
	}
	if got != version {
		t.Fatalf("version = %q, want %q", got, version)
	}
}

func TestInstalledAgentIdentityIgnoresStaleAliasRecord(t *testing.T) {
	executable := writeTestExecutable(t, "unchanged CLI")
	targets := []string{"linux-amd64"}
	if err := RecordPreparedIdentityForExecutable(executable, PreparedAgentIdentity{Version: "current-agent", Targets: targets}); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(t.TempDir(), "weft")
	if err := os.Symlink(executable, alias); err != nil {
		t.Fatal(err)
	}
	if err := recordInstalledAgentIdentityAt(installedAgentIdentityPathForExecutable(alias), alias, "old-agent", targets, time.Now()); err != nil {
		t.Fatal(err)
	}
	got, err := resolveLocalAgentVersionForTarget("", errors.New("source checkout unavailable"), alias, nil, "linux-amd64")
	if err != nil || got != "current-agent" {
		t.Fatalf("alias selected a stale agent outside a source checkout: version=%q, error=%v", got, err)
	}
	if err := RecordPreparedIdentityForExecutable(alias, PreparedAgentIdentity{Version: "next-agent", Targets: targets}); err != nil {
		t.Fatal(err)
	}
	bodyIdentity, err := PreparedIdentityForExecutable(executable)
	if err != nil || bodyIdentity.Version != "next-agent" {
		t.Fatalf("preparation through an alias did not bind the executable: %+v, %v", bodyIdentity, err)
	}
}

func TestInstalledAgentVersionFallbackRejectsUnknownManifestSchema(t *testing.T) {
	executable := writeTestExecutable(t, "binary")
	path := installedAgentIdentityPathForExecutable(executable)
	if err := os.WriteFile(path, []byte(`{"schema_version":4,"agent_version":"abc123def456","recorded_at":1700000000}`), 0o644); err != nil {
		t.Fatal(err)
	}

	_, err := installedAgentVersionFallbackForTarget(
		errors.New("weft source tree not found"),
		executable,
		nil,
		"linux-amd64",
	)
	if err == nil || !strings.Contains(err.Error(), "unsupported installed agent identity schema 4") {
		t.Fatalf("error = %v", err)
	}
}

func TestInstalledAgentVersionFallbackPreservesSourceAndManifestErrors(t *testing.T) {
	rootErr := errors.New("weft source tree not found")
	executable := filepath.Join(t.TempDir(), "weft")
	_, err := installedAgentVersionFallbackForTarget(rootErr, executable, nil, "linux-amd64")
	if err == nil || !strings.Contains(err.Error(), rootErr.Error()) || !strings.Contains(err.Error(), "installed agent identity unavailable") {
		t.Fatalf("error = %v", err)
	}
}

func TestInstalledAgentIdentityRejectsReplacedExecutable(t *testing.T) {
	executable := writeTestExecutable(t, "binary")
	path := installedAgentIdentityPathForExecutable(executable)
	if err := recordInstalledAgentIdentityAt(path, executable, "abc123def456", []string{"linux-amd64"}, time.Unix(1_700_000_000, 0)); err != nil {
		t.Fatalf("recordInstalledAgentIdentityAt: %v", err)
	}
	if err := os.WriteFile(executable, []byte("replacement binary"), 0o755); err != nil {
		t.Fatal(err)
	}

	_, err := readInstalledAgentIdentity(path, executable)
	if err == nil || !strings.Contains(err.Error(), "belongs to a different executable") {
		t.Fatalf("error = %v", err)
	}
}

func TestResolveLocalAgentVersionFallsBackFromStaleSidecar(t *testing.T) {
	repoRoot, err := RepoRoot()
	if err != nil {
		t.Fatalf("RepoRoot: %v", err)
	}
	want, err := agentVersionFromRepoRoot(repoRoot)
	if err != nil {
		t.Fatalf("agentVersionFromRepoRoot: %v", err)
	}
	executable := writeTestExecutable(t, "binary")
	path := installedAgentIdentityPathForExecutable(executable)
	if err := recordInstalledAgentIdentityAt(path, executable, "stale123", []string{"linux-amd64"}, time.Unix(1_700_000_000, 0)); err != nil {
		t.Fatalf("recordInstalledAgentIdentityAt: %v", err)
	}
	if err := os.WriteFile(executable, []byte("replacement binary"), 0o755); err != nil {
		t.Fatal(err)
	}

	got, err := resolveLocalAgentVersionForTarget(repoRoot, nil, executable, nil, "linux-amd64")
	if err != nil {
		t.Fatalf("resolveLocalAgentVersionForTarget: %v", err)
	}
	if got != want {
		t.Fatalf("version = %q, want source version %q", got, want)
	}
}

func writeTestExecutable(t *testing.T, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "weft")
	if err := os.WriteFile(path, []byte(contents), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestHashVersionFromFiles_DeterministicOrdering(t *testing.T) {
	root := t.TempDir()
	a := filepath.Join(root, "a.txt")
	b := filepath.Join(root, "b.txt")
	if err := os.WriteFile(a, []byte("alpha"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(b, []byte("beta"), 0o644); err != nil {
		t.Fatal(err)
	}

	h1, err := hashVersionFromFiles(root, []string{a, b})
	if err != nil {
		t.Fatalf("hashVersionFromFiles: %v", err)
	}
	h2, err := hashVersionFromFiles(root, []string{b, a})
	if err != nil {
		t.Fatalf("hashVersionFromFiles reversed: %v", err)
	}
	if h1 != h2 {
		t.Fatalf("hash should be deterministic across file order, got %q and %q", h1, h2)
	}
}

func TestHashVersionFromFiles_ChangesWithContent(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "agent.go")
	if err := os.WriteFile(file, []byte("v1"), 0o644); err != nil {
		t.Fatal(err)
	}
	h1, err := hashVersionFromFiles(root, []string{file})
	if err != nil {
		t.Fatalf("hashVersionFromFiles initial: %v", err)
	}
	if err := os.WriteFile(file, []byte("v2"), 0o644); err != nil {
		t.Fatal(err)
	}
	h2, err := hashVersionFromFiles(root, []string{file})
	if err != nil {
		t.Fatalf("hashVersionFromFiles updated: %v", err)
	}
	if h1 == h2 {
		t.Fatalf("hash should change when file content changes: %q", h1)
	}
}

func TestHashVersionFromFiles_ChangesWithPath(t *testing.T) {
	root := t.TempDir()
	a := filepath.Join(root, "a", "same.txt")
	b := filepath.Join(root, "b", "same.txt")
	if err := os.MkdirAll(filepath.Dir(a), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(b), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(a, []byte("identical"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(b, []byte("identical"), 0o644); err != nil {
		t.Fatal(err)
	}

	h1, err := hashVersionFromFiles(root, []string{a})
	if err != nil {
		t.Fatalf("hashVersionFromFiles for a: %v", err)
	}
	h2, err := hashVersionFromFiles(root, []string{b})
	if err != nil {
		t.Fatalf("hashVersionFromFiles for b: %v", err)
	}
	if h1 == h2 {
		t.Fatalf("hash should include relative path; got equal hash %q", h1)
	}
}

func TestParseAgentVersionOutput(t *testing.T) {
	tests := []struct {
		name   string
		output string
		want   string
	}{
		{"normal version", "weft-agent abc123def456", "abc123def456"},
		{"dev version", "weft-agent dev", "dev"},
		{"empty output", "", ""},
		{"no agent installed", " ", ""},
		{"wrong binary name", "other-agent v1.0", ""},
		{"only binary name", "weft-agent", ""},
		{"extra whitespace", "  weft-agent  abc123  ", "abc123"},
		{"with trailing newline", "weft-agent abc123\n", "abc123"},
		{"extra fields", "weft-agent abc123 extra stuff", "abc123"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := parseAgentVersionOutput(tt.output)
			if got != tt.want {
				t.Errorf("parseAgentVersionOutput(%q) = %q, want %q", tt.output, got, tt.want)
			}
		})
	}
}
