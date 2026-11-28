package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/runner"
)

func TestStageCloudNeedGroupUsesBoundedConcurrencyAndReportsObjectFailure(t *testing.T) {
	var active, maximum atomic.Int32
	previous := copyCloudNeedFromR2Func
	t.Cleanup(func() { copyCloudNeedFromR2Func = previous })
	copyCloudNeedFromR2Func = func(ctx context.Context, _, key, destination string) error {
		if key == "bad-object" {
			return fmt.Errorf("%s unavailable", key)
		}
		n := active.Add(1)
		defer active.Add(-1)
		for old := maximum.Load(); n > old && !maximum.CompareAndSwap(old, n); old = maximum.Load() {
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
		return os.WriteFile(destination, []byte(key), 0o644)
	}

	needs := make([]cloud.CloudNeed, 12)
	for i := range needs {
		needs[i] = cloud.CloudNeed{Spec: fmt.Sprintf("directory:file-%02d", i), Path: fmt.Sprintf("data/root/file-%02d", i), R2Key: fmt.Sprintf("object-%02d", i)}
	}
	needs[4].R2Key = "bad-object"
	group := cloudNeedGroup{root: "data/root", dir: true, needs: needs}
	err := stageCloudNeedGroup(context.Background(), "bucket", 778, t.TempDir(), group)
	if err == nil || !strings.Contains(err.Error(), "bad-object") {
		t.Fatalf("stageCloudNeedGroup error = %v, want bad-object failure", err)
	}
	if got := maximum.Load(); got < 2 {
		t.Fatalf("maximum concurrent transfers = %d, want more than one", got)
	}
	if got := maximum.Load(); got > 8 {
		t.Fatalf("maximum concurrent transfers = %d, want bound 8", got)
	}
}

func assertNoSatisfiedMarkers(t *testing.T, homeDir string) {
	t.Helper()
	logDir := filepath.Join(homeDir, ".cache", "weft", "logs")
	entries, err := os.ReadDir(logDir)
	if os.IsNotExist(err) {
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.Contains(entry.Name(), "satisfied") {
			t.Fatalf("staging wrote host-level satisfied marker %s; staged R2 bytes are the only delivery", entry.Name())
		}
	}
}

func TestStageCloudNeeds_Success(t *testing.T) {
	workDir := t.TempDir()
	homeDir := filepath.Join(workDir, ".home")
	t.Setenv("HOME", homeDir)
	needs := []cloud.CloudNeed{{
		Spec:  "output/model.pt:41",
		Path:  "output/model.pt",
		R2Key: "jobs/41/runs/2/artifacts/files/output/model.pt",
	}}

	prev := copyCloudNeedFromR2Func
	t.Cleanup(func() { copyCloudNeedFromR2Func = prev })
	copyCloudNeedFromR2Func = func(_ context.Context, bucket, r2Key, targetPath string) error {
		if bucket != "bucket" {
			t.Fatalf("bucket = %q, want bucket", bucket)
		}
		if r2Key != needs[0].R2Key {
			t.Fatalf("r2Key = %q, want %q", r2Key, needs[0].R2Key)
		}
		return os.WriteFile(targetPath, []byte("ok"), 0o644)
	}

	if err := stageCloudNeeds(context.Background(), "bucket", 123, workDir, needs); err != nil {
		t.Fatalf("stageCloudNeeds: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(workDir, "output", "model.pt"))
	if err != nil {
		t.Fatalf("read staged file: %v", err)
	}
	if string(data) != "ok" {
		t.Fatalf("staged content = %q, want ok", string(data))
	}
	assertNoSatisfiedMarkers(t, homeDir)
}

func TestStageCloudNeeds_NamedAssetWritesNoHostMarker(t *testing.T) {
	workDir := t.TempDir()
	homeDir := filepath.Join(workDir, ".home")
	t.Setenv("HOME", homeDir)
	needs := []cloud.CloudNeed{{
		Spec:  "asset:trace-v1",
		Path:  "data/trace.jsonl",
		R2Key: "assets/sha256/abc",
	}}

	prev := copyCloudNeedFromR2Func
	t.Cleanup(func() { copyCloudNeedFromR2Func = prev })
	copyCloudNeedFromR2Func = func(_ context.Context, _, _, targetPath string) error {
		return os.WriteFile(targetPath, []byte("ok"), 0o644)
	}

	if err := stageCloudNeeds(context.Background(), "bucket", 123, workDir, needs); err != nil {
		t.Fatalf("stageCloudNeeds: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(workDir, "data", "trace.jsonl")); err != nil || string(got) != "ok" {
		t.Fatalf("staged asset = %q, %v", got, err)
	}
	assertNoSatisfiedMarkers(t, homeDir)
}

// Content-addressed assets are verified against the digest their key
// commits to before they are published; a mismatch never reaches the
// runtime directory.
func TestStageCloudNeeds_VerifiesContentAddressedAssets(t *testing.T) {
	good := []byte("published asset bytes\n")
	sum := sha256.Sum256(good)
	key := fmt.Sprintf("assets/%x", sum)
	for _, tc := range []struct {
		name    string
		payload []byte
		wantErr bool
	}{
		{name: "matching digest", payload: good},
		{name: "corrupted transfer", payload: []byte("tampered bytes\n"), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workDir := t.TempDir()
			prev := copyCloudNeedFromR2Func
			t.Cleanup(func() { copyCloudNeedFromR2Func = prev })
			copyCloudNeedFromR2Func = func(_ context.Context, _, _, target string) error {
				return os.WriteFile(target, tc.payload, 0o644)
			}
			err := stageCloudNeeds(context.Background(), "bucket", 123, workDir, []cloud.CloudNeed{{Spec: "asset:weights", Path: "data/weights.bin", R2Key: key}})
			destination := filepath.Join(workDir, "data", "weights.bin")
			if tc.wantErr {
				if err == nil {
					t.Fatal("digest mismatch accepted")
				}
				if _, statErr := os.Lstat(destination); !os.IsNotExist(statErr) {
					t.Fatalf("unverified bytes published at %s: %v", destination, statErr)
				}
				entries, _ := os.ReadDir(filepath.Dir(destination))
				if len(entries) != 0 {
					t.Fatalf("staging left files behind: %v", entries)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got, err := os.ReadFile(destination); err != nil || string(got) != string(good) {
				t.Fatalf("staged asset = %q, %v", got, err)
			}
		})
	}
}

func TestStageCloudNeeds_DirectoryAssetExtractsArchive(t *testing.T) {
	workDir := t.TempDir()
	srcDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcDir, "weights.bin"), []byte("weights"), 0o644); err != nil {
		t.Fatalf("write weights: %v", err)
	}
	if err := os.Mkdir(filepath.Join(srcDir, "nested"), 0o755); err != nil {
		t.Fatalf("mkdir nested: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "nested", "config.json"), []byte("{}"), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}
	// A stale file already present at the destination (for example one
	// shipped in the source pin) must not survive into the staged asset.
	stale := filepath.Join(workDir, "checkpoints", "trace", "stale.bin")
	if err := os.MkdirAll(filepath.Dir(stale), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stale, []byte("stale"), 0o644); err != nil {
		t.Fatal(err)
	}
	digest, err := dataloc.DigestPath(srcDir)
	if err != nil {
		t.Fatal(err)
	}
	needs := []cloud.CloudNeed{{
		Spec:        "checkpoint:trace",
		Path:        "checkpoints/trace",
		R2Key:       "assets/" + digest.Hash,
		ContentType: string(dataloc.ContentTypeDirectory),
	}}

	prev := copyCloudNeedFromR2Func
	t.Cleanup(func() { copyCloudNeedFromR2Func = prev })
	copyCloudNeedFromR2Func = func(_ context.Context, _, _, targetPath string) error {
		f, err := os.Create(targetPath)
		if err != nil {
			return err
		}
		err = dataloc.WriteDirectoryArchive(srcDir, f)
		if closeErr := f.Close(); err == nil {
			err = closeErr
		}
		return err
	}

	if err := stageCloudNeeds(context.Background(), "bucket", 123, workDir, needs); err != nil {
		t.Fatalf("stageCloudNeeds: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(workDir, "checkpoints", "trace", "nested", "config.json"))
	if err != nil {
		t.Fatalf("read extracted config: %v", err)
	}
	if string(data) != "{}" {
		t.Fatalf("config = %q", data)
	}
	if _, err := os.Lstat(stale); !os.IsNotExist(err) {
		t.Fatalf("stale destination file survived staging: %v", err)
	}
}

// Bytes already present in the runtime directory (a same-rental producer's
// output, an older attempt's copy) or a satisfied marker never substitute for
// the exact R2 key: every case performs the same download into a fresh path,
// so the absence of local copies changes only download cost.
func TestStageCloudNeeds_LocalCopiesNeverSubstituteForR2(t *testing.T) {
	const (
		spec = "output/model.pt:41"
		key  = "jobs/41/runs/7/outputs/output/model.pt"
	)
	for _, tc := range []struct {
		name        string
		localBytes  bool
		localMarker bool
		failCopy    bool
	}{
		{name: "no local copy"},
		{name: "stale local producer bytes", localBytes: true},
		{name: "stale bytes and satisfied marker", localBytes: true, localMarker: true},
		{name: "download fails despite local bytes and marker", localBytes: true, localMarker: true, failCopy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Resolve the temp root so path comparisons match the staged
			// (symlink-resolved) destination.
			workDir, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			homeDir := t.TempDir()
			t.Setenv("HOME", homeDir)
			destination := filepath.Join(workDir, "output", "model.pt")
			marker := runner.ArtifactSatisfiedFile(filepath.Join(homeDir, ".cache", "weft", "logs"), "output/model.pt", 41)
			if tc.localBytes {
				if err := os.MkdirAll(filepath.Dir(destination), 0o755); err != nil {
					t.Fatal(err)
				}
				// Same size as the published payload, so a size/mtime
				// comparison could not tell them apart.
				if err := os.WriteFile(destination, []byte("stale-bytes!"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if tc.localMarker {
				if err := os.MkdirAll(filepath.Dir(marker), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(marker, []byte("0\n"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			copies := 0
			prev := copyCloudNeedFromR2Func
			t.Cleanup(func() { copyCloudNeedFromR2Func = prev })
			copyCloudNeedFromR2Func = func(_ context.Context, _, r2Key, target string) error {
				copies++
				if r2Key != key {
					t.Fatalf("downloaded %q, want exact key %q", r2Key, key)
				}
				if target == destination {
					t.Fatal("download targeted the existing destination; local bytes could short-circuit it")
				}
				if _, err := os.Stat(target); !os.IsNotExist(err) {
					t.Fatalf("download target %s already exists: %v", target, err)
				}
				if tc.failCopy {
					return fmt.Errorf("object unavailable")
				}
				return os.WriteFile(target, []byte("published!!!"), 0o644)
			}

			err = stageCloudNeeds(context.Background(), "bucket", 123, workDir, []cloud.CloudNeed{{Spec: spec, Path: "output/model.pt", R2Key: key}})
			if copies != 1 {
				t.Fatalf("downloads = %d, want exactly 1 regardless of local copies", copies)
			}
			if tc.failCopy {
				if err == nil {
					t.Fatal("local bytes or marker satisfied a need whose R2 download failed")
				}
				return
			}
			if err != nil {
				t.Fatalf("stageCloudNeeds: %v", err)
			}
			if got, err := os.ReadFile(destination); err != nil || string(got) != "published!!!" {
				t.Fatalf("destination = %q, %v; want published R2 bytes", got, err)
			}
			entries, err := os.ReadDir(filepath.Dir(destination))
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 1 {
				t.Fatalf("staging left extra files: %v", entries)
			}
		})
	}
}

func TestStageCloudNeeds_Failure(t *testing.T) {
	workDir := t.TempDir()
	needs := []cloud.CloudNeed{{
		Spec:  "output/model.pt:41",
		Path:  "output/model.pt",
		R2Key: "jobs/41/runs/2/artifacts/files/output/model.pt",
	}}

	prev := copyCloudNeedFromR2Func
	t.Cleanup(func() { copyCloudNeedFromR2Func = prev })
	copyCloudNeedFromR2Func = func(_ context.Context, _, _, _ string) error {
		return fmt.Errorf("download failed")
	}

	if err := stageCloudNeeds(context.Background(), "bucket", 123, workDir, needs); err == nil {
		t.Fatal("expected staging error")
	}
}

func TestStageCloudNeedsRemovesDirectoryArchiveBeforeNextNeed(t *testing.T) {
	workDir := t.TempDir()
	needs := []cloud.CloudNeed{
		{Spec: "checkpoint:first", Path: "checkpoints/first", R2Key: "assets/first", ContentType: string(dataloc.ContentTypeDirectory)},
		{Spec: "checkpoint:second", Path: "checkpoints/second", R2Key: "assets/second", ContentType: string(dataloc.ContentTypeDirectory)},
	}

	prev := copyCloudNeedFromR2Func
	t.Cleanup(func() { copyCloudNeedFromR2Func = prev })
	var previousArchive string
	copyCloudNeedFromR2Func = func(_ context.Context, _, _, targetPath string) error {
		if previousArchive != "" {
			if _, err := os.Stat(previousArchive); !os.IsNotExist(err) {
				t.Fatalf("previous downloaded archive %s was not released before the next need: %v", previousArchive, err)
			}
		}
		previousArchive = targetPath
		f, err := os.Create(targetPath)
		if err != nil {
			return err
		}
		sourceDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(sourceDir, "data.bin"), []byte("data"), 0o644); err != nil {
			return err
		}
		err = dataloc.WriteDirectoryArchive(sourceDir, f)
		if closeErr := f.Close(); err == nil {
			err = closeErr
		}
		return err
	}

	if err := stageCloudNeeds(context.Background(), "bucket", 123, workDir, needs); err != nil {
		t.Fatalf("stageCloudNeeds: %v", err)
	}
	if _, err := os.Stat(previousArchive); !os.IsNotExist(err) {
		t.Fatalf("final downloaded archive %s was not released: %v", previousArchive, err)
	}
}

// A producer directory artifact is published only after every member has
// been staged: an interrupted member leaves no partial directory behind.
func TestStageCloudNeeds_ProducerDirectoryPublishesOnlyAfterAllChildren(t *testing.T) {
	for _, failLast := range []bool{false, true} {
		t.Run(fmt.Sprintf("last-child-fails=%t", failLast), func(t *testing.T) {
			workDir := t.TempDir()
			homeDir := t.TempDir()
			t.Setenv("HOME", homeDir)
			const spec = "output/model:41"
			needs := []cloud.CloudNeed{
				{Spec: spec, Path: "output/model/weights.bin", R2Key: "jobs/41/runs/7/outputs/output/model/weights.bin"},
				{Spec: spec, Path: "output/model/nested/config.json", R2Key: "jobs/41/runs/7/outputs/output/model/nested/config.json"},
			}
			destination := filepath.Join(workDir, "output", "model")
			prev := copyCloudNeedFromR2Func
			t.Cleanup(func() { copyCloudNeedFromR2Func = prev })
			copyCloudNeedFromR2Func = func(_ context.Context, _, key, targetPath string) error {
				if _, err := os.Lstat(destination); !os.IsNotExist(err) {
					t.Fatalf("directory published before all children staged: %v", err)
				}
				if failLast && key == needs[1].R2Key {
					return fmt.Errorf("interrupted nested download")
				}
				return os.WriteFile(targetPath, []byte(key), 0o644)
			}
			err := stageCloudNeeds(context.Background(), "bucket", 123, workDir, needs)
			if failLast {
				if err == nil {
					t.Fatal("partial directory accepted")
				}
				if _, err := os.Lstat(destination); !os.IsNotExist(err) {
					t.Fatalf("partial directory published: %v", err)
				}
				entries, _ := os.ReadDir(filepath.Dir(destination))
				if len(entries) != 0 {
					t.Fatalf("staging left files behind: %v", entries)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, need := range needs {
				got, err := os.ReadFile(filepath.Join(workDir, filepath.FromSlash(need.Path)))
				if err != nil || string(got) != need.R2Key {
					t.Fatalf("child %s = %q, %v", need.Path, got, err)
				}
			}
			assertNoSatisfiedMarkers(t, homeDir)
		})
	}
}

func TestStageCloudNeeds_RejectsEscapingDestination(t *testing.T) {
	for _, tc := range []struct {
		destination, contentType string
	}{
		{destination: "../escape"},
		{destination: "/../escape"},
		{destination: `output\escape`},
		{destination: "output/link/escape"},
		{destination: "output/root", contentType: "directory"},
	} {
		t.Run(tc.destination, func(t *testing.T) {
			workDir := t.TempDir()
			outside := t.TempDir()
			if err := os.Mkdir(filepath.Join(workDir, "output"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(outside, filepath.Join(workDir, "output", "link")); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("..", filepath.Join(workDir, "output", "root")); err != nil {
				t.Fatal(err)
			}
			prev := copyCloudNeedFromR2Func
			t.Cleanup(func() { copyCloudNeedFromR2Func = prev })
			copyCloudNeedFromR2Func = func(_ context.Context, _, _, target string) error {
				t.Fatalf("unsafe destination reached downloader: %s", target)
				return nil
			}
			err := stageCloudNeeds(context.Background(), "bucket", 123, workDir, []cloud.CloudNeed{
				{Spec: "output/model:41", Path: tc.destination, R2Key: "jobs/41/runs/7/outputs/output/model/file", ContentType: tc.contentType},
			})
			if err == nil {
				t.Fatal("escaping destination accepted")
			}
		})
	}
}

func TestStageCloudNeeds_PreservesWorkdirPaths(t *testing.T) {
	for _, tc := range []struct {
		name, path, destination, link, linkTarget string
		directoryLink                             bool
	}{
		{name: "in-tree directory symlink", path: "models/nested/model.pt", destination: "data/nested/model.pt", link: "models", linkTarget: "data", directoryLink: true},
		{name: "in-tree file symlink", path: "model.pt", destination: "data/model.pt", link: "model.pt", linkTarget: "data/model.pt"},
		{name: "workdir alias parent", path: "root/model.pt", destination: "model.pt", link: "root", linkTarget: ".", directoryLink: true},
		{name: "leading slash", path: "/data/model.pt", destination: "data/model.pt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workDir := t.TempDir()
			t.Setenv("HOME", t.TempDir())
			if tc.link != "" {
				linkTarget := filepath.Join(workDir, tc.linkTarget)
				if tc.directoryLink {
					if err := os.MkdirAll(linkTarget, 0o755); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := os.MkdirAll(filepath.Dir(linkTarget), 0o755); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(linkTarget, []byte("old"), 0o644); err != nil {
						t.Fatal(err)
					}
				}
				if err := os.Symlink(tc.linkTarget, filepath.Join(workDir, tc.link)); err != nil {
					t.Fatal(err)
				}
			}
			previousCopy := copyCloudNeedFromR2Func
			t.Cleanup(func() { copyCloudNeedFromR2Func = previousCopy })
			copyCloudNeedFromR2Func = func(_ context.Context, _, _, target string) error {
				return os.WriteFile(target, []byte("model"), 0o644)
			}
			needs := []cloud.CloudNeed{{Spec: tc.path + ":41", Path: tc.path, R2Key: "jobs/41/runs/7/outputs/data/model.pt"}}
			if err := stageCloudNeeds(context.Background(), "bucket", 123, workDir, needs); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(filepath.Join(workDir, tc.destination))
			if err != nil || string(got) != "model" {
				t.Fatalf("staged model = %q, %v", got, err)
			}
		})
	}
}
