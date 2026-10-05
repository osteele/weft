package cmd

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/r2"
)

type pruneIdentityStore struct {
	body    []byte
	etag    string
	headErr error
	getErr  error
	reads   int
}

func (s *pruneIdentityStore) ListObjects(context.Context, string) ([]r2.ObjectInfo, error) {
	return nil, nil
}
func (s *pruneIdentityStore) HeadObject(_ context.Context, key string) (*r2.ObjectInfo, error) {
	if s.headErr != nil {
		return nil, s.headErr
	}
	return &r2.ObjectInfo{Key: key, ETag: s.etag, SizeBytes: int64(len(s.body))}, nil
}
func (s *pruneIdentityStore) DownloadObjectToWriterWithIdleTimeout(_ context.Context, _ string, dst io.Writer, _ time.Duration) (int64, error) {
	s.reads++
	if s.getErr != nil {
		return 0, s.getErr
	}
	n, err := dst.Write(s.body)
	return int64(n), err
}

func pruneTestFile(t *testing.T, root, rel, body string) localPruneCandidate {
	t.Helper()
	path := filepath.Join(root, rel)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	return localPruneCandidate{AbsPath: path, RelPath: filepath.ToSlash(rel), Size: info.Size(), ModTime: info.ModTime(), Info: info}
}

func pruneTestVerifier(t *testing.T, store pruneObjectStore, root string, scopes ...string) *pruneVerifier {
	t.Helper()
	v, err := newPruneVerifier(store, root, scopes)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { v.Close() })
	return v
}

func pruneTestStillPresent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); err != nil {
		t.Fatalf("candidate removed unexpectedly: %v", err)
	}
}

func TestPruneIdentityLocalCopyActualContent(t *testing.T) {
	root := t.TempDir()
	cache := t.TempDir()
	candidate := pruneTestFile(t, root, "output/result", "right")
	wrong := pruneTestFile(t, cache, "wrong", "other")
	good := pruneTestFile(t, cache, "good", "right")
	v := pruneTestVerifier(t, nil, root)
	verified, ok, err := v.verify(context.Background(), candidate, []pruneRecoverySource{{LocalPath: wrong.AbsPath}, {LocalPath: good.AbsPath}})
	if err != nil || !ok || verified.Proof == nil {
		t.Fatalf("identical alternate backing should prove content: ok=%v err=%v", ok, err)
	}
	if err := v.remove(context.Background(), verified); err != nil {
		t.Fatalf("remove with independently verified backup: %v", err)
	}
	if _, err := os.Lstat(candidate.AbsPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected candidate removed, got %v", err)
	}
	if _, err := os.Lstat(good.AbsPath); err != nil {
		t.Fatalf("backup lost: %v", err)
	}
}

func TestPruneIdentityKeepsUnrecoverable(t *testing.T) {
	for _, tc := range []struct {
		name    string
		backup  string
		missing bool
	}{
		{name: "same path different content", backup: "other"},
		{name: "missing cache", missing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, cache := t.TempDir(), t.TempDir()
			candidate := pruneTestFile(t, root, "output/result", "right")
			backupPath := filepath.Join(cache, "copy")
			if !tc.missing {
				pruneTestFile(t, cache, "copy", tc.backup)
			}
			v := pruneTestVerifier(t, nil, root)
			_, ok, err := v.verify(context.Background(), candidate, []pruneRecoverySource{{LocalPath: backupPath}})
			if ok || (err != nil) != tc.missing {
				t.Fatalf("unrecoverable candidate accepted or missing copy not reported: ok=%v err=%v", ok, err)
			}
			pruneTestStillPresent(t, candidate.AbsPath)
		})
	}
}

func TestPruneIdentityRechecksBackupBeforeRemoval(t *testing.T) {
	for _, changed := range []string{"removed", "rewritten", "replaced-identical"} {
		t.Run(changed, func(t *testing.T) {
			root, cache := t.TempDir(), t.TempDir()
			candidate := pruneTestFile(t, root, "output/result", "right")
			backup := pruneTestFile(t, cache, "copy", "right")
			v := pruneTestVerifier(t, nil, root)
			verified, ok, err := v.verify(context.Background(), candidate, []pruneRecoverySource{{LocalPath: backup.AbsPath}})
			if !ok || err != nil {
				t.Fatalf("verify: %v %v", ok, err)
			}
			switch changed {
			case "removed":
				if err := os.Remove(backup.AbsPath); err != nil {
					t.Fatal(err)
				}
			case "rewritten":
				if err := os.WriteFile(backup.AbsPath, []byte("other"), 0o644); err != nil {
					t.Fatal(err)
				}
			case "replaced-identical":
				replacement := filepath.Join(cache, "replacement")
				if err := os.WriteFile(replacement, []byte("right"), 0o644); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(replacement, backup.AbsPath); err != nil {
					t.Fatal(err)
				}
			}
			if err := v.remove(context.Background(), verified); err == nil {
				t.Fatalf("changed backing copy accepted")
			}
			pruneTestStillPresent(t, candidate.AbsPath)
		})
	}
}

func TestPruneIdentityRechecksCandidateBeforeRemoval(t *testing.T) {
	for _, changed := range []string{"replaced", "same-size-mtime", "symlink", "parent-symlink"} {
		t.Run(changed, func(t *testing.T) {
			root, cache := t.TempDir(), t.TempDir()
			candidate := pruneTestFile(t, root, "output/result", "right")
			backup := pruneTestFile(t, cache, "copy", "right")
			v := pruneTestVerifier(t, nil, root)
			verified, ok, err := v.verify(context.Background(), candidate, []pruneRecoverySource{{LocalPath: backup.AbsPath}})
			if !ok || err != nil {
				t.Fatalf("verify: %v %v", ok, err)
			}
			switch changed {
			case "replaced":
				replacement := filepath.Join(root, "replacement")
				if err := os.WriteFile(replacement, []byte("right"), 0o644); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(replacement, candidate.AbsPath); err != nil {
					t.Fatal(err)
				}
			case "same-size-mtime":
				if err := os.WriteFile(candidate.AbsPath, []byte("other"), 0o644); err != nil {
					t.Fatal(err)
				}
				if err := os.Chtimes(candidate.AbsPath, verified.ModTime, verified.ModTime); err != nil {
					t.Fatal(err)
				}
			case "symlink":
				if err := os.Remove(candidate.AbsPath); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(backup.AbsPath, candidate.AbsPath); err != nil {
					t.Fatal(err)
				}
			case "parent-symlink":
				if err := os.Rename(filepath.Join(root, "output"), filepath.Join(root, "moved")); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(cache, filepath.Join(root, "output")); err != nil {
					t.Fatal(err)
				}
			}
			if err := v.remove(context.Background(), verified); err == nil {
				t.Fatal("changed candidate accepted")
			}
			if changed == "parent-symlink" {
				pruneTestStillPresent(t, filepath.Join(root, "moved/result"))
			} else {
				pruneTestStillPresent(t, candidate.AbsPath)
			}
		})
	}
}

func TestPruneIdentityRejectsSymlinkAtPreview(t *testing.T) {
	root, cache := t.TempDir(), t.TempDir()
	candidate := pruneTestFile(t, root, "output/result", "right")
	backup := pruneTestFile(t, cache, "copy", "right")
	if err := os.Remove(candidate.AbsPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(backup.AbsPath, candidate.AbsPath); err != nil {
		t.Fatal(err)
	}
	v := pruneTestVerifier(t, nil, root)
	_, ok, err := v.verify(context.Background(), candidate, []pruneRecoverySource{{LocalPath: backup.AbsPath}})
	if ok || err == nil {
		t.Fatalf("symlink accepted as regular candidate: ok=%v err=%v", ok, err)
	}
	pruneTestStillPresent(t, candidate.AbsPath)
}

func TestPruneIdentityRejectsUnsafeBacking(t *testing.T) {
	for _, changed := range []string{"same-inode", "another-pruning-scope", "symlink-into-scope"} {
		t.Run(changed, func(t *testing.T) {
			root, other, cache := t.TempDir(), t.TempDir(), t.TempDir()
			candidate := pruneTestFile(t, root, "output/result", "right")
			var backup string
			switch changed {
			case "same-inode":
				backup = filepath.Join(cache, "copy")
				if err := os.Link(candidate.AbsPath, backup); err != nil {
					t.Fatal(err)
				}
			case "another-pruning-scope":
				backup = pruneTestFile(t, other, "output/copy", "right").AbsPath
			case "symlink-into-scope":
				inside := pruneTestFile(t, other, "output/copy", "right")
				backup = filepath.Join(cache, "copy")
				if err := os.Symlink(inside.AbsPath, backup); err != nil {
					t.Fatal(err)
				}
			}
			v := pruneTestVerifier(t, nil, root, other)
			_, ok, err := v.verify(context.Background(), candidate, []pruneRecoverySource{{LocalPath: backup}})
			if ok || err == nil {
				t.Fatalf("unsafe backing accepted or not reported: ok=%v err=%v", ok, err)
			}
			pruneTestStillPresent(t, candidate.AbsPath)
		})
	}
}

func TestPruneIdentityIgnoresMissingUnrelatedScope(t *testing.T) {
	root, cache, oldParent := t.TempDir(), t.TempDir(), t.TempDir()
	candidate := pruneTestFile(t, root, "output/result", "right")
	backup := pruneTestFile(t, cache, "copy", "right")
	missing := filepath.Join(oldParent, "deleted-project")
	v := pruneTestVerifier(t, nil, root, missing)
	_, ok, err := v.verify(context.Background(), candidate, []pruneRecoverySource{{LocalPath: backup.AbsPath}})
	if !ok || err != nil {
		t.Fatalf("unrelated deleted project should not invalidate real backup: ok=%v err=%v", ok, err)
	}
}

func pruneTestMultipartETag(body []byte) string {
	part := md5.Sum(body)
	object := md5.Sum(part[:])
	return hex.EncodeToString(object[:]) + "-1"
}

func TestPruneIdentityRemoteETagAndStreaming(t *testing.T) {
	for _, etagType := range []string{"single-part", "opaque", "multipart", "empty"} {
		t.Run(etagType, func(t *testing.T) {
			root := t.TempDir()
			candidate := pruneTestFile(t, root, "output/result", "right")
			store := &pruneIdentityStore{body: []byte("right")}
			switch etagType {
			case "single-part":
				md5Sum := md5.Sum(store.body)
				store.etag = "\"" + hex.EncodeToString(md5Sum[:]) + "\""
			case "opaque":
				store.etag = "opaque-revision"
			case "multipart":
				store.etag = pruneTestMultipartETag(store.body)
			}
			v := pruneTestVerifier(t, store, root)
			source := pruneRecoverySource{Object: r2.ObjectInfo{Key: "jobs/1/outputs/result", ETag: store.etag, SizeBytes: candidate.Size}}
			verified, ok, err := v.verify(context.Background(), candidate, []pruneRecoverySource{source})
			if !ok || err != nil {
				t.Fatalf("matching R2 copy not accepted: ok=%v err=%v", ok, err)
			}
			wantReads := 1
			if etagType == "single-part" {
				wantReads = 0
			}
			if store.reads != wantReads {
				t.Fatalf("expected %d streamed reads, got %d", wantReads, store.reads)
			}
			store.body = []byte("other")
			if etagType == "single-part" {
				changedMD5 := md5.Sum(store.body)
				store.etag = "\"" + hex.EncodeToString(changedMD5[:]) + "\""
			} else if etagType == "multipart" {
				store.etag = pruneTestMultipartETag(store.body)
			}
			if err := v.remove(context.Background(), verified); err == nil {
				t.Fatal("changed R2 backing accepted")
			}
			pruneTestStillPresent(t, candidate.AbsPath)
		})
	}
}

func TestPruneIdentityMultipartApplyReusesVerifiedObjectIdentity(t *testing.T) {
	root := t.TempDir()
	candidate := pruneTestFile(t, root, "output/result", "right")
	store := &pruneIdentityStore{body: []byte("right")}
	store.etag = pruneTestMultipartETag(store.body)
	v := pruneTestVerifier(t, store, root)
	source := pruneRecoverySource{Object: r2.ObjectInfo{
		Key: "jobs/1/outputs/result", ETag: store.etag, SizeBytes: candidate.Size,
	}}
	verified, ok, err := v.verify(context.Background(), candidate, []pruneRecoverySource{source})
	if !ok || err != nil {
		t.Fatalf("multipart proof failed: %v", err)
	}
	if err := v.remove(context.Background(), verified); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(candidate.AbsPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("verified multipart-backed file was not deleted: %v", err)
	}
	if store.reads != 1 {
		t.Fatalf("unchanged multipart object downloaded %d times; want one content verification", store.reads)
	}
}

func TestPruneIdentityRemoteContentAndSuccessfulApply(t *testing.T) {
	root := t.TempDir()
	candidate := pruneTestFile(t, root, "output/result", "right")
	store := &pruneIdentityStore{body: []byte("other"), etag: "opaque"}
	v := pruneTestVerifier(t, store, root)
	source := pruneRecoverySource{Object: r2.ObjectInfo{
		Key: "jobs/1/outputs/result", ETag: store.etag, SizeBytes: candidate.Size,
	}}
	_, ok, err := v.verify(context.Background(), candidate, []pruneRecoverySource{source})
	if ok || err != nil {
		t.Fatalf("different R2 content accepted: ok=%v err=%v", ok, err)
	}
	pruneTestStillPresent(t, candidate.AbsPath)
	store.body = []byte("right")
	verified, ok, err := v.verify(context.Background(), candidate, []pruneRecoverySource{source})
	if !ok || err != nil {
		t.Fatalf("matching R2 content rejected: ok=%v err=%v", ok, err)
	}
	if err := v.remove(context.Background(), verified); err != nil {
		t.Fatalf("remove with matching R2 content: %v", err)
	}
	if _, err := os.Lstat(candidate.AbsPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("candidate not removed: %v", err)
	}
	if store.reads != 3 {
		t.Fatalf("expected preview and apply streams plus mismatch stream, got %d", store.reads)
	}
}

func TestPruneIdentityRemoteFailuresAndAlternates(t *testing.T) {
	root, cache := t.TempDir(), t.TempDir()
	candidate := pruneTestFile(t, root, "output/result", "right")
	backup := pruneTestFile(t, cache, "copy", "right")
	store := &pruneIdentityStore{body: []byte("right"), etag: "opaque", headErr: errors.New("R2 unavailable")}
	v := pruneTestVerifier(t, store, root)
	source := pruneRecoverySource{Object: r2.ObjectInfo{Key: "jobs/1/outputs/result", ETag: "opaque", SizeBytes: candidate.Size}}
	verified, ok, err := v.verify(context.Background(), candidate, []pruneRecoverySource{source, {LocalPath: backup.AbsPath}})
	if !ok || err != nil || verified.Proof == nil {
		t.Fatalf("independent local backup not tried after R2 failure: %v %v", ok, err)
	}
	_, ok, err = v.verify(context.Background(), candidate, []pruneRecoverySource{source})
	if ok || err == nil {
		t.Fatalf("R2 unknown treated as recoverable: %v %v", ok, err)
	}
	pruneTestStillPresent(t, candidate.AbsPath)
}

func TestPruneIdentityRemoteDownloadFailureRetainsCandidate(t *testing.T) {
	root := t.TempDir()
	candidate := pruneTestFile(t, root, "output/result", "right")
	store := &pruneIdentityStore{body: []byte("right"), etag: "opaque", getErr: errors.New("connection lost")}
	v := pruneTestVerifier(t, store, root)
	source := pruneRecoverySource{Object: r2.ObjectInfo{Key: "jobs/1/outputs/result", ETag: store.etag, SizeBytes: candidate.Size}}
	_, ok, err := v.verify(context.Background(), candidate, []pruneRecoverySource{source})
	if ok || err == nil {
		t.Fatalf("unknown R2 content was accepted: ok=%v err=%v", ok, err)
	}
	pruneTestStillPresent(t, candidate.AbsPath)
}
