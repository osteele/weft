package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/runner"
)

// Retained publication custody.
//
// A post-job chain whose publication does not complete is parked instead of
// finalized. While it still holds the same-workdir reuse fence it takes
// custody of the attempt's payload under
// <descriptor dir>/retained/<job>-<run>/:
//
//	manifest.json  byte-identical copy of the attempt's artifact manifest
//	root/          mirror of every logical payload source, by absolute path:
//	               declared artifacts (workdir-relative, absolute inside or
//	               outside the workdir, or under a custom artifact_root),
//	               runner-attributed output files, and convention output
//	               files inside the attempt's start bound
//	logs/          the attempt's log snapshot (diagnostics, completion record)
//	custody.json   written last; its presence and validity mean complete
//
// Every file keeps its modification time, so the attempt's output-window and
// end-bound fences give the same answer on replay as on the original pass.
// Publication keeps resolving declarations against the original working
// directory, so manifest paths, artifact names and R2 payload keys do not
// change; only the bytes are read through the mirror (publicationSources).
//
// Ownership handover is ordered so an interruption at any point is
// recoverable and never authorizes reading reusable originals:
//
//  1. custody content is copied and fsynced, then custody.json is published
//     atomically. Before step 1 completes the original sources are still
//     owned and fenced; a crash leaves a custody directory without a valid
//     record, which recovery treats as unknown (park, fence, report), never
//     as absence.
//  2. the descriptor naming custody is persisted. A crash between 1 and 2
//     leaves a complete custody record for the attempt; that record is
//     positive evidence of a snapshot taken under the fence, so recovery
//     adopts it.
//  3. only then are the original sources the chain owned (its per-job cleanup
//     root and its temporary log snapshot) released, and the reuse fence
//     dropped. Failure at 1 or 2 keeps the originals and the fence.

const publicationCustodyVersion = 2

const (
	custodyRecordName   = "custody.json"
	custodyManifestName = "manifest.json"
	custodyRootName     = "root"
	custodyLogsName     = "logs"
)

type publicationCustodyRecord struct {
	Version int   `json:"version"`
	JobID   int64 `json:"job_id"`
	RunID   int64 `json:"run_id"`
	// WorkDir is the attempt's original working directory (clean, absolute).
	// Payload keys stay attributed to it.
	WorkDir string `json:"work_dir"`
	// Payload reports whether payload sources were captured. A chain whose
	// transfers all committed retains only its manifest and logs.
	Payload bool `json:"payload"`
	// Sources lists the clean absolute logical paths whose state was captured
	// under root/. A listed path absent from root/ was confirmed absent when
	// custody was taken; a path not covered by any entry is unknown.
	Sources  []string `json:"sources,omitempty"`
	Manifest bool     `json:"manifest"`
	Logs     bool     `json:"logs"`
	// OriginalLogSnapshot is the temporary snapshot the logs were copied from.
	OriginalLogSnapshot string `json:"original_log_snapshot,omitempty"`
	CreatedUnix         int64  `json:"created_unix"`
}

// publicationSources maps logical payload sources into custody.
type publicationSources struct {
	root              string
	payload           bool
	sources           []string
	legacyLogSnapshot string
}

// resolve returns the custody path holding logical's bytes. A logical path
// outside every captured source is unknown, which is an error rather than
// absence.
func (s *publicationSources) resolve(logical string) (string, error) {
	if strings.TrimSpace(logical) == "" {
		return "", errors.New("empty artifact source path")
	}
	if !s.payload {
		return "", fmt.Errorf("artifact source %s: retained custody holds no payload", logical)
	}
	abs, err := filepath.Abs(logical)
	if err != nil {
		return "", fmt.Errorf("resolve artifact source %s: %w", logical, err)
	}
	for _, src := range s.sources {
		if abs == src || pathWithin(src, abs) {
			return custodyMirrorPath(s.root, abs), nil
		}
	}
	return "", fmt.Errorf("artifact source %s is not held in retained publication custody", logical)
}

type publicationCustodyState int

const (
	custodyAbsent publicationCustodyState = iota
	custodyComplete
	custodyUnknown
)

func publicationDescriptorRoot() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ""
	}
	return filepath.Join(home, ".cache", "weft", "publication")
}

func publicationKey(jobID, runID int64) string {
	return fmt.Sprintf("%d/%d", jobID, runID)
}

// uploadDir is the directory convention outputs are read from: the custody
// mirror of the original working directory once retained, otherwise the
// runtime working directory. pw.workDir remains the barrier identity and
// the base for logical sources and payload keys either way.
func (pw postJobWork) uploadDir() string {
	if pw.sourceDir != "" {
		return pw.sourceDir
	}
	return pw.workDir
}

// artifactManifestPath is the attempt-owned manifest snapshot once retained,
// otherwise the job-scoped manifest the job wrote.
func (pw postJobWork) artifactManifestPath() string {
	if pw.manifestPath != "" {
		return pw.manifestPath
	}
	return runner.ExpandTilde(artifacts.RemoteManifestPath(pw.jobID))
}

// retainedRoot is the local payload tree whose bytes the chain keeps alive.
// Custody logs are measured separately as the log snapshot, so the custody
// payload root excludes them.
func (pw postJobWork) retainedRoot() string {
	if pw.custodyDir != "" {
		return filepath.Join(pw.custodyDir, custodyRootName)
	}
	return pw.workDir
}

// resolveArtifactSource maps a logical declaration source to the path that
// holds the attempt's bytes.
func (pw postJobWork) resolveArtifactSource(logical string) (string, error) {
	if pw.sources == nil {
		return logical, nil
	}
	return pw.sources.resolve(logical)
}

func (pw postJobWork) sourceResolver() artifactSourceResolver {
	if pw.sources == nil {
		return nil
	}
	return pw.sources.resolve
}

func (m *bgWorkManager) custodyPathFor(jobID, runID int64) string {
	if m == nil || m.descriptorDir == "" {
		return ""
	}
	return filepath.Join(m.descriptorDir, "retained", fmt.Sprintf("%d-%d", jobID, runID))
}

// confirmedAbsent reports positive evidence that a path does not exist.
// Any other error is unknown.
func confirmedAbsent(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR)
}

func cleanAbsPath(p string) bool {
	return p != "" && filepath.IsAbs(p) && filepath.Clean(p) == p
}

func custodyMirrorPath(root, abs string) string {
	abs = filepath.Clean(abs)
	return filepath.Join(root, strings.TrimPrefix(abs, filepath.VolumeName(abs)))
}

// probePublicationCustody classifies the attempt's custody directory. Only a
// missing directory is absence; a directory without a valid, matching,
// complete record is unknown.
func probePublicationCustody(custody string, jobID, runID int64) (publicationCustodyState, publicationCustodyRecord, error) {
	var rec publicationCustodyRecord
	if custody == "" {
		return custodyAbsent, rec, nil
	}
	info, err := os.Lstat(custody)
	switch {
	case err != nil && confirmedAbsent(err):
		return custodyAbsent, rec, nil
	case err != nil:
		return custodyUnknown, rec, fmt.Errorf("inspect retained publication %s: %w", custody, err)
	case !info.IsDir():
		return custodyUnknown, rec, fmt.Errorf("retained publication %s is not a directory", custody)
	}
	data, err := os.ReadFile(filepath.Join(custody, custodyRecordName))
	if err != nil {
		if confirmedAbsent(err) {
			return custodyUnknown, rec, fmt.Errorf("retained publication %s has no custody record; retention was interrupted", custody)
		}
		return custodyUnknown, rec, fmt.Errorf("read custody record in %s: %w", custody, err)
	}
	if err := json.Unmarshal(data, &rec); err != nil {
		return custodyUnknown, rec, fmt.Errorf("malformed custody record in %s: %w", custody, err)
	}
	if err := validateCustodyRecord(rec, jobID, runID); err != nil {
		return custodyUnknown, rec, fmt.Errorf("custody record in %s: %w", custody, err)
	}
	dirs := []string{custodyRootName}
	if rec.Logs {
		dirs = append(dirs, custodyLogsName)
	}
	for _, name := range dirs {
		info, err := os.Stat(filepath.Join(custody, name))
		if err == nil && !info.IsDir() {
			err = errors.New("not a directory")
		}
		if err != nil {
			return custodyUnknown, rec, fmt.Errorf("retained publication %s is incomplete (%s): %w", custody, name, err)
		}
	}
	if rec.Manifest {
		info, err := os.Stat(filepath.Join(custody, custodyManifestName))
		if err == nil && !info.Mode().IsRegular() {
			err = errors.New("not a regular file")
		}
		if err != nil {
			return custodyUnknown, rec, fmt.Errorf("retained publication %s is incomplete (%s): %w", custody, custodyManifestName, err)
		}
	}
	return custodyComplete, rec, nil
}

func validateCustodyRecord(rec publicationCustodyRecord, jobID, runID int64) error {
	if rec.Version != publicationCustodyVersion {
		return fmt.Errorf("unsupported custody version %d (this agent reads %d)", rec.Version, publicationCustodyVersion)
	}
	if rec.JobID != jobID || rec.RunID != runID {
		return fmt.Errorf("custody belongs to attempt %d/%d, not %d/%d", rec.JobID, rec.RunID, jobID, runID)
	}
	if !cleanAbsPath(rec.WorkDir) {
		return fmt.Errorf("unsafe working directory %q", rec.WorkDir)
	}
	if !rec.Payload && len(rec.Sources) > 0 {
		return errors.New("sources recorded without a payload")
	}
	for _, src := range rec.Sources {
		if !cleanAbsPath(src) {
			return fmt.Errorf("unsafe source path %q", src)
		}
	}
	if rec.OriginalLogSnapshot != "" && !cleanAbsPath(rec.OriginalLogSnapshot) {
		return fmt.Errorf("unsafe original log snapshot %q", rec.OriginalLogSnapshot)
	}
	return nil
}

// adoptPublicationCustody points pw at a complete custody tree for the same
// attempt. pw.cleanupDir is kept: releasing the per-job runtime root is
// generation-fenced, so it can never remove a tree a later attempt of the job
// has since prepared there.
func adoptPublicationCustody(custody string, rec publicationCustodyRecord, pw *postJobWork) error {
	if rec.JobID != pw.jobID || rec.RunID != pw.runID {
		return fmt.Errorf("custody %s belongs to attempt %d/%d, not %d/%d", custody, rec.JobID, rec.RunID, pw.jobID, pw.runID)
	}
	if pw.workDir != "" && filepath.Clean(runner.ExpandTilde(pw.workDir)) != rec.WorkDir {
		return fmt.Errorf("custody %s was taken from working directory %s, not %s", custody, rec.WorkDir, pw.workDir)
	}
	root := filepath.Join(custody, custodyRootName)
	if pw.workDir == "" {
		pw.workDir = rec.WorkDir
	}
	pw.sources = &publicationSources{
		root:              root,
		payload:           rec.Payload,
		sources:           append([]string(nil), rec.Sources...),
		legacyLogSnapshot: rec.OriginalLogSnapshot,
	}
	pw.sourceDir = custodyMirrorPath(root, rec.WorkDir)
	pw.manifestPath = filepath.Join(custody, custodyManifestName)
	pw.custodyDir = custody
	if rec.Logs {
		pw.logSnapshot = filepath.Join(custody, custodyLogsName)
	}
	return nil
}

// loadPublicationCustody adopts the attempt's custody when it is complete.
// named is the custody directory a durable descriptor already named, if any.
// It reports adopted=false with a nil error only on confirmed absence of
// custody the descriptor never named; every other non-complete state is an
// error, and the caller must not fall back to the original sources.
func loadPublicationCustody(custody, named string, pw *postJobWork) (bool, error) {
	if named != "" && (custody == "" || filepath.Clean(named) != filepath.Clean(custody)) {
		return false, fmt.Errorf("descriptor names custody %s, not this attempt's custody path %s", named, custody)
	}
	state, rec, err := probePublicationCustody(custody, pw.jobID, pw.runID)
	switch state {
	case custodyAbsent:
		if named != "" {
			return false, fmt.Errorf("descriptor names custody %s, which no longer exists; the attempt's bytes are unknown", named)
		}
		return false, nil
	case custodyComplete:
		adopted := *pw
		if err := adoptPublicationCustody(custody, rec, &adopted); err != nil {
			return false, err
		}
		*pw = adopted
		return true, nil
	default:
		return false, err
	}
}

// retainPublicationSources takes attempt-owned custody of pw's payload and
// logs and repoints pw at them. release names the original log snapshot the
// chain owned; the caller removes it only after a descriptor naming the
// custody is durable. The per-job runtime root is not in release: it is
// released through its generation fence (releaseRuntimeGenerationToCustody).
// On
// error pw is unchanged, nothing has been released, and no partial custody
// is left behind unless its removal also failed (then the custody directory
// is unknown and later recovery fails closed on it).
func (m *bgWorkManager) retainPublicationSources(pw *postJobWork, payload bool) (release []string, err error) {
	if pw.custodyDir != "" {
		return nil, nil
	}
	custody := m.custodyPathFor(pw.jobID, pw.runID)
	if custody == "" {
		return nil, errors.New("no durable publication directory")
	}
	state, rec, probeErr := probePublicationCustody(custody, pw.jobID, pw.runID)
	switch state {
	case custodyComplete:
		adopted := *pw
		if err := adoptPublicationCustody(custody, rec, &adopted); err != nil {
			return nil, err
		}
		*pw = adopted
		return nil, nil
	case custodyUnknown:
		return nil, fmt.Errorf("existing retained publication is not adoptable; leaving it for an operator: %w", probeErr)
	}

	workDir := filepath.Clean(runner.ExpandTilde(pw.workDir))
	if pw.workDir == "" || !filepath.IsAbs(workDir) {
		return nil, fmt.Errorf("attempt working directory %q is not an absolute path", pw.workDir)
	}
	if payload {
		if info, statErr := os.Stat(workDir); statErr != nil || !info.IsDir() {
			if statErr == nil {
				statErr = errors.New("not a directory")
			}
			return nil, fmt.Errorf("attempt working directory %s is unavailable; publication bytes are unknown: %w", workDir, statErr)
		}
	}
	if err := os.MkdirAll(filepath.Dir(custody), 0o700); err != nil {
		return nil, err
	}
	if err := os.Mkdir(custody, 0o700); err != nil {
		return nil, err
	}
	complete := false
	defer func() {
		if complete {
			return
		}
		if rmErr := os.RemoveAll(custody); rmErr != nil {
			err = errors.Join(err, fmt.Errorf("remove incomplete retained publication %s: %w", custody, rmErr))
		}
	}()

	record := publicationCustodyRecord{
		Version: publicationCustodyVersion, JobID: pw.jobID, RunID: pw.runID,
		WorkDir: workDir, Payload: payload, CreatedUnix: time.Now().Unix(),
	}
	manifest, hasManifest, err := snapshotAttemptManifest(*pw, filepath.Join(custody, custodyManifestName))
	if err != nil {
		return nil, err
	}
	record.Manifest = hasManifest
	root := filepath.Join(custody, custodyRootName)
	if err := os.Mkdir(root, 0o700); err != nil {
		return nil, err
	}
	if payload {
		sources, err := copyPublicationPayload(*pw, manifest, workDir, root, publicationDescriptorRoot())
		if err != nil {
			return nil, fmt.Errorf("snapshot attempt outputs: %w", err)
		}
		record.Sources = sources
	}
	if pw.logSnapshot != "" {
		if err := copyLogSnapshot(pw.logSnapshot, filepath.Join(custody, custodyLogsName)); err != nil {
			return nil, fmt.Errorf("snapshot attempt logs: %w", err)
		}
		record.Logs = true
		record.OriginalLogSnapshot = filepath.Clean(pw.logSnapshot)
		if !filepath.IsAbs(record.OriginalLogSnapshot) {
			if abs, absErr := filepath.Abs(record.OriginalLogSnapshot); absErr == nil {
				record.OriginalLogSnapshot = abs
			}
		}
	}
	syncTreeDirs(custody)
	data, err := json.MarshalIndent(record, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := writeFileAtomic(filepath.Join(custody, custodyRecordName), append(data, '\n')); err != nil {
		return nil, err
	}
	adopted := *pw
	if err := adoptPublicationCustody(custody, record, &adopted); err != nil {
		return nil, err
	}
	if pw.logSnapshot != "" && record.Logs {
		release = append(release, record.OriginalLogSnapshot)
	}
	complete = true
	*pw = adopted
	return release, nil
}

// snapshotAttemptManifest copies the job-scoped manifest into custody byte for
// byte. A missing manifest declares nothing; an unreadable or malformed one
// leaves custody unestablished rather than guessing which paths the attempt
// declared.
func snapshotAttemptManifest(pw postJobWork, dst string) (artifacts.Manifest, bool, error) {
	data, err := os.ReadFile(pw.artifactManifestPath())
	if err != nil {
		if confirmedAbsent(err) {
			return artifacts.Manifest{JobID: pw.jobID}, false, nil
		}
		return artifacts.Manifest{}, false, fmt.Errorf("snapshot artifact manifest: %w", err)
	}
	manifest, err := artifacts.ParseManifest(string(data), pw.jobID)
	if err != nil && !errors.Is(err, artifacts.ErrManifestMissing) {
		return artifacts.Manifest{}, false, fmt.Errorf("snapshot artifact manifest: %w", err)
	}
	if err := writeFileAtomic(dst, data); err != nil {
		return artifacts.Manifest{}, false, err
	}
	return manifest, true, nil
}

type custodyCapture struct {
	path  string
	since time.Time
}

// publicationSourceCaptures lists every logical source the publication
// stages read, resolved exactly as the uploader resolves them.
func publicationSourceCaptures(pw postJobWork, manifest artifacts.Manifest, workDir string) ([]custodyCapture, error) {
	var captures []custodyCapture
	for _, spec := range manifest.Artifacts {
		if strings.TrimSpace(spec.Path) == "" {
			continue
		}
		abs, err := filepath.Abs(attemptArtifactSource(manifest, pw.workDir, spec.Path))
		if err != nil {
			return nil, fmt.Errorf("resolve declared artifact %q: %w", spec.Path, err)
		}
		captures = append(captures, custodyCapture{path: abs})
	}
	for _, output := range pw.outputFiles {
		rel, ok := artifacts.DeclaredWorkdirRelPath(output.RelPath)
		if !ok {
			continue
		}
		captures = append(captures, custodyCapture{path: filepath.Join(workDir, filepath.FromSlash(rel))})
	}
	window := runner.AttemptOutputThreshold(pw.outputWindowStartUnix)
	for _, dir := range config.EffectiveOutputDirs(pw.outputDirs) {
		dir = strings.TrimRight(dir, "/")
		if dir == "" {
			continue
		}
		captures = append(captures, custodyCapture{path: filepath.Join(workDir, filepath.FromSlash(dir)), since: window})
	}
	// The staged-input identities travel with the mirrored outputs so an
	// upload from custody drops the same unchanged staged inputs. A confirmed
	// absent manifest is captured as absent, like any other source.
	captures = append(captures, custodyCapture{path: runner.StagedInputIdentitiesPath(workDir)})
	return captures, nil
}

// copyPublicationPayload copies every logical payload source into the custody
// mirror under root and returns the captured logical paths. A source confirmed
// absent is captured as absent; any other inspection error fails custody.
// skip names a tree (the publication store itself) never copied into custody.
func copyPublicationPayload(pw postJobWork, manifest artifacts.Manifest, workDir, root, skip string) ([]string, error) {
	captures, err := publicationSourceCaptures(pw, manifest, workDir)
	if err != nil {
		return nil, err
	}
	var skips []string
	if skip != "" {
		skips = append(skips, filepath.Clean(skip))
		if resolved, err := filepath.EvalSymlinks(skip); err == nil && resolved != filepath.Clean(skip) {
			skips = append(skips, resolved)
		}
	}
	copied := map[string]bool{}
	seen := map[string]bool{}
	var sources []string
	for _, capture := range captures {
		if err := copyCustodySource(capture.path, root, capture.since, skips, copied); err != nil {
			return nil, fmt.Errorf("%s: %w", capture.path, err)
		}
		if !seen[capture.path] {
			seen[capture.path] = true
			sources = append(sources, capture.path)
		}
	}
	return sources, nil
}

func insideAny(path string, roots []string) bool {
	for _, root := range roots {
		if path == root || pathWithin(root, path) {
			return true
		}
	}
	return false
}

func copyCustodySource(src, root string, since time.Time, skips []string, copied map[string]bool) error {
	if insideAny(src, skips) {
		return errors.New("source lies inside the publication store")
	}
	info, err := os.Stat(src)
	if err != nil {
		if confirmedAbsent(err) {
			return nil // captured as confirmed absent
		}
		return err
	}
	dst := custodyMirrorPath(root, src)
	if !info.IsDir() {
		if !info.Mode().IsRegular() {
			return nil
		}
		if !since.IsZero() && info.ModTime().Before(since) {
			return nil
		}
		return copyRetainedFile(src, dst, info, copied)
	}
	// A directory source exists in custody even when nothing in it is
	// copied, so the uploader observes the same directory the attempt left.
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return err
	}
	walkRoot, err := filepath.EvalSymlinks(src)
	if err != nil {
		return err
	}
	return filepath.WalkDir(walkRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if insideAny(path, skips) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(walkRoot, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		if !d.Type().IsRegular() {
			return nil
		}
		fileInfo, err := d.Info()
		if err != nil {
			return err
		}
		if !since.IsZero() && fileInfo.ModTime().Before(since) {
			return nil
		}
		return copyRetainedFile(path, target, fileInfo, copied)
	})
}

// copyLogSnapshot copies the attempt's log snapshot into custody. A snapshot
// confirmed absent yields an empty log directory.
func copyLogSnapshot(src, dst string) error {
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return err
	}
	info, err := os.Stat(src)
	if err != nil {
		if confirmedAbsent(err) {
			return nil
		}
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("log snapshot %s is not a directory", src)
	}
	copied := map[string]bool{}
	return filepath.WalkDir(src, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		if !d.Type().IsRegular() {
			return nil
		}
		fileInfo, err := d.Info()
		if err != nil {
			return err
		}
		return copyRetainedFile(path, target, fileInfo, copied)
	})
}

func copyRetainedFile(src, dst string, info fs.FileInfo, copied map[string]bool) error {
	if copied[dst] {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, info.Mode().Perm()|0o200)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	mtime := info.ModTime()
	if err := os.Chtimes(dst, mtime, mtime); err != nil {
		return err
	}
	copied[dst] = true
	return nil
}

// syncDir makes directory entries durable. Filesystems that cannot sync a
// directory are tolerated; file contents are synced individually.
func syncDir(dir string) {
	f, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = f.Sync()
	_ = f.Close()
}

func syncTreeDirs(root string) {
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err == nil && d.IsDir() {
			syncDir(path)
		}
		return nil
	})
}

func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	syncDir(filepath.Dir(path))
	return nil
}

// resumePublicationStage keeps cleanup-only debt at finalization: the terminal
// publication report already committed, including a failed report. Other work
// resumes at the earliest stage before limit whose transfer has not succeeded.
func resumePublicationStage(work *queuedPostJobWork, limit publicationStage) publicationStage {
	if work.cleanupPending {
		return publicationFinalize
	}
	switch {
	case limit > publicationDiagnostics && work.resultsUpload.Status != runner.UploadStatusOK:
		return publicationDiagnostics
	case limit > publicationRequiredArtifacts && work.artifactResult.Status != runner.UploadStatusOK:
		return publicationRequiredArtifacts
	case limit > publicationConventionOutputs && work.outputResult.Status != runner.UploadStatusOK:
		return publicationConventionOutputs
	}
	return limit
}

// measurePublicationBytes refreshes a chain's byte accounting from its
// current sources and credits stages whose transfer already committed.
func measurePublicationBytes(work *queuedPostJobWork) {
	work.estimatedBytes, work.retainedBytes, work.workdirBytes, work.snapshotBytes = estimatePostJobBytes(work.pw)
	if work.resultsUpload.Status == runner.UploadStatusOK {
		consumeEstimatedBytes(work, work.resultsUpload.Bytes)
	}
	if work.artifactResult.Status == runner.UploadStatusOK {
		consumeEstimatedBytes(work, work.artifactResult.Bytes)
	}
	if work.outputResult.Status == runner.UploadStatusOK {
		consumeEstimatedBytes(work, work.outputResult.Bytes)
	}
}

// publicationFence is the workdir whose reuse a chain must fence. A chain
// whose custody is unknown always fences its original workdir. Otherwise a
// chain fences it until attempt-owned custody is complete and durably recorded.
// Finalization still reads the artifact manifest, even after payload uploads
// commit, so it also needs custody before a successor can replace that manifest.
func publicationFence(work *queuedPostJobWork) string {
	switch {
	case work.custodyUnknown != nil:
		return work.pw.workDir
	case work.pw.custodyDir != "" && work.custodyDurable:
		return ""
	}
	return work.pw.workDir
}

// retryableArtifactSource reports whether a later pass could still publish
// the declaration: its source exists and was not modified after the attempt's
// end bound. A confirmed-missing or overwritten source is a terminal failure.
// An inconclusive lookup, including a source custody cannot map, is
// retryable, since unknown is not proof of absence.
func retryableArtifactSource(pw postJobWork, manifest artifacts.Manifest, artifactPath string) bool {
	src, err := pw.resolveArtifactSource(attemptArtifactSource(manifest, pw.workDir, artifactPath))
	if err != nil {
		return true
	}
	if _, err := os.Stat(src); err != nil {
		return !errors.Is(err, os.ErrNotExist)
	}
	if pw.outputWindowEndUnix > 0 {
		bound := time.Unix(pw.outputWindowEndUnix, 0).Add(artifacts.AttemptOutputEndSlack)
		if late, err := outputPathModifiedAfter(src, bound); err == nil && late {
			return false
		}
	}
	return true
}

// retryableArtifactFailure reports whether any failed declared-artifact
// transfer in upload could succeed on a later pass.
func retryableArtifactFailure(pw postJobWork, upload runner.OutputUploadResult) bool {
	manifest, err := artifacts.ReadManifestFile(pw.artifactManifestPath(), pw.jobID)
	if err != nil {
		return true
	}
	for _, outcome := range upload.Dirs {
		if outcome.Status == runner.UploadStatusFailed && retryableArtifactSource(pw, manifest, outcome.Dir) {
			return true
		}
	}
	return false
}

// deferRetryableArtifactFailures reports a failed transfer whose source bytes
// are still held as pending, since a later pass can still make it ready. A
// confirmed-missing or post-attempt source stays failed, and so does the
// required-artifacts facet when any declaration failed terminally.
func deferRetryableArtifactFailures(pw postJobWork, report []runner.ArtifactPublication, overall string) string {
	if overall != runner.PublicationFailed {
		return overall
	}
	manifest, err := artifacts.ReadManifestFile(pw.artifactManifestPath(), pw.jobID)
	if err != nil {
		return overall
	}
	deferred, terminal := false, false
	for i := range report {
		if report[i].State != runner.PublicationFailed {
			continue
		}
		if !retryableArtifactSource(pw, manifest, report[i].Path) {
			terminal = true
			continue
		}
		report[i].State = runner.PublicationPending
		report[i].Detail = "upload failed; publication retry pending: " + report[i].Detail
		deferred = true
	}
	if deferred && !terminal {
		return runner.PublicationPending
	}
	return overall
}

func requiredStateFor(work *queuedPostJobWork) string {
	if work.artifactResult.Status == runner.UploadStatusOK {
		return runner.PublicationReady
	}
	return runner.PublicationFailed
}

// parkPublication keeps an incomplete chain's bytes and durable descriptor
// instead of finalizing it. The chain leaves the worker and queue so
// unrelated work and shutdown make progress; agent restart or same-attempt
// recovery requeues it at the first unfinished stage without running the
// command again. The same-workdir reuse fence is dropped (by runWorker) only
// once complete custody is durably recorded; a failed snapshot or descriptor
// write keeps the original sources and the fence.
func (m *bgWorkManager) parkPublication(work *queuedPostJobWork, failures []string) {
	reason := strings.Join(failures, "; ")
	stage := resumePublicationStage(work, publicationFinalize)
	// Custody and measurement run on copies outside the lock; snapshot
	// readers observe the chain's new sources and byte counts together.
	retained := work.pw
	newlyRetained := retained.custodyDir == ""
	release, custodyErr := m.retainPublicationSources(&retained, stage < publicationFinalize)
	if custodyErr != nil {
		m.recordError(retained.jobID, "retain-publication", custodyErr)
	}
	measured := *work
	measured.pw = retained
	measurePublicationBytes(&measured)

	m.mu.Lock()
	work.pw = retained
	work.estimatedBytes, work.retainedBytes = measured.estimatedBytes, measured.retainedBytes
	work.workdirBytes, work.snapshotBytes = measured.workdirBytes, measured.snapshotBytes
	work.stage = stage
	work.retainedReason = reason
	work.parked = true
	persistErr := m.persistPublicationDescriptorLocked(work)
	if custodyErr == nil && newlyRetained && retained.custodyDir != "" {
		work.custodyDurable = persistErr == nil
		work.pendingRelease = append(work.pendingRelease, release...)
	}
	var releaseNow []string
	releaseRuntime := false
	if persistErr == nil && work.custodyDurable {
		releaseNow, work.pendingRelease = work.pendingRelease, nil
		releaseRuntime = work.pw.cleanupDir != ""
	}
	fence := publicationFence(work)
	m.mu.Unlock()
	pw := &work.pw
	if persistErr != nil {
		m.recordError(pw.jobID, "persist-publication", persistErr)
	}
	m.releaseOriginalSources(work.pw, releaseNow)
	if releaseRuntime {
		m.releaseRuntimeGenerationToCustody(work)
	}

	held := "no local sources were released"
	if fence != "" {
		held = fmt.Sprintf("no local sources were released and the reuse fence on %s stays held", fence)
	}
	switch {
	case custodyErr != nil && persistErr != nil:
		work.publicationDetail = fmt.Sprintf(
			"publication incomplete (%s); attempt-owned snapshot failed (%v) and the retention record could not be persisted (%v); %s",
			reason, custodyErr, persistErr, held)
	case custodyErr != nil:
		work.publicationDetail = fmt.Sprintf(
			"publication incomplete (%s); attempt-owned snapshot failed (%v); %s",
			reason, custodyErr, held)
	case persistErr != nil:
		work.publicationDetail = fmt.Sprintf(
			"publication incomplete (%s); retention record could not be persisted (%v); %s",
			reason, persistErr, held)
	default:
		work.publicationDetail = fmt.Sprintf(
			"publication incomplete (%s); attempt bytes retained at %s for retry on agent restart or same-attempt recovery",
			reason, pw.custodyDir)
	}

	_ = m.publishPublicationReport(work, requiredStateFor(work), runner.PublicationPending, time.Now())
	reuploadCompletion(pw.r2Bucket, pw.jobID, pw.runID, pw.logSnapshot)
	if summary, _ := summarizeJobCompletion(pw.logSnapshot, pw.jobID); summary.JobID != 0 {
		m.recordSummary(summary)
	}
	slog.Warn("post-job publication incomplete; chain parked for retry",
		"job_id", pw.jobID, "run_id", pw.runID, "resume_stage", work.stage.String(),
		"detail", work.publicationDetail)
}

// releaseRuntimeGenerationToCustody releases a parked chain's per-job runtime
// generation once complete custody and the descriptor naming it are durable,
// so a long-parked chain does not keep both copies. A refusal or failure is
// recorded and pw.cleanupDir is kept, so the release after durable
// publication retries the same generation under the cleanup-only debt path.
// On success the worker's next descriptor write drops the root.
func (m *bgWorkManager) releaseRuntimeGenerationToCustody(work *queuedPostJobWork) {
	if err := cleanupRuntimeGeneration(work.pw); err != nil {
		m.recordError(work.pw.jobID, "release-runtime-generation", err)
		slog.Warn("per-job runtime generation kept after custody; release retries after publication",
			"job_id", work.pw.jobID, "run_id", work.pw.runID, "root", work.pw.cleanupDir, "error", err)
		return
	}
	m.mu.Lock()
	work.pw.cleanupDir = ""
	m.mu.Unlock()
}

// releaseOriginalSources removes original sources whose ownership has been
// durably handed to custody. It never removes a filesystem root, the home
// directory or an ancestor of it, anything overlapping the publication store,
// or anything in the per-job runtime namespace, which is released only
// through its generation fence.
func (m *bgWorkManager) releaseOriginalSources(pw postJobWork, paths []string) {
	runtimeRoot := runner.PerJobRuntimeRoot(pw.jobID)
	for _, path := range paths {
		if !safeToReleaseSource(path) {
			m.recordError(pw.jobID, "release-original-source", fmt.Errorf("refusing to remove %q", path))
			continue
		}
		if clean := filepath.Clean(path); runtimeRoot != "" && (clean == runtimeRoot || pathWithin(runtimeRoot, clean)) {
			m.recordError(pw.jobID, "release-original-source",
				fmt.Errorf("refusing to remove %q: per-job runtime trees are released only through their generation fence", path))
			continue
		}
		if err := os.RemoveAll(path); err != nil {
			m.recordError(pw.jobID, "release-original-source", err)
		}
	}
}

func safeToReleaseSource(path string) bool {
	clean := filepath.Clean(path)
	if path == "" || !filepath.IsAbs(clean) || clean == filepath.Dir(clean) {
		return false
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		home = filepath.Clean(home)
		if clean == home || pathWithin(clean, home) {
			return false
		}
	}
	if store := publicationDescriptorRoot(); store != "" {
		if clean == store || pathWithin(clean, store) || pathWithin(store, clean) {
			return false
		}
	}
	return true
}

// resumeKnownPublication reports whether the attempt already has a
// publication chain in this manager. A parked chain is requeued at its first
// unfinished stage. This is the same-attempt recovery path; it never runs the
// command again. ctx bounds only the wait for admission capacity: on expiry
// the chain stays parked and retained, and the caller is refused.
func (m *bgWorkManager) resumeKnownPublication(ctx context.Context, jobID, runID int64) bool {
	key := publicationKey(jobID, runID)
	m.refreshUnknownCustody(key)
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, known := m.known[key]; !known {
		return false
	}
	m.resumeParkedLocked(ctx, key)
	return true
}

// refreshUnknownCustody re-probes a chain parked on unknown custody. It
// leaves that state only on positive evidence: complete custody to adopt, or
// confirmed absence of custody the descriptor never named (the original
// sources have stayed fenced since recovery).
func (m *bgWorkManager) refreshUnknownCustody(key string) {
	m.mu.Lock()
	work := m.parked[key]
	if work == nil || work.custodyUnknown == nil {
		m.mu.Unlock()
		return
	}
	probe := queuedPostJobWork{
		pw:             work.pw,
		resultsUpload:  work.resultsUpload,
		artifactResult: work.artifactResult,
		outputResult:   work.outputResult,
	}
	named := work.descriptorCustody
	custody := m.custodyPathFor(work.pw.jobID, work.pw.runID)
	m.mu.Unlock()

	adopted, err := loadPublicationCustody(custody, named, &probe.pw)
	if err == nil {
		if adopted {
			hydratePostJobAttempt(&probe.pw)
		}
		measurePublicationBytes(&probe)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.parked[key] != work || work.custodyUnknown == nil {
		return
	}
	if err != nil {
		work.custodyUnknown = err
		return
	}
	work.pw = probe.pw
	work.custodyUnknown = nil
	work.custodyDurable = adopted
	work.descriptorCustody = ""
	work.estimatedBytes, work.retainedBytes = probe.estimatedBytes, probe.retainedBytes
	work.workdirBytes, work.snapshotBytes = probe.workdirBytes, probe.snapshotBytes
	m.updatePublicationStateLocked(time.Time{})
}

func (m *bgWorkManager) resumeParkedLocked(ctx context.Context, key string) {
	work := m.parked[key]
	if work == nil {
		return
	}
	if work.custodyUnknown != nil {
		m.errors = append(m.errors, bgWorkError{
			JobID: work.pw.jobID, Op: "resume-publication",
			Err: fmt.Errorf("retained publication custody is unknown; the chain stays parked behind its reuse fence: %w", work.custodyUnknown),
		})
		return
	}
	for !m.closed && m.parked[key] == work && m.admissionBlockedLocked(work) {
		if ctx.Err() != nil {
			// The caller's admission budget expired: the chain stays parked
			// behind its fence with its descriptor and custody intact for a
			// later retry.
			return
		}
		if !m.condWaitAdmissionLocked(ctx) {
			return
		}
	}
	if ctx.Err() != nil || m.parked[key] != work {
		return
	}
	if m.closed {
		m.errors = append(m.errors, bgWorkError{
			JobID: work.pw.jobID, Op: "resume-publication", Err: errors.New("publication manager is closed"),
		})
		return
	}
	delete(m.parked, key)
	work.parked = false
	work.enqueuedAt = time.Now()
	// A chain parked behind a held fence keeps its single registration.
	if work.barrierDir == "" {
		work.barrierDir = publicationFence(work)
		m.registerUploadLocked(work.barrierDir)
	}
	m.wg.Add(1)
	m.queue = append(m.queue, work)
	m.updatePublicationStateLocked(time.Time{})
	m.cond.Broadcast()
}

func (m *bgWorkManager) tracksPublication(jobID, runID int64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.known[publicationKey(jobID, runID)]
	return ok
}

// protectedLogSnapshots names every log snapshot a chain in this manager
// still owns, including parked chains awaiting retry and original snapshots
// whose release awaits a durable descriptor.
func (m *bgWorkManager) protectedLogSnapshots() map[string]bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	protected := make(map[string]bool, len(m.known))
	for _, work := range m.known {
		if work.pw.logSnapshot != "" {
			protected[filepath.Clean(work.pw.logSnapshot)] = true
		}
		if work.pw.sources != nil && work.pw.sources.legacyLogSnapshot != "" {
			protected[filepath.Clean(work.pw.sources.legacyLogSnapshot)] = true
		}
		for _, path := range work.pendingRelease {
			protected[filepath.Clean(path)] = true
		}
	}
	return protected
}

// publicationOwnedLogSnapshots names the log snapshots referenced by durable
// publication descriptors in every scope. Descriptor and snapshot names share
// the <job>-<run> key, so an unreadable descriptor still protects its
// snapshot. An unreadable descriptor directory returns an error: unknown
// ownership never authorizes deletion.
func publicationOwnedLogSnapshots() (map[string]bool, error) {
	owned := map[string]bool{}
	root := publicationDescriptorRoot()
	if root == "" {
		return owned, nil
	}
	scopes, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return owned, nil
	}
	if err != nil {
		return nil, err
	}
	for _, scope := range scopes {
		if !scope.IsDir() {
			continue
		}
		dir := filepath.Join(root, scope.Name())
		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			name := entry.Name()
			if entry.IsDir() || !strings.HasSuffix(name, ".json") {
				continue
			}
			stem := strings.TrimSuffix(name, ".json")
			owned[filepath.Join(os.TempDir(), "weft-logs-job-"+stem)] = true
			data, readErr := os.ReadFile(filepath.Join(dir, name))
			if readErr != nil {
				continue
			}
			var d publicationDescriptor
			if json.Unmarshal(data, &d) == nil && d.LogSnapshot != "" {
				owned[filepath.Clean(d.LogSnapshot)] = true
			}
		}
	}
	return owned, nil
}

// descriptorWorkDirHint recovers the work_dir field from a descriptor that
// cannot be fully decoded (truncated, or from an unsupported version), so
// recovery can fence the workdir it names. It returns "" when no work_dir
// precedes the damage.
func descriptorWorkDirHint(data []byte) string {
	dec := json.NewDecoder(bytes.NewReader(data))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return ""
	}
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return ""
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return ""
		}
		if key, _ := keyTok.(string); key == "work_dir" {
			var dir string
			if json.Unmarshal(raw, &dir) != nil {
				return ""
			}
			return dir
		}
	}
	return ""
}
