package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/runner"
)

// writeOptionalManifest writes a manifest whose lines a job script appended,
// including the optional marker.
func writeOptionalManifest(t *testing.T, jobID int64, lines string) string {
	t.Helper()
	writeRawArtifactManifest(t, jobID, lines)
	return runner.ExpandTilde(artifacts.RemoteManifestPath(jobID))
}

func writeWorkFile(t *testing.T, workDir, rel, content string) {
	t.Helper()
	path := filepath.Join(workDir, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func dirByPath(t *testing.T, result runner.OutputUploadResult, dir string) runner.OutputDirUpload {
	t.Helper()
	for _, d := range result.Dirs {
		if d.Dir == dir {
			return d
		}
	}
	t.Fatalf("no Dirs entry for %q in %+v", dir, result.Dirs)
	return runner.OutputDirUpload{}
}

// wb394: a missing optional artifact is excused, so the upload stays ok.
func TestUploadArtifactManifestEntries_MissingOptionalIsAbsentAndUploadStaysOK(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	fakeRcloneOK(t)
	workDir := t.TempDir()
	writeWorkFile(t, workDir, "output/model.pt", "weights")
	writeOptionalManifest(t, 71, "output/model.pt\nlogs/vllm_server.log\toptional\n")
	calls := captureArtifactUploads(t)

	result := uploadArtifactManifestEntries(context.Background(), "bucket", 71, 1, workDir, nil)

	if result.Status != runner.UploadStatusOK {
		t.Fatalf("Status = %q, want ok; Dirs = %+v", result.Status, result.Dirs)
	}
	if got := dirByPath(t, result, "logs/vllm_server.log"); got.Status != runner.UploadStatusAbsent {
		t.Fatalf("optional entry = %+v, want absent", got)
	}
	if got := dirByPath(t, result, "output/model.pt"); got.Status != runner.UploadStatusOK {
		t.Fatalf("required entry = %+v, want ok", got)
	}
	if len(*calls) != 1 {
		t.Fatalf("uploads = %+v, want only the present file", *calls)
	}
}

// A required declaration that is missing still fails even beside an absent
// optional one.
func TestUploadArtifactManifestEntries_MissingRequiredStillFailsBesideAbsentOptional(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	fakeRcloneOK(t)
	workDir := t.TempDir()
	writeOptionalManifest(t, 72, "output/never.pt\nlogs/aux.log\toptional\n")

	result := uploadArtifactManifestEntries(context.Background(), "bucket", 72, 1, workDir, nil)

	if result.Status != runner.UploadStatusFailed {
		t.Fatalf("Status = %q, want failed; Dirs = %+v", result.Status, result.Dirs)
	}
	if got := dirByPath(t, result, "output/never.pt"); got.Status != runner.UploadStatusFailed {
		t.Fatalf("required entry = %+v, want failed", got)
	}
}

// A path named by --produces is required even when a script also declared it
// optional: the manifest parser lets the required declaration win.
func TestUploadArtifactManifestEntries_ProducedPathDeclaredOptionalStaysRequired(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	fakeRcloneOK(t)
	workDir := t.TempDir()
	writeOptionalManifest(t, 73,
		`{"job_id": 73, "artifacts": [{"path": "output/result.json"}]}`+"\n"+"output/result.json\toptional\n")

	result := uploadArtifactManifestEntries(context.Background(), "bucket", 73, 1, workDir, nil)

	if result.Status != runner.UploadStatusFailed {
		t.Fatalf("Status = %q, want failed for a required path; Dirs = %+v", result.Status, result.Dirs)
	}
	for _, d := range result.Dirs {
		if d.Status == runner.UploadStatusAbsent {
			t.Fatalf("entry %+v was excused, but the path is required", d)
		}
	}
}

// Only confirmed absence is excused: a permission error stays failed.
func TestUploadArtifactManifestEntries_OptionalWithPermissionErrorStaysFailed(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission errors are not observable as root")
	}
	t.Setenv("HOME", t.TempDir())
	fakeRcloneOK(t)
	workDir := t.TempDir()
	locked := filepath.Join(workDir, "locked")
	if err := os.Mkdir(locked, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
	writeOptionalManifest(t, 74, "locked/aux.log\toptional\n")

	result := uploadArtifactManifestEntries(context.Background(), "bucket", 74, 1, workDir, nil)

	if got := dirByPath(t, result, "locked/aux.log"); got.Status != runner.UploadStatusFailed {
		t.Fatalf("entry = %+v, want failed: a permission error is not confirmed absence", got)
	}
	if result.Status != runner.UploadStatusFailed {
		t.Fatalf("Status = %q, want failed", result.Status)
	}
}

// A source that exists but was modified after the attempt ended is a
// violation, not an absence, even for an optional declaration.
func TestUploadArtifactManifestEntries_OptionalModifiedAfterAttemptEndStaysFailed(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	fakeRcloneOK(t)
	workDir := t.TempDir()
	writeWorkFile(t, workDir, "logs/aux.log", "late")
	writeOptionalManifest(t, 75, "logs/aux.log\toptional\n")
	calls := captureArtifactUploads(t)
	end := time.Now().Add(-time.Hour).Unix()

	result := uploadArtifactManifestEntriesForAttempt(context.Background(), "bucket", 75, 1, workDir, nil, nil, end, 0)

	if got := dirByPath(t, result, "logs/aux.log"); got.Status != runner.UploadStatusFailed {
		t.Fatalf("entry = %+v, want failed", got)
	}
	if len(*calls) != 0 {
		t.Fatalf("uploads = %+v, want none for a fenced-out source", *calls)
	}
}

// A resolver failure that does not prove absence (for example a source outside
// retained custody) is unknown, so an optional declaration still fails.
func TestUploadArtifactManifestEntries_OptionalWithUnprovenResolveErrorStaysFailed(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	fakeRcloneOK(t)
	workDir := t.TempDir()
	manifestPath := writeOptionalManifest(t, 76, "logs/aux.log\toptional\n")
	resolve := func(string) (string, error) {
		return "", errors.New("artifact source is not held in retained publication custody")
	}

	result := uploadArtifactManifestFileFromSources(
		context.Background(), manifestPath, "bucket", 76, 1, workDir, resolve, nil, nil, 0, 0)

	if got := dirByPath(t, result, "logs/aux.log"); got.Status != runner.UploadStatusFailed {
		t.Fatalf("entry = %+v, want failed", got)
	}
}

// A resolved custody path that does not exist is confirmed absence.
func TestUploadArtifactManifestEntries_OptionalMissingInCustodyMirrorIsAbsent(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	fakeRcloneOK(t)
	workDir := t.TempDir()
	mirror := t.TempDir()
	manifestPath := writeOptionalManifest(t, 77, "logs/aux.log\toptional\n")
	resolve := func(logical string) (string, error) { return filepath.Join(mirror, filepath.Base(logical)), nil }

	result := uploadArtifactManifestFileFromSources(
		context.Background(), manifestPath, "bucket", 77, 1, workDir, resolve, nil, nil, 0, 0)

	if got := dirByPath(t, result, "logs/aux.log"); got.Status != runner.UploadStatusAbsent {
		t.Fatalf("entry = %+v, want absent", got)
	}
	if result.Status != runner.UploadStatusOK {
		t.Fatalf("Status = %q, want ok", result.Status)
	}
}

// An optional file that is present but whose transfer fails is a real failure.
func TestUploadArtifactManifestEntries_PresentOptionalTransferFailureStaysFailed(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	fakeRcloneOK(t)
	workDir := t.TempDir()
	writeWorkFile(t, workDir, "logs/aux.log", "log")
	writeOptionalManifest(t, 78, "logs/aux.log\toptional\n")
	previous := uploadArtifactObject
	uploadArtifactObject = func(context.Context, string, string, string, string, int64, int64, string, int64) error {
		return errors.New("upload stalled")
	}
	t.Cleanup(func() { uploadArtifactObject = previous })

	result := uploadArtifactManifestEntries(context.Background(), "bucket", 78, 1, workDir, nil)

	if got := dirByPath(t, result, "logs/aux.log"); got.Status != runner.UploadStatusFailed {
		t.Fatalf("entry = %+v, want failed", got)
	}
	if result.Status != runner.UploadStatusFailed {
		t.Fatalf("Status = %q, want failed", result.Status)
	}
}

// Merging an all-absent result with a failed one must read as failed, not
// partial: absent entries are excluded from the merged attempt count.
func TestMergeUploadResultsExcludesAbsentEntries(t *testing.T) {
	dst := runner.OutputUploadResult{Status: runner.UploadStatusOK, Dirs: []runner.OutputDirUpload{
		{Dir: "logs/aux.log", Status: runner.UploadStatusAbsent},
	}}
	src := runner.OutputUploadResult{Status: runner.UploadStatusFailed, Dirs: []runner.OutputDirUpload{
		{Dir: "output/model.pt", Status: runner.UploadStatusFailed, Error: "stalled"},
	}}

	mergeUploadResults(&dst, &src)

	if dst.Status != runner.UploadStatusFailed {
		t.Fatalf("merged Status = %q, want failed", dst.Status)
	}
	only := runner.OutputUploadResult{Dirs: []runner.OutputDirUpload{{Dir: "logs/aux.log", Status: runner.UploadStatusAbsent}}}
	empty := runner.OutputUploadResult{}
	mergeUploadResults(&only, &empty)
	if only.Status != runner.UploadStatusOK {
		t.Fatalf("all-absent merged Status = %q, want ok", only.Status)
	}
}

// The publication report must not let an absent optional entry fail the
// attempt's publication or masquerade as ready.
func TestArtifactPublicationReportAbsentOptionalDoesNotFailPublication(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	const jobID, runID = int64(79), int64(3)
	writeOptionalManifest(t, jobID, "output/model.pt\nlogs/aux.log\toptional\n")
	pw := postJobWork{jobID: jobID, runID: runID, workDir: t.TempDir()}
	upload := runner.OutputUploadResult{Status: runner.UploadStatusOK, Dirs: []runner.OutputDirUpload{
		{Dir: "output/model.pt", Status: runner.UploadStatusOK},
		{Dir: "logs/aux.log", Status: runner.UploadStatusAbsent, Error: "optional artifact not produced"},
	}}

	report, overall, reason := artifactPublicationReport(pw, upload, runner.PublicationReady, time.Unix(1234, 0))

	if overall != runner.PublicationReady || reason != "" || len(report) != 2 {
		t.Fatalf("report = (%+v, %q, %q), want overall ready", report, overall, reason)
	}
	if report[0].State != runner.PublicationReady {
		t.Fatalf("required entry state = %q, want ready", report[0].State)
	}
	if report[1].State != runner.PublicationAbsent || report[1].ReadyAt != nil {
		t.Fatalf("optional entry = %+v, want absent with no ready time", report[1])
	}
}

// A failed required artifact still fails the report alongside an absent one.
func TestArtifactPublicationReportFailedRequiredStillFailsBesideAbsent(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	const jobID, runID = int64(80), int64(3)
	writeOptionalManifest(t, jobID, "output/model.pt\nlogs/aux.log\toptional\n")
	pw := postJobWork{jobID: jobID, runID: runID, workDir: t.TempDir()}
	upload := runner.OutputUploadResult{Status: runner.UploadStatusFailed, Dirs: []runner.OutputDirUpload{
		{Dir: "output/model.pt", Status: runner.UploadStatusFailed, Error: "stalled"},
		{Dir: "logs/aux.log", Status: runner.UploadStatusAbsent},
	}}

	report, overall, _ := artifactPublicationReport(pw, upload, runner.PublicationFailed, time.Unix(1234, 0))

	if overall != runner.PublicationFailed || report[0].State != runner.PublicationFailed || report[1].State != runner.PublicationAbsent {
		t.Fatalf("report = %+v overall = %q", report, overall)
	}
}
