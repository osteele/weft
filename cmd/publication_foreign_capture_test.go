package cmd

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/edge"
	"github.com/osteele/weft/internal/ops"
)

func TestPublicationForeignCaptureDoesNotOpenLocalLedger(t *testing.T) {
	root := t.TempDir()
	content := []byte("print('foreign original')\n")
	if err := os.WriteFile(filepath.Join(root, "main.py"), content, 0o644); err != nil {
		t.Fatal(err)
	}
	forbidden := filepath.Join(t.TempDir(), "must-not-exist", "jobs.db")
	restore := db.SetDBPath(forbidden)
	defer restore()
	metadata, digest, body, capture, err := buildEdgeSourceClosure(t.Context(), root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Dir(forbidden)); !os.IsNotExist(err) {
		t.Fatalf("DB-less edge created or inspected a local ledger: %v", err)
	}
	sum := sha256.Sum256(body)
	if capture == nil || len(capture.Origins) != 1 || capture.Origins[0].Root != metadata.Pin.Roots[0].LocalPath || digest != "sha256:"+hex.EncodeToString(sum[:]) {
		t.Fatal("capture omitted its actual physical origin or digest")
	}
	compressed, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer compressed.Close()
	archive := tar.NewReader(compressed)
	for {
		header, err := archive.Next()
		if errors.Is(err, io.EOF) {
			t.Fatal("actual original file missing from closure")
		}
		if err != nil {
			t.Fatal(err)
		}
		if strings.TrimPrefix(header.Name, "./") == "main.py" {
			got, err := io.ReadAll(archive)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, content) {
				t.Fatal("captured source bytes differ from original")
			}
			break
		}
	}
}

func TestPublicationForeignOriginsDoNotAliasLocalPathsOrDiscardHubOrigins(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "original", 0o644)
	localToken := fenceSealCapture(t, database, root, []string{"a.bin"})
	_, refusal, _, err := fenceRunStop(t, root, []string{"a.bin"}, "foreign-namespace", singleChange(t, root, "a.bin", fenceVector(t, root, "a.bin"), nil))
	if err != nil || refusal != nil {
		t.Fatalf("establish local fence: %v %+v", err, refusal)
	}
	digest := "sha256:" + strings.Repeat("a", 64)
	makeRequest := func() *ops.QueueJobParams {
		return &ops.QueueJobParams{
			WorkingDir: root, Project: filepath.Base(root), Command: "echo foreign",
			Metadata: &db.JobMetadata{Source: &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{Roots: []db.JobSourcePinRootMetadata{{LocalPath: root, Hash: strings.Repeat("b", 64)}}}}},
		}
	}
	admission := &edge.Admission{SigningHost: "edge-alpha", Job: &edge.WeftJobPayload{SourceDigest: digest, SourceOrigins: &edge.SourceOriginCapture{SourceDigest: digest, Origins: []edge.SourceOrigin{{Root: root}}}}}
	request := makeRequest()
	foreignRoot, err := prepareEdgePublication(t.Context(), database, "hub", admission, request)
	if err != nil {
		t.Fatal(err)
	}
	request.EdgeProvenance = &db.EdgeSubmissionProvenance{SubmitterHost: admission.SigningHost, SourceProjectRoot: foreignRoot}
	jobID, err := ops.RecordQueuedJobContext(context.Background(), database, *request)
	if err != nil {
		t.Fatalf("positively foreign source with identical path falsely joined local fence: %v", err)
	}
	var localMappings int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_capture_admissions WHERE job_id=? AND project_root=?`, jobID, root).Scan(&localMappings); err != nil {
		t.Fatal(err)
	}
	if localMappings != 0 {
		t.Fatal("remote path string manufactured local physical custody")
	}
	mixed := makeRequest()
	mixed.Publication = &db.PublicationAdmissionMetadata{OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: localToken}}}
	mixedRoot, err := prepareEdgePublication(t.Context(), database, "hub", admission, mixed)
	if err != nil {
		t.Fatal(err)
	}
	mixed.EdgeProvenance = &db.EdgeSubmissionProvenance{SubmitterHost: admission.SigningHost, SourceProjectRoot: mixedRoot}
	if _, err := ops.RecordQueuedJobContext(context.Background(), database, *mixed); err == nil {
		t.Fatal("foreign capture laundered a matching earlier hub-original token")
	}
	var count int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("refused mixed packet left a job: %d %v", count, err)
	}
}

func TestPublicationFileScopedForeignCaptureAdmitsThroughLedgerBoundary(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := "/srv/edge/project"
	digest := "sha256:" + strings.Repeat("a", 64)
	request := &ops.QueueJobParams{
		WorkingDir: root, Project: "project", Command: "echo foreign",
		Metadata: &db.JobMetadata{Source: &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{
			Roots: []db.JobSourcePinRootMetadata{{LocalPath: root, Hash: strings.Repeat("b", 64)}},
		}}},
	}
	admission := &edge.Admission{SigningHost: "edge-alpha", Job: &edge.WeftJobPayload{
		SourceDigest: digest,
		SourceOrigins: &edge.SourceOriginCapture{SourceDigest: digest, Origins: []edge.SourceOrigin{{
			Root: root, Paths: []string{"data.bin"},
		}}},
	}}
	foreignRoot, err := prepareEdgePublication(t.Context(), database, "hub", admission, request)
	if err != nil {
		t.Fatal(err)
	}
	request.EdgeProvenance = &db.EdgeSubmissionProvenance{SubmitterHost: admission.SigningHost, SourceProjectRoot: foreignRoot}
	jobID, err := ops.RecordQueuedJobContext(t.Context(), database, *request)
	if err != nil {
		t.Fatalf("admit verified file-scoped foreign origin: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != db.StatusQueued || job.Metadata == nil || job.Metadata.Publication == nil ||
		!job.Metadata.Publication.OriginsKnown || len(job.Metadata.Publication.Captures) != 1 {
		t.Fatalf("admitted foreign custody = %+v, want a queued job retaining complete origin proof", job)
	}
}

func TestPublicationMissingOrEmptyProofCannotEvadeFenceThroughPacketDirectory(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "original", 0o644)
	_, refusal, _, err := fenceRunStop(t, root, []string{"a.bin"}, "unknown-origins", singleChange(t, root, "a.bin", fenceVector(t, root, "a.bin"), nil))
	if err != nil || refusal != nil {
		t.Fatalf("establish fence: %v %+v", err, refusal)
	}
	packet := t.TempDir()
	for _, metadata := range []string{"", `{}`, `{"publication":{"origins_known":true,"captures":[]}}`, `{"publication":{"origins_known":false}}`} {
		if _, err := database.Exec(`INSERT INTO jobs (command,working_dir,project_root,project,job_metadata) VALUES ('echo packet',?,?,?,?)`, packet, packet, "unrelated-packet", metadata); err == nil {
			t.Fatalf("raw writer admitted unknown original closure: %q", metadata)
		}
	}
	var count int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("refused raw packets left durable rows: %d %v", count, err)
	}
}

func TestPublicationForeignMalformedAndUnknownScopesStayDistinctFromStoreFailure(t *testing.T) {
	for _, name := range []string{"digest mismatch", "legacy packet", "same physical host", "unknown hub", "store unavailable"} {
		t.Run(name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			root := t.TempDir()
			digest := "sha256:" + strings.Repeat("a", 64)
			request := &ops.QueueJobParams{Metadata: &db.JobMetadata{Source: &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{Roots: []db.JobSourcePinRootMetadata{{LocalPath: root}}}}}}
			admission := &edge.Admission{SigningHost: "edge-alpha", Job: &edge.WeftJobPayload{SourceDigest: digest, SourceOrigins: &edge.SourceOriginCapture{SourceDigest: digest, Origins: []edge.SourceOrigin{{Root: root}}}}}
			hub := "hub"
			switch name {
			case "digest mismatch":
				admission.Job.SourceOrigins.SourceDigest = "sha256:" + strings.Repeat("b", 64)
			case "legacy packet":
				admission.Job.SourceOrigins = nil
			case "same physical host":
				hub = "edge-alpha"
			case "unknown hub":
				hub = ""
			case "store unavailable":
				if err := database.Close(); err != nil {
					t.Fatal(err)
				}
			}
			_, err := prepareEdgePublication(t.Context(), database, hub, admission, request)
			switch name {
			case "digest mismatch":
				if !errors.Is(err, db.ErrForeignPublicationScopeInvalid) {
					t.Fatalf("contradictory digest not rejected as malformed: %v", err)
				}
			case "store unavailable":
				if err == nil || errors.Is(err, db.ErrForeignPublicationScopeInvalid) {
					t.Fatalf("store observer failure became malformed source evidence: %v", err)
				}
			default:
				if err != nil || request.Publication == nil || request.Publication.OriginsKnown || len(request.Publication.Captures) != 0 {
					t.Fatalf("unproven physical namespace became complete: %+v %v", request.Publication, err)
				}
				var count int
				if err := database.QueryRow(`SELECT COUNT(*) FROM publication_capture_seals`).Scan(&count); err != nil || count != 0 {
					t.Fatalf("unknown origin minted custody: %d %v", count, err)
				}
			}
		})
	}
}
