package ops

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
)

// sealAdmissionCapture opens, seals, and closes a real capture lease in the
// private ledger, returning the durable sealed origin proof token. Fixture
// evidence must be genuine custody: the jobs INSERT validates every capture
// reference against the seal registry, and fabricated tokens are refused
// exactly as production refuses them.
func sealAdmissionCapture(t *testing.T, database *sql.DB, root string) string {
	t.Helper()
	lease, err := db.BeginPublicationUse(context.Background(), database, db.PublicationUseRequest{
		Project:     filepath.Base(root),
		ProjectRoot: root,
		Kind:        db.PublicationUseKindCapture,
	})
	if err != nil {
		t.Fatalf("begin fixture capture lease: %v", err)
	}
	ref, err := lease.SealCapture(context.Background())
	if err != nil {
		t.Fatalf("seal fixture capture: %v", err)
	}
	if err := lease.Close(); err != nil {
		t.Fatalf("close fixture capture lease: %v", err)
	}
	return ref.Token
}

// TestRecordQueuedJobCarriesPublicationAdmission pins the recording handoff:
// the submit-time sealed capture references travel on the submission
// identity's publication admission metadata and are persisted with the job
// metadata exactly as supplied, so the admitted job keeps the canonical
// origin proofs it was admitted with. Reusing the same immutable capture for
// a second admission (a batch) must not lose its origins either.
func TestRecordQueuedJobCarriesPublicationAdmission(t *testing.T) {
	database := db.SetupTestDB(t)
	primaryToken := sealAdmissionCapture(t, database, t.TempDir())
	overlayToken := sealAdmissionCapture(t, database, t.TempDir())
	publication := &db.PublicationAdmissionMetadata{
		OriginsKnown: true,
		Captures: []db.PublicationCaptureRef{
			{Token: primaryToken},
			{Token: overlayToken},
		},
	}
	params := QueueJobParams{
		Host:        "host-alpha",
		WorkingDir:  "/tmp/publication-admission",
		Command:     "python train.py",
		Description: "original-origin custody",
		Metadata:    &db.JobMetadata{Source: &db.JobSourceMetadata{Hash: strings.Repeat("a", 64)}},
		Publication: publication,
	}
	first, err := RecordQueuedJob(database, params)
	if err != nil {
		t.Fatalf("RecordQueuedJob: %v", err)
	}
	job, err := db.GetJobByID(database, first)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Metadata == nil || job.Metadata.Source == nil {
		t.Fatalf("job metadata = %+v, want the recorded source identity", job.Metadata)
	}
	if job.Metadata.Publication == nil {
		t.Fatal("admitted job lost its publication admission evidence")
	}
	if !job.Metadata.Publication.OriginsKnown {
		t.Fatal("admitted job did not carry the complete-origin declaration")
	}
	if len(job.Metadata.Publication.Captures) != 2 ||
		job.Metadata.Publication.Captures[0].Token != primaryToken ||
		job.Metadata.Publication.Captures[1].Token != overlayToken {
		t.Fatalf("admitted captures = %+v, want both sealed references in order", job.Metadata.Publication.Captures)
	}

	// Ordinary batch submission reusing the same immutable capture: no
	// one-shot consumption may drop the origins from the sibling admission.
	second, err := RecordQueuedJobContext(context.Background(), database, params)
	if err != nil {
		t.Fatalf("batch RecordQueuedJob: %v", err)
	}
	reused, err := db.GetJobByID(database, second)
	if err != nil {
		t.Fatalf("GetJobByID(batch): %v", err)
	}
	if reused.Metadata == nil || reused.Metadata.Publication == nil || len(reused.Metadata.Publication.Captures) != 2 || !reused.Metadata.Publication.OriginsKnown {
		t.Fatalf("batch job publication = %+v, want the reused immutable capture's origins", reused.Metadata)
	}
}

// TestRecordQueuedJobPublicationSurvivesNilMetadata pins that the admission
// evidence is not dropped when the caller supplied no other metadata: the
// publication block is the only submission-time metadata and must still reach
// the job row.
func TestRecordQueuedJobPublicationSurvivesNilMetadata(t *testing.T) {
	database := db.SetupTestDB(t)
	params := QueueJobParams{
		WorkingDir:  "/tmp/publication-only",
		Command:     "true",
		Description: "publication-only admission",
		Publication: &db.PublicationAdmissionMetadata{
			OriginsKnown: true,
			Captures:     []db.PublicationCaptureRef{{Token: sealAdmissionCapture(t, database, t.TempDir())}},
		},
	}
	jobID, err := RecordQueuedJob(database, params)
	if err != nil {
		t.Fatalf("RecordQueuedJob: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Metadata == nil || job.Metadata.Publication == nil || len(job.Metadata.Publication.Captures) != 1 || job.Metadata.Publication.Captures[0].Token != params.Publication.Captures[0].Token {
		t.Fatalf("job metadata = %+v, want the supplied publication evidence", job.Metadata)
	}
}

// TestRecordQueuedJobWithoutPublicationLeavesNoEmptyProof pins that a legacy
// submission with no origin evidence records no publication block: absence
// means unknown provenance, never an empty declaration of unrelated origins.
func TestRecordQueuedJobWithoutPublicationLeavesNoEmptyProof(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := RecordQueuedJob(database, QueueJobParams{
		Host:        "host-alpha",
		WorkingDir:  "/tmp/legacy-submission",
		Command:     "true",
		Description: "legacy admission",
	})
	if err != nil {
		t.Fatalf("RecordQueuedJob: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Metadata != nil && job.Metadata.Publication != nil {
		t.Fatalf("legacy admission recorded publication %+v; absence must stay unknown, not empty", job.Metadata.Publication)
	}
}
