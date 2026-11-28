package cmd

import (
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
)

// publicationEvidence builds custody metadata with positively complete
// origins and the given opaque sealed tokens.
func publicationEvidence(tokens ...string) *db.PublicationAdmissionMetadata {
	meta := &db.PublicationAdmissionMetadata{OriginsKnown: true}
	for _, token := range tokens {
		meta.Captures = append(meta.Captures, db.PublicationCaptureRef{Token: token})
	}
	return meta
}

// sealFixtureCapture opens, seals, and closes a real capture lease over root
// in the owning database, returning the durable sealed origin proof token.
// Fixture evidence must be genuine custody minted by the same native store
// the submission admits against: fabricated tokens are refused by the
// publication admission boundary exactly as production refuses them.
func sealFixtureCapture(t *testing.T, database *sql.DB, root string) string {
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

// TestRunSourceOfCarriesExactSelectedAttemptPublication pins retained-source
// provenance through `weft run --source-of`: the submitted job carries the
// EXACT SELECTED attempt's publication refs and completeness — never another
// attempt's latest-job metadata, and never a fresh capture of the materialized
// view (the fresh-capture boundary refuses the whole run below).
func TestRunSourceOfCarriesExactSelectedAttemptPublication(t *testing.T) {
	database := db.SetupTestDB(t)
	h := newSourceOfHarness(t)
	proj := filepath.Join(t.TempDir(), "proj")

	writeSourceOfProject(t, proj, "snap-v1", 3, "7m")
	v1 := captureSourceOfFixture(t, database, h.store, proj, "python train.py")
	writeSourceOfProject(t, proj, "snap-v2", 4, "9m")
	v2 := captureSourceOfFixture(t, database, h.store, proj, "python train.py")
	if v1.Pin.Hash == v2.Pin.Hash {
		t.Fatal("fixture closures must differ")
	}
	// Genuine per-attempt custody minted by the native store: distinct real
	// sealed captures whose tokens survive admission validation.
	attemptOneToken := sealFixtureCapture(t, database, t.TempDir())
	attemptTwoToken := sealFixtureCapture(t, database, t.TempDir())

	srcID := recordSourceJob(t, database, proj, "python train.py", "snapshot-proj", withVerifiedExecution(v1))
	attempts, err := db.ListAttempts(database, srcID)
	if err != nil || len(attempts) != 1 {
		t.Fatalf("donor attempts = %+v err=%v", attempts, err)
	}
	if err := db.SetJobAttemptMetadata(database, srcID, attempts[0].ID, &db.JobMetadata{
		Source:      withVerifiedExecution(v1),
		Publication: publicationEvidence(attemptOneToken),
	}); err != nil {
		t.Fatalf("record attempt one custody: %v", err)
	}
	if err := db.MarkAttemptQueuedByID(database, srcID); err != nil {
		t.Fatal(err)
	}
	attempts, err = db.ListAttempts(database, srcID)
	if err != nil || len(attempts) != 2 || attempts[0].AttemptNumber != 2 {
		t.Fatalf("donor attempts after requeue = %+v err=%v", attempts, err)
	}
	if err := db.SetJobAttemptMetadata(database, srcID, attempts[0].ID, &db.JobMetadata{
		Source:      withVerifiedExecution(v2),
		Publication: publicationEvidence(attemptTwoToken),
	}); err != nil {
		t.Fatalf("record attempt two custody: %v", err)
	}
	if err := db.SetJobMetadata(database, srcID, &db.JobMetadata{
		Source:      withVerifiedExecution(v2),
		Publication: publicationEvidence(attemptTwoToken),
	}); err != nil {
		t.Fatalf("record latest-attempt custody: %v", err)
	}
	database.Close()

	for _, tc := range []struct {
		name       string
		attempt    string
		wantTokens []string
	}{
		{name: "historical attempt", attempt: "1", wantTokens: []string{attemptOneToken}},
		{name: "default latest attempt", attempt: "", wantTokens: []string{attemptOneToken, attemptTwoToken}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h.begin(t)
			runHost = "host-alpha"
			runNoSync = true
			runSourceOfRaw = ids.FormatJobID(srcID)
			runSourceAttemptRaw = tc.attempt
			out, err := runSourceOfCommand(t, "python train.py")
			if err != nil {
				t.Fatalf("runRun --source-of: %v\n%s", err, out)
			}
			if len(h.pinCalls) != 0 {
				t.Fatalf("--source-of captured the current tree: %v", h.pinCalls)
			}
			h.assertViewCleaned(t)

			readDB := openSourceOfDB(t)
			job := latestJob(t, readDB)
			if job.ID == srcID {
				t.Fatal("no new job identity was created")
			}
			if job.Metadata == nil || job.Metadata.Publication == nil {
				t.Fatalf("job metadata = %+v, want the reused closure's publication evidence", job.Metadata)
			}
			publication := job.Metadata.Publication
			if !publication.OriginsKnown || len(publication.Captures) != len(tc.wantTokens) {
				t.Fatalf("publication = %+v, want the selected attempt's full custody evidence %v", publication, tc.wantTokens)
			}
			for i, token := range tc.wantTokens {
				if publication.Captures[i].Token != token {
					t.Fatalf("publication capture %d = %q, want %q", i, publication.Captures[i].Token, token)
				}
			}
		})
	}
}

// TestRunSourceOfLegacyClosureKeepsProvenanceUnknown pins that a recorded
// closure whose attempt carries no publication evidence stays unknown: reuse
// must not invent complete origins for bytes it did not capture, and the
// unknown record must not become an empty proof.
func TestRunSourceOfLegacyClosureKeepsProvenanceUnknown(t *testing.T) {
	database := db.SetupTestDB(t)
	h := newSourceOfHarness(t)
	proj := filepath.Join(t.TempDir(), "proj")
	writeSourceOfProject(t, proj, "legacy-snap", 2, "5m")
	v1 := captureSourceOfFixture(t, database, h.store, proj, "python train.py")

	srcID := recordSourceJob(t, database, proj, "python train.py", "legacy-proj", withVerifiedExecution(v1))
	database.Close()

	h.begin(t)
	runHost = "host-alpha"
	runNoSync = true
	runSourceOfRaw = ids.FormatJobID(srcID)
	out, err := runSourceOfCommand(t, "python train.py")
	if err != nil {
		t.Fatalf("runRun --source-of: %v\n%s", err, out)
	}

	readDB := openSourceOfDB(t)
	job := latestJob(t, readDB)
	if job.Metadata == nil {
		t.Fatal("job recorded no metadata")
	}
	if job.Metadata.Publication != nil {
		t.Fatalf("legacy reuse recorded publication %+v; missing evidence must stay unknown, not an empty or invented proof", job.Metadata.Publication)
	}
}

// TestRunSourceOfMixedExternalTokensStayUnknown pins the token merge through
// the real submission path: externally captured proofs accompany the
// submission as declared origins, but they cannot establish missing native
// closure coverage — mixed completeness stays unknown.
func TestRunSourceOfMixedExternalTokensStayUnknown(t *testing.T) {
	database := db.SetupTestDB(t)
	h := newSourceOfHarness(t)
	proj := filepath.Join(t.TempDir(), "proj")
	writeSourceOfProject(t, proj, "legacy-snap", 2, "5m")
	v1 := captureSourceOfFixture(t, database, h.store, proj, "python train.py")

	srcID := recordSourceJob(t, database, proj, "python train.py", "legacy-proj", withVerifiedExecution(v1))
	// The declared external proof is a genuine sealed capture minted by the
	// same native store: the flag carries it verbatim and the store decides
	// whether it admits.
	externalToken := sealFixtureCapture(t, database, t.TempDir())
	database.Close()

	h.begin(t)
	runPublicationCaptureTokens = []string{externalToken}
	runHost = "host-alpha"
	runNoSync = true
	runSourceOfRaw = ids.FormatJobID(srcID)
	out, err := runSourceOfCommand(t, "python train.py")
	if err != nil {
		t.Fatalf("runRun --source-of: %v\n%s", err, out)
	}

	readDB := openSourceOfDB(t)
	job := latestJob(t, readDB)
	if job.Metadata == nil || job.Metadata.Publication == nil {
		t.Fatalf("job metadata = %+v, want the declared external proof carried with the submission", job.Metadata)
	}
	publication := job.Metadata.Publication
	if publication.OriginsKnown {
		t.Fatalf("publication = %+v; supplied tokens cannot establish missing native closure coverage", publication)
	}
	if len(publication.Captures) != 1 || publication.Captures[0].Token != externalToken {
		t.Fatalf("captures = %+v, want exactly the supplied external proof", publication.Captures)
	}
}

// TestRetryRefreshCapturesGenuinelyFreshEvidence pins the refresh-retry
// custody handoff: the refreshed closure's publication references are minted
// by this capture — never the old origins relabeled — and the ended attempt
// keeps its own recorded custody history untouched.
func TestRetryRefreshCapturesGenuinelyFreshEvidence(t *testing.T) {
	database := db.SetupTestDB(t)
	resetRunGlobals(t)
	proj := filepath.Join(t.TempDir(), "proj")
	writeSourceOfProject(t, proj, "refresh-proj", 2, "5m")

	jobID := recordSourceJob(t, database, proj, "python train.py", "refresh-proj", nil)
	oldToken := sealFixtureCapture(t, database, t.TempDir())
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Publication: publicationEvidence(oldToken)}); err != nil {
		t.Fatalf("record old custody evidence: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("load job: %v", err)
	}
	before := attemptRawMetadata(t, database, jobID, 1)

	prepared, err := prepareRetryProjectAndSource(database, job, true)
	if err != nil {
		t.Fatalf("prepare refreshed retry: %v", err)
	}
	if prepared.retained {
		t.Fatal("a refresh-retry preparation reported itself retained")
	}
	if prepared.source == nil || prepared.source.Pin == nil || prepared.source.Pin.Hash == "" {
		t.Fatalf("refreshed source = %+v, want a freshly captured closure", prepared.source)
	}
	publication := prepared.publication
	if publication == nil || !publication.OriginsKnown || len(publication.Captures) == 0 {
		t.Fatalf("refreshed publication = %+v, want the fresh capture's sealed complete evidence", publication)
	}
	for _, ref := range publication.Captures {
		if strings.TrimSpace(ref.Token) == "" {
			t.Fatalf("fresh capture carried an empty origin proof: %+v", publication.Captures)
		}
		if ref.Token == oldToken {
			t.Fatalf("refreshed publication %+v relabeled the old origins; it must carry this capture's own sealed references", publication.Captures)
		}
	}
	if job.Metadata != nil && job.Metadata.Publication != nil {
		for _, ref := range job.Metadata.Publication.Captures {
			if ref.Token == publication.Captures[0].Token {
				t.Fatalf("the loaded job's metadata was mutated with the fresh capture before admission")
			}
		}
	}
	if err := database.Close(); err != nil {
		t.Fatalf("close write database: %v", err)
	}
	database = openSourceOfDB(t)
	if after := attemptRawMetadata(t, database, jobID, 1); string(after) != string(before) {
		t.Fatalf("ended attempt's custody history was rewritten:\n got %s\nwant %s", after, before)
	}
}

// TestPersistentRetryMetadataCarriesPublication pins the retry metadata
// carrier: the publication admission evidence is a submission fact like the
// source identity it proves, so a fresh retry attempt inherits it instead of
// silently erasing admitted origins.
func TestPersistentRetryMetadataCarriesPublication(t *testing.T) {
	meta := &db.JobMetadata{
		Source: &db.JobSourceMetadata{
			Hash: "abc",
			Execution: &db.JobSourceExecutionMetadata{
				Verification: db.SourceVerificationVerified,
			},
		},
		Publication: publicationEvidence("retained-capture"),
	}
	out := persistentAttemptMetadata(meta)
	if out.Source == nil || out.Source.Execution != nil {
		t.Fatalf("retry source = %+v, want the recorded closure with execution evidence cleared", out.Source)
	}
	if out.Publication == nil || !out.Publication.OriginsKnown || len(out.Publication.Captures) != 1 || out.Publication.Captures[0].Token != "retained-capture" {
		t.Fatalf("retry metadata dropped or relabeled the custody evidence: %+v", out.Publication)
	}
	if out := persistentAttemptMetadata(nil); out != nil {
		t.Fatalf("persistentAttemptMetadata(nil) = %+v, want nil", out)
	}
}

// decodeJobMetadataRaw decodes one attempt's raw metadata for assertions.
func decodeJobMetadataRaw(t *testing.T, raw []byte) *db.JobMetadata {
	t.Helper()
	var meta db.JobMetadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatalf("decode attempt metadata %s: %v", raw, err)
	}
	return &meta
}
