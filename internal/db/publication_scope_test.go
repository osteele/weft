package db

// Behavioral tests for the durable publication history and Begin-bound
// origin generations: the lease binds its scope generation before the first
// original read, Seal retains it, the admitting boundary validates it, and
// metadata writes validate and append newly supplied evidence instead of
// dropping it. Real SQLite, real seals, real release history — no mocks.

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// scopeTestWrite writes a file under root and returns its physical vector.
func scopeTestWrite(t *testing.T, root, rel, content string, mode os.FileMode) *PublicationFileVector {
	t.Helper()
	path := filepath.Join(root, rel)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("create parent of %s: %v", rel, err)
	}
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatalf("write %s: %v", rel, err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod %s: %v", rel, err)
	}
	sum := sha256.Sum256([]byte(content))
	return &PublicationFileVector{SHA256: hex.EncodeToString(sum[:]), Mode: fmt.Sprintf("%04o", mode.Perm())}
}

// scopeSealCapture opens, seals, and closes a real capture lease over root,
// returning the durable origin proof token.
func scopeSealCapture(t *testing.T, database *sql.DB, root string, paths []string) string {
	t.Helper()
	lease, err := BeginPublicationUse(context.Background(), database, PublicationUseRequest{
		Project:     filepath.Base(root),
		ProjectRoot: root,
		Paths:       paths,
		Kind:        PublicationUseKindCapture,
	})
	if err != nil {
		t.Fatalf("begin capture lease over %s: %v", root, err)
	}
	ref, err := lease.SealCapture(context.Background())
	if err != nil {
		t.Fatalf("seal capture over %s: %v", root, err)
	}
	if err := lease.Close(); err != nil {
		t.Fatalf("close capture lease over %s: %v", root, err)
	}
	return ref.Token
}

// scopeReleaseTarget establishes a fence over rel whose declared base is the
// file's current content, publishes a new target, and releases with outcome
// target — advancing the durable publication history for that exact path.
func scopeReleaseTarget(t *testing.T, database *sql.DB, root, rel, baseContent string, baseMode os.FileMode, baseVector *PublicationFileVector, key string) {
	t.Helper()
	ctx := context.Background()
	publishedContent := "published-" + key
	// Capture the target vector from a probe write, then restore the base so
	// the stop can verify it.
	targetVector := scopeTestWrite(t, root, rel, publishedContent, 0o600)
	scopeTestWrite(t, root, rel, baseContent, baseMode)
	fence, err := EstablishPublicationFence(ctx, database, PublicationFenceRequest{
		Key: key, ProjectRoot: root, Paths: []string{rel},
		Change: []PublicationPathChange{{Path: rel, Base: baseVector, Target: targetVector}},
		Holder: "h", Owner: "o", AuthorizedBy: "a",
	})
	if err != nil {
		t.Fatalf("establish fence %s: %v", key, err)
	}
	scopeTestWrite(t, root, rel, publishedContent, 0o600)
	released, err := ReleasePublicationFence(ctx, database, fence.Token, fence.Generation)
	if err != nil {
		t.Fatalf("release fence %s: %v", key, err)
	}
	if released.ReleaseOutcome == nil || *released.ReleaseOutcome != PublicationFenceReleaseOutcomeTarget {
		t.Fatalf("release_outcome = %v, want target", released.ReleaseOutcome)
	}
}

// scopeValidateToken probes validatePublicationCaptureRefsTx inside a real
// transaction and returns its result without rolling anything back.
func scopeValidateToken(t *testing.T, database *sql.DB, jobID int64, publication *PublicationAdmissionMetadata) error {
	t.Helper()
	var validationErr error
	if err := RunWriteTxContext(context.Background(), database, "probe capture validation", func(tx *sql.Tx) error {
		validationErr = validatePublicationCaptureRefsTx(tx, jobID, publication)
		return nil
	}); err != nil {
		t.Fatalf("validation probe tx: %v", err)
	}
	return validationErr
}

func scopeInsertJob(t *testing.T, database *sql.DB, project, projectRoot, metadata string) int64 {
	t.Helper()
	var metadataArg any
	if metadata != "" {
		metadataArg = metadata
	}
	res, err := database.Exec(`
		INSERT INTO jobs (working_dir, command, requested_status, project, project_root, created_at, job_metadata)
		VALUES (?, 'echo hi', 'queued', ?, ?, ?, ?)`,
		projectRoot, project, projectRoot, time.Now().Unix(), metadataArg)
	if err != nil {
		t.Fatalf("insert fixture job: %v", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatalf("fixture job id: %v", err)
	}
	return id
}

func TestBeginPublicationUseBindsScopeGenerationBeforeSeal(t *testing.T) {
	database := setupTestDB(t)
	root := t.TempDir()

	lease, err := BeginPublicationUse(context.Background(), database, PublicationUseRequest{
		Project: "proj", ProjectRoot: root, Paths: []string{"a.bin"}, Kind: PublicationUseKindCapture})
	if err != nil {
		t.Fatalf("begin capture lease: %v", err)
	}
	var binds int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_lease_generations WHERE path = ?`, "a.bin").Scan(&binds); err != nil {
		t.Fatal(err)
	}
	if binds != 1 {
		t.Fatalf("%d Begin-time generation binds, want exactly one bound before the first original read", binds)
	}

	ref, err := lease.SealCapture(context.Background())
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	var watermark int64
	if err := database.QueryRow(`SELECT watermark FROM publication_capture_generations WHERE token = ? AND path = ?`,
		ref.Token, "a.bin").Scan(&watermark); err != nil {
		t.Fatalf("seal must retain the Begin-time generation binding: %v", err)
	}
	if watermark != 0 {
		t.Fatalf("watermark = %d, want the empty history watermark 0", watermark)
	}

	if err := lease.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_lease_generations`).Scan(&binds); err != nil {
		t.Fatal(err)
	}
	if binds != 0 {
		t.Fatalf("%d lease generation binds after Close, want the completed lease's binding retired", binds)
	}
	var retained int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_capture_generations WHERE token = ?`,
		ref.Token).Scan(&retained); err != nil {
		t.Fatal(err)
	}
	if retained != 1 {
		t.Fatalf("%d retained seal generation rows after Close, want the proof's binding kept", retained)
	}
}

func TestSealGenerationStalenessIsEnforcedAtTheStoreBoundary(t *testing.T) {
	database := setupTestDB(t)
	root := t.TempDir()
	baseVector := scopeTestWrite(t, root, "a.bin", "base", 0o644)

	stale := scopeSealCapture(t, database, root, []string{"a.bin"})
	scopeReleaseTarget(t, database, root, "a.bin", "base", 0o644, baseVector, "staleness-key")

	err := scopeValidateToken(t, database, 0, &PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []PublicationCaptureRef{{Token: stale}}})
	var refusal *PublicationFenceRefusalError
	if !errors.As(err, &refusal) {
		t.Fatalf("stale token validation = %v, want a typed refusal", err)
	}
	if refusal.Refusal.Code != PublicationRefusalScopeUnknown || !strings.Contains(refusal.Refusal.Message, "stale") {
		t.Fatalf("stale refusal = %+v, want scope_unknown naming the stale generation", refusal.Refusal)
	}

	// A capture begun after the release binds the current generation.
	fresh := scopeSealCapture(t, database, root, []string{"a.bin"})
	if err := scopeValidateToken(t, database, 0, &PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []PublicationCaptureRef{{Token: fresh}}}); err != nil {
		t.Fatalf("fresh token validation = %v, want nil", err)
	}

	// Genuine prior custody: a token durably bound to this job at admission
	// keeps working for THIS job's retained retry, while another job cannot
	// use the old binding to admit new stale work.
	boundJob := scopeInsertJob(t, database, "proj", "/tmp", "")
	if _, err := database.Exec(`
		INSERT INTO publication_capture_admissions (capture_token, job_id, project_root, created_at)
		VALUES (?, ?, ?, ?)`, stale, boundJob, root, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	if err := scopeValidateToken(t, database, boundJob, &PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []PublicationCaptureRef{{Token: stale}}}); err != nil {
		t.Fatalf("retained custody validation = %v, want nil for the same job", err)
	}
	otherJob := boundJob + 1
	if err := scopeValidateToken(t, database, otherJob, &PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []PublicationCaptureRef{{Token: stale}}}); err == nil {
		t.Fatal("another job's stale binding must not admit new stale work")
	}
}

func TestWholeRootScopeBindingCoversLaterReleasesOfAnyFile(t *testing.T) {
	database := setupTestDB(t)
	root := t.TempDir()
	baseVector := scopeTestWrite(t, root, "a.bin", "base", 0o644)

	// A whole-project capture (unknown scope) bound before the release.
	wholeBefore := scopeSealCapture(t, database, root, nil)
	scopeReleaseTarget(t, database, root, "a.bin", "base", 0o644, baseVector, "whole-key")
	if err := scopeValidateToken(t, database, 0, &PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []PublicationCaptureRef{{Token: wholeBefore}}}); err == nil {
		t.Fatal("a whole-root capture bound before any release must be stale after one")
	}

	// A whole-project capture bound after the release is current again.
	wholeAfter := scopeSealCapture(t, database, root, nil)
	if err := scopeValidateToken(t, database, 0, &PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []PublicationCaptureRef{{Token: wholeAfter}}}); err != nil {
		t.Fatalf("whole-root capture bound after the release = %v, want valid", err)
	}
}

func TestSetJobMetadataMergesValidatedPublicationEvidence(t *testing.T) {
	database := setupTestDB(t)
	root := t.TempDir()
	token1 := scopeSealCapture(t, database, root, []string{"a.bin"})
	token2 := scopeSealCapture(t, database, root, []string{"b.bin"})

	// Fresh-source evidence binds: validated, appended, durably bound to the
	// job, and persisted with the metadata.
	fresh := scopeInsertJob(t, database, "proj", "/tmp", "")
	if err := SetJobMetadata(database, fresh, &JobMetadata{
		Attributes: map[string]string{"client": "retry"},
		Publication: &PublicationAdmissionMetadata{
			OriginsKnown: true, Captures: []PublicationCaptureRef{{Token: token1}},
		}}); err != nil {
		t.Fatalf("set fresh evidence: %v", err)
	}
	var known, token, attrs string
	if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.publication.origins_known'),
		json_extract(job_metadata, '$.publication.captures[0].token'),
		json_extract(job_metadata, '$.attributes.client') FROM jobs WHERE id = ?`, fresh).
		Scan(&known, &token, &attrs); err != nil {
		t.Fatal(err)
	}
	if known != "1" || token != token1 || attrs != "retry" {
		t.Fatalf("stored evidence = known %q token %q client %q, want the new proofs bound, not dropped", known, token, attrs)
	}
	var bindings int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_capture_admissions WHERE capture_token = ? AND job_id = ?`,
		token1, fresh).Scan(&bindings); err != nil {
		t.Fatal(err)
	}
	if bindings != 1 {
		t.Fatalf("%d durable bindings for the fresh proof, want canonical custody recorded", bindings)
	}

	// Historical custody is preserved and new proofs append: the incomplete
	// legacy closure becomes complete only with validated fresh captures.
	// The stored historical proof is itself genuine sealed custody minted by
	// the native store, exactly as the admission boundary requires.
	tokenOld := scopeSealCapture(t, database, root, []string{"c.bin"})
	historic := scopeInsertJob(t, database, "proj", "/tmp",
		fmt.Sprintf(`{"publication":{"origins_known":false,"captures":[{"token":%q}]}}`, tokenOld))
	if err := SetJobMetadata(database, historic, &JobMetadata{
		Publication: &PublicationAdmissionMetadata{
			OriginsKnown: true, Captures: []PublicationCaptureRef{{Token: token2}},
		}}); err != nil {
		t.Fatalf("set append evidence: %v", err)
	}
	var count int
	if err := database.QueryRow(`SELECT json_array_length(job_metadata, '$.publication.captures'),
		json_extract(job_metadata, '$.publication.origins_known') FROM jobs WHERE id = ?`, historic).
		Scan(&count, &known); err != nil {
		t.Fatal(err)
	}
	if count != 2 || known != "1" {
		t.Fatalf("merged evidence = %d captures known %s, want historical custody retained plus the fresh proof", count, known)
	}

	// Invalid evidence refuses the whole write instead of being dropped.
	if err := SetJobMetadata(database, historic, &JobMetadata{
		Publication: &PublicationAdmissionMetadata{
			OriginsKnown: true, Captures: []PublicationCaptureRef{{Token: "wc-nope"}},
		}}); err == nil {
		t.Fatal("unknown capture evidence must refuse the metadata write")
	}
	var unchanged int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs WHERE id = ? AND json_extract(job_metadata, '$.publication.captures[0].token') = ?`,
		historic, tokenOld).Scan(&unchanged); err != nil {
		t.Fatal(err)
	}
	if unchanged != 1 {
		t.Fatal("the refused write must leave the stored custody untouched")
	}

	// A nil legacy value remains unknown: without supplied evidence nothing
	// is invented, and whatever the row carries is preserved verbatim.
	legacy := scopeInsertJob(t, database, "proj", "/tmp", "")
	if err := SetJobMetadata(database, legacy, &JobMetadata{Attributes: map[string]string{"client": "x"}}); err != nil {
		t.Fatalf("generic metadata write: %v", err)
	}
	var publication any
	if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.publication') FROM jobs WHERE id = ?`, legacy).
		Scan(&publication); err != nil {
		t.Fatal(err)
	}
	if publication != nil {
		t.Fatalf("nil-legacy job grew publication %v; missing evidence must not silently appear", publication)
	}
	if err := SetJobMetadata(database, historic, &JobMetadata{Attributes: map[string]string{"client": "y"}}); err != nil {
		t.Fatalf("preserve write: %v", err)
	}
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs WHERE id = ? AND json_array_length(job_metadata, '$.publication.captures') = 2`,
		historic).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatal("a generic metadata write must preserve the stored publication custody")
	}
}

func TestSetJobAttemptMetadataBindsSelectedAttemptEvidence(t *testing.T) {
	database := setupTestDB(t)
	root := t.TempDir()
	token := scopeSealCapture(t, database, root, []string{"a.bin"})

	job := scopeInsertJob(t, database, "proj", "/tmp", "")
	for _, number := range []int{1, 2} {
		if _, err := database.Exec(`INSERT INTO job_attempts (job_id, host, attempt_number, status) VALUES (?, 'host', ?, 'queued')`,
			job, number); err != nil {
			t.Fatal(err)
		}
	}
	var attempt1 int64
	if err := database.QueryRow(`SELECT id FROM job_attempts WHERE job_id = ? AND attempt_number = 1`, job).Scan(&attempt1); err != nil {
		t.Fatal(err)
	}
	if err := SetJobAttemptMetadata(database, job, attempt1, &JobMetadata{
		Publication: &PublicationAdmissionMetadata{
			OriginsKnown: true, Captures: []PublicationCaptureRef{{Token: token}},
		}}); err != nil {
		t.Fatalf("set selected-attempt evidence: %v", err)
	}
	var bound, unbound int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_capture_admissions WHERE capture_token = ? AND job_id = ?`,
		token, job).Scan(&bound); err != nil {
		t.Fatal(err)
	}
	if bound != 1 {
		t.Fatalf("%d bindings for the selected attempt's proof, want durable custody", bound)
	}
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ? AND attempt_number = 1
		AND json_extract(job_metadata, '$.publication.captures[0].token') = ?`, job, token).Scan(&bound); err != nil {
		t.Fatal(err)
	}
	if bound != 1 {
		t.Fatal("the selected attempt must carry its supplied evidence")
	}
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ? AND attempt_number = 2
		AND json_type(COALESCE(job_metadata, '{}'), '$.publication') IS NOT NULL`, job).Scan(&unbound); err != nil {
		t.Fatal(err)
	}
	if unbound != 0 {
		t.Fatal("another attempt's evidence must not leak onto the unselected attempt")
	}
}

func TestPublicationAdmissionRecordKeepsSequenceAndForgetsDeletedRows(t *testing.T) {
	database := setupTestDB(t)

	first := scopeInsertJob(t, database, "proj", "/tmp", "")
	second := scopeInsertJob(t, database, "proj", "/tmp", "")
	var seqFirst, seqSecond int64
	if err := database.QueryRow(`SELECT admission_seq FROM publication_job_admissions WHERE job_id = ?`, first).Scan(&seqFirst); err != nil {
		t.Fatal(err)
	}
	if err := database.QueryRow(`SELECT admission_seq FROM publication_job_admissions WHERE job_id = ?`, second).Scan(&seqSecond); err != nil {
		t.Fatal(err)
	}

	// Re-submitting accepted work keeps its original immutable sequence.
	if _, err := database.Exec(`
		INSERT INTO jobs (id, working_dir, command, requested_status, project, project_root)
		VALUES (?, '/tmp', 'echo', 'queued', 'proj', '/tmp')
		ON CONFLICT(id) DO UPDATE SET requested_status = excluded.requested_status`, first); err != nil {
		t.Fatalf("same-ID upsert: %v", err)
	}
	var reRead int64
	if err := database.QueryRow(`SELECT admission_seq FROM publication_job_admissions WHERE job_id = ?`, first).Scan(&reRead); err != nil {
		t.Fatal(err)
	}
	if reRead != seqFirst {
		t.Fatalf("upsert re-aged admission %d to %d; accepted work must never re-age", seqFirst, reRead)
	}

	// A deleted row forgets its admission; a reinsert of the identity is new
	// work with a fresh, never-reused sequence.
	if _, err := database.Exec(`DELETE FROM jobs WHERE id = ?`, first); err != nil {
		t.Fatal(err)
	}
	var forgotten int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_job_admissions WHERE job_id = ?`, first).Scan(&forgotten); err != nil {
		t.Fatal(err)
	}
	if forgotten != 0 {
		t.Fatalf("deleted job kept %d admission records", forgotten)
	}
	if _, err := database.Exec(`
		INSERT INTO jobs (id, working_dir, command, requested_status, project, project_root)
		VALUES (?, '/tmp', 'echo', 'queued', 'proj', '/tmp')`, first); err != nil {
		t.Fatalf("reinsert: %v", err)
	}
	if err := database.QueryRow(`SELECT admission_seq FROM publication_job_admissions WHERE job_id = ?`, first).Scan(&reRead); err != nil {
		t.Fatal(err)
	}
	if reRead <= seqSecond {
		t.Fatalf("reinsert reused sequence %d (latest prior %d); the counter must never move back", reRead, seqSecond)
	}
}

func TestPublicationRandomFailureSurfacesHonestly(t *testing.T) {
	database := setupTestDB(t)
	root := t.TempDir()

	previous := publicationRandomRead
	publicationRandomRead = func([]byte) (int, error) { return 0, errors.New("rand unavailable") }
	defer func() { publicationRandomRead = previous }()

	if _, err := EstablishPublicationFence(context.Background(), database, PublicationFenceRequest{
		Key: "rand-key", ProjectRoot: root, Holder: "h", Owner: "o", AuthorizedBy: "a",
	}); err == nil {
		t.Fatal("fence token generation failure must surface honestly, not mint a placeholder fence")
	}
	var fences int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_fences`).Scan(&fences); err != nil {
		t.Fatal(err)
	}
	if fences != 0 {
		t.Fatalf("%d fences registered by the failed stop", fences)
	}
	if _, err := BeginPublicationUse(context.Background(), database, PublicationUseRequest{
		ProjectRoot: root, Kind: PublicationUseKindRead}); err == nil {
		t.Fatal("lease path generation failure must surface honestly, not register a placeholder lease")
	}
	var leases int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_use_leases`).Scan(&leases); err != nil {
		t.Fatal(err)
	}
	if leases != 0 {
		t.Fatalf("%d leases registered by the failed begin", leases)
	}
}
