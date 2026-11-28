package db

// Behavioral tests for durable original-origin capture custody: the fixed
// capture/admission APIs, same-transaction binding at the jobs insertion
// boundary, and evidence preservation across generic metadata writes.

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

func TestExternalLedgerObservationDoesNotAdmitOriginalReaders(t *testing.T) {
	for _, sameProject := range []bool{false, true} {
		name := "unrelated-project"
		if sameProject {
			name = "held-project"
		}
		t.Run(name, func(t *testing.T) {
			database := setupTestDB(t)
			heldRoot := t.TempDir()
			if _, err := EstablishPublicationFence(t.Context(), database, PublicationFenceRequest{
				Key: "publication", ProjectRoot: heldRoot,
				Holder: "publisher", Owner: "owner", AuthorizedBy: "test",
			}); err != nil {
				t.Fatal(err)
			}
			root, project := t.TempDir(), "unrelated"
			if sameProject {
				root, project = heldRoot, filepath.Base(heldRoot)
			}
			obs := ExternalJobObservation{
				ExternalJobID: "external-observation", RawStatus: "RUNNING",
				NormalizedStatus: StatusRunning, Command: "echo external",
				SubmittedFromWorkingDir: root, SubmittedFromProject: project,
			}
			binding, created, err := UpsertExternalJobFromObservation(database, obs)
			if err != nil {
				t.Fatalf("publication blocked observation of existing external work: %v", err)
			}
			if !created {
				t.Fatal("first external observation did not create its ledger identity")
			}
			obs.RawStatus, obs.NormalizedStatus = "SUCCEEDED", StatusCompleted
			refreshed, created, err := UpsertExternalJobFromObservation(database, obs)
			if err != nil {
				t.Fatal(err)
			}
			if created || refreshed.JobID != binding.JobID {
				t.Fatal("external observation changed its existing ledger identity")
			}
			job, err := GetJobByID(database, binding.JobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.Status != StatusCompleted {
				t.Fatalf("external completion was not reconciled: %s", job.Status)
			}
			pendingID, _, err := CreateExternalPendingJob(database, ExternalJobObservation{
				RawStatus: "submitted", NormalizedStatus: StatusQueued, Command: "echo pending",
				SubmittedFromWorkingDir: root, SubmittedFromProject: project,
			})
			if err != nil {
				t.Fatalf("publication blocked external ledger-before-submit bookkeeping: %v", err)
			}
			lease, err := BeginPublicationUse(t.Context(), database, PublicationUseRequest{
				JobID: pendingID, ProjectRoot: heldRoot, Kind: PublicationUseKindRead,
			})
			if err == nil {
				_ = lease.Close()
				t.Fatal("external bookkeeping admitted a new original reader under the held fence")
			}
			if !IsPublicationFenceRefusal(err) {
				t.Fatalf("unexpected original-reader refusal: %v", err)
			}
			if !sameProject {
				lease, err := BeginPublicationUse(t.Context(), database, PublicationUseRequest{
					ProjectRoot: root, Kind: PublicationUseKindRead,
				})
				if err != nil {
					t.Fatalf("unrelated physical original reader was blocked: %v", err)
				}
				if err := lease.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestSuccessorAttemptPublicationSupportsDetachedBorrower(t *testing.T) {
	for _, previousAttempt := range []bool{false, true} {
		name := "submission-fallback"
		if previousAttempt {
			name = "previous-attempt"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			database := setupTestDB(t)
			root := t.TempDir()
			publication := &PublicationAdmissionMetadata{
				OriginsKnown: true,
				Captures:     []PublicationCaptureRef{{Token: scopeSealCapture(t, database, root, nil)}},
			}
			prepared := PrepareSubmissionIdentity(root, SubmissionIdentity{Project: "source", Publication: publication})
			sourceID, err := recordQueuedWithIdentity(database, 0, "", root, "echo source", "", "", false, prepared)
			if err != nil {
				t.Fatal(err)
			}
			readRoot := root
			if previousAttempt {
				if _, err := CreateAttempt(database, sourceID, "host-alpha", nil, StatusQueued); err != nil {
					t.Fatal(err)
				}
				readRoot = t.TempDir()
				expanded := &PublicationAdmissionMetadata{
					OriginsKnown: true,
					Captures: []PublicationCaptureRef{
						publication.Captures[0], {Token: scopeSealCapture(t, database, readRoot, nil)},
					},
				}
				if err := SetJobMetadata(database, sourceID, &JobMetadata{Publication: expanded}); err != nil {
					t.Fatal(err)
				}
				if err := CloseAttempt(database, sourceID, StatusFailed, intPtr(1), 1); err != nil {
					t.Fatal(err)
				}
			}
			successorID, err := CreateAttempt(database, sourceID, "host-alpha", nil, StatusQueued)
			if err != nil {
				t.Fatal(err)
			}
			attempts, err := ListAttempts(database, sourceID)
			if err != nil {
				t.Fatal(err)
			}
			var selected *PublicationAdmissionMetadata
			for _, attempt := range attempts {
				if attempt.ID == successorID && attempt.Metadata != nil {
					selected = attempt.Metadata.Publication
				}
			}
			if _, err := EstablishPublicationFence(ctx, database, PublicationFenceRequest{
				Key: "unrelated-publication", ProjectRoot: t.TempDir(),
				Holder: "publisher", Owner: "owner", AuthorizedBy: "test",
			}); err != nil {
				t.Fatal(err)
			}
			packet := t.TempDir()
			borrowed := PrepareSubmissionIdentity(packet, SubmissionIdentity{Project: "borrower", Publication: selected})
			childID, err := recordQueuedWithIdentity(database, 0, "", packet, "echo borrowed", "", "", false, borrowed)
			if err != nil {
				t.Fatalf("successor's detached source borrower was blocked by an unrelated publication: %v", err)
			}
			if _, err := EstablishPublicationFence(ctx, database, PublicationFenceRequest{
				Key: "original-publication", ProjectRoot: readRoot,
				Holder: "publisher", Owner: "owner", AuthorizedBy: "test",
			}); err != nil {
				t.Fatal(err)
			}
			lease, err := BeginPublicationUse(ctx, database, PublicationUseRequest{
				JobID: childID, ProjectRoot: readRoot, Kind: PublicationUseKindRead,
			})
			if err != nil {
				t.Fatalf("detached borrower lost admitted custody of its selected original: %v", err)
			}
			if err := lease.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPublicationCaptureSealIsIdempotentAndDurableAcrossClose(t *testing.T) {
	database := setupTestDB(t)
	root := t.TempDir()
	lease, err := BeginPublicationUse(context.Background(), database, PublicationUseRequest{
		Project:     "proj",
		ProjectRoot: root,
		Paths:       []string{"a.bin"},
		Kind:        PublicationUseKindCapture,
	})
	if err != nil {
		t.Fatalf("begin capture lease: %v", err)
	}
	first, err := lease.SealCapture(context.Background())
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	second, err := lease.SealCapture(context.Background())
	if err != nil {
		t.Fatalf("re-seal: %v", err)
	}
	if first.Token == "" || first.Token != second.Token {
		t.Fatalf("seal tokens = %q / %q, want one idempotent durable token", first.Token, second.Token)
	}
	var sealedRows int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_capture_seals WHERE state = ?`,
		PublicationCaptureStateSealed).Scan(&sealedRows); err != nil {
		t.Fatal(err)
	}
	if sealedRows != 1 {
		t.Fatalf("%d sealed rows for one capture, want exactly one durable origin proof", sealedRows)
	}
	// The reading lease remains until explicit Close, and the proof survives
	// it.
	var leases int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_use_leases`).Scan(&leases); err != nil {
		t.Fatal(err)
	}
	if leases != 1 {
		t.Fatalf("%d lease rows, want the lease retained until explicit Close", leases)
	}
	if err := lease.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_capture_seals WHERE token = ? AND state = ?`,
		first.Token, PublicationCaptureStateSealed).Scan(&sealedRows); err != nil {
		t.Fatal(err)
	}
	if sealedRows != 1 {
		t.Fatalf("sealed origin proof did not survive capture completion: %d rows", sealedRows)
	}
	// Sealing after completion refuses: only an open capture can seal.
	if _, err := lease.SealCapture(context.Background()); err == nil {
		t.Fatal("seal after close must refuse")
	}
}

func TestPublicationEvidenceBindingIsAtomicWithAdmission(t *testing.T) {
	database := setupTestDB(t)
	prepared := PreparedSubmissionIdentity{
		identity:    SubmissionIdentity{Project: "proj"},
		publication: &PublicationAdmissionMetadata{OriginsKnown: true, Captures: []PublicationCaptureRef{{Token: "wc-missing"}}},
	}
	// The jobs INSERT and the capture binding share one transaction: the
	// refused binding must roll the admission back, leaving no job row and no
	// partial mapping behind.
	if _, err := recordQueuedWithIdentity(database, 0, "", "/tmp", "echo hi", "", "", false, prepared); err == nil {
		t.Fatal("unknown capture token must refuse at the insertion boundary")
	}
	var rows int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 0 {
		t.Fatalf("%d job rows survived a refused binding, want the same-transaction rollback", rows)
	}
	var mappings int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_capture_admissions`).Scan(&mappings); err != nil {
		t.Fatal(err)
	}
	if mappings != 0 {
		t.Fatalf("%d origin mappings survived a refused binding", mappings)
	}
}

func TestSetJobMetadataPreservesPublicationEvidence(t *testing.T) {
	database := setupTestDB(t)
	// The stored custody must be genuine: the admission boundary validates
	// every capture reference against the seal registry, so fixture evidence
	// is minted by the same native store the write lands in.
	root := t.TempDir()
	token := scopeSealCapture(t, database, root, []string{"a.bin"})
	res, err := database.Exec(`
		INSERT INTO jobs (working_dir, command, requested_status, project, project_root, job_metadata)
		VALUES ('/tmp', 'echo hi', 'queued', 'proj', ?,
		        json_set('{"publication":{"origins_known":true,"captures":[{}]}}', '$.publication.captures[0].token', ?))`,
		root, token)
	if err != nil {
		t.Fatal(err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}

	// A generic metadata write that knows nothing about publication evidence
	// must not rewrite admission custody, and its own fields must land.
	if err := SetJobMetadata(database, id, &JobMetadata{Attributes: map[string]string{"client": "test"}}); err != nil {
		t.Fatalf("set job metadata: %v", err)
	}
	var originsKnown, token2, client string
	if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.publication.origins_known'),
		json_extract(job_metadata, '$.publication.captures[0].token'),
		json_extract(job_metadata, '$.attributes.client') FROM jobs WHERE id = ?`, id).
		Scan(&originsKnown, &token2, &client); err != nil {
		t.Fatal(err)
	}
	if originsKnown != "1" || token2 != token || client != "test" {
		t.Fatalf("metadata after generic write = known %q token %q client %q, want evidence preserved and fields written", originsKnown, token2, client)
	}

	// Submission custody must survive the first generic metadata write after
	// a bare attempt becomes the metadata-carrying row.
	if _, err := database.Exec(`
		INSERT INTO job_attempts (job_id, host, attempt_number, status)
		VALUES (?, 'host', 1, 'queued')`,
		id); err != nil {
		t.Fatal(err)
	}
	if err := SetJobMetadata(database, id, &JobMetadata{Attributes: map[string]string{"client": "test2"}}); err != nil {
		t.Fatalf("set attempt metadata: %v", err)
	}
	if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.publication.captures[0].token')
		FROM job_attempts WHERE job_id = ? AND attempt_number = 1`, id).Scan(&token2); err != nil {
		t.Fatal(err)
	}
	if token2 != token {
		t.Fatalf("attempt metadata lost the publication evidence: token %q", token2)
	}
	for _, write := range []struct {
		name string
		call func() error
	}{
		{"latest attempt", func() error { return SetJobMetadata(database, id, nil) }},
		{"exact attempt", func() error {
			var attemptID int64
			if err := database.QueryRow(`SELECT id FROM job_attempts WHERE job_id = ? AND attempt_number = 1`, id).Scan(&attemptID); err != nil {
				return err
			}
			return SetJobAttemptMetadata(database, id, attemptID, nil)
		}},
	} {
		t.Run(write.name+" clears caller metadata without clearing custody", func(t *testing.T) {
			if err := SetJobMetadata(database, id, &JobMetadata{Attributes: map[string]string{"client": "clear-me"}}); err != nil {
				t.Fatal(err)
			}
			if err := write.call(); err != nil {
				t.Fatal(err)
			}
			var storedToken string
			var attributes sql.NullString
			if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.publication.captures[0].token'),
				json_extract(job_metadata, '$.attributes')
				FROM job_attempts WHERE job_id = ? AND attempt_number = 1`, id).Scan(&storedToken, &attributes); err != nil {
				t.Fatal(err)
			}
			if storedToken != token || attributes.Valid {
				t.Fatalf("cleared metadata = token %q attributes %v; want retained custody and cleared caller fields", storedToken, attributes)
			}
		})
	}
}
