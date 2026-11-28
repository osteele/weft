package cmd

// Behavioral regression tests for the scoped publication admission repairs:
// positively overlapping file-scope matching (a nonmatching capture of the
// same root stays admissible while a matching one refuses), unknown-closure
// gating, target-release generation invalidation with retained same-ID
// custody, the borrowed-ID drain fix, boundary capture validation that raw
// writers cannot bypass, and boundary observations of bound external-origin
// work and unknown closures. Every test drives the live SQLite boundary
// (migration 00104 triggers), real seals, and real fence receipts. No
// source-text, wiring, copy, or default-only assertions.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

// fenceRawInsertJob inserts a job row exactly the way a raw (non-weft)
// writer would, carrying the given job_metadata document verbatim, and
// returns the new row id.
func fenceRawInsertJob(t *testing.T, database *sql.DB, workDir, project, metadata string) int64 {
	t.Helper()
	res, err := database.Exec(`
		INSERT INTO jobs (working_dir, command, requested_status, project, project_root, created_at, job_metadata)
		VALUES (?, 'echo hi', 'queued', ?, ?, ?, ?)`,
		workDir, nullIfEmpty(project), nullIfEmpty(workDir), time.Now().Unix(), nullIfEmpty(metadata))
	if err != nil {
		t.Fatalf("raw job insert: %v", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatalf("raw job insert id: %v", err)
	}
	return id
}

// fenceRawInsertFailing attempts a raw insert and requires the boundary
// capture-evidence refusal, leaving no row behind.
func fenceRawInsertFailing(t *testing.T, database *sql.DB, workDir, project, metadata string) {
	t.Helper()
	var before int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs WHERE working_dir = ?`, workDir).Scan(&before); err != nil {
		t.Fatal(err)
	}
	_, err := database.Exec(`
		INSERT INTO jobs (working_dir, command, requested_status, project, project_root, created_at, job_metadata)
		VALUES (?, 'echo hi', 'queued', ?, ?, ?, ?)`,
		workDir, nullIfEmpty(project), nullIfEmpty(workDir), time.Now().Unix(), nullIfEmpty(metadata))
	if err == nil {
		t.Fatal("raw insert succeeded; want the boundary capture-evidence refusal")
	}
	var rows int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs WHERE working_dir = ?`, workDir).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != before {
		t.Fatalf("refused raw insert changed existing row count from %d to %d", before, rows)
	}
}

// fencePublicationMetadata renders an untrusted job_metadata publication
// document the way a raw writer would embed one.
func fencePublicationMetadata(known bool, tokens ...string) string {
	captures := make([]string, 0, len(tokens))
	for _, token := range tokens {
		captures = append(captures, fmt.Sprintf(`{"token":%q}`, token))
	}
	return fmt.Sprintf(`{"publication":{"origins_known":%t,"captures":[%s]}}`,
		known, strings.Join(captures, ","))
}

func fenceMustSubmit(t *testing.T, database *sql.DB, workDir, project string, publication *db.PublicationAdmissionMetadata) int64 {
	t.Helper()
	id, err := fenceSubmitPacket(t, database, workDir, project, publication)
	if err != nil {
		t.Fatalf("submission = %v; want admitted", err)
	}
	return id
}

func fenceMustRefuseScope(t *testing.T, database *sql.DB, workDir, project string, publication *db.PublicationAdmissionMetadata) {
	t.Helper()
	if _, err := fenceSubmitPacket(t, database, workDir, project, publication); err == nil {
		t.Fatal("submission succeeded; want the scope trigger refusal")
	}
}

func TestFenceScopeOverlapAdmitsNonmatchingCapturesAndRefusesMatchingOnes(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "a", 0o644)
	fenceWriteFile(t, root, "b.bin", "b", 0o644)

	tokenB := fenceSealCapture(t, database, root, []string{"b.bin"})
	tokenA := fenceSealCapture(t, database, root, []string{"a.bin"})
	tokenWhole := fenceSealCapture(t, database, root, nil)
	tokenMixed := fenceSealCapture(t, database, root, []string{"a.bin", "b.bin"})
	otherRoot := fenceTestProject(t)
	fenceWriteFile(t, otherRoot, "c.bin", "c", 0o644)
	tokenOther := fenceSealCapture(t, database, otherRoot, []string{"c.bin"})

	receipt, refusal, _, err := fenceRunStop(t, root, []string{"a.bin"}, "overlap-key",
		singleChange(t, root, "a.bin", fenceVector(t, root, "a.bin"), nil))
	if err != nil || refusal != nil {
		t.Fatalf("stop = %v, refusal %+v", err, refusal)
	}

	packetDir, packetProject := fencePacketDir(t, "overlap-packet")

	// The verified repair: a known, complete, positively nonmatching capture
	// of the same root is admitted while the fence holds a.bin — root-only
	// matching wrongly blocked it.
	boundJob := fenceMustSubmit(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: tokenB}},
	})
	var mappedRoot string
	if err := database.QueryRow(`SELECT project_root FROM publication_capture_admissions WHERE capture_token = ? AND job_id = ?`,
		tokenB, boundJob).Scan(&mappedRoot); err != nil {
		t.Fatalf("origin mapping: %v", err)
	}
	if mappedRoot != root {
		t.Fatalf("mapped origin = %q, want the sealed canonical root %q", mappedRoot, root)
	}

	// Matching scopes refuse: the fenced file itself, the unknown whole
	// project, and a mixed capture listing the fenced file.
	fenceMustRefuseScope(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: tokenA}},
	})
	fenceMustRefuseScope(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: tokenWhole}},
	})
	fenceMustRefuseScope(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: tokenMixed}},
	})

	// An unknown origin closure is not an empty complete origin set: with a
	// fence held it cannot slip through merely because the packet cwd or its
	// display name is unrelated.
	fenceMustRefuseScope(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{
		OriginsKnown: false, Captures: []db.PublicationCaptureRef{{Token: tokenB}},
	})
	fenceMustRefuseScope(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{OriginsKnown: false})

	// Genuinely complete, valid, nonmatching origins remain admissible —
	// this is not a global admission pause.
	fenceMustSubmit(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: tokenOther}},
	})

	// The release lifts the gate for unknown-closure work too: base release
	// invalidated nothing and the fence stayed honest throughout.
	if _, refusal, _, err := fenceRunRelease(t, receipt.Token, 0); err != nil || refusal != nil {
		t.Fatalf("release = %v, refusal %+v", err, refusal)
	}
	fenceMustSubmit(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{OriginsKnown: false})
}

func TestFenceTargetReleaseInvalidatesStaleSealsButRetainsCustody(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "base", 0o644)
	fenceWriteFile(t, root, "b.bin", "b", 0o644)

	// Captures sealed against the original root before anything happened,
	// and an accepted job durably bound to the a.bin proof.
	tokenA := fenceSealCapture(t, database, root, []string{"a.bin"})
	tokenB := fenceSealCapture(t, database, root, []string{"b.bin"})
	packetDir, packetProject := fencePacketDir(t, "generation-packet")
	boundJob := fenceMustSubmit(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: tokenA}},
	})

	// stop -> successful TARGET release advances the durable monotonic
	// history for exactly a.bin.
	base := fenceVector(t, root, "a.bin")
	target := fenceContentVector([]byte("published"), 0o600)
	receipt, refusal, _, err := fenceRunStop(t, root, []string{"a.bin"}, "generation-key",
		singleChange(t, root, "a.bin", base, target))
	if err != nil || refusal != nil {
		t.Fatalf("stop = %v, refusal %+v", err, refusal)
	}
	fenceWriteFile(t, root, "a.bin", "published", 0o600)
	released, refusal, _, err := fenceRunRelease(t, receipt.Token, 0)
	if err != nil || refusal != nil {
		t.Fatalf("release = %v, refusal %+v", err, refusal)
	}
	if released.ReleaseOutcome == nil || *released.ReleaseOutcome != db.PublicationFenceReleaseOutcomeTarget {
		t.Fatalf("release_outcome = %v, want target", released.ReleaseOutcome)
	}
	var generation int64
	if err := database.QueryRow(`SELECT generation FROM publication_scope_history WHERE project_root = ? AND path = ?`,
		root, "a.bin").Scan(&generation); err != nil {
		t.Fatalf("durable publication history missing: %v", err)
	}
	if generation != 1 {
		t.Fatalf("history generation = %d, want the first monotonic bump", generation)
	}

	// The old sealed a.bin token must NOT admit stale original bytes after
	// the target release — even submitted from an unrelated private packet
	// cwd, and even though its reading lease ended long ago.
	fenceRawInsertFailing(t, database, packetDir, packetProject, fencePublicationMetadata(true, tokenA))

	// A retained same-ID retry of the accepted logical work keeps its
	// genuine prior custody: its stale token was durably bound to this job
	// at admission, so its exact-ID upsert drains instead of revalidating
	// against the newer generation.
	if _, err := database.Exec(`
		INSERT INTO jobs (id, working_dir, command, requested_status, project, project_root, created_at)
		VALUES (?, ?, 'echo hi', 'queued', ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET requested_status = excluded.requested_status`,
		boundJob, packetDir, packetProject, packetDir, time.Now().Unix()); err != nil {
		t.Fatalf("retained same-ID retry = %v; genuine prior custody must keep accepted work drainable", err)
	}

	// No other job's old binding admits new stale work: a different job
	// presenting the same now-stale token refuses inside the boundary.
	fenceRawInsertFailing(t, database, packetDir, packetProject, fencePublicationMetadata(true, tokenA))

	// Drain the accepted work through its own status transition, then lift
	// the second fence (a base release: it invalidates nothing).
	if _, err := database.Exec(`UPDATE jobs SET requested_status = 'canceled' WHERE id = ?`, boundJob); err != nil {
		t.Fatal(err)
	}
	held, refusal, _, err := fenceRunStop(t, root, []string{"a.bin"}, "generation-key-2",
		singleChange(t, root, "a.bin", fenceVector(t, root, "a.bin"), nil))
	if err != nil || refusal != nil {
		t.Fatalf("second stop = %v, refusal %+v", err, refusal)
	}
	if _, refusal, _, err := fenceRunRelease(t, held.Token, 0); err != nil || refusal != nil {
		t.Fatalf("base release = %v, refusal %+v", err, refusal)
	}

	// A fresh capture begun after the releases binds the current generation
	// and admits, and the same-current-generation token may be reused for a
	// batch; the positively nonmatching b.bin token was never invalidated.
	tokenA2 := fenceSealCapture(t, database, root, []string{"a.bin"})
	first := fenceMustSubmit(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: tokenA2}},
	})
	second := fenceMustSubmit(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: tokenA2}},
	})
	if first == second {
		t.Fatal("same-current-generation batch reused one job id")
	}
	fenceMustSubmit(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: tokenB}},
	})
}

func TestFenceBaseReleaseInvalidatesNothing(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "base", 0o644)
	packetDir, packetProject := fencePacketDir(t, "base-release-packet")

	tokenA := fenceSealCapture(t, database, root, []string{"a.bin"})
	base := fenceVector(t, root, "a.bin")
	target := &db.PublicationFileVector{SHA256: strings.Repeat("cd", 32), Mode: "0600"}
	receipt, refusal, _, err := fenceRunStop(t, root, []string{"a.bin"}, "base-release-key",
		singleChange(t, root, "a.bin", base, target))
	if err != nil || refusal != nil {
		t.Fatalf("stop = %v, refusal %+v", err, refusal)
	}
	released, refusal, _, err := fenceRunRelease(t, receipt.Token, 0)
	if err != nil || refusal != nil {
		t.Fatalf("release = %v, refusal %+v", err, refusal)
	}
	if released.ReleaseOutcome == nil || *released.ReleaseOutcome != db.PublicationFenceReleaseOutcomeBase {
		t.Fatalf("release_outcome = %v, want base", released.ReleaseOutcome)
	}
	var history int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_scope_history`).Scan(&history); err != nil {
		t.Fatal(err)
	}
	if history != 0 {
		t.Fatalf("%d history rows after a base release; base must invalidate nothing", history)
	}
	fenceMustSubmit(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: tokenA}},
	})
}

func TestFenceDeletedJobCannotLeakDrainPermissionToBorrowedID(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "base", 0o644)
	project := filepath.Base(root)

	accepted := fenceInsertJob(t, database, project, root, time.Now().Unix()-120)
	var acceptedSeq int64
	if err := database.QueryRow(`SELECT admission_seq FROM publication_job_admissions WHERE job_id = ?`, accepted).Scan(&acceptedSeq); err != nil {
		t.Fatalf("accepted job admission record: %v", err)
	}

	fence := fenceStopDirect(t, database, root, "borrowed-key")

	// Deleting the job row takes its admission record with it.
	if _, err := database.Exec(`DELETE FROM jobs WHERE id = ?`, accepted); err != nil {
		t.Fatalf("delete accepted job: %v", err)
	}
	var admissions int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_job_admissions WHERE job_id = ?`, accepted).Scan(&admissions); err != nil {
		t.Fatal(err)
	}
	if admissions != 0 {
		t.Fatalf("deleted job kept %d admission records; a borrowed ID must not inherit drain permission", admissions)
	}

	// Reinserting the borrowed pre-cutoff ID — backdated or not — is new
	// work: it cannot acquire the former job's drain permission.
	for _, createdAt := range []any{time.Now().Unix() - 600, time.Now().Unix()} {
		if _, err := database.Exec(`
			INSERT INTO jobs (id, working_dir, command, requested_status, project, project_root, created_at)
			VALUES (?, '/tmp', 'echo', 'queued', ?, ?, ?)`,
			accepted, project, root, createdAt); err == nil {
			t.Fatal("borrowed pre-cutoff ID insert succeeded; want the scope trigger refusal")
		}
	}
	var rows int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs WHERE id = ?`, accepted).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 0 {
		t.Fatalf("refused borrowed-ID inserts left %d rows", rows)
	}

	// Once the fence is released the identity is free again, and it gets a
	// fresh, never-reused admission sequence.
	if _, err := db.ReleasePublicationFence(context.Background(), database, fence.Token, fence.Generation); err != nil {
		t.Fatalf("release: %v", err)
	}
	if _, err := database.Exec(`
		INSERT INTO jobs (id, working_dir, command, requested_status, project, project_root, created_at)
		VALUES (?, '/tmp', 'echo', 'queued', ?, ?, ?)`,
		accepted, project, root, time.Now().Unix()); err != nil {
		t.Fatalf("reinsert after release: %v", err)
	}
	var freshSeq int64
	if err := database.QueryRow(`SELECT admission_seq FROM publication_job_admissions WHERE job_id = ?`, accepted).Scan(&freshSeq); err != nil {
		t.Fatal(err)
	}
	if freshSeq <= acceptedSeq {
		t.Fatalf("reinserted ID reused sequence %d (old %d); the counter must never move back", freshSeq, acceptedSeq)
	}
}

func TestFenceRawWriterCannotBypassCaptureValidation(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "base", 0o644)
	packetDir, packetProject := fencePacketDir(t, "raw-writer-packet")
	ctx := context.Background()

	// A withdrawn ticket (capture closed without sealing) refuses forever.
	unsealed, err := db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{
		ProjectRoot: root, Kind: db.PublicationUseKindCapture})
	if err != nil {
		t.Fatalf("begin unsealed capture: %v", err)
	}
	if err := unsealed.Close(); err != nil {
		t.Fatalf("close unsealed capture: %v", err)
	}
	var withdrawn string
	if err := database.QueryRow(`SELECT token FROM publication_capture_seals WHERE state = ?`,
		db.PublicationCaptureStateWithdrawn).Scan(&withdrawn); err != nil {
		t.Fatal(err)
	}

	// A stale-generation token refuses after a target release.
	stale := fenceSealCapture(t, database, root, []string{"a.bin"})
	base := fenceVector(t, root, "a.bin")
	target := fenceContentVector([]byte("published"), 0o600)
	receipt, err := db.EstablishPublicationFence(ctx, database, db.PublicationFenceRequest{
		Key: "raw-stale-key", ProjectRoot: root, Paths: []string{"a.bin"},
		Change: singleChange(t, root, "a.bin", base, target), Holder: "h", Owner: "o", AuthorizedBy: "a",
	})
	if err != nil {
		t.Fatalf("establish: %v", err)
	}
	fenceWriteFile(t, root, "a.bin", "published", 0o600)
	if _, err := db.ReleasePublicationFence(ctx, database, receipt.Token, 0); err != nil {
		t.Fatalf("release: %v", err)
	}

	// A wrong-authority token cannot prove origin.
	wrongAuthority := fenceSealCapture(t, database, root, []string{"a.bin"})
	if _, err := database.Exec(`UPDATE publication_capture_seals SET authority_id = 'wa-foreign' WHERE token = ?`, wrongAuthority); err != nil {
		t.Fatal(err)
	}

	fenceRawInsertFailing(t, database, packetDir, packetProject, fencePublicationMetadata(true, "wc-not-a-token"))
	fenceRawInsertFailing(t, database, packetDir, packetProject, fencePublicationMetadata(true, withdrawn))
	fenceRawInsertFailing(t, database, packetDir, packetProject, fencePublicationMetadata(true, stale))
	fenceRawInsertFailing(t, database, packetDir, packetProject, fencePublicationMetadata(true, wrongAuthority))
	// Malformed evidence refuses closed too.
	fenceRawInsertFailing(t, database, packetDir, packetProject,
		`{"publication":{"origins_known":true,"captures":["wc-not-an-object"]}}`)

	// A raw writer presenting a genuinely valid current token shares the
	// same boundary and is admitted like the native path.
	current := fenceSealCapture(t, database, root, []string{"a.bin"})
	if _, err := database.Exec(`
		INSERT INTO jobs (working_dir, command, requested_status, project, project_root, created_at, job_metadata)
		VALUES (?, 'echo hi', 'queued', ?, ?, ?, ?)`,
		packetDir, packetProject, packetDir, time.Now().Unix(),
		fencePublicationMetadata(true, current)); err != nil {
		t.Fatalf("raw insert with a valid current token = %v; raw writers share the same boundary", err)
	}
}

func TestFenceObservesBoundExternalOriginWorkAndUnknownClosures(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "base", 0o644)
	packetDir, packetProject := fencePacketDir(t, "observed-packet")

	// An admitted external-origin packet durably bound to this root: it
	// consumes this fence's scope even though its primary project_root is a
	// private packet directory, so it can never disappear from the fence.
	tokenR := fenceSealCapture(t, database, root, []string{"a.bin"})
	boundJob := fenceMustSubmit(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: tokenR}},
	})
	rawBoundJob := fenceRawInsertJob(t, database, packetDir+"/raw", packetProject,
		fencePublicationMetadata(true, tokenR))
	// Declared-incomplete and malformed closures: explicit observations,
	// never omitted, never terminalized for readiness.
	unknownClosure := fenceRawInsertJob(t, database, packetDir+"/u", packetProject,
		`{"publication":{"origins_known":false}}`)
	malformedClosure := fenceRawInsertJob(t, database, packetDir+"/m", packetProject,
		`{"publication":"oops"}`)
	// A source pin alone is not positive original-origin proof. Its incomplete
	// closure remains unknown rather than becoming an empty dependency set.
	pinOnly := fenceRawInsertJob(t, database, packetDir+"/p", packetProject,
		`{"source":{"pin":{"hash":"`+strings.Repeat("77", 32)+`"}}}`)

	receipt, refusal, _, err := fenceRunStop(t, root, []string{"a.bin"}, "observe-key",
		singleChange(t, root, "a.bin", fenceVector(t, root, "a.bin"), nil))
	if err != nil || refusal != nil {
		t.Fatalf("stop = %v, refusal %+v", err, refusal)
	}
	if receipt.State != db.PublicationFenceStateHeld {
		t.Fatalf("state = %q, want held with bound and unknown-closure work observed", receipt.State)
	}
	activeIDs := map[int64]bool{}
	for _, entry := range receipt.Observations.Active {
		activeIDs[entry.JobID] = true
	}
	if !activeIDs[boundJob] || !activeIDs[rawBoundJob] {
		t.Fatalf("native or raw admitted original disappeared from fence observations: %+v", receipt.Observations.Active)
	}
	if activeIDs[pinOnly] {
		t.Fatal("a valid source pin alone must not substitute for origin custody observations")
	}
	closureIDs := map[int64]string{}
	for _, entry := range receipt.Observations.LegacyUnknown {
		closureIDs[entry.JobID] = entry.Reason
	}
	for _, id := range []int64{unknownClosure, malformedClosure} {
		if closureIDs[id] != db.PublicationLegacyReasonUnknownClosure {
			t.Fatalf("job %d observation = %q, want %q (all: %v)", id, closureIDs[id], db.PublicationLegacyReasonUnknownClosure, receipt.Observations.LegacyUnknown)
		}
	}

	// The observation survives refreshes (nothing silently collected), and
	// the jobs leave only through their own status transitions.
	refreshed, refusal, _, err := fenceRunStatus(t, receipt.Token)
	if err != nil || refusal != nil {
		t.Fatalf("status = %v, refusal %+v", err, refusal)
	}
	if refreshed.State != db.PublicationFenceStateHeld {
		t.Fatalf("refreshed state = %q, want held", refreshed.State)
	}
	if _, err := database.Exec(`UPDATE jobs SET requested_status = 'canceled' WHERE id IN (?, ?, ?, ?, ?)`,
		boundJob, rawBoundJob, unknownClosure, malformedClosure, pinOnly); err != nil {
		t.Fatal(err)
	}
	drained, refusal, _, err := fenceRunStatus(t, receipt.Token)
	if err != nil || refusal != nil {
		t.Fatalf("status after drain = %v, refusal %+v", err, refusal)
	}
	if drained.State != db.PublicationFenceStateReady {
		t.Fatalf("state after honest drain = %q, want ready", drained.State)
	}
}

func TestFenceCommandsAreClassifiedForEdges(t *testing.T) {
	// The fence family writes the hub ledger, so every runnable fence
	// command must carry an explicit edge classification — an unclassified
	// command fails closed with a bug message instead of its real refusal.
	for _, path := range []string{"fence stop", "fence status", "fence release", "fence use"} {
		entry, ok := edgeCommandModes[path]
		if !ok {
			t.Errorf("%s has no edge-mode classification", path)
			continue
		}
		if entry.mode != edgeModeDisabled {
			t.Errorf("%s classified %s, want disabled (the fence ledger only exists on the hub)", path, entry.mode)
		}
	}
}

func TestFenceUseRandomFailureSurfacesHonestly(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	ctx := context.Background()

	lease, err := db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{
		Project: filepath.Base(root), ProjectRoot: root, Kind: db.PublicationUseKindCapture})
	if err != nil {
		t.Fatalf("begin capture use: %v", err)
	}

	previous := fenceUseRandomRead
	fenceUseRandomRead = func([]byte) (int, error) { return 0, errors.New("rand unavailable") }
	defer func() { fenceUseRandomRead = previous }()

	var out, errOut strings.Builder
	if sessionErr := runFenceUseSession(lease, db.PublicationUseKindCapture, strings.NewReader(""), &out, &errOut); sessionErr == nil {
		t.Fatal("random generation failure must exit truthfully, not return a placeholder handle")
	}
	if out.String() != "" {
		t.Fatalf("session emitted %q; a failed handle must never produce a fake receipt", out.String())
	}
	if !strings.Contains(errOut.String(), "session handle") {
		t.Fatalf("stderr = %q, want the honest handle failure", errOut.String())
	}
	var leases int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_use_leases`).Scan(&leases); err != nil {
		t.Fatal(err)
	}
	if leases != 1 {
		t.Fatalf("%d lease rows after the failed session, want the durable lease retained as unknown custody", leases)
	}
}

func TestFenceMetadataCannotBorrowAnotherAdmittedOriginalScope(t *testing.T) {
	for _, writer := range []string{"job metadata", "attempt metadata", "raw metadata", "same-id upsert"} {
		t.Run(writer, func(t *testing.T) {
			database := db.SetupTestDBWithOpen(t)
			rootA, rootB := fenceTestProject(t), fenceTestProject(t)
			fenceWriteFile(t, rootA, "a", "a", 0o644)
			fenceWriteFile(t, rootB, "b", "b", 0o644)
			tokenA := fenceSealCapture(t, database, rootA, []string{"a"})
			tokenB := fenceSealCapture(t, database, rootB, []string{"b"})
			packet, project := fencePacketDir(t, "scope-owner")
			jobID := fenceMustSubmit(t, database, packet, project, &db.PublicationAdmissionMetadata{
				OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: tokenB}},
			})
			var runID int64
			if writer == "attempt metadata" {
				var err error
				runID, err = db.CreateAttempt(database, jobID, "", nil, db.StatusQueued)
				if err != nil {
					t.Fatal(err)
				}
				if err := db.SetJobAttemptMetadata(database, jobID, runID, &db.JobMetadata{
					Publication: &db.PublicationAdmissionMetadata{OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: tokenB}}},
				}); err != nil {
					t.Fatal(err)
				}
			}
			receipt, refusal, _, err := fenceRunStop(t, rootA, []string{"a"}, "new-origin-guard",
				singleChange(t, rootA, "a", fenceVector(t, rootA, "a"), nil))
			if err != nil || refusal != nil || receipt.State != db.PublicationFenceStateReady {
				t.Fatalf("unrelated accepted work blocked the fence: %+v %+v %v", receipt, refusal, err)
			}
			fresh := &db.JobMetadata{Publication: &db.PublicationAdmissionMetadata{
				OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: tokenA}},
			}}
			switch writer {
			case "job metadata":
				err = db.SetJobMetadata(database, jobID, fresh)
			case "attempt metadata":
				err = db.SetJobAttemptMetadata(database, jobID, runID, fresh)
			case "raw metadata":
				_, err = database.Exec(`UPDATE jobs SET job_metadata=? WHERE id=?`, fencePublicationMetadata(true, tokenA), jobID)
			case "same-id upsert":
				_, err = database.Exec(`INSERT INTO jobs (id,working_dir,command,requested_status,project,project_root,created_at,job_metadata)
					VALUES (?,?,'echo hi','queued',?,?,?,?)
					ON CONFLICT(id) DO UPDATE SET job_metadata=excluded.job_metadata`,
					jobID, packet, project, packet, time.Now().Unix(), fencePublicationMetadata(true, tokenA))
			}
			if err == nil {
				t.Fatal("another original was laundered through an accepted nonmatching job")
			}
			var leaked int
			if err := database.QueryRow(`SELECT COUNT(*) FROM publication_capture_admissions WHERE job_id=? AND capture_token=?`, jobID, tokenA).Scan(&leaked); err != nil {
				t.Fatal(err)
			}
			if leaked != 0 {
				t.Fatal("refused metadata write left canonical custody behind")
			}
			current, refusal, _, err := fenceRunStatus(t, receipt.Token)
			if err != nil || refusal != nil || current.State != db.PublicationFenceStateReady {
				t.Fatalf("refused fresh scope changed publication readiness: %+v %+v %v", current, refusal, err)
			}
		})
	}
}

func TestFenceAttemptMetadataPreservesInheritedOriginalsWhenAddingFreshProof(t *testing.T) {
	for _, writer := range []string{"job", "attempt"} {
		t.Run(writer, func(t *testing.T) {
			database := db.SetupTestDBWithOpen(t)
			originalA, originalB := fenceTestProject(t), fenceTestProject(t)
			fenceWriteFile(t, originalA, "a", "a", 0o644)
			fenceWriteFile(t, originalB, "b", "b", 0o644)
			tokenA := fenceSealCapture(t, database, originalA, []string{"a"})
			tokenB := fenceSealCapture(t, database, originalB, []string{"b"})
			packet, project := fencePacketDir(t, "inherited-originals")
			jobID := fenceMustSubmit(t, database, packet, project, &db.PublicationAdmissionMetadata{
				OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: tokenA}},
			})
			runID, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE job_attempts SET job_metadata='{"cpu":{"mean":2}}' WHERE id=?`, runID); err != nil {
				t.Fatal(err)
			}
			fresh := &db.JobMetadata{Publication: &db.PublicationAdmissionMetadata{
				OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: tokenB}},
			}}
			if writer == "job" {
				err = db.SetJobMetadata(database, jobID, fresh)
			} else {
				err = db.SetJobAttemptMetadata(database, jobID, runID, fresh)
			}
			if err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.Metadata == nil || job.Metadata.Publication == nil {
				t.Fatal("fresh proof erased the publication record")
			}
			present := make(map[string]bool)
			for _, proof := range job.Metadata.Publication.Captures {
				present[proof.Token] = true
			}
			if !present[tokenA] || !present[tokenB] {
				t.Fatalf("fresh attempt metadata lost inherited original custody: %+v", job.Metadata.Publication.Captures)
			}
		})
	}
}
