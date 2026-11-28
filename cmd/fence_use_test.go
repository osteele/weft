package cmd

// Focused behavioral tests for the native external-reader ownership session
// (`weft fence use`) and the original-origin capture custody it feeds: real
// protocol lines over real pipes, real sealed capture rows, and the live
// migration-00104 admission boundary refusing sealed packets submitted from
// unrelated private directories. No source-text or wiring assertions.

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

// fenceRunUse drives the real `weft fence use` runner with the real flag
// globals and the given stdin script, returning every protocol line, any
// typed fence refusal envelope from Begin, the collected stderr, and the
// runner error.
func fenceRunUse(t *testing.T, root, kind, stdin string) (lines []fenceUseReceipt, refusal *db.PublicationFenceRefusalEnvelope, stderr string, err error) {
	t.Helper()
	previousProject, previousKind, previousPaths := fenceUseProject, fenceUseKind, fenceUsePaths
	t.Cleanup(func() {
		fenceUseProject, fenceUseKind, fenceUsePaths = previousProject, previousKind, previousPaths
	})
	fenceUseProject = root
	fenceUseKind = kind
	fenceUsePaths = nil

	var outBuf, errBuf bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetIn(strings.NewReader(stdin))
	cmd.SetOut(&outBuf)
	cmd.SetErr(&errBuf)
	err = runFenceUse(cmd, nil)
	for _, line := range strings.Split(strings.TrimSpace(outBuf.String()), "\n") {
		if line == "" {
			continue
		}
		var refusalEnvelope db.PublicationFenceRefusalEnvelope
		if json.Unmarshal([]byte(line), &refusalEnvelope) == nil && refusalEnvelope.SchemaVersion == db.PublicationFenceRefusalSchemaVersion {
			refusal = &refusalEnvelope
			continue
		}
		var receipt fenceUseReceipt
		if decodeErr := json.Unmarshal([]byte(line), &receipt); decodeErr != nil || receipt.SchemaVersion != db.PublicationUseSchemaVersion {
			t.Fatalf("fence use stdout line is not protocol JSON: %q (decode: %v)", line, decodeErr)
		}
		lines = append(lines, receipt)
	}
	return lines, refusal, errBuf.String(), err
}

// fenceSealCapture opens and seals a real capture session over root and
// closes the lease, returning the durable origin proof token.
func fenceSealCapture(t *testing.T, database *sql.DB, root string, paths []string) string {
	t.Helper()
	lease, err := db.BeginPublicationUse(context.Background(), database, db.PublicationUseRequest{
		Project:     filepath.Base(root),
		ProjectRoot: root,
		Paths:       paths,
		Kind:        db.PublicationUseKindCapture,
	})
	if err != nil {
		t.Fatalf("begin capture use over %s: %v", root, err)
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

// fencePacketDir creates a private packet working directory whose identity
// is positively verifiable (repo marker plus matching basename), like a real
// unpacked external payload: its own proven root, unrelated to any original.
func fencePacketDir(t *testing.T, name string) (string, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), name)
	if err := os.MkdirAll(filepath.Join(dir, ".git"), 0o755); err != nil {
		t.Fatalf("create packet dir: %v", err)
	}
	canonical, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatalf("canonicalize packet dir: %v", err)
	}
	return filepath.Clean(canonical), name
}

// fenceSubmitPacket records one queued job through the real submission
// identity path, carrying the given publication admission evidence. A refused
// submission leaves no rows: the caller's transaction rolls back.
func fenceSubmitPacket(t *testing.T, database *sql.DB, workDir, project string, publication *db.PublicationAdmissionMetadata) (int64, error) {
	t.Helper()
	ctx := context.Background()
	ident := db.PrepareSubmissionIdentity(workDir, db.SubmissionIdentity{
		Project:     project,
		Publication: publication,
	})
	tx, err := database.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin submission tx: %v", err)
	}
	jobID, err := db.RecordQueuedWithIdentityTx(tx, "", workDir, "echo hi", "packet job", "", ident)
	if err != nil {
		_ = tx.Rollback()
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return jobID, nil
}

func fenceSealRow(t *testing.T, database *sql.DB, token string) (state string, projectRoot string, authority string, kind string) {
	t.Helper()
	if err := database.QueryRow(`SELECT state, project_root, authority_id, kind FROM publication_capture_seals WHERE token = ?`, token).
		Scan(&state, &projectRoot, &authority, &kind); err != nil {
		t.Fatalf("read capture seal %q: %v", token, err)
	}
	return
}

func TestFenceUseSessionSealsADurableOriginProofAndCompletesOnlyOnClose(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "original contents", 0o644)
	ctx := context.Background()

	lease, err := db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{
		Project: filepath.Base(root), ProjectRoot: root, Paths: []string{"a.bin"}, Kind: db.PublicationUseKindCapture})
	if err != nil {
		t.Fatalf("begin capture use: %v", err)
	}

	var out, errOut bytes.Buffer
	sessionErr := runFenceUseSession(lease, db.PublicationUseKindCapture,
		strings.NewReader("{\"op\":\"seal\"}\n{\"op\":\"seal\"}\n{\"op\":\"close\"}\n"), &out, &errOut)
	if sessionErr != nil {
		t.Fatalf("session = %v (stderr: %s)", sessionErr, errOut.String())
	}

	var lines []fenceUseReceipt
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		var receipt fenceUseReceipt
		if err := json.Unmarshal([]byte(line), &receipt); err != nil {
			t.Fatalf("protocol line %q is not JSON: %v", line, err)
		}
		lines = append(lines, receipt)
	}
	if len(lines) != 4 {
		t.Fatalf("protocol lines = %d (%+v), want reading/sealed/sealed/closed", len(lines), lines)
	}
	begin, first, second, done := lines[0], lines[1], lines[2], lines[3]
	if begin.State != "reading" || begin.Kind != db.PublicationUseKindCapture || begin.Project != root || begin.Handle == "" {
		t.Fatalf("begin receipt = %+v, want reading over the canonical root with an opaque handle", begin)
	}
	if len(begin.Paths) != 1 || begin.Paths[0] != "a.bin" {
		t.Fatalf("begin paths = %v, want the declared relative scope", begin.Paths)
	}
	if first.State != "sealed" || first.CaptureRef == nil || !strings.HasPrefix(first.CaptureRef.Token, "wc-") {
		t.Fatalf("seal receipt = %+v, want an opaque capture_ref token", first)
	}
	if second.State != "sealed" || second.CaptureRef == nil || second.CaptureRef.Token != first.CaptureRef.Token {
		t.Fatalf("second seal receipt = %+v, want the idempotent same token %q", second, first.CaptureRef.Token)
	}
	if done.State != "closed" || done.Withdrawn {
		t.Fatalf("close receipt = %+v, want closed with the sealed proof retained", done)
	}

	// The proof is durable and survives capture completion and lease Close.
	state, sealRoot, authority, kind := fenceSealRow(t, database, first.CaptureRef.Token)
	if state != db.PublicationCaptureStateSealed || sealRoot != root || kind != db.PublicationUseKindCapture || authority == "" {
		t.Fatalf("sealed row = state %q root %q kind %q authority %q, want the sealed canonical origin", state, sealRoot, kind, authority)
	}
	var leases int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_use_leases`).Scan(&leases); err != nil {
		t.Fatal(err)
	}
	if leases != 0 {
		t.Fatalf("%d lease rows left after close, want the lease completed", leases)
	}
}

func TestFenceUseSealedPacketFromPrivateWorktreeIsRefusedWhileHeld(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "original contents", 0o644)
	ctx := context.Background()

	// The packet is captured at the original root, then submitted later from
	// a private tmp worktree with its own proven identity. The capture
	// predates the stop.
	token := fenceSealCapture(t, database, root, []string{"a.bin"})
	// A genuinely unrelated original origin, sealed the same way.
	otherRoot := fenceTestProject(t)
	fenceWriteFile(t, otherRoot, "b.bin", "other contents", 0o644)
	otherToken := fenceSealCapture(t, database, otherRoot, []string{"b.bin"})

	base := fenceVector(t, root, "a.bin")
	receipt, refusal, _, err := fenceRunStop(t, root, []string{"a.bin"}, "capture-hold-key", singleChange(t, root, "a.bin", base, nil))
	if err != nil || refusal != nil {
		t.Fatalf("stop = %v, refusal %+v", err, refusal)
	}
	if receipt.State != db.PublicationFenceStateReady {
		t.Fatalf("fence state = %q, want ready: a sealed proof is custody evidence, not a live consumer", receipt.State)
	}

	packetDir, packetProject := fencePacketDir(t, "packet")

	// The unrelated packet is admitted, and the insertion itself carries the
	// evidence and persists the full canonical origin mapping in the same
	// transaction as admission.
	otherJob, err := fenceSubmitPacket(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{
		OriginsKnown: true,
		Captures:     []db.PublicationCaptureRef{{Token: otherToken}},
	})
	if err != nil {
		t.Fatalf("unrelated origin submission = %v, want admitted (positive complete unrelated origins remain admissible)", err)
	}
	var mappedRoot string
	if err := database.QueryRow(`SELECT project_root FROM publication_capture_admissions WHERE capture_token = ? AND job_id = ?`,
		otherToken, otherJob).Scan(&mappedRoot); err != nil {
		t.Fatalf("origin mapping for unrelated job %d: %v", otherJob, err)
	}
	if mappedRoot != otherRoot {
		t.Fatalf("mapped origin = %q, want the sealed unrelated root %q", mappedRoot, otherRoot)
	}
	var evidenceToken string
	if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.publication.captures[0].token') FROM jobs WHERE id = ?`, otherJob).Scan(&evidenceToken); err != nil {
		t.Fatal(err)
	}
	if evidenceToken != otherToken {
		t.Fatalf("inserted evidence token = %q, want %q", evidenceToken, otherToken)
	}

	// The sealed packet that derives from the fenced original root cannot
	// become unrelated by being submitted from the private tmp worktree:
	// matching new admission refuses even though the capture predates the
	// stop.
	_, err = fenceSubmitPacket(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{
		OriginsKnown: true,
		Captures:     []db.PublicationCaptureRef{{Token: token}},
	})
	if err == nil || !strings.Contains(err.Error(), "publication fence holds this project scope") {
		t.Fatalf("sealed packet submission = %v, want the scope trigger refusal", err)
	}
	var packetJobs int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs WHERE project_root = ? AND job_metadata LIKE '%publication%'`, packetDir).Scan(&packetJobs); err != nil {
		t.Fatal(err)
	}
	if packetJobs != 1 { // only the admitted unrelated packet carries evidence
		t.Fatalf("%d evidence-carrying packet rows admitted, want only the unrelated one", packetJobs)
	}
	var mappings int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_capture_admissions WHERE capture_token = ?`, token).Scan(&mappings); err != nil {
		t.Fatal(err)
	}
	if mappings != 0 {
		t.Fatalf("the refused admission left %d origin mappings, want none", mappings)
	}

	status, refusal, _, err := fenceRunStatus(t, receipt.Token)
	if err != nil || refusal != nil {
		t.Fatalf("status = %v, refusal %+v", err, refusal)
	}
	if status.State != db.PublicationFenceStateReady {
		t.Fatalf("status = %+v, want ready (the admitted packets' proven origins are genuinely unrelated)", status)
	}

	// The frozen v2 release path is unchanged: base/target and handle
	// preservation still apply.
	if _, err := db.ReleasePublicationFence(ctx, database, receipt.Token, 0); err != nil {
		t.Fatalf("release: %v", err)
	}
}

func TestFenceUseUnknownWithdrawnAndWrongAuthorityTokensRefuse(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	packetDir, packetProject := fencePacketDir(t, "packet")
	ctx := context.Background()

	// An unsealed capture that is closed has its ticket withdrawn durably.
	lease, err := db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{
		Project: filepath.Base(root), ProjectRoot: root, Kind: db.PublicationUseKindCapture})
	if err != nil {
		t.Fatalf("begin capture use: %v", err)
	}
	if err := lease.Close(); err != nil {
		t.Fatalf("close unsealed capture: %v", err)
	}
	var withdrawnToken string
	if err := database.QueryRow(`SELECT token FROM publication_capture_seals WHERE state = ?`,
		db.PublicationCaptureStateWithdrawn).Scan(&withdrawnToken); err != nil {
		t.Fatalf("read withdrawn ticket: %v", err)
	}

	submit := func(token string) error {
		_, err := fenceSubmitPacket(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{
			OriginsKnown: true,
			Captures:     []db.PublicationCaptureRef{{Token: token}},
		})
		return err
	}

	var refusal *db.PublicationFenceRefusalError
	_, err = fenceSubmitPacket(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{
		OriginsKnown: true,
		Captures:     []db.PublicationCaptureRef{{Token: "wc-not-a-real-token"}},
	})
	if !errors.As(err, &refusal) || refusal.Refusal.Code != db.PublicationRefusalTokenUnknown {
		t.Fatalf("unknown token submission = %v, want token_unknown", err)
	}

	err = submit(withdrawnToken)
	if !errors.As(err, &refusal) || refusal.Refusal.Code != db.PublicationRefusalTokenUnknown {
		t.Fatalf("withdrawn token submission = %v, want token_unknown", err)
	}

	// A sealed token re-labeled with another authority cannot prove origin.
	token := fenceSealCapture(t, database, root, nil)
	if _, err := database.Exec(`UPDATE publication_capture_seals SET authority_id = 'wa-foreign' WHERE token = ?`, token); err != nil {
		t.Fatalf("tamper authority: %v", err)
	}
	err = submit(token)
	if !errors.As(err, &refusal) || refusal.Refusal.Code != db.PublicationRefusalTokenUnknown {
		t.Fatalf("wrong-authority token submission = %v, want token_unknown", err)
	}

	// Reuse of the immutable, valid capture across admissions (batch/retry)
	// never loses its origins.
	if _, err := database.Exec(`UPDATE publication_capture_seals SET authority_id = (SELECT value FROM publication_fence_settings WHERE key = 'authority_id') WHERE token = ?`, token); err != nil {
		t.Fatalf("restore authority: %v", err)
	}
	first, err := fenceSubmitPacket(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: token}}})
	if err != nil {
		t.Fatalf("first submission = %v", err)
	}
	second, err := fenceSubmitPacket(t, database, packetDir, packetProject, &db.PublicationAdmissionMetadata{
		OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: token}}})
	if err != nil {
		t.Fatalf("reused immutable capture submission = %v; batch/retry must not lose its origins", err)
	}
	for _, jobID := range []int64{first, second} {
		var sealedRoot string
		if err := database.QueryRow(`SELECT project_root FROM publication_capture_admissions WHERE capture_token = ? AND job_id = ?`,
			token, jobID).Scan(&sealedRoot); err != nil {
			t.Fatalf("origin mapping for job %d: %v", jobID, err)
		}
		if sealedRoot != root {
			t.Fatalf("job %d mapped origin = %q, want %q", jobID, sealedRoot, root)
		}
	}
}

func TestFenceUseEOFLeavesUnknownCustodyAndOnlyExplicitCloseCompletes(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "contents", 0o644)
	ctx := context.Background()

	// A read session whose owner vanishes (EOF) must not complete the lease.
	lease, err := db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{
		Project: filepath.Base(root), ProjectRoot: root, Kind: db.PublicationUseKindRead})
	if err != nil {
		t.Fatalf("begin read use: %v", err)
	}
	var out, errOut bytes.Buffer
	sessionErr := runFenceUseSession(lease, db.PublicationUseKindRead, strings.NewReader(""), &out, &errOut)
	if sessionErr == nil {
		t.Fatal("EOF session must exit truthfully non-zero, not complete the lease")
	}
	var leases int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_use_leases`).Scan(&leases); err != nil {
		t.Fatal(err)
	}
	if leases != 1 {
		t.Fatalf("%d lease rows after EOF, want the durable lease retained as unknown custody", leases)
	}

	// The unknown custody keeps a fence held: establish one now and confirm
	// the observation set carries the read lease.
	base := fenceVector(t, root, "a.bin")
	receipt, refusal, _, err := fenceRunStop(t, root, []string{"a.bin"}, "eof-custody-key", singleChange(t, root, "a.bin", base, nil))
	if err != nil || refusal != nil {
		t.Fatalf("stop = %v, refusal %+v", err, refusal)
	}
	if receipt.State != db.PublicationFenceStateHeld || len(receipt.Observations.Read) != 1 {
		t.Fatalf("fence = %+v, want held with the orphaned read lease observed", receipt)
	}

	// Only an explicit Close completes the read. After it, the fence drains
	// honestly to ready — no TTL and no force override was involved.
	if err := lease.Close(); err != nil {
		t.Fatalf("explicit close: %v", err)
	}
	drained, refusal, _, err := fenceRunStatus(t, receipt.Token)
	if err != nil || refusal != nil {
		t.Fatalf("status = %v, refusal %+v", err, refusal)
	}
	if drained.State != db.PublicationFenceStateReady || len(drained.Observations.Read) != 0 {
		t.Fatalf("status = %+v, want ready after the explicit close", drained)
	}
}

func TestFenceUseProtocolRefusalsKeepTheSessionAlive(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	ctx := context.Background()
	lease, err := db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{
		Project: filepath.Base(root), ProjectRoot: root, Kind: db.PublicationUseKindRead})
	if err != nil {
		t.Fatalf("begin read use: %v", err)
	}
	var out, errOut bytes.Buffer
	sessionErr := runFenceUseSession(lease, db.PublicationUseKindRead,
		strings.NewReader("not json\n{\"op\":\"bogus\"}\n{\"op\":\"seal\"}\n{\"op\":\"abort\"}\n"), &out, &errOut)
	if sessionErr != nil {
		t.Fatalf("session = %v (stderr %q)", sessionErr, errOut.String())
	}
	var lines []fenceUseReceipt
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		var receipt fenceUseReceipt
		if err := json.Unmarshal([]byte(line), &receipt); err != nil {
			t.Fatalf("protocol line %q: %v", line, err)
		}
		lines = append(lines, receipt)
	}
	if len(lines) != 5 {
		t.Fatalf("protocol lines = %d (%+v), want reading + three refusals + aborted", len(lines), lines)
	}
	if lines[1].State != "refused" || lines[1].Code != "invalid_input" {
		t.Fatalf("garbage line reply = %+v, want invalid_input refusal", lines[1])
	}
	if lines[2].State != "refused" || lines[2].Code != "invalid_op" || lines[2].Op != "bogus" {
		t.Fatalf("unknown op reply = %+v, want invalid_op refusal", lines[2])
	}
	if lines[3].State != "refused" || lines[3].Code != db.PublicationRefusalScopeInvalid || lines[3].Op != "seal" {
		t.Fatalf("seal on read reply = %+v, want scope_invalid refusal", lines[3])
	}
	if lines[4].State != "aborted" {
		t.Fatalf("abort reply = %+v, want aborted", lines[4])
	}
	var leases int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_use_leases`).Scan(&leases); err != nil {
		t.Fatal(err)
	}
	if leases != 0 {
		t.Fatalf("%d lease rows after abort, want the ownership withdrawn", leases)
	}
}

func TestFenceUseRegistersItsLeaseAtomicallyBeforeItsFirstReceipt(t *testing.T) {
	db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)

	// Begin must register the original-root lease before the first stdout
	// receipt: exactly one protocol line comes out, and EOF afterwards exits
	// truthfully with the durable row retained in unknown custody.
	lines, refusal, stderr, err := fenceRunUse(t, root, db.PublicationUseKindRead, "")
	if refusal != nil {
		t.Fatalf("begin refused: %+v", refusal)
	}
	if err == nil {
		t.Fatal("EOF without close must exit non-zero")
	}
	if len(lines) != 1 || lines[0].State != "reading" || lines[0].Project != root || lines[0].Kind != db.PublicationUseKindRead {
		t.Fatalf("receipts = %+v, want exactly the reading receipt over the canonical root", lines)
	}
	if !strings.Contains(stderr, "unknown custody") {
		t.Fatalf("stderr = %q, want the truthful unknown-custody exit", stderr)
	}
	database, err := db.Open()
	if err != nil {
		t.Fatalf("open ledger: %v", err)
	}
	defer database.Close()
	var leases int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_use_leases WHERE project_root = ?`, root).Scan(&leases); err != nil {
		t.Fatal(err)
	}
	if leases != 1 {
		t.Fatalf("%d durable leases for the session, want the row registered before the first receipt", leases)
	}
}

func TestFenceUseRefusesThroughTheTypedFenceEnvelopeWhenAScopeIsHeld(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "contents", 0o644)

	fence := fenceStopDirect(t, database, root, "use-held-key")

	_, refusal, _, err := fenceRunUse(t, root, db.PublicationUseKindCapture, "")
	if err == nil {
		t.Fatal("begin under a held fence must exit non-zero")
	}
	if refusal == nil || refusal.Code != db.PublicationRefusalScopeHeld || refusal.Fence == nil || refusal.Fence.Token != fence.Token {
		t.Fatalf("refusal = %+v, want scope_held naming the actually-held fence", refusal)
	}
	var leases int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_use_leases`).Scan(&leases); err != nil {
		t.Fatal(err)
	}
	if leases != 0 {
		t.Fatalf("%d leases registered by the refused begin, want none", leases)
	}
}

func TestFenceAdmissionOrderingDrainsSameSecondWorkAndRefusesBackdatedIDs(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "base", 0o644)
	project := filepath.Base(root)
	ctx := context.Background()

	// Accepted work recorded in the same second as the fence registration:
	// durable admission ordering — never second-resolution created_at —
	// defines pre-cutoff acceptance, so it drains.
	sameSecond := fenceInsertJob(t, database, project, root, time.Now().Unix())
	fence := fenceStopDirect(t, database, root, "ordering-key")
	if fence.Cutoff <= 0 {
		t.Fatalf("cutoff = %d, want the nonnegative opaque watermark boundary", fence.Cutoff)
	}

	// The same-second accepted row drains through its exact-ID upsert,
	// whatever created_at claims.
	if _, err := database.Exec(`
		INSERT INTO jobs (id, working_dir, command, requested_status, project, project_root, created_at)
		VALUES (?, '/tmp', 'echo', 'queued', ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET requested_status = excluded.requested_status`,
		sameSecond, project, root, time.Now().Unix()); err != nil {
		t.Fatalf("same-second accepted work must drain: %v", err)
	}

	// An arbitrary explicit id with a backdated created_at is new work: it
	// cannot game durable ordering into pre-cutoff acceptance.
	if _, err := database.Exec(`
		INSERT INTO jobs (id, working_dir, command, requested_status, project, project_root, created_at)
		VALUES (987654321, '/tmp', 'echo', 'queued', ?, ?, ?)`,
		project, root, time.Now().Unix()-600); err == nil {
		t.Fatal("backdated explicit-id insert must refuse while the fence holds")
	}
	var rows int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs WHERE id = 987654321`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 0 {
		t.Fatalf("refused backdated insert left %d rows", rows)
	}

	// Durable ordering: the admitted-before-fence sequence stays below the
	// fence's cutoff, and no sequence value was reused.
	var seq, cutoff int64
	if err := database.QueryRow(`SELECT admission_seq FROM publication_job_admissions WHERE job_id = ?`, sameSecond).Scan(&seq); err != nil {
		t.Fatal(err)
	}
	if err := database.QueryRow(`SELECT cutoff FROM publication_fences WHERE token = ?`, fence.Token).Scan(&cutoff); err != nil {
		t.Fatal(err)
	}
	if seq >= cutoff {
		t.Fatalf("accepted work seq %d >= cutoff %d; same-second accepted work must be pre-cutoff", seq, cutoff)
	}
	if _, err := db.ReleasePublicationFence(ctx, database, fence.Token, 0); err != nil {
		t.Fatalf("release: %v", err)
	}
}
