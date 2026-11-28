package cmd

// Race and admission-boundary tests for the scoped publication fence: real
// SQLite writer serialization between stop and admission, the migration-00104
// scope triggers exercised through live INSERT/UPDATE statements, and the
// BeginPublicationUse store boundary.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/appdirs"
	"github.com/osteele/weft/internal/db"
)

// fenceSecondPool opens an independent connection pool over the current test
// database, with the same immediate-txlock DSN production uses, so the race
// tests contend across pools exactly like two processes.
func fenceSecondPool(t *testing.T) *sql.DB {
	t.Helper()
	pool, err := sql.Open("sqlite", fmt.Sprintf(
		"file:%s?_pragma=busy_timeout(20000)&_pragma=foreign_keys(ON)&_txlock=immediate", db.Path()))
	if err != nil {
		t.Fatalf("open second pool: %v", err)
	}
	pool.SetMaxOpenConns(4)
	t.Cleanup(func() { _ = pool.Close() })
	return pool
}

func fenceStopDirect(t *testing.T, database *sql.DB, root string, key string) *db.PublicationFenceReceipt {
	t.Helper()
	fenceWriteFile(t, root, "a.bin", "base", 0o644)
	base := fenceVector(t, root, "a.bin")
	receipt, err := db.EstablishPublicationFence(context.Background(), database, db.PublicationFenceRequest{
		Key:          key,
		ProjectRoot:  root,
		Paths:        []string{"a.bin"},
		Change:       singleChange(t, root, "a.bin", base, nil),
		Holder:       "holder",
		Owner:        "owner",
		AuthorizedBy: "authorizer",
	})
	if err != nil {
		t.Fatalf("establish fence %s: %v", key, err)
	}
	return receipt
}

func TestFenceStopVsUseLeaseRaceNeverYieldsReadyPlusAdmittedConsumer(t *testing.T) {
	base := db.SetupTestDBWithOpen(t)
	pool := fenceSecondPool(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "base", 0o644)
	changeVec := fenceVector(t, root, "a.bin")
	ctx := context.Background()

	for round := 0; round < 12; round++ {
		key := fmt.Sprintf("race-use-%d", round)
		var (
			wg           sync.WaitGroup
			fenceReceipt *db.PublicationFenceReceipt
			fenceErr     error
			lease        *db.PublicationUseLease
			leaseErr     error
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			fenceReceipt, fenceErr = db.EstablishPublicationFence(ctx, base, db.PublicationFenceRequest{
				Key: key, ProjectRoot: root,
				Paths: []string{"a.bin"},
				Change: []db.PublicationPathChange{{
					Path:   "a.bin",
					Base:   changeVec,
					Target: changeVec,
				}},
				Holder: "h", Owner: "o", AuthorizedBy: "a",
			})
		}()
		go func() {
			defer wg.Done()
			lease, leaseErr = db.BeginPublicationUse(ctx, pool, db.PublicationUseRequest{
				Project:     filepath.Base(root),
				ProjectRoot: root,
				Kind:        db.PublicationUseKindRead,
			})
		}()
		wg.Wait()
		if fenceErr != nil {
			t.Fatalf("round %d: establish: %v", round, fenceErr)
		}

		var refusal *db.PublicationFenceRefusalError
		if leaseErr != nil {
			if !errors.As(leaseErr, &refusal) || refusal.Refusal.Code != db.PublicationRefusalScopeHeld {
				t.Fatalf("round %d: lease error = %v, want a scope_held refusal", round, leaseErr)
			}
		}
		if leaseErr == nil && fenceReceipt.State != db.PublicationFenceStateHeld {
			t.Fatalf("round %d: lease admitted while fence reported %q; the stop must observe the admitted lease", round, fenceReceipt.State)
		}
		if fenceReceipt.State == db.PublicationFenceStateReady && leaseErr == nil {
			t.Fatalf("round %d: ready fence plus admitted consumer", round)
		}
		// Whatever the interleaving, the fence's observations are honest:
		// held fences must carry the live lease.
		if fenceReceipt.State == db.PublicationFenceStateHeld {
			total := len(fenceReceipt.Observations.Read) + len(fenceReceipt.Observations.Capture)
			if leaseErr == nil && total != 1 {
				t.Fatalf("round %d: held fence observations = %+v, want the live lease", round, fenceReceipt.Observations)
			}
		}

		if lease != nil {
			if err := lease.Close(); err != nil {
				t.Fatalf("round %d: close lease: %v", round, err)
			}
			lease = nil
		}
		if _, err := db.ReleasePublicationFence(ctx, base, fenceReceipt.Token, fenceReceipt.Generation); err != nil {
			t.Fatalf("round %d: release: %v", round, err)
		}
	}
}

func TestFenceStopVsJobInsertRaceNeverYieldsReadyPlusMatchingAdmission(t *testing.T) {
	base := db.SetupTestDBWithOpen(t)
	pool := fenceSecondPool(t)
	root := fenceTestProject(t)
	project := filepath.Base(root)
	fenceWriteFile(t, root, "a.bin", "base", 0o644)
	changeVec := fenceVector(t, root, "a.bin")
	ctx := context.Background()

	for round := range 12 {
		key := fmt.Sprintf("race-insert-%d", round)
		command := fmt.Sprintf("echo race-%d", round)
		var (
			wg           sync.WaitGroup
			fenceReceipt *db.PublicationFenceReceipt
			fenceErr     error
			insertErr    error
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			fenceReceipt, fenceErr = db.EstablishPublicationFence(ctx, base, db.PublicationFenceRequest{
				Key: key, ProjectRoot: root,
				Paths: []string{"a.bin"},
				Change: []db.PublicationPathChange{{
					Path:   "a.bin",
					Base:   changeVec,
					Target: changeVec,
				}},
				Holder: "h", Owner: "o", AuthorizedBy: "a",
			})
		}()
		go func() {
			defer wg.Done()
			_, insertErr = pool.Exec(`
				INSERT INTO jobs (working_dir, command, requested_status, project, project_root, created_at)
				VALUES (?, ?, 'queued', ?, ?, ?)`, root, command, project, root, time.Now().Unix())
		}()
		wg.Wait()
		if fenceErr != nil {
			t.Fatalf("round %d: establish: %v", round, fenceErr)
		}

		var jobs int
		if err := base.QueryRow(`SELECT COUNT(*) FROM jobs WHERE project_root = ? AND command = ?`, root, command).Scan(&jobs); err != nil {
			t.Fatalf("round %d: count jobs: %v", round, err)
		}
		if insertErr == nil {
			// The insert won the writer: the stop must have observed the job
			// as active accepted work and stayed held.
			if jobs != 1 {
				t.Fatalf("round %d: insert reported success but %d jobs exist", round, jobs)
			}
			if fenceReceipt.State != db.PublicationFenceStateHeld {
				t.Fatalf("round %d: admitted insert with fence state %q", round, fenceReceipt.State)
			}
		} else {
			// The fence won: the insert must have been refused by the scope
			// trigger, and no row may exist.
			if jobs != 0 {
				t.Fatalf("round %d: refused insert left %d rows", round, jobs)
			}
		}

		// Drain any accepted work and release before the next round.
		if _, err := base.Exec(`UPDATE jobs SET requested_status = 'canceled' WHERE project_root = ? AND command = ?`, root, command); err != nil {
			t.Fatalf("round %d: drain: %v", round, err)
		}
		if _, err := db.ReleasePublicationFence(ctx, base, fenceReceipt.Token, fenceReceipt.Generation); err != nil {
			t.Fatalf("round %d: release: %v", round, err)
		}
	}
}

func TestFenceScopeTriggersAdmissionMatrix(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "base", 0o644)
	project := filepath.Base(root)

	// Positively accepted work exists before the fence: it must keep draining.
	accepted := fenceInsertJob(t, database, project, root, time.Now().Unix()-120)
	// Root repair needs genuine prior custody, not just a matching name.
	rootless := fenceInsertJob(t, database, project, "", time.Now().Unix()-120)
	token := fenceSealCapture(t, database, root, []string{"a.bin"})
	if err := db.SetJobMetadata(database, rootless, &db.JobMetadata{
		Publication: &db.PublicationAdmissionMetadata{
			OriginsKnown: true, Captures: []db.PublicationCaptureRef{{Token: token}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	unproven := fenceInsertJob(t, database, project, "", time.Now().Unix()-120)
	// A row rooted somewhere else entirely.
	elsewhere := fenceTestProject(t)
	elsewhereJob := fenceInsertJob(t, database, "elsewhere", elsewhere, time.Now().Unix()-120)

	fenceStopDirect(t, database, root, "matrix-key")

	assertInsertFails := func(name, query string, args ...any) {
		t.Helper()
		if _, err := database.Exec(query, args...); err == nil {
			t.Fatalf("%s: insert succeeded; want the scope trigger refusal", name)
		}
	}
	assertInsertOK := func(name, query string, args ...any) {
		t.Helper()
		if _, err := database.Exec(query, args...); err != nil {
			t.Fatalf("%s: insert failed: %v", name, err)
		}
	}

	// New work cannot enter the held scope — by root or by claimed name.
	assertInsertFails("new in-scope row", `
		INSERT INTO jobs (working_dir, command, requested_status, project, project_root, created_at)
		VALUES ('/tmp', 'echo', 'queued', ?, ?, ?)`, project, root, time.Now().Unix())
	assertInsertFails("new name-only row", `
		INSERT INTO jobs (working_dir, command, requested_status, project)
		VALUES ('/tmp', 'echo', 'queued', ?)`, project)

	// Accepted pre-cutoff work drains through its exact-ID upsert.
	assertInsertOK("accepted drain upsert", `
		INSERT INTO jobs (id, working_dir, command, requested_status, project, project_root, created_at)
		VALUES (?, '/tmp', 'echo', 'queued', ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET requested_status = excluded.requested_status`,
		accepted, project, root, time.Now().Unix()-120)
	// The same upsert cannot reauthorize another scope, and a fresh explicit
	// id inside the scope is still new work.
	assertInsertFails("scope reauthorization upsert", `
		INSERT INTO jobs (id, working_dir, command, requested_status, project, project_root, created_at)
		VALUES (?, '/tmp', 'echo', 'queued', 'elsewhere', ?, ?)
		ON CONFLICT(id) DO UPDATE SET project = excluded.project, project_root = excluded.project_root`,
		accepted, elsewhere, time.Now().Unix()-120)
	assertInsertFails("fresh explicit id in scope", `
		INSERT INTO jobs (id, working_dir, command, requested_status, project, project_root, created_at)
		VALUES (424242, '/tmp', 'echo', 'queued', ?, ?, ?)`, project, root, time.Now().Unix())

	// Only already-owned scope may repair identity; an old ID and a display
	// name cannot grant an unproven root, or shed/move a proven held root.
	assertInsertOK("identity repair attaches root", `
		UPDATE jobs SET project_root = ? WHERE id = ?`, root, rootless)
	assertInsertFails("unproven identity cannot attach held root", `
		UPDATE jobs SET project_root = ? WHERE id = ?`, root, unproven)
	assertInsertFails("shedding a held root", `
		UPDATE jobs SET project = ?, project_root = NULL WHERE id = ?`, project, rootless)
	assertInsertFails("moving a held root", `
		UPDATE jobs SET project_root = ? WHERE id = ?`, elsewhere, rootless)
	// Unrelated rows keep updating freely.
	assertInsertOK("unrelated row updates", `
		UPDATE jobs SET project = 'elsewhere-renamed' WHERE id = ?`, elsewhereJob)
	var renamed string
	if err := database.QueryRow(`SELECT project FROM jobs WHERE id = ?`, elsewhereJob).Scan(&renamed); err != nil {
		t.Fatal(err)
	}
	if renamed != "elsewhere-renamed" {
		t.Fatalf("unrelated project update = %q, want the requested name", renamed)
	}
	// Ordinary drain (status work) is untouched by the triggers.
	assertInsertOK("accepted work drains", `
		UPDATE jobs SET requested_status = 'canceled' WHERE id = ?`, accepted)
}

func TestFenceBeginPublicationUseBoundaryMatrix(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "base", 0o644)
	project := filepath.Base(root)
	// A real, canonical, unrelated origin directory.
	unrelatedRoot := fenceTestProject(t)
	ctx := context.Background()

	accepted := fenceInsertJob(t, database, project, root, time.Now().Unix()-120)
	fence := fenceStopDirect(t, database, root, "use-matrix-key")

	// Unbound new work is refused while the fence holds, and the refusal
	// carries the actually-held fence.
	_, err := db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{Project: project, ProjectRoot: root, Kind: db.PublicationUseKindRead})
	var refusal *db.PublicationFenceRefusalError
	if !errors.As(err, &refusal) || refusal.Refusal.Code != db.PublicationRefusalScopeHeld {
		t.Fatalf("unbound use = %v, want scope_held", err)
	}
	if refusal.Refusal.Fence == nil || refusal.Refusal.Fence.Token != fence.Token {
		t.Fatalf("refusal fence = %+v, want the held fence token", refusal.Refusal.Fence)
	}
	// An unbound request cannot present a display name instead of its
	// canonical original root, and it cannot present a nonexistent or copied
	// packet directory as the origin: the store validates the root.
	_, err = db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{Project: project, Kind: db.PublicationUseKindRead})
	if !errors.As(err, &refusal) || refusal.Refusal.Code != db.PublicationRefusalScopeInvalid {
		t.Fatalf("unbound use without a root = %v, want scope_invalid", err)
	}
	_, err = db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{Project: project, ProjectRoot: filepath.Join(root, "not-there"), Kind: db.PublicationUseKindRead})
	if !errors.As(err, &refusal) || refusal.Refusal.Code != db.PublicationRefusalScopeInvalid {
		t.Fatalf("unbound use with a nonexistent root = %v, want scope_invalid", err)
	}

	// Unknown identity never counts as empty.
	_, err = db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{Project: project, ProjectRoot: root, Kind: db.PublicationUseKindRead, JobID: 999999})
	if !errors.As(err, &refusal) || refusal.Refusal.Code != db.PublicationRefusalJobUnknown {
		t.Fatalf("missing job use = %v, want job_unknown", err)
	}

	// A caller cannot replace the owning job's project identity.
	_, err = db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{Project: "other", Kind: db.PublicationUseKindRead, JobID: accepted})
	if !errors.As(err, &refusal) || refusal.Refusal.Code != db.PublicationRefusalScopeConflict {
		t.Fatalf("scope conflict use = %v, want scope_conflict", err)
	}

	// Unrelated canonical origins stay admissible.
	unrelated, err := db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{Project: "unrelated", ProjectRoot: unrelatedRoot, Kind: db.PublicationUseKindCapture})
	if err != nil {
		t.Fatalf("unrelated project use: %v", err)
	}
	if unrelated.OriginalRoot() != unrelatedRoot {
		t.Fatalf("unrelated lease root = %q, want %q", unrelated.OriginalRoot(), unrelatedRoot)
	}
	if err := unrelated.Close(); err != nil {
		t.Fatalf("close unrelated lease: %v", err)
	}

	// A previously unrelated root becomes new held work, not a loan of the
	// accepted job's cutoff. The refusal identifies that root's actual fence.
	unownedFence := fenceStopDirect(t, database, unrelatedRoot, "unowned-use-key")
	_, err = db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{
		ProjectRoot: unrelatedRoot, Kind: db.PublicationUseKindRead, JobID: accepted,
	})
	if !errors.As(err, &refusal) || refusal.Refusal.Code != db.PublicationRefusalScopeHeld {
		t.Fatalf("unowned held origin use = %v, want scope_held", err)
	}
	if refusal.Refusal.Fence == nil || refusal.Refusal.Fence.Token != unownedFence.Token {
		t.Fatalf("unowned origin refusal names a different fence: %+v", refusal.Refusal.Fence)
	}

	// Accepted pre-cutoff work bound to the same root may proceed, and the
	// fence reports it under the read collection.
	acceptedLease, err := db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{Project: project, Kind: db.PublicationUseKindRead, JobID: accepted})
	if err != nil {
		t.Fatalf("accepted work use: %v", err)
	}
	status, err := db.PublicationFenceStatus(ctx, database, fence.Token)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if status.State != db.PublicationFenceStateHeld || len(status.Observations.Read) != 1 || status.Observations.Read[0].JobID != accepted {
		t.Fatalf("status = %+v, want the accepted job's read lease", status)
	}
	if err := acceptedLease.Close(); err != nil {
		t.Fatalf("close accepted lease: %v", err)
	}
	if err := acceptedLease.Close(); err != nil {
		t.Fatalf("second Close must be free: %v", err)
	}

	// After explicit release, unbound work is admissible again.
	if _, err := db.ReleasePublicationFence(ctx, database, fence.Token, 0); err != nil {
		t.Fatalf("release: %v", err)
	}
	unbound, err := db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{Project: project, ProjectRoot: root, Kind: db.PublicationUseKindRead})
	if err != nil {
		t.Fatalf("unbound use after release: %v", err)
	}
	if err := unbound.Close(); err != nil {
		t.Fatalf("close unbound lease: %v", err)
	}
}

func TestFencePathScopesMatchExactlyAndUnknownCoversEverything(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "a", 0o644)
	fenceWriteFile(t, root, "b.bin", "b", 0o644)
	project := filepath.Base(root)
	ctx := context.Background()

	fence := fenceStopDirect(t, database, root, "paths-key")

	// The fence declared exactly a.bin: a positively known, nonmatching
	// scope stays eligible.
	narrow, err := db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{
		Project: project, ProjectRoot: root, Kind: db.PublicationUseKindRead, Paths: []string{"b.bin"}})
	if err != nil {
		t.Fatalf("nonmatching scope use = %v; want it eligible", err)
	}
	if err := narrow.Close(); err != nil {
		t.Fatal(err)
	}

	// A whole-project fence covers everything, so b.bin is no longer
	// eligible once one exists.
	whole, err := db.EstablishPublicationFence(ctx, database, db.PublicationFenceRequest{
		Key: "paths-whole-key", ProjectRoot: root, Holder: "h", Owner: "o", AuthorizedBy: "a",
	})
	if err != nil {
		t.Fatalf("whole-project fence: %v", err)
	}
	_, err = db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{
		Project: project, ProjectRoot: root, Kind: db.PublicationUseKindRead, Paths: []string{"b.bin"}})
	var refusal *db.PublicationFenceRefusalError
	if !errors.As(err, &refusal) || refusal.Refusal.Code != db.PublicationRefusalScopeHeld {
		t.Fatalf("use under whole-project fence = %v, want scope_held", err)
	}
	// And the unknown scope itself is refused too: unknown never counts as
	// empty.
	_, err = db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{
		Project: project, ProjectRoot: root, Kind: db.PublicationUseKindRead})
	if !errors.As(err, &refusal) || refusal.Refusal.Code != db.PublicationRefusalScopeHeld {
		t.Fatalf("unknown-scope use under whole-project fence = %v, want scope_held", err)
	}

	// Releasing the whole-project fence restores exact-scope behavior.
	if _, err := db.ReleasePublicationFence(ctx, database, whole.Token, whole.Generation); err != nil {
		t.Fatalf("release whole-project fence: %v", err)
	}
	again, err := db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{
		Project: project, ProjectRoot: root, Kind: db.PublicationUseKindRead, Paths: []string{"b.bin"}})
	if err != nil {
		t.Fatalf("nonmatching scope use after release = %v", err)
	}
	if err := again.Close(); err != nil {
		t.Fatal(err)
	}
	_ = fence
}

func TestFenceUseLeaseCrashAndLockDisappearanceAreUnknownCustody(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	ctx := context.Background()

	// A live lease keeps the fence held.
	live, err := db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{
		Project: filepath.Base(root), ProjectRoot: root, Kind: db.PublicationUseKindCapture})
	if err != nil {
		t.Fatalf("live lease: %v", err)
	}

	// A killed owner leaves its durable row behind and its kernel lock freed
	// by process death. That is unknown custody, never proof that the
	// original readers are gone: the row is retained (never silently
	// collected) and keeps the fence held.
	stateDir, err := appdirs.StateDir()
	if err != nil {
		t.Fatalf("resolve state dir: %v", err)
	}
	crashedPath := filepath.Join(stateDir, "publication-fences", "use", fmt.Sprintf("lease-%s.lease", strings.Repeat("ab", 12)))
	if err := os.MkdirAll(filepath.Dir(crashedPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(crashedPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`
		INSERT INTO publication_use_leases (project, project_root, kind, paths, job_id, lease_path, created_at)
		VALUES (?, ?, 'read', '[]', 0, ?, ?)`,
		filepath.Base(root), root, crashedPath, time.Now().Unix()); err != nil {
		t.Fatalf("insert crashed lease row: %v", err)
	}

	fence, err := db.EstablishPublicationFence(ctx, database, db.PublicationFenceRequest{
		Key: "crashed-lease-key", ProjectRoot: root, Holder: "h", Owner: "o", AuthorizedBy: "a",
	})
	if err != nil {
		t.Fatalf("establish fence: %v", err)
	}
	if fence.State != db.PublicationFenceStateHeld {
		t.Fatalf("state = %q, want held while the live lease is open", fence.State)
	}
	if len(fence.Observations.Capture) != 1 {
		t.Fatalf("capture observations = %+v, want exactly the live lease", fence.Observations.Capture)
	}
	if len(fence.Observations.Read) != 1 {
		t.Fatalf("read observations = %+v, want the killed owner's row retained as unknown custody", fence.Observations.Read)
	}
	var leases int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_use_leases WHERE lease_path = ?`, crashedPath).Scan(&leases); err != nil {
		t.Fatal(err)
	}
	if leases != 1 {
		t.Fatalf("the killed owner's durable row was silently collected: %d rows", leases)
	}

	// Re-observing must keep the unknown custody: nothing about the freed
	// lock, the process's death, or repeated status refreshes completes the
	// read — only an explicit Close does.
	if err := live.Close(); err != nil {
		t.Fatalf("close live lease: %v", err)
	}
	refreshed, err := db.PublicationFenceStatus(ctx, database, fence.Token)
	if err != nil {
		t.Fatalf("refresh status: %v", err)
	}
	if refreshed.State != db.PublicationFenceStateHeld || len(refreshed.Observations.Read) != 1 {
		t.Fatalf("status = %+v; a lease whose holder died must stay an observation", refreshed)
	}
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_use_leases WHERE lease_path = ?`, crashedPath).Scan(&leases); err != nil {
		t.Fatal(err)
	}
	if leases != 1 {
		t.Fatalf("unknown custody rows must survive observation: %d rows", leases)
	}

	// A lease whose retained file is missing entirely (lock disappearance) is
	// equally unknown: kept, never resolved by absence.
	missingPath := filepath.Join(stateDir, "publication-fences", "use", "lease-missing.lease")
	if _, err := database.Exec(`
		INSERT INTO publication_use_leases (project, project_root, kind, paths, job_id, lease_path, created_at)
		VALUES (?, ?, 'capture', '[]', 0, ?, ?)`,
		filepath.Base(root), root, missingPath, time.Now().Unix()); err != nil {
		t.Fatalf("insert missing-file lease row: %v", err)
	}
	again, err := db.PublicationFenceStatus(ctx, database, fence.Token)
	if err != nil {
		t.Fatalf("refresh status again: %v", err)
	}
	if again.State != db.PublicationFenceStateHeld || len(again.Observations.Capture) != 1 || len(again.Observations.Read) != 1 {
		t.Fatalf("status = %+v; a lease with no lockable file must count as unknown custody", again)
	}
}
