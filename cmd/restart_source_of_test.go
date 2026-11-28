package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/edge"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/ops"
	srcsync "github.com/osteele/weft/internal/sync"
)

// These tests pin the same-logical-job donor-source retry route: `weft job
// restart JOB --source-of DONOR [--source-attempt RUN]` queues a new physical
// attempt of the SAME job with the donor attempt's exact immutable closure,
// keeps the borrower's identity/env/constraints/tags and every prior attempt's
// own source provenance, never resets the cumulative retry budget, refuses
// exhausted caps, missing/mismatched donor evidence, and concurrent custody
// changes without a half-updated attempt or source.

func setRestartFlagForTest(t *testing.T, name, value string) {
	t.Helper()
	flag := restartCmd.Flags().Lookup(name)
	if flag == nil {
		t.Fatalf("restart has no flag --%s", name)
	}
	oldValue, oldChanged := flag.Value.String(), flag.Changed
	t.Cleanup(func() {
		if err := flag.Value.Set(oldValue); err != nil {
			t.Error(err)
		}
		flag.Changed = oldChanged
	})
	if err := flag.Value.Set(value); err != nil {
		t.Fatal(err)
	}
}

func resetRestartSourceOfState(t *testing.T) {
	t.Helper()
	restartSourceOfRaw, restartSourceOf = "", 0
	restartSourceAttemptRaw, restartSourceAttempt = "", 0
	prevStatus := daemonStatusFunc
	t.Cleanup(func() { daemonStatusFunc = prevStatus })
	daemonStatusFunc = func(daemoncontrol.Paths) (daemoncontrol.Status, error) {
		return daemoncontrol.Status{Live: true}, nil
	}
}

// runRestartSourceOfTestCommand invokes `weft restart BORROWER --source-of
// DONOR [--source-attempt N]` with the production flag parsing and dispatch.
func runRestartSourceOfTestCommand(t *testing.T, borrower, donor, attempt string, extraBorrowers ...string) (string, error) {
	t.Helper()
	resetRestartSourceOfState(t)
	setRestartFlagForTest(t, "source-of", donor)
	if attempt != "" {
		setRestartFlagForTest(t, "source-attempt", attempt)
	}
	return runRestartTestCommand(t, append([]string{borrower}, extraBorrowers...)...)
}

// runRestartTestCommand invokes the plain restart command with the flags the
// test already set.
func runRestartTestCommand(t *testing.T, borrowers ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	restartCmd.SetOut(&out)
	restartCmd.SetErr(&out)
	var err error
	captureStdout(t, func() {
		err = runRestart(restartCmd, borrowers)
	})
	return out.String(), err
}

// captureBorrowerClosure records the borrower's own submitted closure exactly
// as a `weft run` capture would, into the shared fixture store. The capture
// runs against the owning database so its sealed publication-use holds live
// in the same private ledger as the borrower's job row.
func captureBorrowerClosure(t *testing.T, database *sql.DB, store *sourceOfTestStore, dir string) *db.JobSourceMetadata {
	t.Helper()
	manifest, tarPaths, err := srcsync.BuildCloudSourceManifestForInputsAndCommands(context.Background(), database, dir, nil, []string{"python train.py"})
	if err != nil {
		t.Fatalf("capture borrower source: %v", err)
	}
	for i, tarPath := range tarPaths {
		data, err := os.ReadFile(tarPath)
		if err != nil {
			t.Fatal(err)
		}
		_ = os.Remove(tarPath)
		store.objects[manifest.Roots[i].R2Key] = data
	}
	return jobSourceMetadataFromManifest(manifest, true)
}

type donorSourceFixture struct {
	database         *sql.DB
	h                *sourceOfHarness
	borrowerID       int64
	borrowerDir      string
	borrowerSource   *db.JobSourceMetadata
	borrowerAttempt1 int64
	donorID          int64
	donorAttempt1    int64
	donorAttempt2    int64
	v1, v2           *db.JobSourceMetadata
}

func newDonorSourceFixture(t *testing.T) *donorSourceFixture {
	t.Helper()
	h := newSourceOfHarness(t)
	database := db.SetupTestDB(t)

	proj := filepath.Join(t.TempDir(), "donor-proj")
	writeSourceOfProject(t, proj, "snap-v1", 3, "7m")
	v1 := captureSourceOfFixture(t, database, h.store, proj, "python train.py")
	writeSourceOfProject(t, proj, "snap-v2", 4, "9m")
	v2 := captureSourceOfFixture(t, database, h.store, proj, "python train.py")
	if v1.Pin.Hash == v2.Pin.Hash {
		t.Fatal("fixture closures must differ")
	}
	donorID := recordSourceJob(t, database, proj, "python train.py", "donor-proj", withVerifiedExecution(v1))
	attempts, err := db.ListAttempts(database, donorID)
	if err != nil || len(attempts) != 1 {
		t.Fatalf("donor attempts = %v err=%v", attempts, err)
	}
	donorAttempt1 := attempts[0].ID
	if err := db.MarkAttemptQueuedByID(database, donorID); err != nil {
		t.Fatal(err)
	}
	attempts, err = db.ListAttempts(database, donorID)
	if err != nil || len(attempts) != 2 || attempts[0].AttemptNumber != 2 {
		t.Fatalf("donor attempts after requeue = %+v err=%v", attempts, err)
	}
	donorAttempt2 := attempts[0].ID
	if err := db.SetJobAttemptMetadata(database, donorID, donorAttempt2, &db.JobMetadata{Source: withVerifiedExecution(v2)}); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobMetadata(database, donorID, &db.JobMetadata{Source: withVerifiedExecution(v2)}); err != nil {
		t.Fatal(err)
	}

	borrowerDir := filepath.Join(t.TempDir(), "borrower-proj")
	if err := os.MkdirAll(borrowerDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(borrowerDir, "borrower.txt"), []byte("borrower source\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	borrowerSource := captureBorrowerClosure(t, database, h.store, borrowerDir)
	spend, seconds := 500, 3600
	borrowerID, err := ops.RecordQueuedJob(database, ops.QueueJobParams{
		WorkingDir:  borrowerDir,
		Command:     "python train.py",
		Description: "exp-287 borrower",
		Project:     "exp-287",
		EnvVars:     []string{"MODE=frozen"},
		Tags:        []string{"exp-287"},
		Attributes:  map[string]string{"queue": "exp-287"},
		Metadata:    &db.JobMetadata{Source: withVerifiedExecution(borrowerSource)},
		CLIOverrides: &db.CLIResourceOverrides{
			MaxSpendCents:  &spend,
			MaxTimeSeconds: &seconds,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	existingAttemptID, err := db.GetLatestAttemptID(database, borrowerID)
	if err != nil {
		t.Fatal(err)
	}
	if existingAttemptID == 0 {
		if _, err := db.CreateAttempt(database, borrowerID, "", nil, db.StatusQueued); err != nil {
			t.Fatalf("create failed borrower's physical fixture: %v", err)
		}
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusPlanned, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	attempts, err = db.ListAttempts(database, borrowerID)
	if err != nil || len(attempts) != 1 {
		t.Fatalf("borrower attempts = %v err=%v", attempts, err)
	}
	borrowerAttempt1 := attempts[0].ID
	recordedBorrower, err := db.GetJobByID(database, borrowerID)
	if err != nil || recordedBorrower == nil || recordedBorrower.Metadata == nil {
		t.Fatalf("load physical borrower fixture: %+v, %v", recordedBorrower, err)
	}
	recordedBorrower.Metadata.Source = withVerifiedExecution(borrowerSource)
	if err := db.SetJobAttemptMetadata(database, borrowerID, borrowerAttempt1, recordedBorrower.Metadata); err != nil {
		t.Fatalf("record borrower's own physical source evidence: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, start_time = 1500, end_time = 2000, exit_code = 1,
		 failure_reason = 'job_failure', cloud_outcome = ?, launch_id = ? WHERE id = ?`,
		db.StatusFailed, db.AttemptOutcomeFailed, launchID, borrowerAttempt1,
	); err != nil {
		t.Fatal(err)
	}
	return &donorSourceFixture{
		database: database, h: h,
		borrowerID: borrowerID, borrowerDir: borrowerDir, borrowerSource: borrowerSource, borrowerAttempt1: borrowerAttempt1,
		donorID: donorID, donorAttempt1: donorAttempt1, donorAttempt2: donorAttempt2,
		v1: v1, v2: v2,
	}
}

func attemptRawMetadata(t *testing.T, database *sql.DB, jobID int64, number int) []byte {
	t.Helper()
	var raw []byte
	if err := database.QueryRow(
		`SELECT COALESCE(job_metadata, '') FROM job_attempts WHERE job_id = ? AND attempt_number = ?`, jobID, number,
	).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	return raw
}

func borrowerSnapshot(t *testing.T, database *sql.DB, borrowerID, borrowerAttempt1 int64) (jobRow []byte, attempt1 []byte, attempts int) {
	t.Helper()
	if err := database.QueryRow(`SELECT COALESCE(job_metadata, '') FROM jobs WHERE id = ?`, borrowerID).Scan(&jobRow); err != nil {
		t.Fatal(err)
	}
	attempt1 = attemptRawMetadata(t, database, borrowerID, 1)
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, borrowerID).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	return jobRow, attempt1, attempts
}

func assertBorrowerUntouched(t *testing.T, database *sql.DB, borrowerID, attempt1ID int64, jobRow, attempt1 []byte, attempts int) {
	t.Helper()
	afterRow, afterAttempt1, afterCount := borrowerSnapshot(t, database, borrowerID, attempt1ID)
	if !bytes.Equal(afterRow, jobRow) || !bytes.Equal(afterAttempt1, attempt1) || afterCount != attempts {
		t.Fatalf("refusal mutated the borrower: attempts %d→%d\njob row %s→%s\nattempt1 %s→%s",
			attempts, afterCount, jobRow, afterRow, attempt1, afterAttempt1)
	}
}

// The central contract: the failed borrower retries under its own logical ID
// with exactly the selected donor attempt's closure — all roots, hashes, and
// R2 keys — unverified for execution, with the donor origin recorded through
// the shared reused_from provenance. The borrower's identity, frozen
// environment, constraints, tags, and the old attempt's own source history
// are unchanged; the donor is untouched; nothing is captured from any tree.
func TestRestartSourceOfFailedBorrowsExactDonorClosure(t *testing.T) {
	for _, tc := range []struct {
		name        string
		attempt     string
		wantV       func(f *donorSourceFixture) *db.JobSourceMetadata
		wantAttempt func(f *donorSourceFixture) db.JobSourceReuseMetadata
	}{
		{
			name:    "exact historical attempt",
			attempt: "1",
			wantV:   func(f *donorSourceFixture) *db.JobSourceMetadata { return f.v1 },
			wantAttempt: func(f *donorSourceFixture) db.JobSourceReuseMetadata {
				return db.JobSourceReuseMetadata{JobID: f.donorID, AttemptID: f.donorAttempt1, AttemptNumber: 1}
			},
		},
		{
			name:    "default latest attempt",
			attempt: "",
			wantV:   func(f *donorSourceFixture) *db.JobSourceMetadata { return f.v2 },
			wantAttempt: func(f *donorSourceFixture) db.JobSourceReuseMetadata {
				return db.JobSourceReuseMetadata{JobID: f.donorID, AttemptID: f.donorAttempt2, AttemptNumber: 2}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDonorSourceFixture(t)
			want := tc.wantV(f)
			wantOrigin := tc.wantAttempt(f)
			donorBefore := snapshotSourceJob(t, f.database, f.donorID)
			_, borrowerAttempt1Raw, borrowerAttempts := borrowerSnapshot(t, f.database, f.borrowerID, f.borrowerAttempt1)
			f.database.Close()

			f.h.begin(t)
			out, err := runRestartSourceOfTestCommand(t, ids.FormatJobID(f.borrowerID), ids.FormatJobID(f.donorID), tc.attempt)
			if err != nil {
				t.Fatalf("restart --source-of: %v\n%s", err, out)
			}
			if len(f.h.pinCalls) != 0 {
				t.Fatalf("donor-source retry captured a working tree: %v", f.h.pinCalls)
			}
			f.h.assertViewCleaned(t)

			readDB := openSourceOfDB(t)
			job, err := db.GetJobByID(readDB, f.borrowerID)
			if err != nil || job == nil {
				t.Fatalf("reload borrower: job=%+v err=%v", job, err)
			}
			// Same logical job, queued again.
			if job.ID != f.borrowerID || job.Status != db.StatusQueued {
				t.Fatalf("retry lost the logical identity: id=%d status=%q", job.ID, job.Status)
			}
			attempts, err := db.ListAttempts(readDB, f.borrowerID)
			if err != nil || len(attempts) != borrowerAttempts+1 {
				t.Fatalf("attempts = %+v err=%v, want the history plus one new attempt", attempts, err)
			}
			next := attempts[0]
			if next.AttemptNumber != borrowerAttempts+1 || next.Status != db.StatusQueued {
				t.Fatalf("new attempt = #%d %q, want queued attempt #%d", next.AttemptNumber, next.Status, borrowerAttempts+1)
			}

			// The new attempt carries exactly the selected donor closure.
			source := next.Metadata.Source
			if source == nil || source.Pin == nil {
				t.Fatalf("new attempt has no source record: %+v", next.Metadata)
			}
			if !reflect.DeepEqual(source.Pin, want.Pin) || source.Hash != want.Pin.Hash {
				t.Fatalf("new attempt pin = %+v, want the exact donor closure %+v", source.Pin, want.Pin)
			}
			if source.Execution != nil {
				t.Fatalf("new attempt inherited the donor's run verification: %+v", source.Execution)
			}
			if source.ReusedFrom == nil || *source.ReusedFrom != wantOrigin {
				t.Fatalf("reused_from = %+v, want %+v", source.ReusedFrom, wantOrigin)
			}

			// The previous attempt keeps its own exact source provenance.
			if after := attemptRawMetadata(t, readDB, f.borrowerID, 1); !bytes.Equal(after, borrowerAttempt1Raw) {
				t.Fatalf("previous attempt metadata rewritten:\n got %s\nwant %s", after, borrowerAttempt1Raw)
			}
			var oldMeta db.JobMetadata
			if err := json.Unmarshal(borrowerAttempt1Raw, &oldMeta); err != nil {
				t.Fatal(err)
			}
			if oldMeta.Source == nil || oldMeta.Source.Pin == nil || !reflect.DeepEqual(oldMeta.Source.Pin, f.borrowerSource.Pin) || oldMeta.Source.Execution == nil {
				t.Fatalf("previous attempt source = %+v, want its own recorded closure and verification", oldMeta.Source)
			}

			// Borrower identity, frozen environment, constraints and tags.
			if job.Command != "python train.py" || job.WorkingDir != f.borrowerDir || job.Project != "exp-287" {
				t.Fatalf("borrower identity changed: command=%q dir=%q project=%q", job.Command, job.WorkingDir, job.Project)
			}
			if !slices.Contains(job.EnvVars, "MODE=frozen") {
				t.Fatalf("frozen environment lost: %v", job.EnvVars)
			}
			if !slices.Contains(job.Tags, "exp-287") {
				t.Fatalf("tags lost: %v", job.Tags)
			}
			if job.CLIResourceOverrides == nil || job.CLIResourceOverrides.MaxSpendCents == nil || *job.CLIResourceOverrides.MaxSpendCents != 500 ||
				job.CLIResourceOverrides.MaxTimeSeconds == nil || *job.CLIResourceOverrides.MaxTimeSeconds != 3600 {
				t.Fatalf("cumulative constraint overrides changed: %+v", job.CLIResourceOverrides)
			}
			// Donor execution settings are not copied: the borrower's recorded
			// chain outcome is untouched, never superseded.
			var priorOutcome string
			if err := readDB.QueryRow(
				`SELECT COALESCE(cloud_outcome, '') FROM job_attempts WHERE id = ?`, f.borrowerAttempt1,
			).Scan(&priorOutcome); err != nil {
				t.Fatal(err)
			}
			if priorOutcome != db.AttemptOutcomeFailed {
				t.Fatalf("prior attempt cloud_outcome = %q, want %q (no retry budget reset)", priorOutcome, db.AttemptOutcomeFailed)
			}

			// Donor untouched; provenance surfaces name the donor attempt.
			assertSourceJobUnchanged(t, readDB, donorBefore)
			view := inspectSourceJSON(t, f.borrowerID)
			if view.Verdict != db.SourceVerificationPending || view.Submitted == nil || view.Submitted.SHA256 != want.Pin.Hash {
				t.Fatalf("inspect = %+v, want pending submitted %s", view, want.Pin.Hash)
			}
			if view.ReusedFrom == nil || view.ReusedFrom.JobID != ids.FormatJobID(f.donorID) {
				t.Fatalf("inspect reused_from = %+v, want donor %s", view.ReusedFrom, ids.FormatJobID(f.donorID))
			}
		})
	}
}

// The closure's sibling roots are adopted too: a multi-root donor closure
// lands on the new attempt with every root's identity intact.
func TestRestartSourceOfAdoptsAllSiblingRoots(t *testing.T) {
	f := newDonorSourceFixture(t)
	multi := manualSourceOfClosure(t, f.h.store,
		manualSourceOfRoot{
			basename: "proj",
			entries:  []sourceOfTarEntry{{name: "train.py", body: "print('main')\n"}},
		},
		manualSourceOfRoot{
			basename: "expkit",
			entries:  []sourceOfTarEntry{{name: "lib.py", body: "print('sibling')\n"}},
		},
	)
	if len(multi.Pin.Roots) != 2 {
		t.Fatalf("fixture closure has %d roots, want 2", len(multi.Pin.Roots))
	}
	if err := db.SetJobAttemptMetadata(f.database, f.donorID, f.donorAttempt1, &db.JobMetadata{Source: withVerifiedExecution(multi)}); err != nil {
		t.Fatal(err)
	}
	f.database.Close()

	f.h.begin(t)
	out, err := runRestartSourceOfTestCommand(t, ids.FormatJobID(f.borrowerID), ids.FormatJobID(f.donorID), "1")
	if err != nil {
		t.Fatalf("restart --source-of: %v\n%s", err, out)
	}
	readDB := openSourceOfDB(t)
	attempts, err := db.ListAttempts(readDB, f.borrowerID)
	if err != nil || len(attempts) != 2 {
		t.Fatalf("attempts = %+v err=%v", attempts, err)
	}
	source := attempts[0].Metadata.Source
	if source == nil || source.Pin == nil || !reflect.DeepEqual(source.Pin, multi.Pin) {
		t.Fatalf("new attempt pin = %+v, want both sibling roots %+v", source, multi.Pin)
	}
	if source.Hash != multi.Pin.Hash {
		t.Fatalf("new attempt hash = %q, want manifest hash %q", source.Hash, multi.Pin.Hash)
	}
}

// A draft borrower is queued under its own ID with the donor closure; the
// draft's submission record keeps its own source.
func TestRestartSourceOfQueuesDraftWithDonorClosure(t *testing.T) {
	f := newDonorSourceFixture(t)
	draftDir := filepath.Join(t.TempDir(), "draft-proj")
	if err := os.MkdirAll(draftDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(draftDir, "draft.txt"), []byte("draft submission\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	draftSource := captureBorrowerClosure(t, f.database, f.h.store, draftDir)
	draftID, err := ops.RecordDraftJob(f.database, ops.QueueJobParams{
		WorkingDir: draftDir,
		Command:    "python train.py",
		Project:    "exp-287",
		Metadata:   &db.JobMetadata{Source: withVerifiedExecution(draftSource)},
	})
	if err != nil {
		t.Fatal(err)
	}
	draftRow, err := db.GetJobByID(f.database, draftID)
	if err != nil || draftRow == nil || draftRow.EffectiveStatus() != db.StatusDraft {
		t.Fatalf("draft fixture = %+v err=%v", draftRow, err)
	}
	f.database.Close()

	f.h.begin(t)
	out, err := runRestartSourceOfTestCommand(t, ids.FormatJobID(draftID), ids.FormatJobID(f.donorID), "1")
	if err != nil {
		t.Fatalf("restart --source-of on draft: %v\n%s", err, out)
	}
	readDB := openSourceOfDB(t)
	job, err := db.GetJobByID(readDB, draftID)
	if err != nil || job == nil {
		t.Fatalf("reload draft: %+v err=%v", job, err)
	}
	if job.ID != draftID || job.Status != db.StatusQueued {
		t.Fatalf("draft retry = id %d status %q, want the same ID queued", job.ID, job.Status)
	}
	attempts, err := db.ListAttempts(readDB, draftID)
	if err != nil || len(attempts) != 1 {
		t.Fatalf("attempts = %+v err=%v, want one queued attempt", attempts, err)
	}
	if attempts[0].Status != db.StatusQueued {
		t.Fatalf("draft attempt status = %q, want queued", attempts[0].Status)
	}
	source := attempts[0].Metadata.Source
	if source == nil || source.Pin == nil || !reflect.DeepEqual(source.Pin, f.v1.Pin) {
		t.Fatalf("queued draft source = %+v, want the donor closure", source)
	}
	if source.Execution != nil || source.ReusedFrom == nil || source.ReusedFrom.JobID != f.donorID {
		t.Fatalf("queued draft provenance = %+v, want donor origin without execution evidence", source)
	}
	// The job row keeps the draft's own submission record as its fallback.
	var rowRaw []byte
	if err := readDB.QueryRow(`SELECT COALESCE(job_metadata, '') FROM jobs WHERE id = ?`, draftID).Scan(&rowRaw); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(rowRaw, []byte(draftSource.Pin.Hash)) {
		t.Fatalf("draft submission record lost its own source: %s", rowRaw)
	}
}

// Cumulative caps are kept: a partially used rental budget stays bound and
// still constrains the retry; the prior chain outcome is never superseded.
func TestRestartSourceOfKeepsCumulativeBudget(t *testing.T) {
	f := newDonorSourceFixture(t)
	budget, err := db.CreateOrReuseRentalBudget(f.database, []int64{f.borrowerID}, 100, 25)
	if err != nil {
		t.Fatal(err)
	}
	launchID, err := db.CreateLaunch(f.database, &db.Launch{Status: db.LaunchStatusPlanned, Provider: "vastai", RentalBudgetID: budget.ID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ReserveRentalCreateAttempt(f.database, &db.RentalCreateAttempt{
		BudgetID: budget.ID, LaunchID: launchID, ReservationKey: "prior-chain",
		Provider: "vastai", Label: "prior-chain", ReservationMicros: 40,
	}); err != nil {
		t.Fatal(err)
	}
	f.database.Close()

	f.h.begin(t)
	out, err := runRestartSourceOfTestCommand(t, ids.FormatJobID(f.borrowerID), ids.FormatJobID(f.donorID), "1")
	if err != nil {
		t.Fatalf("restart --source-of: %v\n%s", err, out)
	}
	readDB := openSourceOfDB(t)
	var bound sql.NullInt64
	if err := readDB.QueryRow(`SELECT rental_budget_id FROM jobs WHERE id = ?`, f.borrowerID).Scan(&bound); err != nil {
		t.Fatal(err)
	}
	if !bound.Valid || bound.Int64 != budget.ID {
		t.Fatalf("budget binding = %v, want %d", bound, budget.ID)
	}
	balance, err := db.GetRentalBudgetBalance(readDB, budget.ID)
	if err != nil || balance == nil {
		t.Fatalf("balance = %+v err=%v", balance, err)
	}
	if balance.ReservedMicros != 40 {
		t.Fatalf("reserved = %d, want the prior chain's 40 still charged (no reset)", balance.ReservedMicros)
	}
	var priorOutcome string
	if err := readDB.QueryRow(`SELECT COALESCE(cloud_outcome, '') FROM job_attempts WHERE id = ?`, f.borrowerAttempt1).Scan(&priorOutcome); err != nil {
		t.Fatal(err)
	}
	if priorOutcome != db.AttemptOutcomeFailed {
		t.Fatalf("prior attempt outcome = %q, want %q (never superseded)", priorOutcome, db.AttemptOutcomeFailed)
	}
}

// An exhausted cumulative budget refuses the retry before any write.
func TestRestartSourceOfRefusesExhaustedBudget(t *testing.T) {
	f := newDonorSourceFixture(t)
	budget, err := db.CreateOrReuseRentalBudget(f.database, []int64{f.borrowerID}, 100, 25)
	if err != nil {
		t.Fatal(err)
	}
	launchID, err := db.CreateLaunch(f.database, &db.Launch{Status: db.LaunchStatusPlanned, Provider: "vastai", RentalBudgetID: budget.ID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ReserveRentalCreateAttempt(f.database, &db.RentalCreateAttempt{
		BudgetID: budget.ID, LaunchID: launchID, ReservationKey: "spent",
		Provider: "vastai", Label: "spent", ReservationMicros: 100,
	}); err != nil {
		t.Fatal(err)
	}
	jobRow, attempt1, attempts := borrowerSnapshot(t, f.database, f.borrowerID, f.borrowerAttempt1)
	f.database.Close()

	f.h.begin(t)
	out, err := runRestartSourceOfTestCommand(t, ids.FormatJobID(f.borrowerID), ids.FormatJobID(f.donorID), "1")
	if !errors.Is(err, db.ErrRentalBudgetExceeded) {
		t.Fatalf("exhausted budget error = %v, want ErrRentalBudgetExceeded\n%s", err, out)
	}
	readDB := openSourceOfDB(t)
	assertBorrowerUntouched(t, readDB, f.borrowerID, f.borrowerAttempt1, jobRow, attempt1, attempts)
}

// Missing, mismatched, or unknown donor evidence refuses with no borrower
// mutation and no fallback to the current tree, a newer donor attempt, or a
// source refresh.
func TestRestartSourceOfRefusesWithoutMutatingBorrower(t *testing.T) {
	for _, tc := range []struct {
		name    string
		wantErr string
		setup   func(t *testing.T, f *donorSourceFixture) (donor, attempt string)
	}{
		{"running borrower", "supports failed and draft jobs", func(t *testing.T, f *donorSourceFixture) (string, string) {
			if _, err := f.database.Exec(
				`UPDATE job_attempts SET status = ?, end_time = NULL WHERE id = ?`, db.StatusRunning, f.borrowerAttempt1,
			); err != nil {
				t.Fatal(err)
			}
			return ids.FormatJobID(f.donorID), "1"
		}},
		{"queued borrower", "supports failed and draft jobs", func(t *testing.T, f *donorSourceFixture) (string, string) {
			if _, err := f.database.Exec(
				`UPDATE job_attempts SET status = ?, end_time = NULL WHERE id = ?`, db.StatusQueued, f.borrowerAttempt1,
			); err != nil {
				t.Fatal(err)
			}
			return ids.FormatJobID(f.donorID), "1"
		}},
		{"slurm borrower", "Slurm cannot execute a retained immutable closure", func(t *testing.T, f *donorSourceFixture) (string, string) {
			if _, err := f.database.Exec(`UPDATE jobs SET backend = ? WHERE id = ?`, db.BackendSlurm, f.borrowerID); err != nil {
				t.Fatal(err)
			}
			return ids.FormatJobID(f.donorID), "1"
		}},
		{"donor is the borrower", "already retries it with its own recorded source", func(t *testing.T, f *donorSourceFixture) (string, string) {
			return ids.FormatJobID(f.borrowerID), "1"
		}},
		{"missing donor job", "not found", func(t *testing.T, f *donorSourceFixture) (string, string) {
			return "wj987654", "1"
		}},
		{"unknown donor attempt", "has no attempt #7", func(t *testing.T, f *donorSourceFixture) (string, string) {
			return ids.FormatJobID(f.donorID), "7"
		}},
		{"donor attempt without source record", "no recorded immutable source closure", func(t *testing.T, f *donorSourceFixture) (string, string) {
			if _, err := f.database.Exec(`UPDATE job_attempts SET job_metadata = NULL WHERE id = ?`, f.donorAttempt2); err != nil {
				t.Fatal(err)
			}
			return ids.FormatJobID(f.donorID), "2"
		}},
		{"sibling root hash mismatch", "canonical tar SHA-256", func(t *testing.T, f *donorSourceFixture) (string, string) {
			multi := manualSourceOfClosure(t, f.h.store,
				manualSourceOfRoot{basename: "proj", entries: []sourceOfTarEntry{{name: "train.py", body: "print('main')\n"}}},
				manualSourceOfRoot{basename: "expkit", entries: []sourceOfTarEntry{{name: "lib.py", body: "print('sibling')\n"}}},
			)
			if err := db.SetJobAttemptMetadata(f.database, f.donorID, f.donorAttempt1, &db.JobMetadata{Source: multi}); err != nil {
				t.Fatal(err)
			}
			// Substituted bytes under the sibling root's key: the primary
			// archive is intact, so only whole-closure verification catches it.
			other, _ := buildSourceOfArchive(t, []sourceOfTarEntry{{name: "lib.py", body: "print('substituted')\n"}})
			f.h.store.objects[multi.Pin.Roots[1].R2Key] = other
			return ids.FormatJobID(f.donorID), "1"
		}},
		{"missing root object", "fetch pinned source root", func(t *testing.T, f *donorSourceFixture) (string, string) {
			for _, root := range f.v1.Pin.Roots {
				delete(f.h.store.objects, root.R2Key)
			}
			return ids.FormatJobID(f.donorID), "1"
		}},
		{"corrupt primary archive", "canonical tar SHA-256", func(t *testing.T, f *donorSourceFixture) (string, string) {
			other, _ := buildSourceOfArchive(t, []sourceOfTarEntry{{name: "train.py", body: "print('substituted')\n"}})
			f.h.store.objects[f.v1.Pin.Roots[0].R2Key] = other
			return ids.FormatJobID(f.donorID), "1"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDonorSourceFixture(t)
			donor, attempt := tc.setup(t, f)
			jobRow, attempt1, attempts := borrowerSnapshot(t, f.database, f.borrowerID, f.borrowerAttempt1)
			donorBefore := snapshotSourceJob(t, f.database, f.donorID)
			f.database.Close()

			f.h.begin(t)
			out, err := runRestartSourceOfTestCommand(t, ids.FormatJobID(f.borrowerID), donor, attempt)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want %q\n%s", err, tc.wantErr, out)
			}
			if len(f.h.pinCalls) != 0 {
				t.Fatalf("refusal fell back to capturing the current tree: %v", f.h.pinCalls)
			}
			f.h.assertViewCleaned(t)
			readDB := openSourceOfDB(t)
			assertBorrowerUntouched(t, readDB, f.borrowerID, f.borrowerAttempt1, jobRow, attempt1, attempts)
			assertSourceJobUnchanged(t, readDB, donorBefore)
		})
	}
}

// Incompatible flag combinations are refused instead of silently combined,
// and the flag parser rejects a selector without a donor.
func TestRestartSourceOfRefusesIncompatibleFlags(t *testing.T) {
	t.Run("refresh-source with source-of", func(t *testing.T) {
		f := newDonorSourceFixture(t)
		f.database.Close()
		setRestartFlagForTest(t, "refresh-source", "true")
		f.h.begin(t)
		_, err := runRestartSourceOfTestCommand(t, ids.FormatJobID(f.borrowerID), ids.FormatJobID(f.donorID), "1")
		if err == nil || !strings.Contains(err.Error(), "--refresh-source cannot be combined with --source-of") {
			t.Fatalf("error = %v, want the refresh/source-of combination refusal", err)
		}
	})
	t.Run("unplaced with source-of", func(t *testing.T) {
		f := newDonorSourceFixture(t)
		f.database.Close()
		setRestartFlagForTest(t, "unplaced", "true")
		f.h.begin(t)
		_, err := runRestartSourceOfTestCommand(t, ids.FormatJobID(f.borrowerID), ids.FormatJobID(f.donorID), "1")
		if err == nil || !strings.Contains(err.Error(), "cannot combine --source-of with --unplaced") {
			t.Fatalf("error = %v, want the unplaced combination refusal", err)
		}
	})
	t.Run("multiple borrowers", func(t *testing.T) {
		f := newDonorSourceFixture(t)
		f.database.Close()
		f.h.begin(t)
		_, err := runRestartSourceOfTestCommand(t, fmt.Sprintf("%d", f.borrowerID), ids.FormatJobID(f.donorID), "1", fmt.Sprintf("%d", f.borrowerID+1))
		if err == nil || !strings.Contains(err.Error(), "exactly one job") {
			t.Fatalf("error = %v, want the single-borrower refusal", err)
		}
	})
	t.Run("attempt without source-of", func(t *testing.T) {
		f := newDonorSourceFixture(t)
		f.database.Close()
		f.h.begin(t)
		resetRestartSourceOfState(t)
		setRestartFlagForTest(t, "source-attempt", "2")
		_, err := runRestartTestCommand(t, ids.FormatJobID(f.borrowerID))
		if err == nil || !strings.Contains(err.Error(), "--source-attempt requires --source-of") {
			t.Fatalf("error = %v, want the selector-without-donor refusal", err)
		}
	})
	t.Run("edge path", func(t *testing.T) {
		f := newDonorSourceFixture(t)
		f.database.Close()
		f.h.begin(t)
		prevEdge := activeEdgeSubmit
		t.Cleanup(func() { activeEdgeSubmit = prevEdge })
		activeEdgeSubmit = &edge.Runtime{Role: "edge"}
		_, err := runRestartSourceOfTestCommand(t, ids.FormatJobID(f.borrowerID), ids.FormatJobID(f.donorID), "1")
		if err == nil || !strings.Contains(err.Error(), "--source-of requires a hub") {
			t.Fatalf("error = %v, want the edge refusal", err)
		}
	})
}

// retrySourceRaceInjector interleaves a real concurrent custody change through
// the existing external donor-closure fetch boundary: the mutation lands while
// the retry is verifying donor bytes, exactly where any concurrent writer
// would hit. There is no production hook — the public retry operation must
// refuse on its own compare-and-set.
type retrySourceRaceInjector struct {
	sourceOfObjectStore
	once    sync.Once
	mutate  func(d *sql.DB) error
	raceErr error
}

func (r *retrySourceRaceInjector) GetObjectReader(ctx context.Context, key string) (io.ReadCloser, error) {
	r.once.Do(func() {
		d, err := db.Open()
		if err != nil {
			r.raceErr = err
			return
		}
		defer d.Close()
		r.raceErr = r.mutate(d)
	})
	return r.sourceOfObjectStore.GetObjectReader(ctx, key)
}

// A concurrent custody change while the donor bytes are being verified is a
// real refusal through the public command, for every kind of state the commit
// would validate against or overwrite: borrower command/env/resources/source,
// physical attempt identity and state, tombstone, placement, and budget
// binding. The borrower keeps only what the concurrent writer itself wrote —
// no donor source on any attempt or job row, no half-updated attempt, source,
// or budget.
func TestRestartSourceOfConcurrentCustodyChangeRefusesWithoutHalfUpdate(t *testing.T) {
	for _, tc := range []struct {
		name        string
		wantAttempt func(f *donorSourceFixture, attempts int) int
		mutate      func(t *testing.T, d *sql.DB, f *donorSourceFixture) error
	}{
		{
			name: "concurrent requeue",
			wantAttempt: func(f *donorSourceFixture, attempts int) int {
				return attempts + 1 // only the concurrent requeue's own attempt
			},
			mutate: func(_ *testing.T, d *sql.DB, f *donorSourceFixture) error {
				return db.RequeueFreshAttemptByID(d, f.borrowerID, "")
			},
		},
		{
			name:        "borrower command",
			wantAttempt: func(f *donorSourceFixture, attempts int) int { return attempts },
			mutate: func(_ *testing.T, d *sql.DB, f *donorSourceFixture) error {
				_, err := d.Exec(`UPDATE jobs SET command = 'python eval.py' WHERE id = ?`, f.borrowerID)
				return err
			},
		},
		{
			name:        "borrower environment",
			wantAttempt: func(f *donorSourceFixture, attempts int) int { return attempts },
			mutate: func(_ *testing.T, d *sql.DB, f *donorSourceFixture) error {
				_, err := d.Exec(`UPDATE jobs SET env_vars = '["MODE=hot"]' WHERE id = ?`, f.borrowerID)
				return err
			},
		},
		{
			name:        "borrower resource intent",
			wantAttempt: func(f *donorSourceFixture, attempts int) int { return attempts },
			mutate: func(_ *testing.T, d *sql.DB, f *donorSourceFixture) error {
				_, err := d.Exec(`UPDATE jobs SET cli_overrides = '{"max_spend_cents":900}' WHERE id = ?`, f.borrowerID)
				return err
			},
		},
		{
			name:        "borrower source record",
			wantAttempt: func(f *donorSourceFixture, attempts int) int { return attempts },
			mutate: func(_ *testing.T, d *sql.DB, f *donorSourceFixture) error {
				_, err := d.Exec(`UPDATE jobs SET job_metadata = '{"source":{"hash":"rewritten"}}' WHERE id = ?`, f.borrowerID)
				return err
			},
		},
		{
			name:        "attempt state",
			wantAttempt: func(f *donorSourceFixture, attempts int) int { return attempts },
			mutate: func(_ *testing.T, d *sql.DB, f *donorSourceFixture) error {
				_, err := d.Exec(`UPDATE job_attempts SET status = ? WHERE id = ?`, db.StatusKilled, f.borrowerAttempt1)
				return err
			},
		},
		{
			name:        "tombstone",
			wantAttempt: func(f *donorSourceFixture, attempts int) int { return attempts },
			mutate: func(_ *testing.T, d *sql.DB, f *donorSourceFixture) error {
				_, err := d.Exec(`UPDATE jobs SET tombstoned = 1 WHERE id = ?`, f.borrowerID)
				return err
			},
		},
		{
			name:        "placement host",
			wantAttempt: func(f *donorSourceFixture, attempts int) int { return attempts },
			mutate: func(_ *testing.T, d *sql.DB, f *donorSourceFixture) error {
				_, err := d.Exec(`UPDATE jobs SET placement_host = 'gpu-lab-05' WHERE id = ?`, f.borrowerID)
				return err
			},
		},
		{
			name:        "budget rebind",
			wantAttempt: func(f *donorSourceFixture, attempts int) int { return attempts },
			mutate: func(_ *testing.T, d *sql.DB, f *donorSourceFixture) error {
				_, err := db.CreateOrReuseRentalBudget(d, []int64{f.borrowerID}, 100, 25)
				return err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDonorSourceFixture(t)
			_, attempt1, attempts := borrowerSnapshot(t, f.database, f.borrowerID, f.borrowerAttempt1)
			f.database.Close()

			f.h.begin(t)
			prevStore := newSourceOfStore
			var injector *retrySourceRaceInjector
			var expectedBound sql.NullInt64
			newSourceOfStore = func() (sourceOfObjectStore, error) {
				injector = &retrySourceRaceInjector{
					sourceOfObjectStore: f.h.store,
					mutate: func(d *sql.DB) error {
						if err := tc.mutate(t, d, f); err != nil {
							return err
						}
						return d.QueryRow(`SELECT rental_budget_id FROM jobs WHERE id = ?`, f.borrowerID).Scan(&expectedBound)
					},
				}
				return injector, nil
			}
			t.Cleanup(func() { newSourceOfStore = prevStore })
			resetRestartSourceOfState(t)
			setRestartFlagForTest(t, "source-of", ids.FormatJobID(f.donorID))
			setRestartFlagForTest(t, "source-attempt", "1")
			out, err := runRestartTestCommand(t, ids.FormatJobID(f.borrowerID))
			if !errors.Is(err, db.ErrRetrySourceCustodyChanged) {
				t.Fatalf("race error = %v, want ErrRetrySourceCustodyChanged\n%s", err, out)
			}
			if injector == nil {
				t.Fatal("the donor closure was never fetched through the racing store boundary")
			}
			if injector.raceErr != nil {
				t.Fatalf("concurrent custody change failed: %v", injector.raceErr)
			}
			if len(f.h.store.fetched()) == 0 {
				t.Fatalf("race window was not exercised: the donor closure was never verified")
			}
			f.h.assertViewCleaned(t)

			readDB := openSourceOfDB(t)
			// Only the concurrent writer's own change exists; the refused retry
			// added nothing.
			var count int
			if err := readDB.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, f.borrowerID).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if count != tc.wantAttempt(f, attempts) {
				t.Fatalf("attempts = %d, want %d (the refused retry must add nothing)", count, tc.wantAttempt(f, attempts))
			}
			for number := 1; number <= count; number++ {
				raw := attemptRawMetadata(t, readDB, f.borrowerID, number)
				if bytes.Contains(raw, []byte(f.v1.Pin.Hash)) || bytes.Contains(raw, []byte(f.v2.Pin.Hash)) {
					t.Fatalf("refused retry leaked the donor source onto attempt #%d: %s", number, raw)
				}
			}
			if after := attemptRawMetadata(t, readDB, f.borrowerID, 1); !bytes.Equal(after, attempt1) {
				t.Fatalf("prior attempt metadata rewritten during the race:\n got %s\nwant %s", after, attempt1)
			}
			var jobRaw []byte
			if err := readDB.QueryRow(`SELECT COALESCE(job_metadata, '') FROM jobs WHERE id = ?`, f.borrowerID).Scan(&jobRaw); err != nil {
				t.Fatal(err)
			}
			if bytes.Contains(jobRaw, []byte(f.v1.Pin.Hash)) || bytes.Contains(jobRaw, []byte(f.v2.Pin.Hash)) {
				t.Fatalf("refused retry leaked the donor source onto the job row: %s", jobRaw)
			}
			var bound sql.NullInt64
			if err := readDB.QueryRow(`SELECT rental_budget_id FROM jobs WHERE id = ?`, f.borrowerID).Scan(&bound); err != nil {
				t.Fatal(err)
			}
			if bound != expectedBound {
				t.Fatalf("refused retry changed the concurrent writer's budget binding: got %v, want %v", bound, expectedBound)
			}
		})
	}
}

// The default restart contract is unchanged: without --source-of nothing
// consults the source-of object store and the retry retains the job's own
// recorded closure.
func TestRestartWithoutSourceOfKeepsExistingContract(t *testing.T) {
	f := newDonorSourceFixture(t)
	_, attempt1, attempts := borrowerSnapshot(t, f.database, f.borrowerID, f.borrowerAttempt1)
	f.database.Close()

	f.h.begin(t)
	// The store boundary refuses any use: a default retry must never read it.
	prevStore := newSourceOfStore
	newSourceOfStore = func() (sourceOfObjectStore, error) {
		return nil, fmt.Errorf("source-of store must not be consulted without --source-of")
	}
	t.Cleanup(func() { newSourceOfStore = prevStore })
	resetRestartSourceOfState(t)
	out, err := runRestartTestCommand(t, ids.FormatJobID(f.borrowerID))
	if err != nil {
		t.Fatalf("plain restart: %v\n%s", err, out)
	}
	readDB := openSourceOfDB(t)
	attemptsList, err := db.ListAttempts(readDB, f.borrowerID)
	if err != nil || len(attemptsList) != attempts+1 {
		t.Fatalf("attempts = %+v err=%v, want one fresh retry attempt", attemptsList, err)
	}
	source := attemptsList[0].Metadata.Source
	if source == nil || source.Pin == nil || !reflect.DeepEqual(source.Pin, f.borrowerSource.Pin) {
		t.Fatalf("plain retry source = %+v, want the borrower's own retained closure", source)
	}
	if source.ReusedFrom != nil {
		t.Fatalf("plain retry grew a reuse marker: %+v", source.ReusedFrom)
	}
	if after := attemptRawMetadata(t, readDB, f.borrowerID, 1); !bytes.Equal(after, attempt1) {
		t.Fatalf("prior attempt rewritten by a plain retry:\n got %s\nwant %s", after, attempt1)
	}
}

// A failed borrower whose only attempt was closed by requeue bookkeeping (an
// end timestamp with no exit, terminal status, or detaching outcome) refuses:
// end_time alone is not a physical result, and the attempt's completion
// evidence may still arrive.
func TestRestartSourceOfRefusesBookkeepingClosedFailure(t *testing.T) {
	f := newDonorSourceFixture(t)
	if _, err := f.database.Exec(
		`UPDATE job_attempts SET status = ?, end_time = 1400, exit_code = NULL, cloud_outcome = NULL WHERE id = ?`,
		db.StatusCanceled, f.borrowerAttempt1,
	); err != nil {
		t.Fatal(err)
	}
	// A newer decisive failure makes the job read failed; the older
	// bookkeeping-closed attempt must still refuse the retry.
	if _, err := f.database.Exec(
		`INSERT INTO job_attempts (job_id, attempt_number, status, queued_at, start_time, end_time, exit_code, failure_reason, cloud_outcome)
		 VALUES (?, 2, ?, 1500, 1600, 1700, 1, 'job_failure', ?)`,
		f.borrowerID, db.StatusFailed, db.AttemptOutcomeFailed,
	); err != nil {
		t.Fatal(err)
	}
	jobRow, attempt1, attempts := borrowerSnapshot(t, f.database, f.borrowerID, f.borrowerAttempt1)
	f.database.Close()

	f.h.begin(t)
	out, err := runRestartSourceOfTestCommand(t, ids.FormatJobID(f.borrowerID), ids.FormatJobID(f.donorID), "1")
	if err == nil || !strings.Contains(err.Error(), "decisive physical record") {
		t.Fatalf("error = %v, want the physical-uncertainty refusal\n%s", err, out)
	}
	if !strings.Contains(err.Error(), "attempt #1") {
		t.Fatalf("error = %v, want it to name the uncertain attempt", err)
	}
	f.h.assertViewCleaned(t)
	readDB := openSourceOfDB(t)
	assertBorrowerUntouched(t, readDB, f.borrowerID, f.borrowerAttempt1, jobRow, attempt1, attempts)
}

// A draft retry keeps only an actual inventory pin: a genuine inventory-host
// attempt pin survives onto the queued attempt, while a legacy synthetic
// rental alias never becomes an inventory host — that attempt queues
// unplaced — and a draft attempt holding a launch is refused outright.
func TestRestartSourceOfDraftRetryKeepsOnlyActualInventoryPins(t *testing.T) {
	newPinnedDraft := func(t *testing.T, f *donorSourceFixture, host string) int64 {
		t.Helper()
		draftDir := filepath.Join(t.TempDir(), "draft-proj")
		if err := os.MkdirAll(draftDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(draftDir, "draft.txt"), []byte("draft submission\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		draftSource := captureBorrowerClosure(t, f.database, f.h.store, draftDir)
		draftID, err := ops.RecordDraftJob(f.database, ops.QueueJobParams{
			WorkingDir: draftDir,
			Command:    "python train.py",
			Host:       host,
			Project:    "exp-287",
			Metadata:   &db.JobMetadata{Source: withVerifiedExecution(draftSource)},
		})
		if err != nil {
			t.Fatal(err)
		}
		return draftID
	}

	t.Run("genuine inventory pin retained", func(t *testing.T) {
		f := newDonorSourceFixture(t)
		draftID := newPinnedDraft(t, f, "gpu-lab-04")
		f.database.Close()

		f.h.begin(t)
		out, err := runRestartSourceOfTestCommand(t, ids.FormatJobID(draftID), ids.FormatJobID(f.donorID), "1")
		if err != nil {
			t.Fatalf("restart --source-of on pinned draft: %v\n%s", err, out)
		}
		readDB := openSourceOfDB(t)
		attempts, err := db.ListAttempts(readDB, draftID)
		if err != nil || len(attempts) != 2 {
			t.Fatalf("attempts = %+v err=%v, want the draft attempt plus the queued retry", attempts, err)
		}
		if attempts[0].Host != "gpu-lab-04" || attempts[0].Status != db.StatusQueued {
			t.Fatalf("queued retry = %q on %q, want queued on the retained inventory pin", attempts[0].Status, attempts[0].Host)
		}
	})

	t.Run("rental alias is not an inventory pin", func(t *testing.T) {
		f := newDonorSourceFixture(t)
		draftID := newPinnedDraft(t, f, "rental:5731")
		f.database.Close()

		f.h.begin(t)
		out, err := runRestartSourceOfTestCommand(t, ids.FormatJobID(draftID), ids.FormatJobID(f.donorID), "1")
		if err != nil {
			t.Fatalf("restart --source-of on rental-alias draft: %v\n%s", err, out)
		}
		readDB := openSourceOfDB(t)
		attempts, err := db.ListAttempts(readDB, draftID)
		if err != nil || len(attempts) != 2 {
			t.Fatalf("attempts = %+v err=%v, want the draft attempt plus the queued retry", attempts, err)
		}
		if attempts[0].Host != "" || attempts[0].LaunchID != nil {
			t.Fatalf("queued retry = host %q launch %v, want unplaced (a rental alias is rental custody, not an inventory pin)", attempts[0].Host, attempts[0].LaunchID)
		}
	})

	t.Run("draft attempt with launch refuses", func(t *testing.T) {
		f := newDonorSourceFixture(t)
		draftID := newPinnedDraft(t, f, "rental:5732")
		launchID, err := db.CreateLaunch(f.database, &db.Launch{Status: db.LaunchStatusPlanned, Provider: "vastai"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.database.Exec(`UPDATE job_attempts SET launch_id = ? WHERE job_id = ?`, launchID, draftID); err != nil {
			t.Fatal(err)
		}
		f.database.Close()

		f.h.begin(t)
		out, err := runRestartSourceOfTestCommand(t, ids.FormatJobID(draftID), ids.FormatJobID(f.donorID), "1")
		if err == nil || !strings.Contains(err.Error(), "physical custody") {
			t.Fatalf("error = %v, want the physical-custody refusal\n%s", err, out)
		}
		readDB := openSourceOfDB(t)
		attempts, err := db.ListAttempts(readDB, draftID)
		if err != nil || len(attempts) != 1 {
			t.Fatalf("attempts = %+v err=%v, want the refused retry to add nothing", attempts, err)
		}
	})
}

// Normal restart processing-marker semantics carry over to the donor-source
// route: the internal processed marker is bookkeeping and is cleared by the
// fresh attempt, while the user's own tags survive.
func TestRestartSourceOfClearsProcessedMarkerKeepsUserTags(t *testing.T) {
	f := newDonorSourceFixture(t)
	if err := db.AddJobTag(f.database, f.borrowerID, db.ProcessedTag); err != nil {
		t.Fatal(err)
	}
	f.database.Close()

	f.h.begin(t)
	out, err := runRestartSourceOfTestCommand(t, ids.FormatJobID(f.borrowerID), ids.FormatJobID(f.donorID), "1")
	if err != nil {
		t.Fatalf("restart --source-of: %v\n%s", err, out)
	}
	readDB := openSourceOfDB(t)
	job, err := db.GetJobByID(readDB, f.borrowerID)
	if err != nil || job == nil {
		t.Fatalf("reload borrower: %+v err=%v", job, err)
	}
	if job.HasTag(db.ProcessedTag) {
		t.Fatalf("internal processed marker survived the retry: %v", job.Tags)
	}
	if !slices.Contains(job.Tags, "exp-287") {
		t.Fatalf("user tags lost: %v", job.Tags)
	}
}

func TestRestartSourceOfUsesPlatformOverrideBeforeRetainingLaunch(t *testing.T) {
	for _, tc := range []struct {
		platform   string
		keepLaunch bool
	}{
		{platform: "linux/amd64", keepLaunch: true},
		{platform: "darwin/arm64"},
	} {
		t.Run(tc.platform, func(t *testing.T) {
			f := newDonorSourceFixture(t)
			before, err := db.GetJobByID(f.database, f.borrowerID)
			if err != nil || before == nil || before.LaunchID == nil {
				t.Fatalf("borrower launch fixture: job=%+v err=%v", before, err)
			}
			launchID := *before.LaunchID
			if err := db.UpdateLaunchStatus(f.database, launchID, db.LaunchStatusRunning); err != nil {
				t.Fatal(err)
			}
			intent := ensureQueueCLIOverrides(cloneCLIResourceOverrides(before.CLIResourceOverrides))
			intent.Platform = "linux/amd64"
			if err := db.SetJobCLIResourceOverrides(f.database, f.borrowerID, intent); err != nil {
				t.Fatal(err)
			}
			f.database.Close()
			f.h.begin(t)
			setRestartFlagForTest(t, "platform", tc.platform)
			restartCmd.Flags().Lookup("platform").Changed = true
			out, err := runRestartSourceOfTestCommand(t, ids.FormatJobID(f.borrowerID), ids.FormatJobID(f.donorID), "1")
			if err != nil {
				t.Fatalf("donor retry with platform override: %v\n%s", err, out)
			}
			readDB := openSourceOfDB(t)
			after, err := db.GetJobByID(readDB, f.borrowerID)
			if err != nil || after == nil {
				t.Fatalf("load retried borrower: job=%+v err=%v", after, err)
			}
			if after.RequestedPlatform() != tc.platform {
				t.Fatalf("platform override=%q want %q", after.RequestedPlatform(), tc.platform)
			}
			if tc.keepLaunch {
				if after.LaunchID == nil || *after.LaunchID != launchID {
					t.Fatalf("compatible platform discarded launch %d: %+v", launchID, after)
				}
			} else if after.LaunchID != nil {
				t.Fatalf("incompatible platform retained launch %d: %+v", launchID, after)
			}
		})
	}
}

// TestRestartSourceOfCarriesSelectedDonorPublication pins retained-source
// provenance through the same-ID donor retry: the new physical attempt
// carries the EXACT SELECTED donor attempt's publication refs and
// completeness with the borrowed closure — never the borrower's old
// evidence, never another donor attempt's, and never an invented proof.
func TestRestartSourceOfCarriesSelectedDonorPublication(t *testing.T) {
	f := newDonorSourceFixture(t)
	donorOneToken := sealFixtureCapture(t, f.database, t.TempDir())
	donorTwoToken := sealFixtureCapture(t, f.database, t.TempDir())
	if err := db.SetJobAttemptMetadata(f.database, f.donorID, f.donorAttempt1, &db.JobMetadata{
		Source:      withVerifiedExecution(f.v1),
		Publication: publicationEvidence(donorOneToken),
	}); err != nil {
		t.Fatalf("record donor attempt one custody: %v", err)
	}
	if err := db.SetJobAttemptMetadata(f.database, f.donorID, f.donorAttempt2, &db.JobMetadata{
		Source:      withVerifiedExecution(f.v2),
		Publication: publicationEvidence(donorTwoToken),
	}); err != nil {
		t.Fatalf("record donor attempt two custody: %v", err)
	}
	f.database.Close()

	f.h.begin(t)
	out, err := runRestartSourceOfTestCommand(t, ids.FormatJobID(f.borrowerID), ids.FormatJobID(f.donorID), "1")
	if err != nil {
		t.Fatalf("restart --source-of: %v\n%s", err, out)
	}
	readDB := openSourceOfDB(t)
	meta := decodeJobMetadataRaw(t, attemptRawMetadata(t, readDB, f.borrowerID, 2))
	if meta.Source == nil || meta.Source.ReusedFrom == nil || meta.Source.ReusedFrom.JobID != f.donorID {
		t.Fatalf("new attempt source = %+v, want the donor-origin reused closure", meta.Source)
	}
	if meta.Source.Pin == nil || meta.Source.Pin.Hash != f.v1.Pin.Hash {
		t.Fatalf("new attempt pin = %+v, want the selected donor attempt's closure", meta.Source.Pin)
	}
	if meta.Publication == nil || !meta.Publication.OriginsKnown || len(meta.Publication.Captures) != 1 || meta.Publication.Captures[0].Token != donorOneToken {
		t.Fatalf("new attempt publication = %+v, want the exactly selected donor attempt's custody evidence", meta.Publication)
	}
	// The prior attempt's own recorded evidence is untouched.
	prior := decodeJobMetadataRaw(t, attemptRawMetadata(t, readDB, f.borrowerID, 1))
	if prior.Publication != nil {
		for _, ref := range prior.Publication.Captures {
			if ref.Token == donorOneToken {
				t.Fatalf("prior attempt relabeled with the donor's evidence: %+v", prior.Publication)
			}
		}
	}
}
