package campaign

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

func newCanonicalAbsentAckFixture(t *testing.T) (*launchingCustodyFixture, int64) {
	t.Helper()
	f := newLaunchingCreateCustodyFixture(t, cloud.ProviderVastai)
	f.addDispatchedAttempt(t)
	if err := db.RecordRentalAttemptAllocation(f.database, f.attemptID, f.providerID); err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueuedWithGPU(f.database, "", t.TempDir(), "echo synthetic", "canonical absence acknowledgment", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(f.database, jobID, f.launchID); err != nil {
		t.Fatal(err)
	}
	return f, jobID
}

func TestCanonicalAbsentAckSettlesReceiptWithoutChangingLaunchOrJob(t *testing.T) {
	f, jobID := newCanonicalAbsentAckFixture(t)
	launchBefore := f.launch(t)
	attemptBefore := f.attempt(t)
	jobBefore, err := db.GetJobByID(f.database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	destroys := 0
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			if id != f.providerID {
				t.Fatalf("observed another allocation: %q", id)
			}
			return nil, cloud.ErrInstanceNotFound
		},
		DestroyInstanceFunc: func(id string) error {
			if id != f.providerID {
				t.Fatalf("destroyed another allocation: %q", id)
			}
			destroys++
			return cloud.ErrInstanceNotFound
		},
	}
	clients := []cloud.Client{client}
	dry, err := AcknowledgeAbsentCreateAllocation(t.Context(), f.database, clients, f.launchID, f.attemptID, false)
	if err != nil || dry.Applied || dry.Resource != "unknown" || destroys != 0 {
		t.Fatalf("dry-run must retain unsettled custody: %+v destroys=%d err=%v", dry, destroys, err)
	}
	if !reflect.DeepEqual(f.attempt(t), attemptBefore) {
		t.Fatal("preview changed canonical allocation custody")
	}
	applied, err := AcknowledgeAbsentCreateAllocation(t.Context(), f.database, clients, f.launchID, f.attemptID, true)
	if err != nil || !applied.Applied || applied.Resource != "gone" || applied.ProviderInstanceID != f.providerID {
		t.Fatalf("apply = %+v err=%v", applied, err)
	}
	settled := f.attempt(t)
	if settled.State != db.RentalAttemptGone || settled.DestroySucceededAt.IsZero() || settled.AbsentObservedAt.Before(settled.DestroySucceededAt) || settled.ProvisionalMicros == nil {
		t.Fatalf("real acknowledgment/absence receipt not settled: %+v", settled)
	}
	repeated, err := AcknowledgeAbsentCreateAllocation(t.Context(), f.database, clients, f.launchID, f.attemptID, true)
	if err != nil || repeated.Resource != "gone" || !repeated.Applied || destroys != 1 {
		t.Fatalf("repeat must not destroy again: %+v destroys=%d err=%v", repeated, destroys, err)
	}
	if !reflect.DeepEqual(f.attempt(t), settled) || !reflect.DeepEqual(f.launch(t), launchBefore) {
		t.Fatal("acknowledgment replaced settled timestamps or changed launch identity/status/clocks")
	}
	jobAfter, err := db.GetJobByID(f.database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(jobAfter, jobBefore) {
		t.Fatal("canonical acknowledgment changed the associated scientific job")
	}
}

func TestCanonicalAbsentAckRefusesUnconfirmedAbsence(t *testing.T) {
	for _, tc := range []struct {
		name     string
		instance bool
		err      error
	}{
		{name: "present", instance: true},
		{name: "observer failed", err: errors.New("synthetic provider observation failed")},
		{name: "nil without absence"},
		{name: "contradictory absence", instance: true, err: cloud.ErrInstanceNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := newCanonicalAbsentAckFixture(t)
			before := f.attempt(t)
			destroys := 0
			client := &cloud.MockClient{
				ProviderVal: cloud.ProviderVastai,
				ShowInstanceFunc: func(string) (*cloud.Instance, error) {
					if tc.instance {
						return &cloud.Instance{Provider: cloud.ProviderVastai, ProviderID: f.providerID, Label: f.label}, tc.err
					}
					return nil, tc.err
				},
				DestroyInstanceFunc: func(string) error { destroys++; return nil },
			}
			r, err := AcknowledgeAbsentCreateAllocation(t.Context(), f.database, []cloud.Client{client}, f.launchID, f.attemptID, true)
			if err != nil || r.Applied || r.Resource != "unknown" || destroys != 0 || !reflect.DeepEqual(f.attempt(t), before) {
				t.Fatalf("unconfirmed absence crossed the cleanup boundary: %+v destroys=%d err=%v", r, destroys, err)
			}
		})
	}
}

func TestCanonicalAbsentAckRefusesWrongAttemptSiblingAndExecution(t *testing.T) {
	for _, name := range []string{"wrong attempt", "unresolved sibling", "started work"} {
		t.Run(name, func(t *testing.T) {
			f, jobID := newCanonicalAbsentAckFixture(t)
			selected := f.attemptID
			switch name {
			case "wrong attempt":
				selected++
			case "unresolved sibling":
				_, err := db.ReserveRentalCreateAttempt(f.database, &db.RentalCreateAttempt{
					LaunchID: f.launchID, ReservationKey: "synthetic-unresolved-ack-sibling", Provider: string(cloud.ProviderVastai),
					Label: "weft/synthetic-unresolved-ack-sibling", HourlyRateMicros: 3_600_000, CreatedAt: f.created,
				})
				if err != nil {
					t.Fatal(err)
				}
			case "started work":
				if _, err := f.database.Exec(`UPDATE job_attempts SET start_time=? WHERE job_id=? AND launch_id=?`, time.Now().Unix(), jobID, f.launchID); err != nil {
					t.Fatal(err)
				}
			}
			before := f.attempt(t)
			calls := 0
			client := &cloud.MockClient{
				ProviderVal:         cloud.ProviderVastai,
				ShowInstanceFunc:    func(string) (*cloud.Instance, error) { calls++; return nil, cloud.ErrInstanceNotFound },
				DestroyInstanceFunc: func(string) error { calls++; return nil },
			}
			r, err := AcknowledgeAbsentCreateAllocation(t.Context(), f.database, []cloud.Client{client}, f.launchID, selected, true)
			if err != nil || r.Applied || r.Resource != "unknown" || calls != 0 || !reflect.DeepEqual(f.attempt(t), before) {
				t.Fatalf("ownership/execution guard crossed: %+v calls=%d err=%v", r, calls, err)
			}
		})
	}
}

func TestCanonicalAbsentAckRetainsExposureWhenFreshConfirmationFails(t *testing.T) {
	for _, failDestroy := range []bool{false, true} {
		name := "fresh absence fails"
		if failDestroy {
			name = "destroy acknowledgment fails"
		}
		t.Run(name, func(t *testing.T) {
			f, _ := newCanonicalAbsentAckFixture(t)
			launchBefore := f.launch(t)
			shows := 0
			client := &cloud.MockClient{
				ProviderVal: cloud.ProviderVastai,
				ShowInstanceFunc: func(string) (*cloud.Instance, error) {
					shows++
					if shows == 1 {
						return nil, cloud.ErrInstanceNotFound
					}
					return nil, errors.New("synthetic fresh confirmation failed")
				},
				DestroyInstanceFunc: func(string) error {
					if failDestroy {
						return errors.New("synthetic destroy acknowledgment failed")
					}
					return nil
				},
			}
			r, err := AcknowledgeAbsentCreateAllocation(t.Context(), f.database, []cloud.Client{client}, f.launchID, f.attemptID, true)
			if err == nil || r.Applied || r.Resource != "unknown" {
				t.Fatalf("incomplete acknowledgment settled: %+v err=%v", r, err)
			}
			attempt := f.attempt(t)
			if attempt.State != db.RentalAttemptUnknown || !attempt.DestroySucceededAt.IsZero() || !attempt.AbsentObservedAt.IsZero() || attempt.ProvisionalMicros != nil || !reflect.DeepEqual(f.launch(t), launchBefore) {
				t.Fatalf("incomplete acknowledgment released exposure or changed launch: %+v", attempt)
			}
			if len(r.CreateAttempts) != 1 || !reflect.DeepEqual(r.CreateAttempts[0], attempt) {
				t.Fatalf("operator receipt hid the current unknown custody: %+v", r.CreateAttempts)
			}
		})
	}
}

func TestCanonicalAbsentAckHonorsCanceledOwner(t *testing.T) {
	f, _ := newCanonicalAbsentAckFixture(t)
	before := f.attempt(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	r, err := AcknowledgeAbsentCreateAllocation(ctx, f.database, nil, f.launchID, f.attemptID, true)
	if !errors.Is(err, context.Canceled) || r.Applied || !reflect.DeepEqual(f.attempt(t), before) {
		t.Fatalf("canceled owner changed custody: %+v err=%v", r, err)
	}
}

func TestCanonicalAbsentFinalizePreservesScienceAndReleasesOriginal(t *testing.T) {
	f, jobID := newCanonicalAbsentAckFixture(t)
	maxSpend, maxTime := 200, 7200
	for _, err := range []error{
		db.SetJobMetadata(f.database, jobID, &db.JobMetadata{Source: &db.JobSourceMetadata{Hash: "immutable-original"}, WallTimeSeconds: maxTime}),
		db.SetJobInputs(f.database, jobID, []string{"hf:synthetic/model"}),
		db.SetJobEnvVars(f.database, jobID, []string{"QUALIFICATION=original"}),
		db.SetJobCLIResourceOverrides(f.database, jobID, &db.CLIResourceOverrides{MaxSpendCents: &maxSpend}),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	destroys := 0
	client := &cloud.MockClient{
		ProviderVal:         cloud.ProviderVastai,
		ShowInstanceFunc:    func(string) (*cloud.Instance, error) { return nil, cloud.ErrInstanceNotFound },
		DestroyInstanceFunc: func(string) error { destroys++; return cloud.ErrInstanceNotFound },
	}
	clients := []cloud.Client{client}
	if r, err := AcknowledgeAbsentCreateAllocation(t.Context(), f.database, clients, f.launchID, f.attemptID, true); err != nil || r.Resource != "gone" {
		t.Fatalf("settle original receipt: %+v %v", r, err)
	}
	launchBefore, receiptBefore := f.launch(t), f.attempt(t)
	jobBefore, err := db.GetJobByID(f.database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	preview, err := FinalizeAbsentCreateAllocation(t.Context(), f.database, clients, f.launchID, f.attemptID, false)
	if err != nil || preview.Resource != "gone" || preview.Applied || !reflect.DeepEqual(f.launch(t), launchBefore) {
		t.Fatalf("preview mutated or lost custody: %+v %v", preview, err)
	}
	applied, err := FinalizeAbsentCreateAllocation(t.Context(), f.database, clients, f.launchID, f.attemptID, true)
	if err != nil || !applied.Applied || applied.Resource != "gone" {
		t.Fatalf("finalization: %+v %v", applied, err)
	}
	launchAfter := f.launch(t)
	if launchAfter.Status != db.LaunchStatusFailed || launchAfter.EffectiveProviderID() != f.providerID ||
		launchAfter.EndedAt == nil || !reflect.DeepEqual(launchAfter.LaunchedAt, launchBefore.LaunchedAt) ||
		!reflect.DeepEqual(f.attempt(t), receiptBefore) || destroys != 1 {
		t.Fatalf("terminal projection invented execution, changed receipt, or destroyed twice: %+v", launchAfter)
	}
	jobAfter, err := db.GetJobByID(f.database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if jobAfter.Status != db.StatusQueued || jobAfter.LaunchID != nil ||
		jobAfter.ID != jobBefore.ID || jobAfter.Command != jobBefore.Command || jobAfter.WorkingDir != jobBefore.WorkingDir ||
		jobAfter.RentalBudgetID != jobBefore.RentalBudgetID ||
		!reflect.DeepEqual(jobAfter.CLIResourceOverrides, jobBefore.CLIResourceOverrides) ||
		!reflect.DeepEqual(jobAfter.Inputs, jobBefore.Inputs) || !reflect.DeepEqual(jobAfter.EnvVars, jobBefore.EnvVars) ||
		jobAfter.Metadata == nil || jobAfter.Metadata.Source == nil || jobAfter.Metadata.Source.Hash != "immutable-original" ||
		jobAfter.Metadata.WallTimeSeconds != maxTime {
		t.Fatalf("same-ID retry lost original science/controls: before=%+v after=%+v", jobBefore, jobAfter)
	}
	var oldStatus string
	var oldStart, oldEnd sql.NullInt64
	if err := f.database.QueryRow(`SELECT status,start_time,end_time FROM job_attempts WHERE id=?`, *jobBefore.LatestRunID).Scan(&oldStatus, &oldStart, &oldEnd); err != nil {
		t.Fatal(err)
	}
	if oldStatus != db.StatusCanceled || oldStart.Valid || !oldEnd.Valid {
		t.Fatalf("unstarted attempt history was erased or credited execution: %s %v %v", oldStatus, oldStart, oldEnd)
	}
	repeated, err := FinalizeAbsentCreateAllocation(t.Context(), f.database, clients, f.launchID, f.attemptID, true)
	if err != nil || !repeated.Applied || destroys != 1 || !reflect.DeepEqual(f.launch(t), launchAfter) || !reflect.DeepEqual(f.attempt(t), receiptBefore) {
		t.Fatalf("repeat changed terminal history or repeated destruction: %+v %v", repeated, err)
	}
	jobRepeated, err := db.GetJobByID(f.database, jobID)
	if err != nil || !reflect.DeepEqual(jobRepeated, jobAfter) {
		t.Fatalf("repeat requeued or modified an already released original: %+v %v", jobRepeated, err)
	}
}

func TestCanonicalAbsentFinalizeRefusesUnknownAndConcurrentCustody(t *testing.T) {
	for _, name := range []string{"no acknowledgment", "observer unknown", "execution race", "sibling race", "launch race"} {
		t.Run(name, func(t *testing.T) {
			f, jobID := newCanonicalAbsentAckFixture(t)
			client := &cloud.MockClient{
				ProviderVal:         cloud.ProviderVastai,
				ShowInstanceFunc:    func(string) (*cloud.Instance, error) { return nil, cloud.ErrInstanceNotFound },
				DestroyInstanceFunc: func(string) error { return cloud.ErrInstanceNotFound },
			}
			clients := []cloud.Client{client}
			if name != "no acknowledgment" {
				if r, err := AcknowledgeAbsentCreateAllocation(t.Context(), f.database, clients, f.launchID, f.attemptID, true); err != nil || r.Resource != "gone" {
					t.Fatalf("settle original: %+v %v", r, err)
				}
			}
			receiptBefore := f.attempt(t)
			client.DestroyInstanceFunc = func(string) error { t.Fatal("finalization destroyed an allocation"); return nil }
			client.ShowInstanceFunc = func(string) (*cloud.Instance, error) {
				var err error
				switch name {
				case "observer unknown":
					return nil, errors.New("synthetic observer outage")
				case "execution race":
					_, err = f.database.Exec(`UPDATE job_attempts SET start_time=? WHERE job_id=?`, time.Now().Unix(), jobID)
				case "sibling race":
					_, err = db.ReserveRentalCreateAttempt(f.database, &db.RentalCreateAttempt{
						LaunchID: f.launchID, Provider: string(cloud.ProviderVastai), Label: "synthetic-new-sibling",
						ReservationKey: "synthetic-finalize-sibling", CreatedAt: time.Now().UTC(),
					})
				case "launch race":
					_, err = f.database.Exec(`UPDATE launches SET ready_at=? WHERE id=?`, time.Now().Unix(), f.launchID)
				}
				if err != nil {
					t.Fatal(err)
				}
				return nil, cloud.ErrInstanceNotFound
			}
			r, _ := FinalizeAbsentCreateAllocation(t.Context(), f.database, clients, f.launchID, f.attemptID, true)
			if r.Applied || r.Resource != "unknown" || f.launch(t).Status != db.LaunchStatusLaunching || !reflect.DeepEqual(f.attempt(t), receiptBefore) {
				t.Fatalf("unknown or raced proof terminalized the launch: %+v", r)
			}
			job, err := db.GetJobByID(f.database, jobID)
			if err != nil || job.LaunchID == nil || *job.LaunchID != f.launchID {
				t.Fatalf("refused finalization released its original job: %+v %v", job, err)
			}
		})
	}
}
