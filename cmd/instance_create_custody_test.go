package cmd

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/instanceintent"
	"github.com/spf13/cobra"
)

type custodyCommandTestClient struct {
	cloud.Client
	provider cloud.Provider
	show     func(string) (*cloud.Instance, error)
	destroy  func(string) error
}

func (c *custodyCommandTestClient) Provider() cloud.Provider { return c.provider }

func (c *custodyCommandTestClient) ShowInstance(id string) (*cloud.Instance, error) {
	if c.show == nil {
		return nil, fmt.Errorf("unexpected ShowInstance(%q)", id)
	}
	return c.show(id)
}

func (c *custodyCommandTestClient) DestroyInstance(id string) error {
	if c.destroy == nil {
		return fmt.Errorf("unexpected DestroyInstance(%q)", id)
	}
	return c.destroy(id)
}

type custodyCommandFixture struct {
	database   *sql.DB
	launchID   int64
	jobID      int64
	attemptID  int64
	providerID string
	label      string
	created    time.Time
	dispatched time.Time
	destroyed  time.Time
	absent     time.Time
}

func newCustodyCommandFixture(t *testing.T) *custodyCommandFixture {
	t.Helper()
	database := db.SetupTestDB(t)
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusLaunching,
		Provider: string(cloud.ProviderVastai),
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, db.LaunchHost(launchID), "/tmp", "true", "custody command regression", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	// Model a create that failed before destination acceptance. The job and its
	// closed attempt give the command a scientific-job state that must remain
	// byte-for-byte irrelevant to custody repair.
	endedAt := time.Unix(2_000, 0).UTC().Unix()
	if _, err := database.Exec(`UPDATE job_attempts SET status=?,end_time=?,cloud_outcome=? WHERE job_id=?`,
		db.StatusCanceled, endedAt, db.AttemptOutcomeCancelled, jobID); err != nil {
		t.Fatalf("close pre-acceptance attempt: %v", err)
	}
	fixture := &custodyCommandFixture{
		database:   database,
		launchID:   launchID,
		jobID:      jobID,
		providerID: fmt.Sprintf("synthetic-provider-%d", launchID),
		label:      fmt.Sprintf("synthetic-create-%d", launchID),
		created:    time.Unix(1_000, 0).UTC(),
		dispatched: time.Unix(1_010, 0).UTC(),
		destroyed:  time.Unix(1_100, 0).UTC(),
		absent:     time.Unix(1_101, 0).UTC(),
	}
	fixture.attemptID = fixture.addAttempt(t, fixture.providerID, fixture.label)
	// The create was reserved before it failed, as in production.
	if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusFailed); err != nil {
		t.Fatalf("fail launch: %v", err)
	}
	return fixture
}

func (f *custodyCommandFixture) addAttempt(t *testing.T, providerID, label string) int64 {
	t.Helper()
	attemptID, err := db.ReserveRentalCreateAttempt(f.database, &db.RentalCreateAttempt{
		LaunchID:          f.launchID,
		ReservationKey:    label + "-reservation",
		Provider:          string(cloud.ProviderVastai),
		Label:             label,
		ReservationMicros: 0,
		HourlyRateMicros:  0,
		CreatedAt:         f.created,
	})
	if err != nil {
		t.Fatalf("ReserveRentalCreateAttempt: %v", err)
	}
	if err := db.MarkRentalAttemptDispatched(f.database, attemptID, f.dispatched); err != nil {
		t.Fatalf("MarkRentalAttemptDispatched: %v", err)
	}
	if err := db.RecordRentalAttemptAllocation(f.database, attemptID, providerID); err != nil {
		t.Fatalf("RecordRentalAttemptAllocation: %v", err)
	}
	return attemptID
}

func (f *custodyCommandFixture) recordGone(t *testing.T, attemptID int64) {
	t.Helper()
	if err := db.RecordRentalAttemptGone(f.database, attemptID, f.destroyed, f.absent, 0); err != nil {
		t.Fatalf("RecordRentalAttemptGone: %v", err)
	}
}

func (f *custodyCommandFixture) job(t *testing.T) *db.Job {
	t.Helper()
	job, err := db.GetJobByID(f.database, f.jobID)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID: job=%+v err=%v", job, err)
	}
	return job
}

func (f *custodyCommandFixture) launch(t *testing.T) *db.Launch {
	t.Helper()
	launch, err := db.GetLaunch(f.database, f.launchID)
	if err != nil || launch == nil {
		t.Fatalf("GetLaunch: launch=%+v err=%v", launch, err)
	}
	return launch
}

func requireJobUnchanged(t *testing.T, before *db.Job, fixture *custodyCommandFixture) {
	t.Helper()
	after := fixture.job(t)
	if !reflect.DeepEqual(after, before) {
		t.Fatalf("custody command mutated associated job:\nbefore=%+v\nafter=%+v", before, after)
	}
}

func runCustodyReconcileCommand(t *testing.T, launchID int64, apply, jsonMode bool) (string, error) {
	t.Helper()
	oldApply, oldJSON := instanceReconcileCreateApply, instanceReconcileCreateJSON
	instanceReconcileCreateApply, instanceReconcileCreateJSON = apply, jsonMode
	defer func() {
		instanceReconcileCreateApply, instanceReconcileCreateJSON = oldApply, oldJSON
	}()
	var out bytes.Buffer
	command := &cobra.Command{}
	command.SetContext(t.Context())
	command.SetOut(&out)
	err := runInstanceReconcileCreate(command, []string{ids.FormatInstanceID(launchID)})
	return out.String(), err
}

func runCustodyAuditCommand(t *testing.T, jobID int64, jsonMode bool) (string, error) {
	t.Helper()
	oldJSON := instanceAuditJSON
	instanceAuditJSON = jsonMode
	defer func() { instanceAuditJSON = oldJSON }()
	var out bytes.Buffer
	command := &cobra.Command{}
	command.SetContext(t.Context())
	command.SetOut(&out)
	err := runInstanceAudit(command, []string{ids.FormatJobID(jobID)})
	return out.String(), err
}

func TestReconcileCreateDryRunThenApplyProjectsCanonicalReceiptWithoutJobMutation(t *testing.T) {
	fixture := newCustodyCommandFixture(t)
	fixture.recordGone(t, fixture.attemptID)
	jobBefore := fixture.job(t)

	var destroyCalls int
	client := &custodyCommandTestClient{
		provider: cloud.ProviderVastai,
		show: func(string) (*cloud.Instance, error) {
			return nil, cloud.ErrInstanceNotFound
		},
		destroy: func(string) error {
			destroyCalls++
			return fmt.Errorf("proven receipt must not be destroyed again")
		},
	}
	oldFactory := instanceReconcileCreateCloudClientForProvider
	instanceReconcileCreateCloudClientForProvider = func(provider string) cloud.Client {
		if provider != string(cloud.ProviderVastai) {
			t.Fatalf("constructed client for unrelated provider %q", provider)
		}
		return client
	}
	t.Cleanup(func() { instanceReconcileCreateCloudClientForProvider = oldFactory })

	dryOutput, err := runCustodyReconcileCommand(t, fixture.launchID, false, true)
	if err != nil {
		t.Fatalf("dry-run returned error: %v\n%s", err, dryOutput)
	}
	var dryReport createCustodyJSON
	if err := json.Unmarshal([]byte(dryOutput), &dryReport); err != nil {
		t.Fatalf("dry-run JSON: %v\n%s", err, dryOutput)
	}
	if dryReport.APIVersion != "weft.instance.create-custody.v1" ||
		dryReport.LaunchID != ids.FormatInstanceID(fixture.launchID) ||
		dryReport.Resource != "gone" || dryReport.ApplyRequested || dryReport.Applied || dryReport.Error != "" {
		t.Fatalf("unexpected dry-run report: %+v", dryReport)
	}
	if len(dryReport.Evidence) != 1 {
		t.Fatalf("dry-run evidence = %+v, want one canonical attempt", dryReport.Evidence)
	}
	evidence := dryReport.Evidence[0]
	if evidence.ID != fixture.attemptID || evidence.Provider != string(cloud.ProviderVastai) ||
		evidence.ProviderInstanceID != fixture.providerID || evidence.Label != fixture.label || evidence.State != db.RentalAttemptGone ||
		evidence.CreatedAt != formatCustodyTime(fixture.created) || evidence.DispatchedAt != formatCustodyTime(fixture.dispatched) ||
		evidence.DestroySucceededAt != formatCustodyTime(fixture.destroyed) || evidence.AbsentObservedAt != formatCustodyTime(fixture.absent) {
		t.Fatalf("canonical evidence was not preserved: %+v", evidence)
	}
	launchAfterDryRun := fixture.launch(t)
	if launchAfterDryRun.EffectiveProviderID() != "" || launchAfterDryRun.TerminationIntent != nil {
		t.Fatalf("dry-run projected launch state: %+v", launchAfterDryRun)
	}
	requireJobUnchanged(t, jobBefore, fixture)

	applyOutput, err := runCustodyReconcileCommand(t, fixture.launchID, true, true)
	if err != nil {
		t.Fatalf("apply returned error: %v\n%s", err, applyOutput)
	}
	var applyReport createCustodyJSON
	if err := json.Unmarshal([]byte(applyOutput), &applyReport); err != nil {
		t.Fatalf("apply JSON: %v\n%s", err, applyOutput)
	}
	if applyReport.Resource != "gone" || !applyReport.ApplyRequested || !applyReport.Applied || applyReport.Error != "" {
		t.Fatalf("apply did not report persisted success: %+v", applyReport)
	}
	repaired := fixture.launch(t)
	if repaired.EffectiveProviderID() != fixture.providerID || repaired.TerminationIntent == nil ||
		repaired.TerminationIntent.EffectiveState() != instanceintent.StateSucceeded ||
		repaired.TerminationIntent.ProviderInstanceID != fixture.providerID ||
		repaired.TerminationIntent.DestroySucceededAtUnix != fixture.destroyed.Unix() {
		t.Fatalf("apply did not project exact launch custody: %+v", repaired)
	}
	requireJobUnchanged(t, jobBefore, fixture)
	if destroyCalls != 0 {
		t.Fatalf("already-proven allocation was destroyed again: %d", destroyCalls)
	}

	oldObserve, oldAuditFactory := instanceAuditObserveProvider, instanceAuditCloudClientForProvider
	instanceAuditObserveProvider = func(launch *db.Launch) instanceAuditProviderObservation {
		if launch.ID != fixture.launchID {
			t.Fatalf("observed unrelated launch %d", launch.ID)
		}
		return instanceAuditProviderObservation{status: "not_found", attempted: true, observedAt: fixture.absent.Add(time.Second)}
	}
	instanceAuditCloudClientForProvider = func(provider string) cloud.Client {
		if provider != string(cloud.ProviderVastai) {
			t.Fatalf("audit constructed client for unrelated provider %q", provider)
		}
		return client
	}
	t.Cleanup(func() {
		instanceAuditObserveProvider, instanceAuditCloudClientForProvider = oldObserve, oldAuditFactory
	})

	textOutput, err := runCustodyAuditCommand(t, fixture.jobID, false)
	if err != nil {
		t.Fatalf("text audit: %v", err)
	}
	for _, want := range []string{
		"resource=gone",
		"source=canonical_create_attempts",
		"provider_instance_id=" + fixture.providerID,
		"state=gone",
		"destroy_succeeded_at=" + formatCustodyTime(fixture.destroyed),
		"absent_observed_at=" + formatCustodyTime(fixture.absent),
		"0 remaining, 1 gone, 0 unknown",
	} {
		if !strings.Contains(textOutput, want) {
			t.Fatalf("text audit missing %q:\n%s", want, textOutput)
		}
	}

	jsonOutput, err := runCustodyAuditCommand(t, fixture.jobID, true)
	if err != nil {
		t.Fatalf("JSON audit: %v", err)
	}
	var auditReport instanceAuditJSONReport
	if err := json.Unmarshal([]byte(jsonOutput), &auditReport); err != nil {
		t.Fatalf("audit JSON: %v\n%s", err, jsonOutput)
	}
	if len(auditReport.Instances) != 1 || auditReport.Instances[0].Resource != "gone" || auditReport.Summary.Gone != 1 {
		t.Fatalf("audit did not consume repaired canonical custody: %+v", auditReport)
	}
	custody := auditReport.Instances[0].CreationCustody
	if custody == nil || custody.EvidenceSource != "canonical_create_attempts" || custody.Resource != "gone" ||
		len(custody.CreateAttempts) != 1 || custody.CreateAttempts[0].ProviderInstanceID != fixture.providerID {
		t.Fatalf("audit lost creation-custody provenance: %+v", custody)
	}
	requireJobUnchanged(t, jobBefore, fixture)
}

func TestReconcileCreateRejectedApplyEmitsEvidenceAndDoesNotMutate(t *testing.T) {
	fixture := newCustodyCommandFixture(t)
	jobBefore := fixture.job(t)
	var showID string
	var destroyCalls int
	client := &custodyCommandTestClient{
		provider: cloud.ProviderVastai,
		show: func(id string) (*cloud.Instance, error) {
			showID = id
			return nil, cloud.ErrInstanceNotFound
		},
		destroy: func(string) error {
			destroyCalls++
			return nil
		},
	}
	oldFactory := instanceReconcileCreateCloudClientForProvider
	instanceReconcileCreateCloudClientForProvider = func(string) cloud.Client { return client }
	t.Cleanup(func() { instanceReconcileCreateCloudClientForProvider = oldFactory })

	output, err := runCustodyReconcileCommand(t, fixture.launchID, true, true)
	if err == nil {
		t.Fatalf("unsafe apply succeeded:\n%s", output)
	}
	var report createCustodyJSON
	if jsonErr := json.Unmarshal([]byte(output), &report); jsonErr != nil {
		t.Fatalf("rejected apply did not emit JSON evidence: %v\n%s", jsonErr, output)
	}
	if report.APIVersion != "weft.instance.create-custody.v1" || report.Resource != "unknown" ||
		!report.ApplyRequested || report.Applied || report.Error == "" || len(report.Evidence) != 1 ||
		report.Evidence[0].ProviderInstanceID != fixture.providerID {
		t.Fatalf("rejected apply report is not truthful: %+v", report)
	}
	if showID != fixture.providerID || destroyCalls != 0 {
		t.Fatalf("unsafe provider operations: show=%q destroy=%d", showID, destroyCalls)
	}
	launch := fixture.launch(t)
	if launch.EffectiveProviderID() != "" || launch.TerminationIntent != nil {
		t.Fatalf("rejected apply changed launch: %+v", launch)
	}
	attempt, getErr := db.GetRentalCreateAttempt(fixture.database, fixture.attemptID)
	if getErr != nil {
		t.Fatal(getErr)
	}
	if attempt.State != db.RentalAttemptAllocated || !attempt.DestroySucceededAt.IsZero() || !attempt.AbsentObservedAt.IsZero() {
		t.Fatalf("rejected apply changed attempt evidence: %+v", attempt)
	}
	requireJobUnchanged(t, jobBefore, fixture)
}

func TestReconcileCreateUnavailableRequiredProviderIsNotSkipped(t *testing.T) {
	fixture := newCustodyCommandFixture(t)
	jobBefore := fixture.job(t)
	oldFactory := instanceReconcileCreateCloudClientForProvider
	instanceReconcileCreateCloudClientForProvider = func(provider string) cloud.Client {
		if provider != string(cloud.ProviderVastai) {
			t.Fatalf("unexpected provider %q", provider)
		}
		return nil
	}
	t.Cleanup(func() { instanceReconcileCreateCloudClientForProvider = oldFactory })

	output, err := runCustodyReconcileCommand(t, fixture.launchID, true, true)
	if err == nil {
		t.Fatalf("apply silently skipped required provider:\n%s", output)
	}
	var report createCustodyJSON
	if jsonErr := json.Unmarshal([]byte(output), &report); jsonErr != nil {
		t.Fatalf("unavailable provider JSON: %v\n%s", jsonErr, output)
	}
	if report.Resource != "unknown" || report.Applied || report.Error == "" || !strings.Contains(report.Detail, "provider") {
		t.Fatalf("unavailable provider was not retained as unresolved custody: %+v", report)
	}
	if launch := fixture.launch(t); launch.EffectiveProviderID() != "" || launch.TerminationIntent != nil {
		t.Fatalf("unavailable provider changed launch: %+v", launch)
	}
	requireJobUnchanged(t, jobBefore, fixture)
}

func TestInstanceAuditBudgetZeroPreAcceptanceKeepsBoundTeardownEvidence(t *testing.T) {
	fixture := newCustodyCommandFixture(t)
	if err := db.SetLaunchProviderID(fixture.database, fixture.launchID, fixture.providerID); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLaunchTerminationIntent(fixture.database, fixture.launchID, &instanceintent.Marker{
		State: instanceintent.StateSucceeded, ProviderInstanceID: fixture.providerID,
		DestroySucceededAtUnix: fixture.destroyed.Unix(),
	}); err != nil {
		t.Fatal(err)
	}
	oldObserve := instanceAuditObserveProvider
	instanceAuditObserveProvider = func(*db.Launch) instanceAuditProviderObservation {
		return instanceAuditProviderObservation{status: "not_found", attempted: true, observedAt: time.Now()}
	}
	t.Cleanup(func() { instanceAuditObserveProvider = oldObserve })
	jobBefore := fixture.job(t)
	output, err := runCustodyAuditCommand(t, fixture.jobID, true)
	if err != nil {
		t.Fatal(err)
	}
	var report instanceAuditJSONReport
	if err := json.Unmarshal([]byte(output), &report); err != nil {
		t.Fatal(err)
	}
	if report.Summary.Gone != 1 || report.Summary.Unknown != 0 || report.Summary.Remaining != 0 {
		t.Fatalf("pre-acceptance failure lost its bound teardown proof: %+v", report)
	}
	requireJobUnchanged(t, jobBefore, fixture)
}

func TestInstanceAuditExecutionDoesNotHideDistinctSettledAllocation(t *testing.T) {
	fixture := newCustodyCommandFixture(t)
	fixture.recordGone(t, fixture.attemptID)
	other := fixture.addAttempt(t, fixture.providerID+"-other", fixture.label+"-other")
	fixture.recordGone(t, other)
	if err := db.SetLaunchProviderID(fixture.database, fixture.launchID, fixture.providerID); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLaunchTerminationIntent(fixture.database, fixture.launchID, &instanceintent.Marker{
		State: instanceintent.StateSucceeded, ProviderInstanceID: fixture.providerID,
		DestroySucceededAtUnix: fixture.destroyed.Unix(),
	}); err != nil {
		t.Fatal(err)
	}
	oldObserve, oldFactory := instanceAuditObserveProvider, instanceAuditCloudClientForProvider
	instanceAuditObserveProvider = func(*db.Launch) instanceAuditProviderObservation {
		return instanceAuditProviderObservation{status: "not_found", attempted: true, observedAt: time.Now()}
	}
	instanceAuditCloudClientForProvider = func(string) cloud.Client {
		return &custodyCommandTestClient{provider: cloud.ProviderVastai}
	}
	t.Cleanup(func() { instanceAuditObserveProvider, instanceAuditCloudClientForProvider = oldObserve, oldFactory })
	output, err := runCustodyAuditCommand(t, fixture.jobID, true)
	if err != nil {
		t.Fatal(err)
	}
	var report instanceAuditJSONReport
	if err := json.Unmarshal([]byte(output), &report); err != nil {
		t.Fatal(err)
	}
	if report.Summary.Unknown != 1 || report.Summary.Gone != 0 || report.Instances[0].CreationCustody == nil {
		t.Fatalf("primary absence hid a distinct allocation without fresh proof: %+v", report)
	}
}

func TestInstanceAuditUnresolvedPartialAllocationOverridesGonePrimary(t *testing.T) {
	fixture := newCustodyCommandFixture(t)
	fixture.recordGone(t, fixture.attemptID)
	if err := db.SetLaunchProviderID(fixture.database, fixture.launchID, fixture.providerID); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLaunchTerminationIntent(fixture.database, fixture.launchID, &instanceintent.Marker{
		State:                  instanceintent.StateSucceeded,
		ProviderInstanceID:     fixture.providerID,
		DestroySucceededAtUnix: fixture.destroyed.Unix(),
	}); err != nil {
		t.Fatal(err)
	}
	partialID := fixture.providerID + "-unresolved-partial"
	partialAttemptID := fixture.addAttempt(t, partialID, fixture.label+"-partial")
	if err := db.RecordRentalAttemptUnknown(fixture.database, partialAttemptID, "synthetic unresolved allocation"); err != nil {
		t.Fatal(err)
	}
	jobBefore := fixture.job(t)

	oldObserve, oldFactory := instanceAuditObserveProvider, instanceAuditCloudClientForProvider
	instanceAuditObserveProvider = func(*db.Launch) instanceAuditProviderObservation {
		// This is sufficient for the old primary-only path to say gone.
		return instanceAuditProviderObservation{status: "not_found", attempted: true, observedAt: fixture.absent.Add(time.Second)}
	}
	instanceAuditCloudClientForProvider = func(string) cloud.Client {
		return &custodyCommandTestClient{provider: cloud.ProviderVastai}
	}
	t.Cleanup(func() {
		instanceAuditObserveProvider, instanceAuditCloudClientForProvider = oldObserve, oldFactory
	})

	textOutput, err := runCustodyAuditCommand(t, fixture.jobID, false)
	if err != nil {
		t.Fatalf("text audit: %v", err)
	}
	for _, want := range []string{"resource=unknown", "source=canonical_create_attempts", partialID, "0 remaining, 0 gone, 1 unknown"} {
		if !strings.Contains(textOutput, want) {
			t.Fatalf("partial allocation hidden by primary teardown; missing %q:\n%s", want, textOutput)
		}
	}

	jsonOutput, err := runCustodyAuditCommand(t, fixture.jobID, true)
	if err != nil {
		t.Fatalf("JSON audit: %v", err)
	}
	var report instanceAuditJSONReport
	if err := json.Unmarshal([]byte(jsonOutput), &report); err != nil {
		t.Fatal(err)
	}
	if len(report.Instances) != 1 || report.Instances[0].Resource != "unknown" || report.Summary.Unknown != 1 || report.Summary.Gone != 0 {
		t.Fatalf("partial allocation was falsely aggregated as gone: %+v", report)
	}
	custody := report.Instances[0].CreationCustody
	if custody == nil || len(custody.CreateAttempts) != 2 {
		t.Fatalf("audit omitted partial canonical evidence: %+v", custody)
	}
	var foundPartial bool
	for _, attempt := range custody.CreateAttempts {
		if attempt.ID == partialAttemptID && attempt.ProviderInstanceID == partialID && attempt.State == db.RentalAttemptUnknown {
			foundPartial = true
		}
	}
	if !foundPartial {
		t.Fatalf("unresolved partial attempt missing from audit: %+v", custody.CreateAttempts)
	}
	requireJobUnchanged(t, jobBefore, fixture)
}

func TestReconcileCreateStaleReceiptIsNotSuccess(t *testing.T) {
	fixture := newCustodyCommandFixture(t)
	fixture.recordGone(t, fixture.attemptID)
	future := time.Now().Add(time.Hour)
	if _, err := fixture.database.Exec(`UPDATE rental_create_attempts SET destroy_succeeded_at=?,absent_observed_at=? WHERE id=?`,
		future, future.Add(time.Second), fixture.attemptID); err != nil {
		t.Fatal(err)
	}
	oldFactory := instanceReconcileCreateCloudClientForProvider
	instanceReconcileCreateCloudClientForProvider = func(string) cloud.Client {
		return &custodyCommandTestClient{provider: cloud.ProviderVastai}
	}
	t.Cleanup(func() { instanceReconcileCreateCloudClientForProvider = oldFactory })
	jobBefore := fixture.job(t)

	output, err := runCustodyReconcileCommand(t, fixture.launchID, false, true)
	if err == nil {
		t.Fatalf("stale receipt reported success:\n%s", output)
	}
	var report createCustodyJSON
	if jsonErr := json.Unmarshal([]byte(output), &report); jsonErr != nil {
		t.Fatal(jsonErr)
	}
	if report.Resource == "gone" || report.Applied || report.Error == "" || len(report.Evidence) != 1 {
		t.Fatalf("stale receipt was treated as proof: %+v", report)
	}
	if launch := fixture.launch(t); launch.EffectiveProviderID() != "" || launch.TerminationIntent != nil {
		t.Fatalf("stale receipt changed launch: %+v", launch)
	}
	requireJobUnchanged(t, jobBefore, fixture)
}

func TestReconcileCreateRequiresExactlyOnePositiveInstanceID(t *testing.T) {
	for _, args := range [][]string{nil, {"wi1", "wi2"}} {
		if err := instanceReconcileCreateCmd.Args(instanceReconcileCreateCmd, args); err == nil {
			t.Fatalf("Args(%v) succeeded, want exactly-one error", args)
		}
	}
	var out bytes.Buffer
	command := &cobra.Command{}
	command.SetOut(&out)
	if err := runInstanceReconcileCreate(command, []string{"wi0"}); err == nil {
		t.Fatal("zero instance ID succeeded")
	}
}
