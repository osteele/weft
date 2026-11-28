package cmd

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/instanceintent"
	"github.com/osteele/weft/internal/orchestration"
	"github.com/osteele/weft/internal/retrypolicy"
	"github.com/spf13/cobra"
)

func TestExecutionTargetStatusUsesInstanceActivity(t *testing.T) {
	now := time.Now()
	ready := now.Add(-time.Minute).Unix()
	target := &db.ExecutionTarget{Status: db.ExecutionTargetRunning}
	launch := &db.Launch{Status: db.LaunchStatusRunning, AgentReadyAtUnix: &ready}

	tests := []struct {
		phase string
		want  string
	}{
		{"running:42", "running"},
		{"post_job_uploads_drained:42", "finalizing"},
		{"destroying", "self-destructing"},
	}
	for _, tt := range tests {
		live := &db.LaunchLiveState{InstancePhase: tt.phase}
		if got := executionTargetStatus(target, launch, live, now); got != tt.want {
			t.Fatalf("phase %q status = %q, want %q", tt.phase, got, tt.want)
		}
	}
}

func TestMarkReleasedInstanceFailed_ClosesUnresolvedJobsAsFailed(t *testing.T) {
	database := db.SetupTestDB(t)

	now := time.Now().Unix()
	graceDeadline := now + 300
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:         db.LaunchStatusGrace,
		Provider:       "vastai",
		GraceStartedAt: &now,
		GraceDeadline:  &graceDeadline,
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo test", "test", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("set cloud instance: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ? WHERE job_id = ? AND end_time IS NULL`, db.StatusRunning, jobID); err != nil {
		t.Fatalf("set job running: %v", err)
	}

	if err := markReleasedInstanceFailed(database, instanceID); err != nil {
		t.Fatalf("markReleasedInstanceFailed: %v", err)
	}

	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusFailed {
		t.Fatalf("instance status = %q, want %q", ci.Status, db.LaunchStatusFailed)
	}
	if ci.TerminationReason != db.TerminationReasonJobFailure {
		t.Fatalf("termination reason = %q, want %q", ci.TerminationReason, db.TerminationReasonJobFailure)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Status != db.StatusFailed {
		t.Fatalf("job status = %q, want %q", job.Status, db.StatusFailed)
	}
	if job.LaunchID == nil || *job.LaunchID != instanceID {
		t.Fatalf("job launch_id = %v, want %d", job.LaunchID, instanceID)
	}

	outcomes, err := db.GetAttemptOutcomesByLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get outcomes: %v", err)
	}
	if outcomes[jobID] != db.AttemptOutcomeFailed {
		t.Fatalf("attempt outcome = %q, want %q", outcomes[jobID], db.AttemptOutcomeFailed)
	}
}

func TestRunInstanceAuditReportsRemainingProviderResource(t *testing.T) {
	database := db.SetupTestDB(t)

	now := time.Now().Unix()
	started := now - 30
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusCompleted,
		Provider: "vastai",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "vast-123"); err != nil {
		t.Fatalf("SetLaunchProviderID: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, db.LaunchHost(instanceID), "/tmp", "echo test", "audit", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("UpdateQueuedToRunning: %v", err)
	}
	exitCode := 0
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, &exitCode, now); err != nil {
		t.Fatalf("CloseAttempt: %v", err)
	}
	if err := db.UpdateLaunchTerminationIntent(database, instanceID, &instanceintent.Marker{
		State:                instanceintent.StateDestroying,
		RequestedAtUnix:      now - 40,
		DestroyStartedAtUnix: started,
	}); err != nil {
		t.Fatalf("UpdateLaunchTerminationIntent: %v", err)
	}

	origObserve := instanceAuditObserveProvider
	instanceAuditObserveProvider = func(launch *db.Launch) instanceAuditProviderObservation {
		if launch.ID != instanceID {
			t.Fatalf("observed launch %d, want %d", launch.ID, instanceID)
		}
		return instanceAuditProviderObservation{status: cloud.ProviderStatusRunning, providerID: "vast-123", attempted: true, observedAt: time.Now()}
	}
	t.Cleanup(func() {
		instanceAuditObserveProvider = origObserve
	})

	var out bytes.Buffer
	cmd := &cobra.Command{Use: "audit"}
	cmd.SetOut(&out)
	if err := runInstanceAudit(cmd, []string{ids.FormatJobID(jobID)}); err != nil {
		t.Fatalf("runInstanceAudit: %v", err)
	}

	got := out.String()
	for _, want := range []string{
		"Job " + ids.FormatJobID(jobID) + " cleanup audit",
		"Instance " + ids.FormatInstanceID(instanceID),
		"provider=vastai",
		"provider_instance_id=vast-123",
		"provider_status=running",
		"resource=remaining",
		"teardown_started_at=" + formatUnixTime(started),
		"Summary: 1 instance(s), 1 remaining, 0 gone, 0 unknown",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("audit output missing %q:\n%s", want, got)
		}
	}
}

func TestRunInstanceAuditRequiresBoundTeardown(t *testing.T) {
	for _, tc := range []struct {
		name       string
		teardownID string
		want       string
	}{
		{"missing binding", "", "unknown"},
		{"wrong binding", "another-pod", "unknown"},
		{"exact binding", "test-pod", "gone"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusFailed, Provider: "runpod"})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetLaunchProviderID(database, instanceID, "test-pod"); err != nil {
				t.Fatal(err)
			}
			if err := db.UpdateLaunchTerminationIntent(database, instanceID, &instanceintent.Marker{
				State: instanceintent.StateSucceeded, ProviderInstanceID: tc.teardownID,
				DestroySucceededAtUnix: 100,
			}); err != nil {
				t.Fatal(err)
			}
			jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "true", "", "")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
				t.Fatal(err)
			}
			oldObserve, oldJSON := instanceAuditObserveProvider, instanceAuditJSON
			t.Cleanup(func() { instanceAuditObserveProvider, instanceAuditJSON = oldObserve, oldJSON })
			instanceAuditObserveProvider = func(*db.Launch) instanceAuditProviderObservation {
				return instanceAuditProviderObservation{status: "not_found", attempted: true, observedAt: time.Unix(101, 0)}
			}
			for _, jsonMode := range []bool{false, true} {
				instanceAuditJSON = jsonMode
				var out bytes.Buffer
				command := &cobra.Command{}
				command.SetOut(&out)
				if err := runInstanceAudit(command, []string{ids.FormatJobID(jobID)}); err != nil {
					t.Fatal(err)
				}
				if jsonMode {
					var report instanceAuditJSONReport
					if err := json.Unmarshal(out.Bytes(), &report); err != nil {
						t.Fatal(err)
					}
					if len(report.Instances) != 1 || report.Instances[0].Resource != tc.want {
						t.Fatalf("JSON cleanup report: %+v, want %s", report, tc.want)
					}
				} else if !strings.Contains(out.String(), "resource="+tc.want) {
					t.Fatalf("text cleanup report: %s, want %s", out.String(), tc.want)
				}
			}
		})
	}
}

func TestAuditJSONResourceRequiresBoundFreshTeardownEvidence(t *testing.T) {
	marker := &instanceintent.Marker{State: instanceintent.StateSucceeded, ProviderInstanceID: "exact-id", DestroySucceededAtUnix: 100}
	cases := []struct {
		name   string
		marker *instanceintent.Marker
		obs    instanceAuditProviderObservation
		want   string
	}{
		{"fresh bound not found", marker, instanceAuditProviderObservation{status: "not_found", attempted: true, observedAt: time.Unix(101, 0)}, "gone"},
		{"stale not found", marker, instanceAuditProviderObservation{status: "not_found", attempted: true, observedAt: time.Unix(99, 0)}, "unknown"},
		{"unbound not found", nil, instanceAuditProviderObservation{status: "not_found", attempted: true, observedAt: time.Unix(101, 0)}, "unknown"},
		{"dead is unknown", marker, instanceAuditProviderObservation{status: cloud.ProviderStatusDead, providerID: "exact-id", attempted: true, observedAt: time.Now()}, "unknown"},
		{"matching live instance", marker, instanceAuditProviderObservation{status: cloud.ProviderStatusRunning, providerID: "exact-id", attempted: true, observedAt: time.Now()}, "remaining"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := auditResourceState(tc.marker, "exact-id", tc.obs); got != tc.want {
				t.Fatalf("resource=%q want %q", got, tc.want)
			}
		})
	}
}

func TestJoinNonEmpty(t *testing.T) {
	cases := []struct {
		name string
		in   []string
		want string
	}{
		{"all empty", []string{"", "", ""}, ""},
		{"middle empty", []string{"a", "", "b"}, "a | b"},
		{"trailing empty", []string{"a", "b", ""}, "a | b"},
		{"leading empty", []string{"", "a", "b"}, "a | b"},
		{"all populated", []string{"a", "b", "c"}, "a | b | c"},
		{"whitespace treated as empty", []string{" ", "\t", "x"}, "x"},
		{"trims each segment", []string{"  a  ", "b\n"}, "a | b"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := joinNonEmpty(tc.in, " | ")
			if got != tc.want {
				t.Fatalf("joinNonEmpty(%v) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestInstanceInfoCommandAliasExists(t *testing.T) {
	var found bool
	for _, sub := range instanceCmd.Commands() {
		if sub.Name() == "info" {
			found = true
			if sub.RunE == nil {
				t.Fatal("instance info command should have a handler")
			}
		}
	}
	if !found {
		t.Fatal("instance info command not found")
	}
}

func TestInstanceInfoStatusLabelShowsProviderTerminalState(t *testing.T) {
	ci := &db.Launch{Status: db.LaunchStatusRunning}
	inst := &cloud.Instance{Status: cloud.ProviderStatusExited}
	got := instanceInfoStatusLabel(ci, inst)
	if got != "running (exited)" {
		t.Fatalf("instanceInfoStatusLabel = %q, want running (exited)", got)
	}
}

func TestInstanceInfoStatusLabelOmitsProviderStateForTerminalLaunch(t *testing.T) {
	ci := &db.Launch{Status: db.LaunchStatusFailed}
	inst := &cloud.Instance{Status: cloud.ProviderStatusDestroyed}
	got := instanceInfoStatusLabel(ci, inst)
	if got != "terminated" {
		t.Fatalf("instanceInfoStatusLabel = %q, want terminated", got)
	}
}

func TestShouldRefreshInstanceLiveStateDefaultIsCached(t *testing.T) {
	ci := &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", ProviderInstanceID: "123"}
	if shouldRefreshInstanceLiveState(nil, ci, false, false) {
		t.Fatal("default instance status/info should use cached DB state")
	}
}

func TestShouldRefreshInstanceLiveStateSyncIsExplicit(t *testing.T) {
	ci := &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", ProviderInstanceID: "123"}
	if !shouldRefreshInstanceLiveState(nil, ci, true, false) {
		t.Fatal("--sync should request live provider/R2 refresh")
	}
}

func TestShouldRefreshInstanceLiveStateNoSyncWins(t *testing.T) {
	ci := &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", ProviderInstanceID: "123"}
	if shouldRefreshInstanceLiveState(nil, ci, true, true) {
		t.Fatal("--no-sync should suppress live provider/R2 refresh")
	}
}

func TestShouldRefreshInstanceLiveStateTerminalIsCached(t *testing.T) {
	ci := &db.Launch{Status: db.LaunchStatusFailed, Provider: "vastai", ProviderInstanceID: "123"}
	if shouldRefreshInstanceLiveState(nil, ci, true, false) {
		t.Fatal("terminal instance info should not live-refresh")
	}
}

func TestFormatRentalLineShowsRescueCap(t *testing.T) {
	bid := 47
	cap := 57
	got := formatRentalLine(&db.Launch{
		InstanceType:     cloud.InstanceTypeInterruptible,
		MaxBidPriceCents: &bid,
		OnDemandRefCents: &cap,
	})
	want := "interruptible · max bid $0.47/hr · rescue cap $0.57/hr"
	if got != want {
		t.Fatalf("formatRentalLine = %q, want %q", got, want)
	}
}

func TestInstanceNewCommandExists(t *testing.T) {
	cmd, _, err := rootCmd.Find([]string{"instance", "new", "--help"})
	if err != nil {
		t.Fatalf("find instance new: %v", err)
	}
	if cmd == nil || cmd.Name() != "new" {
		t.Fatalf("command = %v, want instance new", cmd)
	}
	for _, flag := range []string{"jobs", "project", "strategy", "min-survival", "dry-run", "yes", "wait", "timeout"} {
		if cmd.Flags().Lookup(flag) == nil {
			t.Fatalf("instance new missing --%s", flag)
		}
	}
}

func TestNewInstanceVerbAliasExists(t *testing.T) {
	cmd, _, err := rootCmd.Find([]string{"new", "instance", "--help"})
	if err != nil {
		t.Fatalf("find new instance: %v", err)
	}
	if cmd == nil || cmd.Name() != "instance" {
		t.Fatalf("command = %v, want new instance alias", cmd)
	}
	if cmd.Flags().Lookup("project") == nil {
		t.Fatal("new instance alias missing --project")
	}
}

func TestConfirmInstanceNewLaunch(t *testing.T) {
	res := orchestration.NewInstanceResult{
		AnchorJobID: 42,
		JobIDs:      []int64{42, 43},
		Offer: &cloud.Offer{
			Provider:    cloud.ProviderVastai,
			GPUName:     "RTX 4090",
			CostPerHour: 0.95,
		},
	}

	var out bytes.Buffer
	ok, err := confirmInstanceNewLaunch(strings.NewReader("yes\n"), &out, res)
	if err != nil {
		t.Fatalf("confirmInstanceNewLaunch: %v", err)
	}
	if !ok {
		t.Fatal("confirmation should accept yes")
	}
	if !strings.Contains(out.String(), "Selected one instance for anchor wj42 with 2 job(s): wj42:wj43") {
		t.Fatalf("confirmation preview missing job summary: %q", out.String())
	}

	out.Reset()
	ok, err = confirmInstanceNewLaunch(strings.NewReader("\n"), &out, res)
	if err != nil {
		t.Fatalf("confirmInstanceNewLaunch: %v", err)
	}
	if ok {
		t.Fatal("empty confirmation should decline")
	}
}

func TestInstanceNewMaxAttempts_YesUsesRetryPolicy(t *testing.T) {
	oldYes, oldDryRun := instanceNewYes, instanceNewDryRun
	t.Cleanup(func() {
		instanceNewYes = oldYes
		instanceNewDryRun = oldDryRun
	})

	instanceNewYes = true
	instanceNewDryRun = false
	if got, want := instanceNewMaxAttempts(), retrypolicy.MaxAttempts(); got != want {
		t.Fatalf("instanceNewMaxAttempts() = %d, want %d", got, want)
	}

	instanceNewDryRun = true
	if got := instanceNewMaxAttempts(); got != 1 {
		t.Fatalf("dry-run instanceNewMaxAttempts() = %d, want 1", got)
	}
}
