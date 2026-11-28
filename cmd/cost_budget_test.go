package cmd

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"testing"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

// Separate consumer types keep the public names and nullability independent
// from the production projection.
type consumedRentalBudgetEnvelope struct {
	APIVersion  string                 `json:"api_version"`
	Budgets     []consumedRentalBudget `json:"budgets"`
	Diagnostics []string               `json:"diagnostics"`
}

type consumedRentalBudget struct {
	ID         int64                         `json:"id"`
	JobIDs     []int64                       `json:"job_ids"`
	Target     int64                         `json:"target_micros"`
	Slop       int64                         `json:"billing_slop_micros"`
	Total      int64                         `json:"authorized_total_micros"`
	Reserved   int64                         `json:"reserved_micros"`
	Actual     *int64                        `json:"known_actual_micros"`
	Admission  int64                         `json:"admission_used_micros"`
	Correction int64                         `json:"billing_correction_micros"`
	Exposure   int64                         `json:"exposure_micros"`
	Available  int64                         `json:"available_micros"`
	Attempts   []consumedRentalBudgetAttempt `json:"attempts"`
}

type consumedRentalBudgetAttempt struct {
	ID          int64      `json:"id"`
	LaunchID    int64      `json:"launch_id"`
	Provider    string     `json:"provider"`
	ProviderID  string     `json:"provider_instance_id"`
	Label       string     `json:"label"`
	State       string     `json:"state"`
	Reservation int64      `json:"reservation_micros"`
	Created     time.Time  `json:"created_at"`
	Dispatched  *time.Time `json:"dispatched_at"`
	Destroyed   *time.Time `json:"destroy_succeeded_at"`
	Absent      *time.Time `json:"absent_observed_at"`
	Provisional *int64     `json:"provisional_micros"`
	Actual      *int64     `json:"actual_micros"`
	Final       bool       `json:"actual_final"`
	Source      string     `json:"billing_source"`
	Observed    *time.Time `json:"billing_observed_at"`
}

func consumeRentalBudgetCommand(t *testing.T, id int64) consumedRentalBudget {
	t.Helper()
	previousArgs := rootCmd.Flags().Args()
	previousOut, previousErr := rootCmd.OutOrStdout(), rootCmd.ErrOrStderr()
	previousJSON, previousSync := costBudgetsJSON, costBudgetsSync
	t.Cleanup(func() {
		rootCmd.SetArgs(previousArgs)
		rootCmd.SetOut(previousOut)
		rootCmd.SetErr(previousErr)
		costBudgetsJSON, costBudgetsSync = previousJSON, previousSync
	})
	costBudgetsSync = false
	var output bytes.Buffer
	rootCmd.SetOut(&output)
	rootCmd.SetErr(io.Discard)
	rootCmd.SetArgs([]string{"cost", "budgets", fmt.Sprint(id), "--json"})
	if _, err := rootCmd.ExecuteC(); err != nil {
		t.Fatal(err)
	}
	var shape struct {
		Budgets []map[string]json.RawMessage `json:"budgets"`
	}
	if err := json.Unmarshal(output.Bytes(), &shape); err != nil {
		t.Fatal(err)
	}
	if len(shape.Budgets) != 1 {
		t.Fatalf("selected budget report has %d scopes", len(shape.Budgets))
	}
	for _, field := range []string{"target_micros", "billing_slop_micros", "authorized_total_micros", "reserved_micros", "known_actual_micros", "admission_used_micros", "billing_correction_micros", "exposure_micros", "available_micros"} {
		if _, present := shape.Budgets[0][field]; !present {
			t.Fatalf("financial contract omits %s", field)
		}
	}
	var attemptShapes []map[string]json.RawMessage
	if err := json.Unmarshal(shape.Budgets[0]["attempts"], &attemptShapes); err != nil {
		t.Fatal(err)
	}
	for _, attempt := range attemptShapes {
		for _, field := range []string{"reservation_micros", "created_at", "dispatched_at", "destroy_succeeded_at", "absent_observed_at", "provisional_micros", "actual_micros", "actual_final", "billing_observed_at"} {
			if _, present := attempt[field]; !present {
				t.Fatalf("attempt contract omits nullable/evidence field %s", field)
			}
		}
	}
	var report consumedRentalBudgetEnvelope
	decoder := json.NewDecoder(bytes.NewReader(output.Bytes()))
	if err := decoder.Decode(&report); err != nil {
		t.Fatalf("decode budget report: %v", err)
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		t.Fatalf("budget report contains trailing output: %v", err)
	}
	if report.APIVersion != "weft.cost.budgets.v1" || len(report.Budgets) != 1 || report.Budgets[0].ID != id {
		t.Fatalf("wrong public scope/version: %+v", report)
	}
	return report.Budgets[0]
}

func TestCostBudgetsPublicContractPreservesUnknownAndReplacesProvisional(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo first", "budget-report", "")
	if err != nil {
		t.Fatal(err)
	}
	budget, err := db.CreateOrReuseRentalBudget(database, []int64{jobID}, 1_750_000, 250_000)
	if err != nil {
		t.Fatal(err)
	}
	otherJobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo unrelated", "other-report", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateOrReuseRentalBudget(database, []int64{otherJobID}, 9_000_000, 0); err != nil {
		t.Fatal(err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{RentalBudgetID: budget.ID, Provider: "vastai", Status: db.LaunchStatusLaunching})
	if err != nil {
		t.Fatal(err)
	}
	created := time.Now().UTC().Add(-time.Hour)
	attempt := &db.RentalCreateAttempt{BudgetID: budget.ID, LaunchID: launchID, Provider: "vastai", Label: "weft/i-report-a-fixture", ReservationKey: "report-attempt", ReservationMicros: 1_500_000, HourlyRateMicros: 60_000, CreatedAt: created}
	attemptID, err := db.ReserveRentalCreateAttempt(database, attempt)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkRentalAttemptDispatched(database, attemptID, created); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordRentalAttemptUnknown(database, attemptID, "provider response unavailable"); err != nil {
		t.Fatal(err)
	}

	report := consumeRentalBudgetCommand(t, budget.ID)
	if report.Target != 1_750_000 || report.Slop != 250_000 || report.Total != 2_000_000 || report.Reserved != 1_500_000 || report.Exposure != 1_500_000 || report.Available != 250_000 || report.Actual != nil {
		t.Fatalf("unknown exposure became zero or slop became planned money: %+v", report)
	}
	if len(report.JobIDs) != 1 || report.JobIDs[0] != jobID || len(report.Attempts) != 1 {
		t.Fatalf("cross-scope or incomplete report: %+v", report)
	}
	entry := report.Attempts[0]
	if entry.ID != attemptID || entry.LaunchID != launchID || entry.Provider != "vastai" || entry.ProviderID != "" || entry.Label != attempt.Label || entry.State != "unknown" || entry.Reservation != 1_500_000 || !entry.Created.Equal(created) || entry.Dispatched == nil || !entry.Dispatched.Equal(created) || entry.Actual != nil || entry.Provisional != nil || entry.Destroyed != nil || entry.Absent != nil || entry.Observed != nil || entry.Final {
		t.Fatalf("unknown attempt lost identity/evidence nullability: %+v", entry)
	}

	if err := db.RecordRentalAttemptAllocation(database, attemptID, "provider-123"); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordRentalAttemptUnknown(database, attemptID, "allocated create failed"); err != nil {
		t.Fatal(err)
	}
	absent := time.Now().UTC()
	destroyed := absent.Add(-time.Second)
	if err := db.RecordRentalAttemptGone(database, attemptID, destroyed, absent, 200_000); err != nil {
		t.Fatal(err)
	}
	observed := absent.Add(time.Second)
	if err := db.SetRentalAttemptActualBilling(database, attemptID, 250_000, "vastai show invoices-v1 charges", observed, false); err != nil {
		t.Fatal(err)
	}
	report = consumeRentalBudgetCommand(t, budget.ID)
	if report.Reserved != 0 || report.Actual == nil || *report.Actual != 250_000 || report.Exposure != 250_000 || report.Admission != 200_000 || report.Correction != 50_000 || report.Available != 1_550_000 {
		t.Fatalf("invoice was added to P, clamped, or consumed the admission base twice: %+v", report)
	}
	entry = report.Attempts[0]
	if entry.ProviderID != "provider-123" || entry.State != "gone" || entry.Provisional == nil || *entry.Provisional != 200_000 || entry.Actual == nil || *entry.Actual != 250_000 || entry.Final || entry.Source != "vastai show invoices-v1 charges" || entry.Observed == nil || !entry.Observed.Equal(observed) || entry.Destroyed == nil || !entry.Destroyed.Equal(destroyed) || entry.Absent == nil || !entry.Absent.Equal(absent) {
		t.Fatalf("billing/resource provenance changed or acquired fake finality: %+v", entry)
	}
}

func TestRentalBudgetPlanningDoesNotGrantBeforeConfirmation(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo plan", "budget-plan", "")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	previousBudget, previousSlop := instanceLaunchBudget, instanceLaunchBillingSlop
	t.Cleanup(func() { instanceLaunchBudget, instanceLaunchBillingSlop = previousBudget, previousSlop })
	instanceLaunchBudget, instanceLaunchBillingSlop = "1.75", "0.25"
	groups := []campaign.InstanceGroup{{Jobs: []*db.Job{job}}}
	var opts campaign.LaunchOpts
	command := &cobra.Command{}
	command.SetOut(io.Discard)
	if err := prepareRequestedRentalBudget(command, database, &config.Config{}, groups, &opts); err != nil {
		t.Fatal(err)
	}
	persisted, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	budgets, err := db.ListRentalBudgets(database)
	if err != nil {
		t.Fatal(err)
	}
	if persisted.RentalBudgetID != 0 || len(budgets) != 0 || opts.BudgetTargetMicros != 1_750_000 || opts.BillingSlopMicros != 250_000 {
		t.Fatalf("planning/dry-run wrote a grant or lost the exact request: job=%d budgets=%d opts=%+v", persisted.RentalBudgetID, len(budgets), opts)
	}
}

func TestRentalMoneyAuthorizationPrecisionAndOverflow(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want int64
	}{{"1.75", 1_750_000}, {"$.25", 250_000}, {"0", 0}, {"9223372036854.775807", math.MaxInt64}} {
		got, err := parseRentalMoneyMicros(tc.raw)
		if err != nil || got != tc.want {
			t.Fatalf("parse %q = %d,%v; want %d", tc.raw, got, err, tc.want)
		}
	}
	for _, raw := range []string{".", "$", "-0.01", "1.7500001", "9223372036854.775808", "1e3", "NaN"} {
		if value, err := parseRentalMoneyMicros(raw); err == nil {
			t.Fatalf("invalid authorization %q accepted as %d micros", raw, value)
		}
	}
}

func TestRentalBudgetExplicitEmptyFlagsCannotDisableAuthorization(t *testing.T) {
	previousBudget, previousSlop := instanceLaunchBudget, instanceLaunchBillingSlop
	t.Cleanup(func() { instanceLaunchBudget, instanceLaunchBillingSlop = previousBudget, previousSlop })
	for _, slopOnly := range []bool{false, true} {
		command := &cobra.Command{}
		command.SetOut(io.Discard)
		command.Flags().String("budget", "", "")
		command.Flags().String("billing-slop", "", "")
		instanceLaunchBudget, instanceLaunchBillingSlop = "", ""
		if slopOnly {
			instanceLaunchBudget = "1.75"
			if err := command.Flags().Set("billing-slop", ""); err != nil {
				t.Fatal(err)
			}
		} else if err := command.Flags().Set("budget", ""); err != nil {
			t.Fatal(err)
		}
		var opts campaign.LaunchOpts
		if err := prepareRequestedRentalBudget(command, nil, &config.Config{}, nil, &opts); err == nil {
			t.Fatal("explicit empty financial flag silently disabled the requested authorization")
		}
	}
}

func TestRentalBudgetPlanningRejectsExtendingAnExistingScope(t *testing.T) {
	database := db.SetupTestDB(t)
	scopedID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo scoped", "scoped", "")
	if err != nil {
		t.Fatal(err)
	}
	freshID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo fresh", "fresh", "")
	if err != nil {
		t.Fatal(err)
	}
	budget, err := db.CreateOrReuseRentalBudget(database, []int64{scopedID}, 1_750_000, 250_000)
	if err != nil {
		t.Fatal(err)
	}
	scoped, err := db.GetJobByID(database, scopedID)
	if err != nil {
		t.Fatal(err)
	}
	fresh, err := db.GetJobByID(database, freshID)
	if err != nil {
		t.Fatal(err)
	}
	previousBudget, previousSlop := instanceLaunchBudget, instanceLaunchBillingSlop
	t.Cleanup(func() { instanceLaunchBudget, instanceLaunchBillingSlop = previousBudget, previousSlop })
	instanceLaunchBudget, instanceLaunchBillingSlop = "1.75", "0.25"
	command := &cobra.Command{}
	command.SetOut(io.Discard)
	groups := []campaign.InstanceGroup{{RentalBudgetID: budget.ID, Jobs: []*db.Job{scoped}}, {Jobs: []*db.Job{fresh}}}
	var opts campaign.LaunchOpts
	if err := prepareRequestedRentalBudget(command, database, &config.Config{}, groups, &opts); !errors.Is(err, db.ErrRentalBudgetConflict) {
		t.Fatalf("plan extended existing financial authority to fresh work: %v", err)
	}
	persisted, err := db.GetJobByID(database, freshID)
	if err != nil {
		t.Fatal(err)
	}
	if persisted.RentalBudgetID != 0 || fresh.RentalBudgetID != 0 || opts.BudgetTargetMicros != 0 {
		t.Fatalf("rejected scope mix changed authorization: persisted=%d planned=%d target=%d", persisted.RentalBudgetID, fresh.RentalBudgetID, opts.BudgetTargetMicros)
	}
}
