package cmd

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
)

// instanceInspectFixedNow pins the controller clock so the active/expired
// classification and every observation age are exact.
var instanceInspectFixedNow = time.Unix(1_769_900_000, 0).UTC()

// executeInstanceInspect runs the exact consumer invocation
// `weft instance inspect <id> [flags...]` through the root command and
// returns the document written to Cobra's out writer.
func executeInstanceInspect(t *testing.T, args ...string) string {
	t.Helper()
	previousArgs := rootCmd.Flags().Args()
	previousJSON, previousSync := instanceInspectJSON, instanceInspectSync
	previousOut, previousErr := rootCmd.OutOrStdout(), rootCmd.ErrOrStderr()
	t.Cleanup(func() {
		rootCmd.SetArgs(previousArgs)
		rootCmd.SetOut(previousOut)
		rootCmd.SetErr(previousErr)
		instanceInspectJSON, instanceInspectSync = previousJSON, previousSync
	})
	// Cobra does not reset bool flags between executions.
	instanceInspectJSON, instanceInspectSync = false, false
	var out bytes.Buffer
	rootCmd.SetOut(&out)
	rootCmd.SetErr(io.Discard)
	rootCmd.SetArgs(append([]string{"instance", "inspect"}, args...))
	captureStderr(t, func() {
		captureStdout(t, func() {
			if _, err := rootCmd.ExecuteC(); err != nil {
				t.Fatalf("execute weft instance inspect %v: %v", args, err)
			}
		})
	})
	return out.String()
}

// stubInstanceInspectClient routes provider observations to a mock client.
func stubInstanceInspectClient(t *testing.T, show func(instanceID string) (*cloud.Instance, error)) {
	t.Helper()
	previous := instanceInspectCloudClientForProvider
	instanceInspectCloudClientForProvider = func(string) cloud.Client {
		return &cloud.MockClient{ProviderVal: cloud.ProviderVastai, ShowInstanceFunc: show}
	}
	t.Cleanup(func() { instanceInspectCloudClientForProvider = previous })
}

// pinInstanceInspectClock freezes the controller clock for the command.
func pinInstanceInspectClock(t *testing.T) {
	t.Helper()
	previous := instanceInspectNow
	instanceInspectNow = func() time.Time { return instanceInspectFixedNow }
	t.Cleanup(func() { instanceInspectNow = previous })
}

// createInspectFixture launches a running vastai row with the declared
// budget the launch path records (rate 49c/h, 600s, 500c) and applies the
// caller's extra fields before the row is created.
func createInspectFixture(t *testing.T, mutate func(*db.Launch)) (*sql.DB, int64) {
	t.Helper()
	database := db.SetupTestDB(t)
	launch := &db.Launch{
		Status:           db.LaunchStatusRunning,
		Provider:         "vastai",
		MaxTimeSeconds:   600,
		MaxSpendCents:    500,
		CostPerHourCents: 49,
	}
	if mutate != nil {
		mutate(launch)
	}
	id, err := db.CreateLaunch(database, launch)
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	return database, id
}

// setInspectLaunchColumn writes a lifetime/identity column that CreateLaunch
// does not insert, the way the production writers do after create.
func setInspectLaunchColumn(t *testing.T, database *sql.DB, id int64, column string, value any) {
	t.Helper()
	if _, err := database.Exec(fmt.Sprintf(`UPDATE launches SET %s = ? WHERE id = ?`, column), value, id); err != nil {
		t.Fatalf("set launches.%s: %v", column, err)
	}
}

func decodeInstanceInspect(t *testing.T, out string) compat.InstanceInspect {
	t.Helper()
	var raw map[string]json.RawMessage
	if err := json.Unmarshal([]byte(out), &raw); err != nil {
		t.Fatalf("decode inspect document: %v; output: %s", err, out)
	}
	// Every consumer-visible field is present even when its value is
	// unknown: unknown is explicit null, never an omitted field.
	for _, field := range []string{
		"schema_version", "instance_id", "provider", "provider_instance_id",
		"recorded_status", "endpoint", "budget", "lifetime",
		"provider_observation", "unknown",
	} {
		if _, ok := raw[field]; !ok {
			t.Errorf("document omits %q; unknown values must be explicit: %s", field, out)
		}
	}
	var doc compat.InstanceInspect
	if err := json.Unmarshal([]byte(out), &doc); err != nil {
		t.Fatalf("decode typed inspect document: %v", err)
	}
	if doc.SchemaVersion != compat.InstanceInspectSchemaVersion {
		t.Errorf("schema_version = %q, want the published %s", doc.SchemaVersion, compat.InstanceInspectSchemaVersion)
	}
	if err := doc.Validate(); err != nil {
		t.Errorf("emitted document violates its own contract: %v", err)
	}
	return doc
}

// TestInstanceInspectBindsExactProviderEndpoint covers the endpoint rules:
// bound only on a fresh provider observation naming the recorded provider
// instance ID, with the endpoint's user from weft's canonical cloud SSH
// target; a mismatched observation is never a binding.
func TestInstanceInspectBindsExactProviderEndpoint(t *testing.T) {
	pinInstanceInspectClock(t)
	database, id := createInspectFixture(t, nil)
	if err := db.SetLaunchProviderID(database, id, "vast-123"); err != nil {
		t.Fatalf("record provider ID: %v", err)
	}
	setInspectLaunchColumn(t, database, id, "provider_running_at", instanceInspectFixedNow.Add(-100*time.Second).Unix())

	stubInstanceInspectClient(t, func(instanceID string) (*cloud.Instance, error) {
		if instanceID != "vast-123" {
			t.Errorf("observed provider instance %q, want the recorded vast-123", instanceID)
		}
		return &cloud.Instance{ProviderID: "vast-123", Status: cloud.ProviderStatusRunning, SSHHost: "ssh6.vast.ai", SSHPort: 22984}, nil
	})
	doc := decodeInstanceInspect(t, executeInstanceInspect(t, ids.FormatInstanceID(id), "--sync", "--json"))

	if doc.Endpoint.State != compat.InstanceInspectEndpointBound {
		t.Fatalf("endpoint.state = %q, want bound", doc.Endpoint.State)
	}
	if doc.Endpoint.Host == nil || *doc.Endpoint.Host != "ssh6.vast.ai" {
		t.Errorf("endpoint.host = %v, want the provider-observed host", instanceInspectPtrValue(doc.Endpoint.Host))
	}
	if doc.Endpoint.User == nil || *doc.Endpoint.User != "root" {
		t.Errorf("endpoint.user = %v, want root from weft's canonical cloud SSH target", instanceInspectPtrValue(doc.Endpoint.User))
	}
	if doc.Endpoint.Port == nil || *doc.Endpoint.Port != 22984 {
		t.Errorf("endpoint.port = %v, want the provider-observed port", instanceInspectPtrValue(doc.Endpoint.Port))
	}
	if doc.Endpoint.BoundTo == nil || doc.ProviderInstanceID == nil || *doc.Endpoint.BoundTo != *doc.ProviderInstanceID {
		t.Errorf("endpoint.bound_to = %v must equal provider_instance_id %v", instanceInspectPtrValue(doc.Endpoint.BoundTo), instanceInspectPtrValue(doc.ProviderInstanceID))
	}
	if doc.Endpoint.Source == nil || *doc.Endpoint.Source != compat.InstanceInspectSourceProviderAPI {
		t.Errorf("endpoint.source = %v, want provider_api", instanceInspectPtrValue(doc.Endpoint.Source))
	}
	if doc.Endpoint.ObservedAtUnix == nil || *doc.Endpoint.ObservedAtUnix != instanceInspectFixedNow.Unix() {
		t.Errorf("endpoint.observed_at_unix = %v, want the observation time", instanceInspectPtrValue(doc.Endpoint.ObservedAtUnix))
	}

	t.Run("mismatched provider observation is not a binding", func(t *testing.T) {
		pinInstanceInspectClock(t)
		database, id := createInspectFixture(t, nil)
		if err := db.SetLaunchProviderID(database, id, "vast-123"); err != nil {
			t.Fatalf("record provider ID: %v", err)
		}
		stubInstanceInspectClient(t, func(string) (*cloud.Instance, error) {
			// An unrelated provider instance (a stale or provider-side
			// rename) carries its own SSH endpoint; it must not be reported
			// as this instance's endpoint.
			return &cloud.Instance{ProviderID: "other-pod", Status: cloud.ProviderStatusRunning, SSHHost: "ssh9.vast.ai", SSHPort: 1}, nil
		})
		doc := decodeInstanceInspect(t, executeInstanceInspect(t, ids.FormatInstanceID(id), "--sync", "--json"))

		if doc.Endpoint.State != compat.InstanceInspectEndpointUnknown {
			t.Fatalf("endpoint.state = %q, want unknown for a mismatched observation", doc.Endpoint.State)
		}
		if doc.Endpoint.Host != nil || doc.Endpoint.Port != nil || doc.Endpoint.BoundTo != nil {
			t.Fatalf("unknown endpoint shipped endpoint evidence: %+v", doc.Endpoint)
		}
		if doc.Endpoint.UnknownCause == nil || !strings.Contains(*doc.Endpoint.UnknownCause, "other-pod") || !strings.Contains(*doc.Endpoint.UnknownCause, "vast-123") {
			t.Fatalf("unknown_cause = %v, want it to name both provider identities", instanceInspectPtrValue(doc.Endpoint.UnknownCause))
		}
		if doc.ProviderInstanceID == nil || *doc.ProviderInstanceID != "vast-123" {
			t.Fatalf("provider_instance_id = %v, want the recorded vast-123 retained", instanceInspectPtrValue(doc.ProviderInstanceID))
		}
		if doc.ProviderObservation.State != compat.InstanceInspectObservationObserved {
			t.Fatalf("provider_observation.state = %q, want observed (the observation happened; it just does not bind)", doc.ProviderObservation.State)
		}
	})
}

func instanceInspectPtrValue[T any](p *T) any {
	if p == nil {
		return nil
	}
	return *p
}

// TestInstanceInspectUnknownProviderObservation covers a failed and an
// absent provider refresh: independent source errors with their age, while
// recorded facts survive and absence is never implied.
func TestInstanceInspectUnknownProviderObservation(t *testing.T) {
	pinInstanceInspectClock(t)
	database, id := createInspectFixture(t, nil)
	if err := db.SetLaunchProviderID(database, id, "vast-123"); err != nil {
		t.Fatalf("record provider ID: %v", err)
	}
	stubInstanceInspectClient(t, func(string) (*cloud.Instance, error) {
		return nil, errors.New("vastai search command timed out")
	})
	doc := decodeInstanceInspect(t, executeInstanceInspect(t, ids.FormatInstanceID(id), "--sync", "--json"))

	if doc.ProviderObservation.State != compat.InstanceInspectObservationError {
		t.Fatalf("provider_observation.state = %q, want error", doc.ProviderObservation.State)
	}
	if doc.ProviderObservation.Error == nil || !strings.Contains(*doc.ProviderObservation.Error, "timed out") {
		t.Fatalf("provider_observation.error = %v, want the independent source error", instanceInspectPtrValue(doc.ProviderObservation.Error))
	}
	if doc.ProviderObservation.ObservedAtUnix == nil || *doc.ProviderObservation.ObservedAtUnix != instanceInspectFixedNow.Unix() {
		t.Fatalf("provider_observation.observed_at_unix = %v, want the attempt time", instanceInspectPtrValue(doc.ProviderObservation.ObservedAtUnix))
	}
	if doc.ProviderObservation.AgeSeconds == nil || *doc.ProviderObservation.AgeSeconds != 0 {
		t.Fatalf("provider_observation.age_seconds = %v, want 0 at observation time", instanceInspectPtrValue(doc.ProviderObservation.AgeSeconds))
	}
	if doc.ProviderInstanceID == nil || *doc.ProviderInstanceID != "vast-123" {
		t.Fatalf("provider_instance_id = %v, want the recorded value retained through the failed refresh", instanceInspectPtrValue(doc.ProviderInstanceID))
	}
	if doc.Endpoint.State != compat.InstanceInspectEndpointUnknown {
		t.Fatalf("endpoint = %+v, want unknown after the failed refresh", doc.Endpoint)
	}
	if doc.Budget.Declared.MaxSpendCents == nil || *doc.Budget.Declared.MaxSpendCents != 500 {
		t.Fatalf("budget.declared.max_spend_cents = %v, want the recorded 500 retained", instanceInspectPtrValue(doc.Budget.Declared.MaxSpendCents))
	}

	t.Run("provider not_found does not erase the recorded identity", func(t *testing.T) {
		pinInstanceInspectClock(t)
		database, id := createInspectFixture(t, nil)
		if err := db.SetLaunchProviderID(database, id, "vast-123"); err != nil {
			t.Fatalf("record provider ID: %v", err)
		}
		stubInstanceInspectClient(t, func(string) (*cloud.Instance, error) {
			return nil, cloud.ErrInstanceNotFound
		})
		doc := decodeInstanceInspect(t, executeInstanceInspect(t, ids.FormatInstanceID(id), "--sync", "--json"))

		if doc.ProviderObservation.State != compat.InstanceInspectObservationNotFound {
			t.Fatalf("provider_observation.state = %q, want not_found", doc.ProviderObservation.State)
		}
		if doc.ProviderInstanceID == nil || *doc.ProviderInstanceID != "vast-123" {
			t.Fatalf("provider_instance_id = %v, want the recorded value retained; absence is not evidence", instanceInspectPtrValue(doc.ProviderInstanceID))
		}
		if doc.Endpoint.State != compat.InstanceInspectEndpointUnknown {
			t.Fatalf("endpoint = %+v, want unknown after confirmed provider absence", doc.Endpoint)
		}
	})

	t.Run("without sync the observation is explicitly not requested", func(t *testing.T) {
		pinInstanceInspectClock(t)
		database, id := createInspectFixture(t, nil)
		if err := db.SetLaunchProviderID(database, id, "vast-123"); err != nil {
			t.Fatalf("record provider ID: %v", err)
		}
		stubInstanceInspectClient(t, func(string) (*cloud.Instance, error) {
			t.Fatalf("provider must not be queried without --sync")
			return nil, nil
		})
		doc := decodeInstanceInspect(t, executeInstanceInspect(t, ids.FormatInstanceID(id), "--json"))

		if doc.ProviderObservation.Source != compat.InstanceInspectSourceNotRequested || doc.ProviderObservation.State != compat.InstanceInspectObservationNotObserved {
			t.Fatalf("provider_observation = %+v, want source not_requested / state not_observed", doc.ProviderObservation)
		}
		if doc.Endpoint.State != compat.InstanceInspectEndpointUnknown {
			t.Fatalf("endpoint = %+v, want unknown without a provider observation", doc.Endpoint)
		}
	})
}

// TestInstanceInspectMissingExpiryAnchor covers missing provider identity and
// time-budget evidence without inventing an endpoint or remaining lifetime.
func TestInstanceInspectMissingExpiryAnchor(t *testing.T) {
	pinInstanceInspectClock(t)
	_, id := createInspectFixture(t, func(l *db.Launch) {
		l.MaxTimeSeconds = 0
		l.MaxSpendCents = 0
		l.CostPerHourCents = 0
	})
	doc := decodeInstanceInspect(t, executeInstanceInspect(t, ids.FormatInstanceID(id), "--json"))

	if doc.ProviderInstanceID != nil {
		t.Fatalf("provider_instance_id = %q, want null; no writer recorded one", *doc.ProviderInstanceID)
	}
	if doc.Lifetime.Assessment.Category != compat.InstanceInspectUnknown {
		t.Fatalf("assessment.category = %q, want unknown without an expiry anchor", doc.Lifetime.Assessment.Category)
	}
	if doc.Lifetime.Assessment.RemainingSeconds != nil || doc.Lifetime.Assessment.Anchor != nil {
		t.Fatalf("unknown assessment reported remaining_seconds/anchor: %+v", doc.Lifetime.Assessment)
	}
	if doc.Lifetime.ObservedAtUnix != instanceInspectFixedNow.Unix() || doc.Lifetime.ClockProvenance != compat.InstanceInspectClockProvenance {
		t.Fatalf("lifetime observation = %d/%q, want the controller clock and its provenance", doc.Lifetime.ObservedAtUnix, doc.Lifetime.ClockProvenance)
	}
}

// TestInstanceInspectActiveAndExpiredClassification covers the controller-
// clock math: remaining seconds come from the controller-recorded anchors
// (declared max time from the provider-running or launch anchor; the grace
// deadline in grace), and a terminal launch is expired.
func TestInstanceInspectActiveAndExpiredClassification(t *testing.T) {
	pinInstanceInspectClock(t)
	base := instanceInspectFixedNow.Add(-100 * time.Second).Unix()

	tests := []struct {
		name          string
		mutate        func(*db.Launch)
		update        func(t *testing.T, database *sql.DB, id int64)
		wantCategory  string
		wantRemaining *int64
		wantAnchor    string
	}{
		{
			name:   "active on the declared anchor from provider running time",
			mutate: func(l *db.Launch) { l.MaxTimeSeconds = 600 },
			update: func(t *testing.T, database *sql.DB, id int64) {
				setInspectLaunchColumn(t, database, id, "provider_running_at", base)
			},
			wantCategory:  compat.InstanceInspectActive,
			wantRemaining: ptrInstanceInspectInt64(500),
			wantAnchor:    compat.InstanceInspectAnchorDeclaredMaxTime,
		},
		{
			name:   "active on the declared anchor from launch time",
			mutate: func(l *db.Launch) { l.MaxTimeSeconds = 600 },
			update: func(t *testing.T, database *sql.DB, id int64) {
				setInspectLaunchColumn(t, database, id, "launched_at", base)
			},
			wantCategory:  compat.InstanceInspectActive,
			wantRemaining: ptrInstanceInspectInt64(500),
			wantAnchor:    compat.InstanceInspectAnchorDeclaredMaxTime,
		},
		{
			name:   "expired past the declared anchor while still recorded running",
			mutate: func(l *db.Launch) { l.MaxTimeSeconds = 600 },
			update: func(t *testing.T, database *sql.DB, id int64) {
				setInspectLaunchColumn(t, database, id, "provider_running_at", base-600)
			},
			wantCategory:  compat.InstanceInspectExpired,
			wantRemaining: nil,
			wantAnchor:    compat.InstanceInspectAnchorDeclaredMaxTime,
		},
		{
			name: "active on the controller-recorded grace deadline",
			mutate: func(l *db.Launch) {
				l.Status = db.LaunchStatusGrace
				l.MaxTimeSeconds = 0
				l.GraceStartedAt = ptrInstanceInspectInt64(instanceInspectFixedNow.Add(-time.Minute).Unix())
				l.GraceDeadline = ptrInstanceInspectInt64(instanceInspectFixedNow.Add(300 * time.Second).Unix())
			},
			wantCategory:  compat.InstanceInspectActive,
			wantRemaining: ptrInstanceInspectInt64(300),
			wantAnchor:    compat.InstanceInspectAnchorGraceDeadline,
		},
		{
			name: "expired past the grace deadline",
			mutate: func(l *db.Launch) {
				l.Status = db.LaunchStatusGrace
				l.MaxTimeSeconds = 0
				l.GraceStartedAt = ptrInstanceInspectInt64(instanceInspectFixedNow.Add(-10 * time.Minute).Unix())
				l.GraceDeadline = ptrInstanceInspectInt64(instanceInspectFixedNow.Add(-60 * time.Second).Unix())
			},
			wantCategory:  compat.InstanceInspectExpired,
			wantRemaining: nil,
			wantAnchor:    compat.InstanceInspectAnchorGraceDeadline,
		},
		{
			name: "terminal launch is expired with no remaining time",
			mutate: func(l *db.Launch) {
				l.MaxTimeSeconds = 600
			},
			update: func(t *testing.T, database *sql.DB, id int64) {
				setInspectLaunchColumn(t, database, id, "provider_running_at", base)
				if err := db.UpdateLaunchTerminalStatusAt(database, id, db.LaunchStatusCompleted, instanceInspectFixedNow.Add(-30*time.Second), db.TerminationReasonCompleted); err != nil {
					t.Fatalf("complete instance: %v", err)
				}
			},
			wantCategory:  compat.InstanceInspectExpired,
			wantRemaining: nil,
			wantAnchor:    "",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pinInstanceInspectClock(t)
			database, id := createInspectFixture(t, tc.mutate)
			if tc.update != nil {
				tc.update(t, database, id)
			}
			doc := decodeInstanceInspect(t, executeInstanceInspect(t, ids.FormatInstanceID(id), "--json"))
			assessment := doc.Lifetime.Assessment

			if assessment.Category != tc.wantCategory {
				t.Fatalf("assessment.category = %q, want %q (basis: %s)", assessment.Category, tc.wantCategory, assessment.Basis)
			}
			if tc.wantRemaining == nil {
				if assessment.RemainingSeconds != nil {
					t.Fatalf("remaining_seconds = %d, want unset for %q", *assessment.RemainingSeconds, tc.wantCategory)
				}
			} else {
				if assessment.RemainingSeconds == nil || *assessment.RemainingSeconds != *tc.wantRemaining {
					t.Fatalf("remaining_seconds = %v, want %d from the controller clock", instanceInspectPtrValue(assessment.RemainingSeconds), *tc.wantRemaining)
				}
			}
			if tc.wantAnchor == "" {
				if assessment.Anchor != nil {
					t.Fatalf("anchor = %q, want unset", *assessment.Anchor)
				}
			} else if assessment.Anchor == nil || *assessment.Anchor != tc.wantAnchor {
				t.Fatalf("anchor = %v, want %q", instanceInspectPtrValue(assessment.Anchor), tc.wantAnchor)
			}
			if assessment.Basis == "" {
				t.Fatalf("basis is empty")
			}
			if doc.Lifetime.ObservedAtUnix != instanceInspectFixedNow.Unix() || doc.Lifetime.ClockProvenance != compat.InstanceInspectClockProvenance {
				t.Fatalf("lifetime observation = %d (%s), want the controller clock with provenance", doc.Lifetime.ObservedAtUnix, doc.Lifetime.ClockProvenance)
			}
		})
	}
}

// TestInstanceInspectAmbiguousProjectBudget covers declared-budget facts and
// project ambiguity: a rental hosting jobs from two projects stays
// ambiguous, and nothing is attributed per project.
func TestInstanceInspectAmbiguousProjectBudget(t *testing.T) {
	tests := []struct {
		name         string
		projects     []string
		wantState    string
		wantProjects []string
	}{
		{
			name:         "two projects sharing the rental stay ambiguous",
			projects:     []string{"beta", "alpha"},
			wantState:    compat.InstanceInspectProjectAmbiguous,
			wantProjects: []string{"alpha", "beta"},
		},
		{
			name:         "one project is attributed exactly",
			projects:     []string{"alpha"},
			wantState:    compat.InstanceInspectProjectSingle,
			wantProjects: []string{"alpha"},
		},
		{
			name:         "no recorded project claims nothing",
			projects:     nil,
			wantState:    compat.InstanceInspectProjectUnknown,
			wantProjects: []string{},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pinInstanceInspectClock(t)
			database, id := createInspectFixture(t, nil)

			var jobIDs []int64
			for i, project := range tc.projects {
				jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "inspect", "")
				if err != nil {
					t.Fatalf("record job %d: %v", i, err)
				}
				setInspectJobColumn(t, database, jobID, "project", project)
				jobIDs = append(jobIDs, jobID)
			}
			// A shared cumulative budget scope follows the jobs onto the
			// rental, exactly as the launch path records it.
			var rentalBudgetID *int64
			if len(jobIDs) > 0 {
				budget, err := db.CreateOrReuseRentalBudget(database, jobIDs, 1_750_000, 250_000)
				if err != nil {
					t.Fatalf("create rental budget: %v", err)
				}
				rentalBudgetID = &budget.ID
				setInspectLaunchColumn(t, database, id, "rental_budget_id", budget.ID)
				for _, jobID := range jobIDs {
					if err := db.SetJobLaunchID(database, jobID, id); err != nil {
						t.Fatalf("attach job %d: %v", jobID, err)
					}
				}
			}

			doc := decodeInstanceInspect(t, executeInstanceInspect(t, ids.FormatInstanceID(id), "--json"))
			attribution := doc.Budget.ProjectAttribution

			if attribution.State != tc.wantState {
				t.Fatalf("project_attribution.state = %q, want %q", attribution.State, tc.wantState)
			}
			if strings.Join(attribution.Projects, ",") != strings.Join(tc.wantProjects, ",") {
				t.Fatalf("project_attribution.projects = %v, want %v", attribution.Projects, tc.wantProjects)
			}

			declared := doc.Budget.Declared
			for name, got := range map[string]*int64{
				"max_time_seconds":    declared.MaxTimeSeconds,
				"max_spend_cents":     declared.MaxSpendCents,
				"cost_per_hour_cents": declared.CostPerHourCents,
			} {
				if got == nil || *got <= 0 {
					t.Fatalf("budget.declared.%s = %v, want the positive declared value", name, instanceInspectPtrValue(got))
				}
			}
			if *declared.MaxSpendCents != 500 || *declared.CostPerHourCents != 49 || *declared.MaxTimeSeconds != 600 {
				t.Fatalf("declared budget = %+v, want the recorded launch values (600s / 500c / 49c)", declared)
			}
			if (rentalBudgetID == nil) != (doc.Budget.RentalBudgetID == nil) ||
				(rentalBudgetID != nil && *doc.Budget.RentalBudgetID != *rentalBudgetID) {
				t.Fatalf("rental_budget_id = %v, want %v", instanceInspectPtrValue(doc.Budget.RentalBudgetID), instanceInspectPtrValue(rentalBudgetID))
			}
			for _, u := range doc.Unknown {
				if strings.HasPrefix(u.Field, "budget.declared.") {
					t.Fatalf("declared budgets are recorded but unknown list names %q: %+v", u.Field, doc.Unknown)
				}
			}
		})
	}
}

func setInspectJobColumn(t *testing.T, database *sql.DB, id int64, column string, value any) {
	t.Helper()
	if _, err := database.Exec(fmt.Sprintf(`UPDATE jobs SET %s = ? WHERE id = ?`, column), value, id); err != nil {
		t.Fatalf("set jobs.%s: %v", column, err)
	}
}

// TestInstanceInspectRefreshFailureKeepsRecordedValues is the recorded-facts
// survival check: a provider refresh failure must not downgrade any recorded
// value to unknown or zero.
func TestInstanceInspectRefreshFailureKeepsRecordedValues(t *testing.T) {
	pinInstanceInspectClock(t)
	database, id := createInspectFixture(t, nil)
	if err := db.SetLaunchProviderID(database, id, "vast-123"); err != nil {
		t.Fatalf("record provider ID: %v", err)
	}
	setInspectLaunchColumn(t, database, id, "provider_running_at", instanceInspectFixedNow.Add(-100*time.Second).Unix())
	stubInstanceInspectClient(t, func(string) (*cloud.Instance, error) {
		return nil, errors.New("connection refused")
	})
	doc := decodeInstanceInspect(t, executeInstanceInspect(t, ids.FormatInstanceID(id), "--sync", "--json"))

	if doc.ProviderInstanceID == nil || *doc.ProviderInstanceID != "vast-123" {
		t.Fatalf("provider_instance_id = %v, want retained", instanceInspectPtrValue(doc.ProviderInstanceID))
	}
	if doc.Budget.Declared.MaxTimeSeconds == nil || *doc.Budget.Declared.MaxTimeSeconds != 600 {
		t.Fatalf("max_time_seconds = %v, want recorded 600 retained", instanceInspectPtrValue(doc.Budget.Declared.MaxTimeSeconds))
	}
	if doc.Lifetime.Assessment.Category != compat.InstanceInspectActive || doc.Lifetime.Assessment.RemainingSeconds == nil || *doc.Lifetime.Assessment.RemainingSeconds != 500 {
		t.Fatalf("assessment = %+v, want active/500s from the recorded anchor despite the failed refresh", doc.Lifetime.Assessment)
	}
	if doc.Endpoint.State != compat.InstanceInspectEndpointUnknown {
		t.Fatalf("endpoint.state = %q, want unknown without a successful observation", doc.Endpoint.State)
	}
	for _, u := range doc.Unknown {
		if u.Field != "budget.declared.cost_per_hour_cents" && strings.HasPrefix(u.Field, "budget.") {
			t.Fatalf("failed refresh must not add recorded values to unknown: %+v", u)
		}
	}
	if doc.Budget.Declared.CostPerHourCents == nil || *doc.Budget.Declared.CostPerHourCents != 49 {
		t.Fatalf("cost_per_hour_cents = %v, want recorded 49 retained", instanceInspectPtrValue(doc.Budget.Declared.CostPerHourCents))
	}
}

func ptrInstanceInspectInt64(v int64) *int64 { return &v }
