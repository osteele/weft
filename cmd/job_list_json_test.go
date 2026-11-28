package cmd

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func renderJobListJSONDocument(t *testing.T, database *sql.DB) map[string]any {
	t.Helper()
	var stdout string
	captureStderr(t, func() {
		stdout = captureStdout(t, func() {
			if err := renderListPlain(database, nil); err != nil {
				t.Fatalf("renderListPlain: %v", err)
			}
		})
	})
	var document map[string]any
	if err := json.Unmarshal([]byte(stdout), &document); err != nil {
		t.Fatalf("unmarshal job-list JSON %q: %v", stdout, err)
	}
	return document
}

func requireJobListJSONSelection(t *testing.T, document map[string]any) map[string]any {
	t.Helper()
	selection, ok := document["selection"].(map[string]any)
	if !ok {
		t.Fatalf("selection = %T(%v), want object", document["selection"], document["selection"])
	}
	return selection
}

func requireJobListJSONConstraints(t *testing.T, selection map[string]any) []any {
	t.Helper()
	constraints, ok := selection["constraints"].([]any)
	if !ok {
		t.Fatalf("selection.constraints = %T(%v), want list", selection["constraints"], selection["constraints"])
	}
	return constraints
}

func requireJobListJSONConstraint(t *testing.T, constraints []any, kind string) map[string]any {
	t.Helper()
	for _, raw := range constraints {
		constraint, ok := raw.(map[string]any)
		if ok && constraint["kind"] == kind {
			return constraint
		}
	}
	t.Fatalf("constraint %q not found in %v", kind, constraints)
	return nil
}

func TestJobListJSONActivePreservesQueuedRetryAfterFailedCloudAttempt(t *testing.T) {
	restoreListFlags(t)
	stubEmptyQueueStatus(t)
	database := db.SetupTestDB(t)
	failedRetry, _ := createUnstartedRetryWithFailedCloudAttempt(t, database)
	queuedID, err := db.RecordQueued(database, "studio", "/tmp/queued", "echo queued", "")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	runningID, err := db.RecordQueued(database, "studio", "/tmp/running", "echo running", "")
	if err != nil {
		t.Fatalf("record running job: %v", err)
	}
	if err := db.UpdateQueuedToRunning(database, runningID); err != nil {
		t.Fatalf("make running job: %v", err)
	}
	failedID, err := db.RecordQueued(database, "studio", "/tmp/failed", "echo failed", "")
	if err != nil {
		t.Fatalf("record failed job: %v", err)
	}
	exitCode := 1
	if err := db.CloseAttempt(database, failedID, db.StatusFailed, &exitCode, time.Now().Unix()); err != nil {
		t.Fatalf("fail job: %v", err)
	}
	completedID, err := db.RecordQueued(database, "studio", "/tmp/completed", "echo completed", "")
	if err != nil {
		t.Fatalf("record completed job: %v", err)
	}
	if err := db.CloseAttempt(database, completedID, db.StatusCompleted, nil, time.Now().Unix()); err != nil {
		t.Fatalf("complete job: %v", err)
	}
	draftID, err := db.RecordDraftJob(database, "studio", "/tmp/draft", "echo draft", "", "", "")
	if err != nil {
		t.Fatalf("record draft job: %v", err)
	}

	document := executeJobListJSON(t, []string{
		"job", "list", "--active", "--all", "--all-hosts", "--no-sync", "--format", "json",
	})
	rows, ok := document["jobs"].([]any)
	if !ok {
		t.Fatalf("jobs = %T(%v), want rows", document["jobs"], document["jobs"])
	}
	got := make(map[int64]string, len(rows))
	for _, raw := range rows {
		row := raw.(map[string]any)
		got[int64(row["id"].(float64))] = row["status"].(string)
	}
	want := map[int64]string{failedRetry.ID: db.StatusQueued, queuedID: db.StatusQueued, runningID: db.StatusRunning, draftID: db.StatusDraft}
	for id, status := range want {
		if got[id] != status {
			t.Errorf("active row %d status = %q, want %q", id, got[id], status)
		}
	}
	if len(got) != len(want) {
		t.Errorf("active rows = %v, want only queued, running, and draft rows", got)
	}
	if selection := requireJobListJSONSelection(t, document); selection["complete"] != true {
		t.Errorf("selection.complete = %v, want true", selection["complete"])
	}
}

func TestJobListJSONEnvelopeCarriesRealSelectionBounds(t *testing.T) {
	restoreListFlags(t)
	stubEmptyQueueStatus(t)
	database := db.SetupTestDB(t)

	oldID, err := db.RecordQueued(database, "studio", "/tmp/old", "echo old", "")
	if err != nil {
		t.Fatalf("record old job: %v", err)
	}
	old := time.Now().AddDate(0, 0, -30).Unix()
	if _, err := database.Exec(
		`UPDATE job_attempts SET start_time = ?, end_time = ?, status = 'completed', exit_code = 0 WHERE job_id = ?`,
		old, old, oldID); err != nil {
		t.Fatalf("age old job: %v", err)
	}
	for i := range 2 {
		if _, err := db.RecordQueued(database, "studio", fmt.Sprintf("/tmp/recent-%d", i), "echo recent", ""); err != nil {
			t.Fatalf("record recent job %d: %v", i, err)
		}
	}

	listFormat, listAllHosts, listLimit = "json", true, 1
	document := renderJobListJSONDocument(t, database)

	if document["kind"] != "job_list" {
		t.Errorf("kind = %v, want job_list", document["kind"])
	}
	if document["version"] != float64(1) {
		t.Errorf("version = %v, want 1", document["version"])
	}
	selection := requireJobListJSONSelection(t, document)
	if selection["complete"] != false {
		t.Errorf("selection.complete = %v, want false", selection["complete"])
	}
	if selection["order"] != string(jobListJSONOrderNewestFirst) {
		t.Errorf("selection.order = %v, want %q", selection["order"], jobListJSONOrderNewestFirst)
	}
	constraints := requireJobListJSONConstraints(t, selection)
	if len(constraints) != 2 {
		t.Fatalf("selection.constraints = %v, want max-age and limit only", constraints)
	}
	for _, tc := range []struct {
		kind   jobListJSONConstraintKind
		value  int
		hidden int
	}{
		{jobListJSONConstraintMaxAgeDays, defaultListMaxAgeDays, 1},
		{jobListJSONConstraintLimit, 1, 1},
	} {
		constraint := requireJobListJSONConstraint(t, constraints, string(tc.kind))
		if constraint["value"] != float64(tc.value) || constraint["hidden"] != float64(tc.hidden) || constraint["requested"] != true {
			t.Errorf("constraint %q = %v, want value=%d hidden=%d requested=true", tc.kind, constraint, tc.value, tc.hidden)
		}
	}
	for _, oldField := range []string{"max_age_days", "limit", "older_hidden", "limit_hidden"} {
		if _, ok := selection[oldField]; ok {
			t.Errorf("selection retains old field %q: %v", oldField, selection)
		}
	}
	jobs, ok := document["jobs"].([]any)
	if !ok || len(jobs) != 1 {
		t.Fatalf("jobs = %T(%v), want one row", document["jobs"], document["jobs"])
	}
	row, ok := jobs[0].(map[string]any)
	if !ok {
		t.Fatalf("jobs[0] = %T(%v), want object", jobs[0], jobs[0])
	}
	for _, field := range []string{"id", "job_id", "status", "status_code"} {
		if _, ok := row[field]; !ok {
			t.Errorf("jobs[0] missing existing row field %q: %v", field, row)
		}
	}
}

func TestJobListJSONHostFilterMatchesCanonicalRentalTarget(t *testing.T) {
	restoreListFlags(t)
	stubEmptyQueueStatus(t)
	database := db.SetupTestDB(t)

	launchIDs := make([]int64, 2)
	for i := range launchIDs {
		id, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusCompleted, Provider: "vastai"})
		if err != nil {
			t.Fatalf("create rental %d: %v", i, err)
		}
		launchIDs[i] = id
	}
	matchingJob, err := db.RecordQueued(database, "", "/tmp/matching", "echo matching", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(database, matchingJob, launchIDs[0]); err != nil {
		t.Fatal(err)
	}
	otherRentalJob, err := db.RecordQueued(database, "different-raw-host", "/tmp/other", "echo matching", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(database, otherRentalJob, launchIDs[1]); err != nil {
		t.Fatal(err)
	}
	otherDistinctJob, err := db.RecordQueued(database, "different-raw-host", "/tmp/other-distinct", "echo distinct", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(database, otherDistinctJob, launchIDs[1]); err != nil {
		t.Fatal(err)
	}
	legacyJob, err := db.RecordQueued(database, db.LaunchHost(launchIDs[0]), "/tmp/legacy", "echo matching", "")
	if err != nil {
		t.Fatal(err)
	}
	inventoryJob, err := db.RecordQueued(database, "host-alpha", "/tmp/inventory", "echo matching", "")
	if err != nil {
		t.Fatal(err)
	}

	args := []string{"job", "list", "--all-hosts", "--all", "--limit", "0", "--no-sync", "--format", "json"}
	unfiltered := executeJobListJSON(t, args)
	target := fmt.Sprintf("wi%d", launchIDs[0])
	want := make(map[float64]bool)
	for _, raw := range unfiltered["jobs"].([]any) {
		row := raw.(map[string]any)
		if row["host"] == target {
			want[row["id"].(float64)] = true
		}
	}
	if !want[float64(matchingJob)] || !want[float64(legacyJob)] {
		t.Fatalf("unfiltered canonical target %s rows = %v; expected typed and legacy rentals", target, want)
	}
	if want[float64(otherRentalJob)] || want[float64(inventoryJob)] {
		t.Fatalf("unfiltered host %s unexpectedly includes unrelated jobs: %v", target, want)
	}
	if selection := requireJobListJSONSelection(t, unfiltered); selection["complete"] != true {
		t.Errorf("unfiltered selection.complete = %v, want true", selection["complete"])
	}

	limited := append([]string(nil), args...)
	limited = append(limited, "--host", target, "--limit", "1")
	limitedDocument := executeJobListJSON(t, limited)
	limitedRows := limitedDocument["jobs"].([]any)
	if len(limitedRows) != 1 || !want[limitedRows[0].(map[string]any)["id"].(float64)] {
		t.Fatalf("limited canonical host rows = %v, want one matching row", limitedRows)
	}
	limitedSelection := requireJobListJSONSelection(t, limitedDocument)
	limitedConstraints := requireJobListJSONConstraints(t, limitedSelection)
	if len(limitedConstraints) != 1 {
		t.Fatalf("limited selection.constraints = %v, want only the requested limit", limitedConstraints)
	}
	limitConstraint := requireJobListJSONConstraint(t, limitedConstraints, string(jobListJSONConstraintLimit))
	if limitConstraint["value"] != float64(1) || limitConstraint["hidden"] != float64(1) {
		t.Errorf("limit constraint = %v, want value 1 hidden 1 (the cap applies after the host match)", limitConstraint)
	}
	if limitedSelection["complete"] != false {
		t.Errorf("limited selection.complete = %v, want false", limitedSelection["complete"])
	}

	// The second rental includes a command excluded by search, so ordinary
	// listing and search must exercise distinct selections for the same target.
	otherTarget := fmt.Sprintf("wi%d", launchIDs[1])
	for _, tc := range []struct {
		target     string
		wantRows   map[float64]bool
		searchRows map[float64]bool
	}{
		{target: target, wantRows: want, searchRows: want},
		{target: otherTarget, wantRows: map[float64]bool{float64(otherRentalJob): true, float64(otherDistinctJob): true}, searchRows: map[float64]bool{float64(otherRentalJob): true}},
	} {
		for _, search := range []bool{false, true} {
			listSearch = ""
			query := append([]string(nil), args...)
			query = append(query, "--host", tc.target)
			wantRows := tc.wantRows
			if search {
				query = append(query, "--search", "matching")
				wantRows = tc.searchRows
			}
			got := executeJobListJSON(t, query)
			rows := got["jobs"].([]any)
			if len(rows) != len(wantRows) {
				t.Fatalf("host %s search=%v filtered rows = %v, want %d canonical target matches", tc.target, search, rows, len(wantRows))
			}
			for _, raw := range rows {
				row := raw.(map[string]any)
				if !wantRows[row["id"].(float64)] || row["host"] != tc.target {
					t.Errorf("host %s search=%v returned nonmatching row %v", tc.target, search, row)
				}
			}
			if selection := requireJobListJSONSelection(t, got); selection["complete"] != true {
				t.Errorf("host %s search=%v selection.complete = %v, want true", tc.target, search, selection["complete"])
			}
		}
	}
}

func executeJobListJSON(t *testing.T, args []string) map[string]any {
	t.Helper()
	previousArgs := rootCmd.Flags().Args()
	previousOut, previousErr := rootCmd.OutOrStdout(), rootCmd.ErrOrStderr()
	t.Cleanup(func() {
		rootCmd.SetArgs(previousArgs)
		rootCmd.SetOut(previousOut)
		rootCmd.SetErr(previousErr)
	})
	rootCmd.SetOut(&bytes.Buffer{})
	rootCmd.SetErr(&bytes.Buffer{})
	rootCmd.SetArgs(args)
	// The job-list renderer writes the envelope to process stdout, the same
	// stream renderListPlain uses, so the consumer-visible document must be
	// read back from real stdout rather than Cobra's out writer.
	var stdout string
	captureStderr(t, func() {
		stdout = captureStdout(t, func() {
			if _, err := rootCmd.ExecuteC(); err != nil {
				t.Fatalf("execute %v: %v", args, err)
			}
		})
	})
	var document map[string]any
	if err := json.Unmarshal([]byte(stdout), &document); err != nil {
		t.Fatalf("decode output for %v: %v; output=%s", args, err, stdout)
	}
	return document
}

func TestJobListJSONEnvelopeAlwaysCarriesCompleteUnboundedSelection(t *testing.T) {
	restoreListFlags(t)
	stubEmptyQueueStatus(t)
	database := db.SetupTestDB(t)
	if _, err := db.RecordQueued(database, "studio", "/tmp/queued", "echo queued", ""); err != nil {
		t.Fatalf("record queued job: %v", err)
	}

	listFormat, listAllHosts, listAll, listLimit = "json", true, true, 0
	document := renderJobListJSONDocument(t, database)
	selection := requireJobListJSONSelection(t, document)

	constraints := requireJobListJSONConstraints(t, selection)
	if len(constraints) != 0 {
		t.Errorf("selection.constraints = %v, want empty list", constraints)
	}
	if selection["complete"] != true {
		t.Errorf("selection.complete = %v, want true", selection["complete"])
	}
	if selection["order"] != string(jobListJSONOrderNewestFirst) {
		t.Errorf("selection.order = %v, want %q", selection["order"], jobListJSONOrderNewestFirst)
	}
}

func TestJobListJSONEnvelopeCountsImplicitHostSyncWindow(t *testing.T) {
	restoreListFlags(t)
	stubEmptyQueueStatus(t)
	database := db.SetupTestDB(t)

	if _, err := db.RecordQueued(database, "fresh-host", "/tmp/fresh", "echo match", ""); err != nil {
		t.Fatalf("record fresh-host job: %v", err)
	}
	if _, err := db.RecordQueued(database, "stale-host", "/tmp/stale", "echo match", ""); err != nil {
		t.Fatalf("record stale-host job: %v", err)
	}
	if err := db.RecordHostSync(database, "fresh-host", time.Now()); err != nil {
		t.Fatalf("record fresh host sync: %v", err)
	}
	if err := db.RecordHostSync(database, "stale-host", time.Now().Add(-2*defaultHostSyncWindow)); err != nil {
		t.Fatalf("record stale host sync: %v", err)
	}

	listFormat, listAll, listLimit = "json", true, 0
	selection := requireJobListJSONSelection(t, renderJobListJSONDocument(t, database))
	constraints := requireJobListJSONConstraints(t, selection)
	if len(constraints) != 1 {
		t.Fatalf("selection.constraints = %v, want host sync window only", constraints)
	}
	constraint := requireJobListJSONConstraint(t, constraints, string(jobListJSONConstraintHostSyncWindow))
	if constraint["value"] != float64(defaultHostSyncWindow/time.Second) {
		t.Errorf("host_sync_window.value = %v, want %v", constraint["value"], defaultHostSyncWindow/time.Second)
	}
	if constraint["hidden"] != float64(1) {
		t.Errorf("host_sync_window.hidden = %v, want 1", constraint["hidden"])
	}
	if constraint["requested"] != false {
		t.Errorf("host_sync_window.requested = %v, want false", constraint["requested"])
	}
	if selection["complete"] != false {
		t.Errorf("selection.complete = %v, want false", selection["complete"])
	}
}

func TestJobListJSONSelectionDerivesCompleteFromAllConstraints(t *testing.T) {
	restoreListFlags(t)
	value := 7
	zero := 0
	nonzero := 1
	tests := []struct {
		name   string
		hidden *int
		want   bool
	}{
		{"zero", &zero, true},
		{"nonzero", &nonzero, false},
		{"unknown", nil, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			selection := newJobListJSONSelection(jobListJSONOrderNewestFirst, []jobListJSONConstraint{{
				Kind: jobListJSONConstraintMaxAgeDays, Value: &value, Hidden: tc.hidden, Requested: true,
			}})
			if selection.Complete != tc.want {
				t.Errorf("Complete = %v, want %v", selection.Complete, tc.want)
			}
		})
	}
	unknown := newJobListJSONSelection(jobListJSONOrderNewestFirst, []jobListJSONConstraint{{
		Kind: jobListJSONConstraintMaxAgeDays, Value: &value, Hidden: nil, Requested: true,
	}})
	encoded, err := json.Marshal(unknown)
	if err != nil {
		t.Fatalf("marshal unknown hidden count: %v", err)
	}
	if !bytes.Contains(encoded, []byte(`"hidden":null`)) {
		t.Errorf("unknown hidden count encoded as %s, want hidden:null", encoded)
	}

	listMaxAgeDaysApplied = defaultListMaxAgeDays
	listOlderHiddenCount = 0
	listOlderHiddenCountKnown = false
	listLimit = 0
	listHostSyncWindowApplied = false
	selection := currentJobListJSONSelection()
	if len(selection.Constraints) != 1 || selection.Constraints[0].Hidden != nil {
		t.Fatalf("uncounted max-age constraint = %v, want hidden nil", selection.Constraints)
	}
	if selection.Complete {
		t.Fatal("uncounted max-age constraint produced complete=true")
	}
}

func TestJobListJSONSelectionRejectsValuesOutsideClosedVocabularies(t *testing.T) {
	if got, want := []string{
		string(jobListJSONConstraintMaxAgeDays),
		string(jobListJSONConstraintLimit),
		string(jobListJSONConstraintHostSyncWindow),
	}, []string{"max_age_days", "limit", "host_sync_window"}; !slices.Equal(got, want) {
		t.Fatalf("constraint vocabulary = %v, want %v", got, want)
	}
	if got, want := []string{
		string(jobListJSONOrderNewestFirst),
		string(jobListJSONOrderActiveFirst),
	}, []string{"newest_first", "active_first"}; !slices.Equal(got, want) {
		t.Fatalf("order vocabulary = %v, want %v", got, want)
	}

	value, hidden := 1, 0
	tests := []struct {
		name      string
		selection jobListJSONSelection
	}{
		{
			name: "constraint kind",
			selection: newJobListJSONSelection(jobListJSONOrderNewestFirst, []jobListJSONConstraint{{
				Kind: "future_kind", Value: &value, Hidden: &hidden, Requested: true,
			}}),
		},
		{
			name:      "order",
			selection: newJobListJSONSelection("database_order", nil),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			if err := writeJobListJSON(&output, nil, nil, tc.selection, nil); err == nil {
				t.Fatal("writeJobListJSON accepted a value outside the closed vocabulary")
			}
			if output.Len() != 0 {
				t.Errorf("invalid selection emitted %q", output.String())
			}
		})
	}
}

func TestJobListJSONSelectionReportsCollectorOrder(t *testing.T) {
	restoreListFlags(t)
	database := db.SetupTestDB(t)
	listAll, listAllHosts, listLimit = true, true, 0

	if _, err := collectJobsForList(database, nil); err != nil {
		t.Fatalf("collectJobsForList: %v", err)
	}
	if got := currentJobListJSONSelection().Order; got != jobListJSONOrderActiveFirst {
		t.Errorf("shared collector order = %q, want %q", got, jobListJSONOrderActiveFirst)
	}

	listNewestFirst = true
	if _, err := collectJobsForList(database, nil); err != nil {
		t.Fatalf("collectJobsForList newest-first: %v", err)
	}
	if got := currentJobListJSONSelection().Order; got != jobListJSONOrderNewestFirst {
		t.Errorf("plain-list collector order = %q, want %q", got, jobListJSONOrderNewestFirst)
	}
}

func TestJobListJSONSelectionOmitsEveryUnappliedConstraint(t *testing.T) {
	restoreListFlags(t)
	database := db.SetupTestDB(t)
	listAll, listAllHosts, listLimit = true, true, 0
	if _, err := collectJobsForList(database, nil); err != nil {
		t.Fatalf("collectJobsForList: %v", err)
	}
	selection := currentJobListJSONSelection()
	if len(selection.Constraints) != 0 {
		t.Fatalf("Constraints = %v, want empty", selection.Constraints)
	}
	if slices.ContainsFunc(selection.Constraints, func(c jobListJSONConstraint) bool { return c.Value == nil }) {
		t.Fatal("unapplied constraint was represented by a null value")
	}
}

func TestRunningJobJSONPreservesExactProjectAndSubmitterAttribution(t *testing.T) {
	restoreListFlags(t)
	stubEmptyQueueStatus(t)
	database := db.SetupTestDB(t)
	roots := []any{"/work/one/shared-name", "/work/two/shared-name", nil}
	want := make(map[int64]any)
	for index, root := range roots {
		id, err := db.RecordQueued(database, "host-alpha", "/remote/shared-name/subdir", "echo running", "")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := database.Exec(`UPDATE jobs SET project = 'shared-name', project_root = ?, submitter_session = ? WHERE id = ?`, root, fmt.Sprintf("session-%d", index), id); err != nil {
			t.Fatal(err)
		}
		if _, err := database.Exec(`UPDATE job_attempts SET status = 'running' WHERE job_id = ?`, id); err != nil {
			t.Fatal(err)
		}
		want[id] = root
	}
	listFormat, listAllHosts, listAll, listLimit, listRunning = "json", true, true, 0, true
	listColumns = []string{"id", "status_code", "submitter_session", "project_root"}
	document := renderJobListJSONDocument(t, database)
	if requireJobListJSONSelection(t, document)["complete"] != true {
		t.Fatal("running projection must be complete")
	}
	rows := document["jobs"].([]any)
	if len(rows) != len(want) {
		t.Fatalf("running rows = %v, want three jobs", rows)
	}
	for _, raw := range rows {
		row := raw.(map[string]any)
		id := int64(row["id"].(float64))
		root, present := row["project_root"]
		if !present || root != want[id] {
			t.Errorf("job %d project_root = %v (present=%v), want %v", id, root, present, want[id])
		}
		if row["status_code"] != "running" || row["submitter_session"] == "" {
			t.Errorf("job %d lost state or submitter: %v", id, row)
		}
	}
	model, err := buildJobListModel(database, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, job := range model.Jobs {
		root, _ := want[job.ID].(string)
		if job.ProjectRoot != root {
			t.Errorf("database-free model job %d root = %q, want %q", job.ID, job.ProjectRoot, root)
		}
	}
}

func TestJobListJSONStartedIsActualStartOrUnknown(t *testing.T) {
	restoreListFlags(t)
	stubEmptyQueueStatus(t)
	database := db.SetupTestDB(t)
	knownID, err := db.RecordQueued(database, "studio", "/tmp/known", "echo known", "")
	if err != nil {
		t.Fatal(err)
	}
	unknownID, err := db.RecordQueued(database, "studio", "/tmp/unknown", "echo unknown", "")
	if err != nil {
		t.Fatal(err)
	}
	canceledID, err := db.RecordQueued(database, "studio", "/tmp/canceled", "echo canceled", "")
	if err != nil {
		t.Fatal(err)
	}
	runningID, err := db.RecordQueued(database, "studio", "/tmp/running", "echo running", "")
	if err != nil {
		t.Fatal(err)
	}
	start, end := int64(1700000000), int64(1700000061)
	runningStart := int64(1700000300)
	for _, tc := range []struct {
		id    int64
		start any
	}{{knownID, start}, {unknownID, nil}} {
		if _, err := database.Exec(`UPDATE job_attempts SET status='completed', start_time=?, end_time=?, exit_code=0 WHERE job_id=?`, tc.start, end, tc.id); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status='canceled', start_time=?, end_time=? WHERE job_id=?`, start, end, canceledID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status='running', start_time=? WHERE job_id=?`, runningStart, runningID); err != nil {
		t.Fatal(err)
	}
	listFormat, listAllHosts, listAll, listLimit = "json", true, true, 0
	listColumns = []string{"id", "status_code", "started"}
	document := renderJobListJSONDocument(t, database)
	rows := document["jobs"].([]any)
	got := map[int64]any{}
	status := map[int64]any{}
	for _, raw := range rows {
		row := raw.(map[string]any)
		id := int64(row["id"].(float64))
		got[id] = row["started"]
		status[id] = row["status_code"]
	}
	wantStart := time.Unix(start, 0).UTC().Format(time.RFC3339)
	endText := time.Unix(end, 0).UTC().Format(time.RFC3339)
	for _, tc := range []struct {
		name   string
		id     int64
		status string
	}{{"completed", knownID, db.StatusCompleted}, {"canceled", canceledID, db.StatusCanceled}} {
		if status[tc.id] != tc.status {
			t.Fatalf("%s fixture status = %v, want %s", tc.name, status[tc.id], tc.status)
		}
		if got[tc.id] != wantStart {
			t.Errorf("%s started = %v, want recorded start %s", tc.name, got[tc.id], wantStart)
		}
		if got[tc.id] == endText {
			t.Errorf("%s started equals terminal time %v", tc.name, got[tc.id])
		}
	}
	if value, exists := got[unknownID]; !exists || value != nil {
		t.Errorf("unavailable started = %v (exists=%v), want null, not end time %s", value, exists, endText)
	}
	if want := time.Unix(runningStart, 0).UTC().Format(time.RFC3339); status[runningID] != db.StatusRunning || got[runningID] != want {
		t.Errorf("running row = status %v started %v, want running started %s", status[runningID], got[runningID], want)
	}
}
