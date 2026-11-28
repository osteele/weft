package cmd

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/logcache"
	"github.com/osteele/weft/internal/remediation"
	"github.com/osteele/weft/internal/ssh"
	"github.com/osteele/weft/internal/ui/terminal"
)

func TestCollectActiveJobsPreservesCanonicalAndPendingStates(t *testing.T) {
	restoreListFlags(t)
	listAll, listAllHosts, listActive = true, true, true
	listLimit = 0
	database := db.SetupTestDB(t)
	var want []int64
	for _, tc := range []struct {
		status  string
		pending string
		closed  bool
		include bool
	}{
		{status: db.StatusQueued, include: true},
		{status: db.StatusDraft, include: true},
		{status: db.StatusUnresolved, include: true},
		{status: db.StatusQueued, pending: db.StatusKilled},
		{status: db.StatusCompleted, pending: db.StatusQueued, closed: true},
		{status: db.StatusFailed, closed: true},
		{status: db.StatusDead, closed: true},
		{status: db.StatusKilled, closed: true},
		{status: db.StatusCanceled, closed: true},
		{status: db.StatusSkipped, closed: true},
	} {
		id, err := db.RecordQueued(database, "host-alpha", "/tmp", "true", tc.status)
		if err != nil {
			t.Fatal(err)
		}
		requested := db.StatusQueued
		if tc.status == db.StatusDraft || tc.status == db.StatusSkipped {
			requested = tc.status
		}
		attemptStatus := tc.status
		if tc.status == db.StatusSkipped {
			attemptStatus = db.StatusQueued
		}
		if _, err := database.Exec("UPDATE jobs SET requested_status = ? WHERE id = ?", requested, id); err != nil {
			t.Fatal(err)
		}
		if _, err := database.Exec(`UPDATE job_attempts
			SET status = ?, pending_status = NULLIF(?, ''),
			    end_time = CASE WHEN ? THEN 1 ELSE NULL END,
			    exit_code = CASE WHEN ? THEN 0 ELSE NULL END
			WHERE job_id = ?`, attemptStatus, tc.pending, tc.closed, tc.status == db.StatusCompleted, id); err != nil {
			t.Fatal(err)
		}
		if tc.include {
			want = append(want, id)
		}
	}
	jobs, err := collectJobsForList(database, nil)
	if err != nil {
		t.Fatal(err)
	}
	var got []int64
	for _, job := range jobs {
		got = append(got, job.ID)
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("active job IDs = %v, want %v", got, want)
	}
}

func TestFilterJobsByEffectiveStatusExcludesHostlessRunningFromRunning(t *testing.T) {
	jobs := []*db.Job{
		{ID: 1, Status: db.StatusRunning, Host: "host-a"},
		{ID: 2, Status: db.StatusRunning, Host: ""},
		{ID: 3, Status: db.StatusQueued, Host: ""},
	}

	filtered := jobsWithEffectiveStatus(jobs, db.StatusRunning)
	if len(filtered) != 1 {
		t.Fatalf("expected 1 running job after effective filter, got %d", len(filtered))
	}
	if filtered[0].ID != 1 {
		t.Fatalf("expected job 1 to remain, got job %d", filtered[0].ID)
	}
}

func TestJobsWithEffectiveStatusReclassifiesHostlessRunningAsQueued(t *testing.T) {
	jobs := []*db.Job{
		{ID: 1, Status: db.StatusRunning, Host: ""},
		{ID: 2, Status: db.StatusStarting, Host: ""},
		{ID: 3, Status: db.StatusQueued, Host: ""},
		{ID: 4, Status: db.StatusRunning, Host: "host-a"},
	}

	filtered := jobsWithEffectiveStatus(jobs, db.StatusQueued)
	if len(filtered) != 3 {
		t.Fatalf("expected 3 queued jobs after effective reclassification, got %d", len(filtered))
	}
}

func TestPrintJobsDefaultColumnsShowProjectWithoutDirectory(t *testing.T) {
	jobs := []*db.Job{
		{
			ID:          42,
			Host:        "cool30",
			Status:      db.StatusRunning,
			StartTime:   1,
			WorkingDir:  "/workspace/project-alpha",
			Project:     "llm-performance-models",
			Description: "train model",
		},
	}

	output := captureStdout(t, func() {
		if err := printJobs(nil, jobs); err != nil {
			t.Fatalf("printJobs: %v", err)
		}
	})

	if strings.Contains(output, "DIR") {
		t.Fatalf("output unexpectedly includes DIR header, got:\n%s", output)
	}
	if !strings.Contains(output, "PROJECT") {
		t.Fatalf("output missing PROJECT header, got:\n%s", output)
	}
	if !strings.Contains(output, "llm-performance-models") {
		t.Fatalf("output missing project name, got:\n%s", output)
	}
}

func TestFilterJobsByPlacementScope_RentalMatchesTagOrCloudAssignment(t *testing.T) {
	cloudInstanceID := int64(17)
	jobs := []*db.Job{
		{ID: 1, Tags: []string{db.TagRental}},
		{ID: 2, Tags: []string{db.TagCloudLegacy}},
		{ID: 3, Host: db.LaunchHost(cloudInstanceID), LaunchID: &cloudInstanceID},
		{ID: 4, Host: "cool30"},
		{ID: 5, Tags: []string{db.TagInventory}},
	}

	filtered := filterJobsByPlacementScope(jobs, true, false)
	if len(filtered) != 3 {
		t.Fatalf("expected 3 rental jobs, got %d (%+v)", len(filtered), filtered)
	}
}

func TestFilterJobsByPlacementScope_InventoryMatchesInventoryTagOrInventoryHost(t *testing.T) {
	cloudInstanceID := int64(17)
	jobs := []*db.Job{
		{ID: 1, Tags: []string{db.TagInventory}},
		{ID: 2, Host: "cool30"},
		{ID: 3, Host: "", Tags: []string{db.TagInventory}},
		{ID: 4, Tags: []string{db.TagRental}},
		{ID: 5, Host: db.LaunchHost(cloudInstanceID), LaunchID: &cloudInstanceID},
		{ID: 6, Host: ""},
	}

	filtered := filterJobsByPlacementScope(jobs, false, true)
	if len(filtered) != 3 {
		t.Fatalf("expected 3 inventory jobs, got %d (%+v)", len(filtered), filtered)
	}
	for _, job := range filtered {
		if job.UsesRentalPlacement() {
			t.Fatalf("inventory filter should exclude rental jobs, got %+v", job)
		}
	}
}

func TestFilterJobsByPlacementScope_NoFilterReturnsInput(t *testing.T) {
	jobs := []*db.Job{{ID: 1}, {ID: 2}}
	filtered := filterJobsByPlacementScope(jobs, false, false)
	if len(filtered) != len(jobs) {
		t.Fatalf("expected unfiltered jobs, got %d", len(filtered))
	}
}

func TestFilterJobsByHostFlag_StrictHostMatch(t *testing.T) {
	prevHost := listHost
	listHost = "cool30"
	t.Cleanup(func() { listHost = prevHost })

	jobs := []*db.Job{
		{ID: 1, Host: "cool30"},
		{ID: 2, Host: "rental:444"},
		{ID: 3, Host: ""},
		{ID: 4, Host: db.LaunchHost(17)},
	}

	filtered := filterJobsByHostFlag(jobs)
	if len(filtered) != 1 {
		t.Fatalf("expected only 1 host-matching job, got %d", len(filtered))
	}
	if filtered[0].ID != 1 {
		t.Fatalf("expected job 1 to remain, got job %d", filtered[0].ID)
	}
}

func TestFilterJobsByHostFlag_NoHostFlagReturnsInput(t *testing.T) {
	prevHost := listHost
	listHost = ""
	t.Cleanup(func() { listHost = prevHost })

	jobs := []*db.Job{
		{ID: 1, Host: "cool30"},
		{ID: 2, Host: "rental:444"},
		{ID: 3, Host: ""},
	}

	filtered := filterJobsByHostFlag(jobs)
	if len(filtered) != len(jobs) {
		t.Fatalf("expected unfiltered jobs, got %d", len(filtered))
	}
}

func TestFilterJobsSinceUsesLatestLifecycleTimestamp(t *testing.T) {
	cutoff := time.Unix(1_000, 0)
	end := int64(1_100)
	jobs := []*db.Job{
		{ID: 1, CreatedAt: 900, StartTime: 950},
		{ID: 2, CreatedAt: 800, EndTime: &end},
		{ID: 3, CreatedAt: 700, QueuedAt: 1_001},
	}

	filtered := filterJobsSince(jobs, cutoff)
	if len(filtered) != 2 {
		t.Fatalf("expected 2 jobs since cutoff, got %d", len(filtered))
	}
	if filtered[0].ID != 2 || filtered[1].ID != 3 {
		t.Fatalf("unexpected filtered jobs: %+v", filtered)
	}
}

func TestFilterActiveJobsExcludesTerminalStatuses(t *testing.T) {
	jobs := []*db.Job{
		{ID: 1, Status: db.StatusQueued},
		{ID: 2, Status: db.StatusRunning, Host: "cool30"},
		{ID: 3, Status: db.StatusCompleted},
		{ID: 4, Status: db.StatusFailed},
		{ID: 5, Status: db.StatusCanceled},
	}

	filtered := filterActiveJobs(jobs)
	if len(filtered) != 2 {
		t.Fatalf("expected 2 active jobs, got %d", len(filtered))
	}
	if filtered[0].ID != 1 || filtered[1].ID != 2 {
		t.Fatalf("unexpected active jobs: %+v", filtered)
	}
}

func TestListFiltersStatusComposesWithUnprocessed(t *testing.T) {
	prevStatus := listStatus
	prevProcessed := listProcessed
	prevUnprocessed := listUnprocessed
	prevRunning := listRunning
	prevCompleted := listCompleted
	prevQueued := listQueued
	prevDead := listDead
	prevFailed := listFailed
	listStatus = db.StatusFailed
	listProcessed = false
	listUnprocessed = true
	listRunning = false
	listCompleted = false
	listQueued = false
	listDead = false
	listFailed = false
	t.Cleanup(func() {
		listStatus = prevStatus
		listProcessed = prevProcessed
		listUnprocessed = prevUnprocessed
		listRunning = prevRunning
		listCompleted = prevCompleted
		listQueued = prevQueued
		listDead = prevDead
		listFailed = prevFailed
	})

	statusFilter, processedFilter, failedOnly, err := listFilters()
	if err != nil {
		t.Fatalf("listFilters: %v", err)
	}
	if statusFilter != db.StatusFailed || processedFilter != "unprocessed" || failedOnly {
		t.Fatalf("filters = status %q processed %q failedOnly %v, want failed/unprocessed/false",
			statusFilter, processedFilter, failedOnly)
	}
}

func TestWriteWarningsDeduplicatesMessages(t *testing.T) {
	var b strings.Builder
	writeWarnings(&b, []string{"Warning: R2 storage unreachable", "Warning: R2 storage unreachable", "Warning: host slow"})

	out := b.String()
	if strings.Count(out, "Warning: R2 storage unreachable") != 1 {
		t.Fatalf("expected R2 warning once, got:\n%s", out)
	}
	if !strings.Contains(out, "Warning: host slow") {
		t.Fatalf("missing distinct warning, got:\n%s", out)
	}
}

func TestWritePendingRefreshNoticeClearsTerminalLine(t *testing.T) {
	var b strings.Builder
	clearNotice := writePendingRefreshNotice(&b, true)
	clearNotice()

	out := b.String()
	if !strings.Contains(out, "Cloud state may be stale; refreshing in background...") {
		t.Fatalf("missing pending refresh notice, got %q", out)
	}
	if !strings.Contains(out, "\r\x1b[2K") {
		t.Fatalf("missing terminal clear sequence, got %q", out)
	}
	if strings.Contains(out, "\n") {
		t.Fatalf("terminal notice should stay on one erasable line, got %q", out)
	}
}

func TestWritePendingRefreshNoticeNonTerminalDoesNotEmitANSI(t *testing.T) {
	var b strings.Builder
	clearNotice := writePendingRefreshNotice(&b, false)
	clearNotice()

	out := b.String()
	if out != "Cloud state may be stale; refreshing in background...\n" {
		t.Fatalf("notice = %q", out)
	}
	if strings.Contains(out, "\x1b[") {
		t.Fatalf("non-terminal notice should not include ANSI, got %q", out)
	}
}

func TestValidateListGroupingOptionsUnknownValue(t *testing.T) {
	prevGroupBy := listGroupBy
	prevFormat := listFormat
	listGroupBy = "bogus"
	listFormat = "table"
	t.Cleanup(func() {
		listGroupBy = prevGroupBy
		listFormat = prevFormat
	})

	err := validateListGroupingOptions()
	if err == nil {
		t.Fatal("expected error for unknown group-by value")
	}
	if !strings.Contains(err.Error(), "supported: status, project") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidateListGroupingOptionsRejectsJSON(t *testing.T) {
	prevGroupBy := listGroupBy
	prevFormat := listFormat
	listGroupBy = "status"
	listFormat = "json"
	t.Cleanup(func() {
		listGroupBy = prevGroupBy
		listFormat = prevFormat
	})

	err := validateListGroupingOptions()
	if err == nil {
		t.Fatal("expected error for --group-by with json format")
	}
	if !strings.Contains(err.Error(), "table output only") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidateListGroupingOptionsRejectsJSONForProject(t *testing.T) {
	prevGroupBy := listGroupBy
	prevFormat := listFormat
	listGroupBy = "project"
	listFormat = "json"
	t.Cleanup(func() {
		listGroupBy = prevGroupBy
		listFormat = prevFormat
	})

	err := validateListGroupingOptions()
	if err == nil {
		t.Fatal("expected error for --group-by with json format")
	}
	if !strings.Contains(err.Error(), "table output only") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestResolveListModeRejectsTUIWithMachineFormat(t *testing.T) {
	prevTUI := listTUI
	prevWatch := listWatch
	prevPlain := listPlain
	prevFormat := listFormat
	prevGroupBy := listGroupBy
	listTUI = true
	listWatch = false
	listPlain = false
	listFormat = "json"
	listGroupBy = ""
	t.Cleanup(func() {
		listTUI = prevTUI
		listWatch = prevWatch
		listPlain = prevPlain
		listFormat = prevFormat
		listGroupBy = prevGroupBy
	})

	_, err := resolveListMode()
	if err == nil {
		t.Fatal("expected --tui with json format to fail")
	}
	if !strings.Contains(err.Error(), "table output only") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestResolveListModePlainWinsForMachineFormat(t *testing.T) {
	prevTUI := listTUI
	prevWatch := listWatch
	prevPlain := listPlain
	prevFormat := listFormat
	prevGroupBy := listGroupBy
	listTUI = false
	listWatch = false
	listPlain = false
	listFormat = "tsv"
	listGroupBy = ""
	t.Cleanup(func() {
		listTUI = prevTUI
		listWatch = prevWatch
		listPlain = prevPlain
		listFormat = prevFormat
		listGroupBy = prevGroupBy
	})

	useTUI, err := resolveListMode()
	if err != nil {
		t.Fatalf("resolveListMode: %v", err)
	}
	if useTUI {
		t.Fatal("machine format should use plain mode")
	}
}

func TestRunListPlainDefaultDoesNotSync(t *testing.T) {
	stubEmptyQueueStatus(t)

	database := db.SetupTestDB(t)
	if _, err := db.RecordQueuedWithGPU(database, "studio", "/tmp", "echo hi", "cached list", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	restoreListFlags(t)
	listAll = true
	listLimit = 10

	originalSync := syncListDataFunc
	t.Cleanup(func() {
		syncListDataFunc = originalSync
	})
	calls := 0
	syncListDataFunc = func(_ context.Context, _ *sql.DB) []string {
		calls++
		return nil
	}

	captureStdout(t, func() {
		if err := runListPlain(context.Background(), database, nil); err != nil {
			t.Fatalf("runListPlain: %v", err)
		}
	})

	if calls != 0 {
		t.Fatalf("default plain list sync calls = %d, want 0", calls)
	}
}

func TestRunListPlainExplicitSyncRefreshes(t *testing.T) {
	stubEmptyQueueStatus(t)

	database := db.SetupTestDB(t)
	if _, err := db.RecordQueuedWithGPU(database, "studio", "/tmp", "echo hi", "synced list", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	restoreListFlags(t)
	listAll = true
	listLimit = 10
	listSync = true

	originalSync := syncListDataFunc
	t.Cleanup(func() {
		syncListDataFunc = originalSync
	})
	calls := 0
	syncListDataFunc = func(_ context.Context, _ *sql.DB) []string {
		calls++
		return nil
	}

	captureStdout(t, func() {
		if err := runListPlain(context.Background(), database, nil); err != nil {
			t.Fatalf("runListPlain: %v", err)
		}
	})

	if calls != 1 {
		t.Fatalf("explicit plain list sync calls = %d, want 1", calls)
	}
}

func TestRunListPlainExplicitSyncKeepsJSONStdoutClean(t *testing.T) {
	for _, host := range []string{"", "host-alpha"} {
		name := "all_hosts"
		if host != "" {
			name = "host_specific"
		}
		t.Run(name, func(t *testing.T) {
			restoreListFlags(t)
			inventory.UseTestHosts(t)
			t.Setenv("HOME", t.TempDir())
			t.Setenv("XDG_CONFIG_HOME", t.TempDir())
			t.Setenv("XDG_CACHE_HOME", t.TempDir())
			t.Setenv("XDG_STATE_HOME", t.TempDir())
			database := db.SetupTestDB(t)
			jobID, err := db.RecordJobStarting(database, "host-alpha", "/tmp", "echo done", "synced list")
			if err != nil {
				t.Fatalf("RecordJobStarting: %v", err)
			}
			startTime := time.Now().Add(-time.Minute).Unix()
			if _, err := database.Exec(`UPDATE job_attempts SET session_name = ?, start_time = ? WHERE job_id = ? AND end_time IS NULL`,
				"list-sync-complete", startTime, jobID); err != nil {
				t.Fatalf("set tmux session: %v", err)
			}
			if err := db.MarkRunningByID(database, jobID); err != nil {
				t.Fatalf("MarkRunningByID: %v", err)
			}
			// Exercise the real sync and its Updated > 0 summary, replacing only
			// SSH with a completed tmux job's status-file response.
			t.Cleanup(ssh.SetRunner(func(_ string, command string) (string, string, error) {
				switch {
				case strings.Contains(command, "tmux has-session"):
					return "NO\n", "", nil
				case strings.Contains(command, "|MTIME|"):
					return fmt.Sprintf("0\n|MTIME|\n%d\n", startTime+5), "", nil
				default:
					return "", "", nil
				}
			}))
			listAll, listAllHosts, listSync = true, true, true
			listHost, listFormat, listLimit = host, "json", 0
			listColumns = []string{"id", "status_code"}

			var stdout string
			stderr := captureStderr(t, func() {
				stdout = captureStdout(t, func() {
					if err := runListPlain(context.Background(), database, nil); err != nil {
						t.Fatalf("runListPlain: %v", err)
					}
				})
			})

			updated, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatalf("GetJobByID: %v", err)
			}
			if updated.Status != db.StatusCompleted {
				t.Fatalf("sync left job %d in %s, want completed", jobID, updated.Status)
			}
			if !strings.Contains(stderr, "synced") {
				t.Errorf("stderr missing sync diagnostic: %q", stderr)
			}
			decoder := json.NewDecoder(strings.NewReader(stdout))
			var document struct {
				Jobs []struct {
					ID int64 `json:"id"`
				} `json:"jobs"`
			}
			if err := decoder.Decode(&document); err != nil {
				t.Fatalf("decode list JSON: %v; stdout = %q", err, stdout)
			}
			if len(document.Jobs) != 1 || document.Jobs[0].ID != jobID {
				t.Fatalf("JSON jobs = %+v, want job %d", document.Jobs, jobID)
			}
			// A summary written after the soft deadline must not trail the JSON
			// document either.
			var extra any
			if err := decoder.Decode(&extra); err != io.EOF {
				t.Fatalf("stdout after JSON: error = %v, value = %v; want EOF", err, extra)
			}
		})
	}
}

func TestCollectJobsForListWithFiltersOverridesProject(t *testing.T) {
	database := db.SetupTestDB(t)
	alphaID, err := db.RecordQueued(database, "studio", "/tmp/alpha", "echo alpha", "")
	if err != nil {
		t.Fatalf("record alpha: %v", err)
	}
	betaID, err := db.RecordQueued(database, "studio", "/tmp/beta", "echo beta", "")
	if err != nil {
		t.Fatalf("record beta: %v", err)
	}
	if err := db.SetJobProject(database, alphaID, "alpha"); err != nil {
		t.Fatalf("project alpha: %v", err)
	}
	if err := db.SetJobProject(database, betaID, "beta"); err != nil {
		t.Fatalf("project beta: %v", err)
	}

	prevProject := listProject
	prevLimit := listLimit
	prevAll := listAll
	listProject = ""
	listLimit = 0
	listAll = true
	t.Cleanup(func() {
		listProject = prevProject
		listLimit = prevLimit
		listAll = prevAll
	})

	jobs, err := collectJobsForListWithFilters(database, nil, "", "", "alpha")
	if err != nil {
		t.Fatalf("collectJobsForListWithFilters: %v", err)
	}
	if len(jobs) != 1 || jobs[0].ID != alphaID {
		t.Fatalf("jobs = %+v, want alpha job %d", jobs, alphaID)
	}
	if listProject != "" {
		t.Fatalf("listProject leaked as %q", listProject)
	}
}

func TestCollectJobsForListReportsOlderHiddenByWindow(t *testing.T) {
	database := db.SetupTestDB(t)

	// started long before the window: hidden by the default recency window.
	oldID, err := db.RecordQueued(database, "studio", "/tmp/old", "echo old", "")
	if err != nil {
		t.Fatalf("record old: %v", err)
	}
	old := time.Now().AddDate(0, 0, -30).Unix()
	if _, err := database.Exec(
		`UPDATE job_attempts SET start_time = ?, end_time = ?, status = 'completed', exit_code = 0 WHERE job_id = ?`,
		old, old, oldID); err != nil {
		t.Fatalf("age old job: %v", err)
	}
	// started inside the window: shown.
	recentID, err := db.RecordQueued(database, "studio", "/tmp/recent", "echo recent", "")
	if err != nil {
		t.Fatalf("record recent: %v", err)
	}
	recent := time.Now().AddDate(0, 0, -1).Unix()
	if _, err := database.Exec(
		`UPDATE job_attempts SET start_time = ?, end_time = ?, status = 'completed', exit_code = 0 WHERE job_id = ?`,
		recent, recent, recentID); err != nil {
		t.Fatalf("age recent job: %v", err)
	}
	// never started: always shown, never age-filtered.
	queuedID, err := db.RecordQueued(database, "studio", "/tmp/queued", "echo queued", "")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}

	prevAll, prevSince, prevLimit, prevAllHosts := listAll, listSince, listLimit, listAllHosts
	listAll, listSince, listLimit, listAllHosts = false, "", 0, true
	t.Cleanup(func() {
		listAll, listSince, listLimit, listAllHosts = prevAll, prevSince, prevLimit, prevAllHosts
	})

	jobs, err := collectJobsForList(database, nil)
	if err != nil {
		t.Fatalf("collectJobsForList: %v", err)
	}
	got := map[int64]bool{}
	for _, j := range jobs {
		got[j.ID] = true
	}
	if got[oldID] {
		t.Fatalf("old job %d should be hidden by the default window", oldID)
	}
	if !got[recentID] || !got[queuedID] {
		t.Fatalf("recent %d and queued %d should be shown; got %+v", recentID, queuedID, got)
	}
	if listOlderHiddenCount != 1 {
		t.Fatalf("listOlderHiddenCount = %d, want 1 (the one older job)", listOlderHiddenCount)
	}

	// --all widens the horizon: the old job appears and nothing is hidden.
	listAll = true
	jobs, err = collectJobsForList(database, nil)
	if err != nil {
		t.Fatalf("collectJobsForList --all: %v", err)
	}
	got = map[int64]bool{}
	for _, j := range jobs {
		got[j.ID] = true
	}
	if !got[oldID] {
		t.Fatalf("old job %d should appear with --all", oldID)
	}
	if listOlderHiddenCount != 0 {
		t.Fatalf("listOlderHiddenCount = %d with --all, want 0", listOlderHiddenCount)
	}
}

func TestPrintJobsGroupedStatus(t *testing.T) {
	stubEmptyQueueStatus(t)

	prevGroupBy := listGroupBy
	prevFormat := listFormat
	listGroupBy = "status"
	listFormat = "table"
	t.Cleanup(func() {
		listGroupBy = prevGroupBy
		listFormat = prevFormat
	})

	jobs := []*db.Job{
		{ID: 1, Status: db.StatusRunning, Host: "cool30", Project: "proj", Description: "run"},
		{ID: 2, Status: db.StatusQueued, Host: "cool30", Project: "proj", Description: "wait"},
	}
	out := captureStdout(t, func() {
		if err := printJobs(nil, jobs); err != nil {
			t.Fatalf("printJobs: %v", err)
		}
	})

	if !strings.Contains(out, "Running (1)") {
		t.Fatalf("expected grouped running section, got:\n%s", out)
	}
	if !strings.Contains(out, "Queued (1)") {
		t.Fatalf("expected grouped queued section, got:\n%s", out)
	}
}

func TestPrintJobsGroupedProject(t *testing.T) {
	stubEmptyQueueStatus(t)

	prevGroupBy := listGroupBy
	prevFormat := listFormat
	listGroupBy = "project"
	listFormat = "table"
	t.Cleanup(func() {
		listGroupBy = prevGroupBy
		listFormat = prevFormat
	})

	jobs := []*db.Job{
		{ID: 1, Status: db.StatusRunning, Host: "cool30", Project: "proj-a", WorkingDir: "/tmp/proj-a", Description: "run"},
		{ID: 2, Status: db.StatusQueued, Host: "cool100", Project: "proj-b", WorkingDir: "/tmp/proj-b", Description: "wait"},
	}
	out := captureStdout(t, func() {
		if err := printJobs(nil, jobs); err != nil {
			t.Fatalf("printJobs: %v", err)
		}
	})

	for _, want := range []string{"proj-a", "proj-b", "dir: /tmp/proj-a", "dir: /tmp/proj-b", "DESCRIPTION"} {
		if !strings.Contains(out, want) {
			t.Fatalf("output missing %q, got:\n%s", want, out)
		}
	}
}

func TestPrintJobsGroupedStatusUnprocessedExcludesCanceledKeepsKilled(t *testing.T) {
	prevGroupBy := listGroupBy
	prevFormat := listFormat
	prevUnprocessed := listUnprocessed
	prevProcessed := listProcessed
	prevStatus := listStatus
	listGroupBy = "status"
	listFormat = "table"
	listUnprocessed = true
	listProcessed = false
	listStatus = ""
	t.Cleanup(func() {
		listGroupBy = prevGroupBy
		listFormat = prevFormat
		listUnprocessed = prevUnprocessed
		listProcessed = prevProcessed
		listStatus = prevStatus
	})

	jobs := []*db.Job{
		{ID: 8, Status: db.StatusKilled, Host: "cool30", Project: "proj", Description: "killed"},
		{ID: 9, Status: db.StatusCanceled, Host: "cool30", Project: "proj", Description: "canceled"},
	}

	out := captureStdout(t, func() {
		if err := printJobs(nil, jobs); err != nil {
			t.Fatalf("printJobs: %v", err)
		}
	})

	if !strings.Contains(out, "Killed (1)") {
		t.Fatalf("expected grouped killed section with one job, got:\n%s", out)
	}
	if !strings.Contains(out, "killed") {
		t.Fatalf("expected killed job line, got:\n%s", out)
	}
	if strings.Contains(out, "canceled") {
		t.Fatalf("did not expect canceled job line in grouped unprocessed output, got:\n%s", out)
	}
}

func captureStdout(t *testing.T, fn func()) string {
	t.Helper()

	output, err := os.CreateTemp(t.TempDir(), "stdout-")
	if err != nil {
		t.Fatalf("create stdout capture: %v", err)
	}
	oldStdout := os.Stdout
	os.Stdout = output
	defer func() {
		os.Stdout = oldStdout
		if err := output.Close(); err != nil {
			t.Errorf("close stdout capture: %v", err)
		}
	}()

	fn()

	if _, err := output.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("seek stdout capture: %v", err)
	}
	data, err := io.ReadAll(output)
	if err != nil {
		t.Fatalf("read stdout capture: %v", err)
	}
	return string(data)
}

func stubEmptyQueueStatus(t *testing.T) {
	t.Helper()
	cleanupSSH := ssh.SetRunner(func(string, string) (string, string, error) {
		return "", "", nil
	})
	t.Cleanup(cleanupSSH)
}

func restoreListFlags(t *testing.T) {
	t.Helper()

	origRunning := listRunning
	origCompleted := listCompleted
	origQueued := listQueued
	origDead := listDead
	origFailed := listFailed
	origStatus := listStatus
	origHost := listHost
	origSince := listSince
	origMine := listMine
	origActive := listActive
	origAllHosts := listAllHosts
	origSearch := listSearch
	origLimit := listLimit
	origSync := listSync
	origNoSync := listNoSync
	origAll := listAll
	origTags := listTags
	origExcludeTags := listExcludeTags
	origAttrs := listAttrs
	origProject := listProject
	origProcessed := listProcessed
	origUnprocessed := listUnprocessed
	origRental := listRental
	origInventory := listInventory
	origCloud := listCloud
	origFormat := listFormat
	origNoTruncate := listNoTruncate
	origColumns := listColumns
	origGroupBy := listGroupBy

	t.Cleanup(func() {
		listRunning = origRunning
		listCompleted = origCompleted
		listQueued = origQueued
		listDead = origDead
		listFailed = origFailed
		listStatus = origStatus
		listHost = origHost
		listSince = origSince
		listMine = origMine
		listActive = origActive
		listAllHosts = origAllHosts
		listSearch = origSearch
		listLimit = origLimit
		listSync = origSync
		listNoSync = origNoSync
		listAll = origAll
		listTags = origTags
		listExcludeTags = origExcludeTags
		listAttrs = origAttrs
		listProject = origProject
		listProcessed = origProcessed
		listUnprocessed = origUnprocessed
		listRental = origRental
		listInventory = origInventory
		listCloud = origCloud
		listFormat = origFormat
		listNoTruncate = origNoTruncate
		listColumns = origColumns
		listGroupBy = origGroupBy
	})

	listRunning = false
	listCompleted = false
	listQueued = false
	listDead = false
	listFailed = false
	listStatus = ""
	listHost = ""
	listSince = ""
	listMine = false
	listActive = false
	listAllHosts = false
	listSearch = ""
	listLimit = defaultListLimit
	listSync = false
	listNoSync = false
	listAll = false
	listTags = nil
	listExcludeTags = nil
	listAttrs = nil
	listProject = ""
	listProcessed = false
	listUnprocessed = false
	listRental = false
	listInventory = false
	listCloud = false
	listFormat = "table"
	listNoTruncate = false
	listColumns = nil
	listGroupBy = ""
}

// recordFailedJob opens a fresh temp DB for the test, records a job, and
// marks its latest attempt failed with exit 1. Returns the DB handle and
// the new job ID. The DB and temp file are cleaned up via t.Cleanup.
func recordFailedJob(t *testing.T, namePrefix string) (*sql.DB, int64) {
	t.Helper()
	tmpfile, err := os.CreateTemp(t.TempDir(), namePrefix+"-*.db")
	if err != nil {
		t.Fatalf("create temp db: %v", err)
	}
	tmpfile.Close()
	t.Cleanup(func() { os.Remove(tmpfile.Name()) })

	t.Cleanup(db.SetDBPath(tmpfile.Name()))

	database, err := db.Open()
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { database.Close() })

	jobID, err := db.RecordJobStarting(database, "cool100", "/tmp/proj", "uv run job.py", "test job")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	exit := 1
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, exit_code = ?, end_time = ? WHERE job_id = ?`,
		db.StatusFailed, exit, time.Now().Unix(), jobID,
	); err != nil {
		t.Fatalf("mark attempt failed: %v", err)
	}
	return database, jobID
}

func TestShowJob_SurfacesStoredDiagnosis(t *testing.T) {
	database, jobID := recordFailedJob(t, "showjob-stored")

	diagJSON := mustMarshalDiagnosis(t, &remediation.ErrorDiagnosis{
		Pattern:           "gpu_oom",
		Message:           "GPU out of memory",
		Solution:          "Reduce batch size or request more GPU memory",
		GPUOOMMainPID:     12345,
		GPUOOMProcesses:   []remediation.GPUOOMProcess{{PID: 12345, MemoryGiB: 78.42}},
		GPUOOMHintDeltaGB: 8,
	})
	if err := db.SetAttemptErrorDiagnosis(database, jobID, diagJSON); err != nil {
		t.Fatalf("set diagnosis: %v", err)
	}

	out := captureStdout(t, func() {
		if err := showJob(database, jobID); err != nil {
			t.Fatalf("showJob: %v", err)
		}
	})

	for _, want := range []string{
		"Diagnosis: GPU out of memory (gpu_oom)",
		"Solution:  Reduce batch size or request more GPU memory",
		"           main GPU process pid=12345 using 78.42 GiB",
		"           hint: increase --gpu-mem by ~8GB on retry",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("showJob output missing %q in:\n%s", want, out)
		}
	}
}

func TestShowJob_ShowsDeclaredInputs(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/proj", "uv run eval.py", "input visibility", "nvidia")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	inputs := []string{"hf:Qwen/Qwen2.5-0.5B", "hf:EleutherAI/pythia-160m", "asset:eval-corpus"}
	if err := db.SetJobInputs(database, jobID, inputs); err != nil {
		t.Fatalf("SetJobInputs: %v", err)
	}
	if err := db.UpsertNamedAsset(database, db.NamedAsset{
		Name:        "eval-corpus",
		ContentHash: strings.Repeat("a", 64),
		TargetPath:  "output/exp207/eval.jsonl",
	}); err != nil {
		t.Fatalf("UpsertNamedAsset: %v", err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{
		BestEffortInputs: []string{"hf:EleutherAI/pythia-160m"},
	}); err != nil {
		t.Fatalf("SetJobMetadata: %v", err)
	}

	out := captureStdout(t, func() {
		if err := showJob(database, jobID); err != nil {
			t.Fatalf("showJob: %v", err)
		}
	})

	for _, want := range []string{
		"Inputs:       hf:Qwen/Qwen2.5-0.5B, hf:EleutherAI/pythia-160m, asset:eval-corpus",
		"Input Paths:  asset:eval-corpus -> output/exp207/eval.jsonl",
		"Best Effort:  hf:EleutherAI/pythia-160m",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("showJob output missing %q in:\n%s", want, out)
		}
	}
}

// TestShowJob_LogCacheFallback covers the EXP-179 regression: a job whose
// remediation pipeline never ran (benchmark / processed / no-retry) leaves
// error_diagnosis empty, so the diagnostic must come from a live scan of
// the local log cache.
func TestShowJob_LogCacheFallback(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	database, jobID := recordFailedJob(t, "showjob-fallback")

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LatestRunID == nil {
		t.Fatal("failed job has no attempt identity")
	}
	if err := logcache.WriteForRun(jobID, *job.LatestRunID, "torch.cuda.OutOfMemoryError: CUDA out of memory. Tried to allocate 4.70 GiB.\n"); err != nil {
		t.Fatalf("write log cache: %v", err)
	}

	out := captureStdout(t, func() {
		if err := showJob(database, jobID); err != nil {
			t.Fatalf("showJob: %v", err)
		}
	})

	if !strings.Contains(out, "(gpu_oom)") {
		t.Errorf("showJob did not surface gpu_oom pattern via log-cache fallback, got:\n%s", out)
	}
}

// The submitter session is filled in by a separate query, so every format that
// can render the column has to ask for it. Gating it on the JSON branch alone
// left `--columns submitter_session` rendering an always-empty column in table
// and TSV output.
func TestPopulateSubmitterSessionColumnFollowsSelectedColumns(t *testing.T) {
	restoreListFlags(t)

	database, jobID := recordFailedJob(t, "submitter-session-columns")
	if err := db.SetJobSubmitterSession(database, jobID, "sess-abc-123"); err != nil {
		t.Fatalf("SetJobSubmitterSession: %v", err)
	}

	cases := []struct {
		name        string
		columns     []string
		defaultKeys []string
		want        string
	}{
		{name: "json default", columns: nil, defaultKeys: terminal.DefaultJSONColumnKeys, want: "sess-abc-123"},
		{name: "tsv explicit", columns: []string{"id", "submitter_session"}, defaultKeys: terminal.DefaultTSVColumnKeys, want: "sess-abc-123"},
		{name: "table explicit", columns: []string{"id", "submitter_session"}, defaultKeys: nil, want: "sess-abc-123"},
		{name: "tsv default omits it", columns: nil, defaultKeys: terminal.DefaultTSVColumnKeys, want: ""},
		{name: "narrowed json selection omits it", columns: []string{"id", "status"}, defaultKeys: terminal.DefaultJSONColumnKeys, want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			listColumns = tc.columns
			job := &db.Job{ID: jobID}
			if err := populateJobAuxiliaryColumns(database, []*db.Job{job}, tc.defaultKeys); err != nil {
				t.Fatalf("populateSubmitterSessionColumn: %v", err)
			}
			if job.SubmitterSession != tc.want {
				t.Fatalf("SubmitterSession = %q, want %q", job.SubmitterSession, tc.want)
			}
		})
	}
}

func TestPopulateJobAuxiliaryColumnsLoadsKillAttribution(t *testing.T) {
	restoreListFlags(t)
	database, jobID := recordFailedJob(t, "kill-attribution-columns")
	if err := db.SetKillRequestedStatus(database, jobID, "session:killer", "blocked queue", 1_700_000_000); err != nil {
		t.Fatalf("SetKillRequestedStatus: %v", err)
	}
	listColumns = []string{"id", "kill_actor", "kill_reason", "killed_at"}
	job := &db.Job{ID: jobID}
	if err := populateJobAuxiliaryColumns(database, []*db.Job{job}, nil); err != nil {
		t.Fatalf("populateJobAuxiliaryColumns: %v", err)
	}
	if job.KillActor != "session:killer" || job.KillReason != "blocked queue" {
		t.Fatalf("kill attribution = actor %q reason %q", job.KillActor, job.KillReason)
	}
	if job.KilledAt == nil || *job.KilledAt != 1_700_000_000 {
		t.Fatalf("KilledAt = %v", job.KilledAt)
	}
}

func TestShowJobPrintsKillAttribution(t *testing.T) {
	restoreListFlags(t)
	database, jobID := recordFailedJob(t, "kill-attribution-info")
	if err := db.SetKillRequestedStatus(database, jobID, "osteele@laptop", "clearing blocker", 1_700_000_000); err != nil {
		t.Fatalf("SetKillRequestedStatus: %v", err)
	}
	out := captureStdout(t, func() {
		if err := showJob(database, jobID); err != nil {
			t.Fatalf("showJob: %v", err)
		}
	})
	for _, want := range []string{
		"Killed At:    2023-11-14 22:13:20 UTC",
		"Kill Actor:   osteele@laptop",
		"Kill Reason:  clearing blocker",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("showJob missing %q:\n%s", want, out)
		}
	}
}

// The gating helper is exercised directly elsewhere; this pins the WIRING —
// that each format arm actually calls it. A helper that is correct but
// unreferenced from an output path renders a silently empty column, which is
// the failure mode this whole gating exists to avoid.
func TestPrintJobsPopulatesSubmitterSessionPerFormat(t *testing.T) {
	restoreListFlags(t)

	database, jobID := recordFailedJob(t, "submitter-session-wiring")
	if err := db.SetJobSubmitterSession(database, jobID, "sess-42"); err != nil {
		t.Fatalf("SetJobSubmitterSession: %v", err)
	}

	for _, format := range []string{"json", "tsv", "table"} {
		t.Run(format, func(t *testing.T) {
			listFormat = format
			listColumns = []string{"id", "submitter_session"}
			jobs := []*db.Job{{ID: jobID, Status: db.StatusFailed}}

			out := captureStdout(t, func() {
				if err := printJobs(database, jobs); err != nil {
					t.Fatalf("printJobs(%s): %v", format, err)
				}
			})
			if !strings.Contains(out, "sess-42") {
				t.Fatalf("%s output does not carry the submitter session:\n%s", format, out)
			}
		})
	}
}

// TestCollectJobsForListKeepsNewestUnderLimit pins the agent-facing contract of
// the CLI list: the job just submitted survives --limit. Active jobs sort first
// in SQL, so without a recency sort ahead of the limit slice a brand-new queued
// job is the first row dropped — the one an agent checking "did my submission
// land" came to see.
func TestCollectJobsForListKeepsNewestUnderLimit(t *testing.T) {
	database := db.SetupTestDB(t)
	newestID := seedActiveThenNewest(t, database, 4)
	setNewestFirstListFlags(t, 4)

	jobs, err := collectJobsForList(database, nil)
	if err != nil {
		t.Fatalf("collectJobsForList: %v", err)
	}
	if !containsJobID(jobs, newestID) {
		t.Errorf("newest job %d was truncated by --limit %d; got %d rows", newestID, listLimit, len(jobs))
	}
}

// TestCollectJobsForListSearchKeepsNewestUnderLimit pins the same guarantee on
// the --search branch, which reaches --limit by a different route: db.SearchJobs
// orders by start_time descending, and a job that has not started yet has no
// start time, so the newest job sorts last there rather than second.
func TestCollectJobsForListSearchKeepsNewestUnderLimit(t *testing.T) {
	database := db.SetupTestDB(t)
	newestID := seedActiveThenNewest(t, database, 4)
	setNewestFirstListFlags(t, 4)
	listSearch = "echo"

	jobs, err := collectJobsForList(database, nil)
	if err != nil {
		t.Fatalf("collectJobsForList: %v", err)
	}
	if !containsJobID(jobs, newestID) {
		t.Errorf("newest job %d was truncated by --limit %d; got %d rows", newestID, listLimit, len(jobs))
	}
	if listLimitHiddenCount != 1 {
		t.Errorf("search path did not record the capped row: got %d, want 1", listLimitHiddenCount)
	}
}

// TestCollectJobsForListExplicitIDsKeepNewestUnderLimit pins the guarantee on
// the explicit-job-ID branch, where the fetch preserves the order the IDs were
// typed in and so caps away the highest IDs the user just named.
func TestCollectJobsForListExplicitIDsKeepNewestUnderLimit(t *testing.T) {
	database := db.SetupTestDB(t)
	newestID := seedActiveThenNewest(t, database, 4)
	setNewestFirstListFlags(t, 4)

	jobs, err := collectJobsForList(database, []string{fmt.Sprintf("1::%d", newestID)})
	if err != nil {
		t.Fatalf("collectJobsForList: %v", err)
	}
	if !containsJobID(jobs, newestID) {
		t.Errorf("newest job %d was truncated by --limit %d; got %d rows", newestID, listLimit, len(jobs))
	}
	if listLimitHiddenCount != 1 {
		t.Errorf("explicit-ID path did not record the capped row: got %d, want 1", listLimitHiddenCount)
	}
}

// setNewestFirstListFlags puts the list flags in the state renderListPlain
// establishes: every host in scope, a cap of limit, and the recency sort opted
// into. restoreListFlags does not cover listNewestFirst, which this diff adds.
func setNewestFirstListFlags(t *testing.T, limit int) {
	t.Helper()
	restoreListFlags(t)
	prevNewest := listNewestFirst
	t.Cleanup(func() { listNewestFirst = prevNewest })
	listLimit, listAllHosts, listNewestFirst = limit, true, true
}

func containsJobID(jobs []*db.Job, id int64) bool {
	return slices.ContainsFunc(jobs, func(j *db.Job) bool { return j.ID == id })
}

// captureStderr mirrors captureStdout for the notices renderListPlain writes to
// stderr, which is where they must go: they are emitted above the format switch
// in printJobs, so json and tsv stdout has to stay free of them.
func captureStderr(t *testing.T, fn func()) string {
	t.Helper()

	oldStderr := os.Stderr
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	os.Stderr = w
	defer func() { os.Stderr = oldStderr }()

	fn()

	if err := w.Close(); err != nil {
		t.Fatalf("close pipe writer: %v", err)
	}
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read pipe: %v", err)
	}
	return string(data)
}

// seedActiveThenNewest records n running jobs and then one newer queued job,
// returning the queued job's id. The running jobs hold the front of the SQL
// ordering, so the queued job is what a small --limit drops.
func seedActiveThenNewest(t *testing.T, database *sql.DB, n int) int64 {
	t.Helper()
	started := time.Now().Add(-time.Hour).Unix()
	for i := 0; i < n; i++ {
		id, err := db.RecordQueued(database, "studio", "/tmp/active", "echo active", "")
		if err != nil {
			t.Fatalf("record active %d: %v", i, err)
		}
		if _, err := database.Exec(
			`UPDATE job_attempts SET start_time = ?, status = 'running' WHERE job_id = ?`,
			started, id); err != nil {
			t.Fatalf("mark running %d: %v", i, err)
		}
	}
	newestID, err := db.RecordQueued(database, "studio", "/tmp/new", "echo new", "")
	if err != nil {
		t.Fatalf("record newest: %v", err)
	}
	return newestID
}

// TestRenderListPlainShowsNewestAndReportsCap is the wiring test: it drives the
// real CLI path rather than collectJobsForList, so it fails if renderListPlain
// stops opting into the recency sort or stops reporting the cap. A helper that
// is correct but unreferenced from the output path is the failure mode here.
func TestRenderListPlainShowsNewestAndReportsCap(t *testing.T) {
	restoreListFlags(t)
	stubEmptyQueueStatus(t)
	database := db.SetupTestDB(t)
	newestID := seedActiveThenNewest(t, database, 4)

	listLimit, listAllHosts, listFormat = 4, true, "table"

	var stdout string
	stderr := captureStderr(t, func() {
		stdout = captureStdout(t, func() {
			if err := renderListPlain(database, nil); err != nil {
				t.Fatalf("renderListPlain: %v", err)
			}
		})
	})

	if !strings.Contains(stdout, fmt.Sprintf("wj%d", newestID)) {
		t.Errorf("newest job wj%d missing from listing:\n%s", newestID, stdout)
	}
	if !strings.Contains(stderr, "hidden by --limit 4") {
		t.Errorf("cap not reported on stderr; got %q", stderr)
	}
}

// TestListLimitNoticeStaysOutOfMachineStdout pins the purity boundary: the cap
// notice is useful to a human and corrupting to a parser, so json and tsv stdout
// must be byte-identical whether or not the cap dropped rows.
func TestListLimitNoticeStaysOutOfMachineStdout(t *testing.T) {
	restoreListFlags(t)
	stubEmptyQueueStatus(t)
	database := db.SetupTestDB(t)
	seedActiveThenNewest(t, database, 4)
	listAllHosts = true

	render := func(format string, limit int) string {
		t.Helper()
		listFormat, listLimit = format, limit
		var out string
		// Captured only to keep the notice off the test binary's own stderr.
		captureStderr(t, func() {
			out = captureStdout(t, func() {
				if err := renderListPlain(database, nil); err != nil {
					t.Fatalf("renderListPlain(%s): %v", format, err)
				}
			})
		})
		return out
	}

	for _, format := range []string{"json", "tsv"} {
		capped := render(format, 4)
		if listLimitHiddenCount == 0 {
			t.Fatalf("%s: cap did not fire, purity assertion would be vacuous", format)
		}
		uncapped := render(format, 0)
		// The capped run legitimately holds fewer rows; what must not differ is
		// the presence of anything that is not a data row.
		for _, line := range strings.Split(strings.TrimSpace(capped), "\n") {
			if strings.Contains(line, "hidden by --limit") || strings.Contains(line, "pass --limit") {
				t.Errorf("%s stdout has a human notice: %q", format, line)
			}
		}
		if uncapped == "" {
			t.Errorf("%s uncapped stdout empty", format)
		}
	}
}

// TestCollectJobsForListLeavesSharedCallersOrdered pins the approved scope: only
// the CLI plain path reorders. Callers that do not opt in keep the SQL ordering
// that puts active jobs first, so the TUI and project listings are unaffected.
func TestCollectJobsForListLeavesSharedCallersOrdered(t *testing.T) {
	database := db.SetupTestDB(t)
	newestID := seedActiveThenNewest(t, database, 4)

	restoreListFlags(t)
	listLimit, listAllHosts = 4, true
	if listNewestFirst {
		t.Fatalf("listNewestFirst leaked true into a shared caller")
	}

	jobs, err := collectJobsForList(database, nil)
	if err != nil {
		t.Fatalf("collectJobsForList: %v", err)
	}
	for _, j := range jobs {
		if j.ID == newestID {
			t.Fatalf("shared callers should keep active-first ordering; newest job %d surfaced", newestID)
		}
	}
}

func TestFilterJobsByListProjectMatchesShortAndRealName(t *testing.T) {
	restoreListFlags(t)
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "studio", "/tmp/augur", "echo hi", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if _, err := database.Exec(`UPDATE jobs SET project = 'llm-performance-models' WHERE id = ?`, jobID); err != nil {
		t.Fatalf("set project: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	jobs := []*db.Job{job}

	terminal.InstallProjectShortNames(&config.Config{
		ProjectShortNames: map[string]string{"llm-performance-models": "augur"},
	}, nil)
	t.Cleanup(func() { terminal.InstallProjectShortNames(nil, nil) })

	listProject = "augur"
	got, err := filterJobsByListProject(database, jobs)
	if err != nil {
		t.Fatalf("filterJobsByListProject: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("--project augur matched %d jobs, want 1", len(got))
	}

	listProject = "llm-performance-models"
	got, err = filterJobsByListProject(database, jobs)
	if err != nil {
		t.Fatalf("filterJobsByListProject: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("--project llm-performance-models matched %d jobs, want 1", len(got))
	}

	listProject = "other-project"
	got, err = filterJobsByListProject(database, jobs)
	if err != nil {
		t.Fatalf("filterJobsByListProject: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("--project other-project matched %d jobs, want 0", len(got))
	}
}

// Every --project consumer agrees with the list: a short name matches in the
// job-ID list path and in instance-launch scoping, not only in the default list.
func TestProjectFilterShortNameAcrossEntryPoints(t *testing.T) {
	jobs := []*db.Job{
		{ID: 1, Project: "llm-performance-models", Status: db.StatusQueued},
		{ID: 2, Project: "other", Status: db.StatusQueued},
	}
	terminal.InstallProjectShortNames(&config.Config{
		ProjectShortNames: map[string]string{"llm-performance-models": "augur"},
	}, nil)
	t.Cleanup(func() { terminal.InstallProjectShortNames(nil, nil) })

	prevList, prevLaunch := listProject, instanceLaunchProject
	t.Cleanup(func() { listProject, instanceLaunchProject = prevList, prevLaunch })

	listProject = "augur"
	if got := filterJobsForListArgs(jobs, "", "", false, false, false); len(got) != 1 || got[0].ID != 1 {
		t.Fatalf("job-ID list --project augur = %v, want job 1", got)
	}
	if got := filterLaunchJobsForScope(jobs, "augur"); len(got) != 1 || got[0].ID != 1 {
		t.Fatalf("launch scope augur = %v, want job 1", got)
	}
	instanceLaunchProject = "augur"
	if got := filterLaunchJobsByProject(jobs); len(got) != 1 || got[0].ID != 1 {
		t.Fatalf("instance launch --project augur = %v, want job 1", got)
	}
}

// collectJobsForList is the entry for the table, the TUI, and project
// commands, and it applies --project during collection. A fresh process must
// match a configured short name there without any earlier install.
func TestCollectJobsForListInstallsShortNamesBeforeFiltering(t *testing.T) {
	database := db.SetupTestDB(t)
	path := config.ConfigPath()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("[project_short_names]\nllm-performance-models = \"augur\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(path) })
	id, err := db.RecordQueued(database, "studio", "/tmp/augur", "echo hi", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobProject(database, id, "llm-performance-models"); err != nil {
		t.Fatal(err)
	}
	terminal.InstallProjectShortNames(nil, nil) // a fresh process: no resolver yet
	t.Cleanup(func() { terminal.InstallProjectShortNames(nil, nil) })
	prev := listProject
	t.Cleanup(func() { listProject = prev })

	listProject = "augur"
	jobs, err := collectJobsForList(database, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 || jobs[0].ID != id {
		t.Fatalf("collectJobsForList --project augur = %d jobs, want job %d", len(jobs), id)
	}
}
