package db

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// wb391Seed describes the fixture shared by the two-phase list tests.
type wb391Seed struct {
	labels     map[int64]string // id -> label
	ids        map[string]int64 // label -> id
	processed  map[int64]bool   // carries the processed tag in some stored form
	active     map[int64]bool   // job_status.status is running, starting, or paused
	tombstoned map[int64]bool
}

// seedWB391Jobs seeds jobs covering processed and unprocessed tags in JSON,
// legacy comma, alias, padded, mixed-case provider, empty, and near-miss
// forms; running/starting/paused/queued/completed/failed/dead/killed
// statuses; start times inside and outside a 7-day window; three hosts
// (including unplaced); job metadata; and tombstoned rows. Active jobs are
// interleaved with inactive ones so active-first order differs from ID order.
func seedWB391Jobs(t *testing.T, database *sql.DB) wb391Seed {
	t.Helper()
	now := time.Now().Unix()
	recent := now - 86400
	old := now - 30*86400
	exitZero := 0
	exitOne := 1
	seed := wb391Seed{
		labels:     map[int64]string{},
		ids:        map[string]int64{},
		processed:  map[int64]bool{},
		active:     map[int64]bool{},
		tombstoned: map[int64]bool{},
	}

	exec := func(query string, args ...interface{}) {
		t.Helper()
		if _, err := database.Exec(query, args...); err != nil {
			t.Fatalf("exec %q: %v", query, err)
		}
	}
	queued := func(host, label, rawTags string) int64 {
		t.Helper()
		id, err := RecordQueued(database, host, "/tmp/wb391", "echo "+label, label)
		if err != nil {
			t.Fatalf("record %q: %v", label, err)
		}
		if rawTags != "" {
			exec(`UPDATE jobs SET tags = ? WHERE id = ?`, rawTags, id)
		}
		seed.labels[id] = label
		seed.ids[label] = id
		return id
	}
	withMetadata := func(id int64) {
		t.Helper()
		meta := &JobMetadata{Dependencies: &JobDependencyMetadata{CloudNeeds: []string{fmt.Sprintf("output/wb391-%d.pt:1", id)}}}
		if err := SetJobMetadata(database, id, meta); err != nil {
			t.Fatalf("set metadata on %d: %v", id, err)
		}
	}
	running := func(id, start int64) {
		t.Helper()
		if err := UpdateQueuedToRunning(database, id); err != nil {
			t.Fatalf("mark %d running: %v", id, err)
		}
		exec(`UPDATE job_attempts SET start_time = ? WHERE job_id = ?`, start, id)
		seed.active[id] = true
	}
	withStatus := func(id int64, status string) {
		t.Helper()
		exec(`UPDATE job_attempts SET status = ? WHERE job_id = ?`, status, id)
		seed.active[id] = true
	}
	closed := func(id int64, status string, exitCode *int, at int64) {
		t.Helper()
		if err := CloseAttempt(database, id, status, exitCode, at); err != nil {
			t.Fatalf("close %d as %s: %v", id, status, err)
		}
		exec(`UPDATE job_attempts SET start_time = ?, end_time = ? WHERE job_id = ?`, at-60, at, id)
	}
	killed := func(id int64) {
		t.Helper()
		exec(`UPDATE job_attempts SET status = ?, end_time = ? WHERE job_id = ? AND end_time IS NULL`, StatusKilled, now, id)
		exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusKilled, id)
	}
	tombstone := func(id int64) {
		t.Helper()
		exec(`UPDATE jobs SET tombstoned = 1 WHERE id = ?`, id)
		seed.tombstoned[id] = true
	}

	id := queued("alpha", "running, processed JSON", `["processed"]`)
	running(id, recent)
	seed.processed[id] = true

	id = queued("alpha", "running, untagged, metadata", "")
	running(id, recent)
	withMetadata(id)

	id = queued("beta", "starting, gpu + legacy cloud alias", `["gpu","cloud"]`)
	withStatus(id, StatusStarting)

	id = queued("alpha", "paused, legacy comma processed,gpu", "processed,gpu")
	withStatus(id, StatusPaused)
	seed.processed[id] = true

	id = queued("alpha", "queued, padded rental + mixed-case provider", `[" rental ","Provider:VastAI"]`)
	withMetadata(id)

	queued("beta", "queued, near-miss processed-by-x", `["processed-by-x"]`)

	id = queued("", "queued unplaced, processed", `["processed"]`)
	seed.processed[id] = true

	queued("", "queued unplaced, gpu", `["gpu"]`)

	id = queued("alpha", "completed recent, processed gpu rental", `["processed","gpu","rental"]`)
	closed(id, StatusCompleted, &exitZero, recent)
	seed.processed[id] = true

	id = queued("alpha", "completed old, gpu", `["gpu"]`)
	closed(id, StatusCompleted, &exitZero, old)

	id = queued("beta", "completed old, processed", `["processed"]`)
	closed(id, StatusCompleted, &exitZero, old)
	seed.processed[id] = true

	id = queued("beta", "failed recent, on-prem alias", `["on-prem"]`)
	closed(id, StatusFailed, &exitOne, recent)

	id = queued("beta", "dead recent, escaped quote before processed", `["x\"processed"]`)
	closed(id, StatusDead, nil, recent)

	id = queued("alpha", "killed, gpu rental", `["gpu","rental"]`)
	killed(id)

	id = queued("alpha", "tombstoned completed, untagged", "")
	closed(id, StatusCompleted, &exitZero, recent)
	tombstone(id)

	id = queued("beta", "tombstoned running, gpu", `["gpu"]`)
	running(id, recent)
	tombstone(id)

	id = queued("alpha", "running old start, gpu", `["gpu"]`)
	running(id, old)

	queued("alpha", "queued, runpod provider", `["provider:runpod"]`)

	id = queued("beta", "completed recent, empty JSON tags", `[]`)
	closed(id, StatusCompleted, &exitZero, recent)

	id = queued("alpha", "queued, empty-string tags", "")
	exec(`UPDATE jobs SET tags = '' WHERE id = ?`, id)

	id = queued("beta", "running, legacy bare processed", "processed")
	running(id, recent)
	seed.processed[id] = true

	for i := range 8 {
		queued("alpha", fmt.Sprintf("queued filler %d", i), "")
	}

	return seed
}

// referenceListJobsWithMaxAge is listJobsWithMaxAge as it was before wb391:
// load every candidate row fully, then filter by tags in Go, then limit.
func referenceListJobsWithMaxAge(db *sql.DB, status, host string, limit, maxAgeDays int, tags []string, processedFilter string, excludeTerminalHistory bool) ([]*Job, error) {
	query := fmt.Sprintf(`SELECT %s FROM job_status WHERE tombstoned = 0`, qualifiedJobSelectColumns("job_status"))
	args := []interface{}{}

	if status != "" {
		query += ` AND status = ?`
		args = append(args, status)
	}
	if excludeTerminalHistory {
		query += ` AND COALESCE(status, '') NOT IN (?, ?, ?, ?, ?, ?)`
		args = append(args, StatusCompleted, StatusFailed, StatusDead, StatusKilled, StatusCanceled, StatusSkipped)
	}
	if host != "" {
		query += ` AND host = ?`
		args = append(args, host)
	}
	if maxAgeDays > 0 {
		cutoff := time.Now().AddDate(0, 0, -maxAgeDays).Unix()
		query += ` AND (start_time > ? OR start_time IS NULL OR start_time = 0)`
		args = append(args, cutoff)
	}

	query += ` ORDER BY CASE WHEN status IN ('running', 'starting', 'paused') THEN 0 ELSE 1 END, id DESC`
	applyLimit := limit > 0 && len(normalizeTags(tags)) == 0 && processedFilter == ""
	if applyLimit {
		query += ` LIMIT ?`
		args = append(args, limit)
	}

	jobs, err := queryJobs(context.Background(), db, query, args...)
	if err != nil {
		return nil, err
	}
	jobs = FilterJobsByTags(jobs, tags, processedFilter)
	if limit > 0 && len(jobs) > limit {
		jobs = jobs[:limit]
	}
	return jobs, nil
}

// referenceListJobsWithMaxAgeForHosts is ListJobsWithMaxAgeForHosts as it was
// before wb391.
func referenceListJobsWithMaxAgeForHosts(db *sql.DB, status string, hosts []string, limit, maxAgeDays int, tags []string, processedFilter string) ([]*Job, error) {
	if len(hosts) == 0 {
		return referenceListJobsWithMaxAge(db, status, "", limit, maxAgeDays, tags, processedFilter, false)
	}

	query := fmt.Sprintf(`SELECT %s FROM job_status WHERE tombstoned = 0`, qualifiedJobSelectColumns("job_status"))
	args := []interface{}{}

	if status != "" {
		query += ` AND status = ?`
		args = append(args, status)
	}
	placeholders := make([]string, 0, len(hosts))
	for _, host := range hosts {
		placeholders = append(placeholders, "?")
		args = append(args, host)
	}
	query += fmt.Sprintf(` AND (host IN (%s) OR host = '' OR launch_id IS NOT NULL)`, strings.Join(placeholders, ", "))
	if maxAgeDays > 0 {
		cutoff := time.Now().AddDate(0, 0, -maxAgeDays).Unix()
		query += ` AND (start_time > ? OR start_time IS NULL OR start_time = 0)`
		args = append(args, cutoff)
	}

	query += ` ORDER BY CASE WHEN status IN ('running', 'starting', 'paused') THEN 0 ELSE 1 END, id DESC`
	applyLimit := limit > 0 && len(normalizeTags(tags)) == 0 && processedFilter == ""
	if applyLimit {
		query += ` LIMIT ?`
		args = append(args, limit)
	}

	jobs, err := queryJobs(context.Background(), db, query, args...)
	if err != nil {
		return nil, err
	}
	jobs = FilterJobsByTags(jobs, tags, processedFilter)
	if limit > 0 && len(jobs) > limit {
		jobs = jobs[:limit]
	}
	return jobs, nil
}

// referenceListJobsByStatuses is ListJobsByStatuses as it was before wb391.
func referenceListJobsByStatuses(db *sql.DB, statuses []string, host, project string, limit int, tags []string, processedFilter string) ([]*Job, error) {
	query := fmt.Sprintf(`SELECT %s FROM job_status WHERE tombstoned = 0`, qualifiedJobSelectColumns("job_status"))
	args := make([]interface{}, 0, len(statuses)+4)

	if len(statuses) > 0 {
		placeholders := make([]string, 0, len(statuses))
		for _, status := range statuses {
			trimmed := strings.TrimSpace(status)
			if trimmed == "" {
				continue
			}
			placeholders = append(placeholders, "?")
			args = append(args, trimmed)
		}
		if len(placeholders) > 0 {
			query += ` AND status IN (` + strings.Join(placeholders, ", ") + `)`
		}
	}
	if host != "" {
		query += ` AND host = ?`
		args = append(args, host)
	}
	if project != "" {
		query += ` AND project = ?`
		args = append(args, project)
	}

	query += ` ORDER BY CASE WHEN status IN ('running', 'starting', 'paused') THEN 0 ELSE 1 END, id DESC`
	applyLimit := limit > 0 && len(normalizeTags(tags)) == 0 && processedFilter == ""
	if applyLimit {
		query += ` LIMIT ?`
		args = append(args, limit)
	}

	jobs, err := queryJobs(context.Background(), db, query, args...)
	if err != nil {
		return nil, err
	}
	jobs = FilterJobsByTags(jobs, tags, processedFilter)
	if limit > 0 && len(jobs) > limit {
		jobs = jobs[:limit]
	}
	return jobs, nil
}

// referenceListUnprocessedJobs is ListUnprocessedJobs as it was before wb391.
func referenceListUnprocessedJobs(db *sql.DB) ([]*Job, error) {
	query := fmt.Sprintf(`SELECT %s FROM job_status
		WHERE tombstoned = 0 AND status != ?
		ORDER BY CASE WHEN status IN ('running', 'starting', 'paused') THEN 0 ELSE 1 END, id DESC`, jobSelectColumns)
	jobs, err := queryJobs(context.Background(), db, query, StatusDraft)
	if err != nil {
		return nil, err
	}
	return FilterJobsByTags(jobs, nil, "unprocessed"), nil
}

// wb391TagSets covers no filter, canonical and alias tags, multiple required
// tags, a case-folded provider tag, and a whitespace-only filter that
// normalizes to empty (the single-query path).
var wb391TagSets = [][]string{
	nil,
	{"rental"},
	{"cloud"},
	{"gpu", "rental"},
	{"provider:vastai"},
	{" "},
}

var wb391ProcessedFilters = []string{"", "processed", "unprocessed", "all"}

// wb391Limits must start with 0: wb391Compare uses it as the unlimited count.
var wb391Limits = []int{0, 1, 3, 1000}

func wb391Describe(jobs []*Job, labels map[int64]string) string {
	if jobs == nil {
		return " (nil slice)"
	}
	if len(jobs) == 0 {
		return " (empty slice)"
	}
	var b strings.Builder
	for _, job := range jobs {
		fmt.Fprintf(&b, "\n  %d %s %s", job.ID, job.Status, labels[job.ID])
	}
	return b.String()
}

// wb391Coverage proves the comparison tables exercised real results: rows
// returned and limits that actually truncated a larger match set.
type wb391Coverage struct {
	nonEmpty  int
	truncated int
}

func (c *wb391Coverage) require(t *testing.T) {
	t.Helper()
	if c.nonEmpty == 0 {
		t.Fatal("no comparison returned any job; the fixture does not exercise the filters")
	}
	if c.truncated == 0 {
		t.Fatal("no comparison truncated a larger match set; limit semantics were not exercised")
	}
}

// wb391Compare runs reference and new implementations for every limit in
// wb391Limits and requires deep-equal results: same jobs, same order, same
// hydrated fields, and the same nil-versus-empty slice.
func wb391Compare(t *testing.T, name string, labels map[int64]string, coverage *wb391Coverage, reference, actual func(limit int) ([]*Job, error)) {
	t.Helper()
	unlimited := 0
	for _, limit := range wb391Limits {
		caseName := fmt.Sprintf("%s limit=%d", name, limit)
		want, err := reference(limit)
		if err != nil {
			t.Fatalf("%s: reference: %v", caseName, err)
		}
		got, err := actual(limit)
		if err != nil {
			t.Fatalf("%s: %v", caseName, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: result differs from the load-all reference\ngot:%s\nwant:%s",
				caseName, wb391Describe(got, labels), wb391Describe(want, labels))
		}
		if limit == 0 {
			unlimited = len(want)
		}
		if len(want) > 0 {
			coverage.nonEmpty++
		}
		if limit > 0 && unlimited > limit {
			coverage.truncated++
		}
	}
}

func TestListJobsWithMaxAgeMatchesLoadAllReference(t *testing.T) {
	database := SetupTestDB(t)
	seed := seedWB391Jobs(t, database)
	var coverage wb391Coverage

	for _, excludeTerminal := range []bool{false, true} {
		for _, status := range []string{"", StatusRunning, StatusCompleted} {
			for _, host := range []string{"", "alpha"} {
				for _, maxAgeDays := range []int{0, 7} {
					for _, tags := range wb391TagSets {
						for _, processedFilter := range wb391ProcessedFilters {
							name := fmt.Sprintf("exclude=%v status=%q host=%q maxAge=%d tags=%q processed=%q",
								excludeTerminal, status, host, maxAgeDays, tags, processedFilter)
							reference := func(limit int) ([]*Job, error) {
								return referenceListJobsWithMaxAge(database, status, host, limit, maxAgeDays, tags, processedFilter, excludeTerminal)
							}
							actual := func(limit int) ([]*Job, error) {
								if excludeTerminal {
									return ListActiveJobCandidatesWithMaxAge(database, status, host, limit, maxAgeDays, tags, processedFilter)
								}
								return ListJobsWithMaxAge(database, status, host, limit, maxAgeDays, tags, processedFilter)
							}
							wb391Compare(t, name, seed.labels, &coverage, reference, actual)
						}
					}
				}
			}
		}
	}
	coverage.require(t)
}

func TestListJobsWithMaxAgeForHostsMatchesLoadAllReference(t *testing.T) {
	database := SetupTestDB(t)
	seed := seedWB391Jobs(t, database)
	var coverage wb391Coverage

	for _, hosts := range [][]string{nil, {"alpha"}, {"beta", "alpha"}, {"nowhere"}} {
		for _, status := range []string{"", StatusRunning} {
			for _, maxAgeDays := range []int{0, 7} {
				for _, tags := range wb391TagSets {
					for _, processedFilter := range wb391ProcessedFilters {
						name := fmt.Sprintf("hosts=%q status=%q maxAge=%d tags=%q processed=%q",
							hosts, status, maxAgeDays, tags, processedFilter)
						reference := func(limit int) ([]*Job, error) {
							return referenceListJobsWithMaxAgeForHosts(database, status, hosts, limit, maxAgeDays, tags, processedFilter)
						}
						actual := func(limit int) ([]*Job, error) {
							return ListJobsWithMaxAgeForHosts(database, status, hosts, limit, maxAgeDays, tags, processedFilter)
						}
						wb391Compare(t, name, seed.labels, &coverage, reference, actual)
					}
				}
			}
		}
	}
	coverage.require(t)
}

func TestListJobsByStatusesMatchesLoadAllReference(t *testing.T) {
	database := SetupTestDB(t)
	seed := seedWB391Jobs(t, database)
	var coverage wb391Coverage

	statusSets := [][]string{nil, {StatusRunning, StatusQueued}, {" " + StatusCompleted + " ", ""}}
	for _, statuses := range statusSets {
		for _, host := range []string{"", "beta"} {
			for _, project := range []string{"", "wb391-no-such-project"} {
				for _, tags := range wb391TagSets {
					for _, processedFilter := range wb391ProcessedFilters {
						name := fmt.Sprintf("statuses=%q host=%q project=%q tags=%q processed=%q",
							statuses, host, project, tags, processedFilter)
						reference := func(limit int) ([]*Job, error) {
							return referenceListJobsByStatuses(database, statuses, host, project, limit, tags, processedFilter)
						}
						actual := func(limit int) ([]*Job, error) {
							return ListJobsByStatuses(database, statuses, host, project, limit, tags, processedFilter)
						}
						wb391Compare(t, name, seed.labels, &coverage, reference, actual)
					}
				}
			}
		}
	}
	coverage.require(t)
}

func TestListUnprocessedJobsMatchesLoadAllReference(t *testing.T) {
	database := SetupTestDB(t)
	seed := seedWB391Jobs(t, database)

	want, err := referenceListUnprocessedJobs(database)
	if err != nil {
		t.Fatalf("reference: %v", err)
	}
	got, err := ListUnprocessedJobs(database)
	if err != nil {
		t.Fatalf("ListUnprocessedJobs: %v", err)
	}
	if len(want) == 0 {
		t.Fatal("reference returned no jobs; the fixture does not exercise the filter")
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("result differs from the load-all reference\ngot:%s\nwant:%s",
			wb391Describe(got, seed.labels), wb391Describe(want, seed.labels))
	}
}

// TestListJobsUnprocessedPollerAnchoredToSeed pins the poller's query
// (--unprocessed --all --limit 0, no status or host) to the seeding itself,
// so reference and implementation cannot agree on a wrong answer.
func TestListJobsUnprocessedPollerAnchoredToSeed(t *testing.T) {
	database := SetupTestDB(t)
	seed := seedWB391Jobs(t, database)

	var want []int64
	for id := range seed.labels {
		if !seed.tombstoned[id] && !seed.processed[id] {
			want = append(want, id)
		}
	}
	slices.SortFunc(want, func(a, b int64) int {
		if seed.active[a] != seed.active[b] {
			if seed.active[a] {
				return -1
			}
			return 1
		}
		switch {
		case a > b:
			return -1
		case a < b:
			return 1
		default:
			return 0
		}
	})

	jobs, err := ListJobsWithMaxAge(database, "", "", 0, 0, nil, "unprocessed")
	if err != nil {
		t.Fatalf("ListJobsWithMaxAge: %v", err)
	}
	got := make([]int64, 0, len(jobs))
	for _, job := range jobs {
		got = append(got, job.ID)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("unprocessed poller result differs from the seeding\ngot:  %v\nwant: %v\njobs:%s", got, want, wb391Describe(jobs, seed.labels))
	}
	if !seed.active[got[0]] {
		t.Fatalf("first job %d (%s) is not active; active-first order not exercised", got[0], seed.labels[got[0]])
	}
	metadataID := seed.ids["running, untagged, metadata"]
	for _, job := range jobs {
		if job.ID != metadataID {
			continue
		}
		if job.Metadata == nil || job.Metadata.Dependencies == nil || len(job.Metadata.Dependencies.CloudNeeds) != 1 {
			t.Fatalf("job %d was not fully hydrated: metadata %+v", job.ID, job.Metadata)
		}
	}
}

// TestListJobsNarrowPhaseDoesNotHydrateNonMatchingRows observes which rows get
// a full-row scan. populateJob, and so decodeJobMetadata, runs only after a
// successful full-row Scan. A non-STRICT INTEGER column holding text makes that
// Scan fail, so any full-row scan of the marked row surfaces as an error.
func TestListJobsNarrowPhaseDoesNotHydrateNonMatchingRows(t *testing.T) {
	database := SetupTestDB(t)
	seed := seedWB391Jobs(t, database)

	wantUnprocessed, err := referenceListJobsWithMaxAge(database, "", "", 0, 0, nil, "unprocessed", false)
	if err != nil {
		t.Fatalf("reference unprocessed: %v", err)
	}
	wantFirstProcessed, err := referenceListJobsWithMaxAge(database, "", "", 1, 0, nil, "processed", false)
	if err != nil {
		t.Fatalf("reference first processed: %v", err)
	}
	marked := seed.ids["completed old, processed"]
	if len(wantFirstProcessed) != 1 || wantFirstProcessed[0].ID == marked {
		t.Fatalf("fixture must order another processed job before the marked one, got:%s", wb391Describe(wantFirstProcessed, seed.labels))
	}

	if _, err := database.Exec(`UPDATE jobs SET cpu_allotment = 'not-an-integer' WHERE id = ?`, marked); err != nil {
		t.Fatalf("mark row: %v", err)
	}
	if _, err := referenceListJobsWithMaxAge(database, "", "", 0, 0, nil, "unprocessed", false); err == nil {
		t.Fatal("the load-all reference scanned the marked row without error; the probe cannot observe full-row scans")
	}

	got, err := ListJobsWithMaxAge(database, "", "", 0, 0, nil, "unprocessed")
	if err != nil {
		t.Fatalf("unprocessed listing fully scanned the non-matching marked row: %v", err)
	}
	if !reflect.DeepEqual(got, wantUnprocessed) {
		t.Fatalf("unprocessed result changed\ngot:%s\nwant:%s", wb391Describe(got, seed.labels), wb391Describe(wantUnprocessed, seed.labels))
	}

	gotFirst, err := ListJobsWithMaxAge(database, "", "", 1, 0, nil, "processed")
	if err != nil {
		t.Fatalf("processed listing with limit 1 hydrated beyond the first match: %v", err)
	}
	if !reflect.DeepEqual(gotFirst, wantFirstProcessed) {
		t.Fatalf("first processed job changed\ngot:%s\nwant:%s", wb391Describe(gotFirst, seed.labels), wb391Describe(wantFirstProcessed, seed.labels))
	}

	if _, err := ListJobsWithMaxAge(database, "", "", 0, 0, nil, "processed"); err == nil {
		t.Fatal("processed listing returned without fully scanning the matching marked row")
	}
}

func TestHydrateJobStatusRowsBatchingMatchesSingleQuery(t *testing.T) {
	database := SetupTestDB(t)
	seed := seedWB391Jobs(t, database)
	ctx := context.Background()

	conditions := ` AND (start_time > ? OR start_time IS NULL OR start_time = 0)`
	args := []interface{}{time.Now().AddDate(0, 0, -7).Unix()}
	want, err := queryJobs(ctx, database, fmt.Sprintf(`SELECT %s FROM job_status WHERE tombstoned = 0`, qualifiedJobSelectColumns("job_status"))+conditions+jobListActiveFirstOrder, args...)
	if err != nil {
		t.Fatalf("single query: %v", err)
	}

	// "all" passes every row, so the first phase returns every candidate.
	ids, err := matchingJobIDsByTags(ctx, database, conditions, args, 0, nil, "all")
	if err != nil {
		t.Fatalf("matchingJobIDsByTags: %v", err)
	}
	if len(ids) != len(want) {
		t.Fatalf("first phase returned %d ids, single query %d rows", len(ids), len(want))
	}
	if len(ids) <= 7 {
		t.Fatalf("fixture has %d candidates; batch sizes below would not split it", len(ids))
	}
	// IDs that no longer satisfy the conditions are dropped by hydration.
	ids = append(ids, seed.ids["tombstoned completed, untagged"], seed.ids["completed old, gpu"], 1<<40)

	for _, batchSize := range []int{1, 2, 3, 7, jobListHydrateBatchSize} {
		got, err := hydrateJobStatusRows(ctx, database, conditions, args, ids, batchSize)
		if err != nil {
			t.Fatalf("batch size %d: %v", batchSize, err)
		}
		sortJobsActiveFirst(got)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("batch size %d differs from the single query\ngot:%s\nwant:%s",
				batchSize, wb391Describe(got, seed.labels), wb391Describe(want, seed.labels))
		}
	}
	if _, err := hydrateJobStatusRows(ctx, database, conditions, args, ids, 0); err == nil {
		t.Fatal("batch size 0 was accepted")
	}
}

func TestJobIDBatchSizeRespectsSQLiteVariableLimit(t *testing.T) {
	for _, tc := range []struct {
		boundArgs int
		want      int
	}{
		{0, 500},
		{9, 500},
		{499, 500},
		{500, 499},
		{992, 7},
		{998, 1},
		{999, 1},
		{5000, 1},
	} {
		got := jobIDBatchSize(tc.boundArgs)
		if got != tc.want {
			t.Errorf("jobIDBatchSize(%d) = %d, want %d", tc.boundArgs, got, tc.want)
		}
		if tc.boundArgs < sqliteDefaultMaxVariables && tc.boundArgs+got > sqliteDefaultMaxVariables {
			t.Errorf("jobIDBatchSize(%d) = %d exceeds %d variables", tc.boundArgs, got, sqliteDefaultMaxVariables)
		}
	}
}

// TestListJobsWithMaxAgeForHostsManyHostsSplitsHydration drives the public
// entry point with enough bound host arguments that hydration must split the
// matches into several batches.
func TestListJobsWithMaxAgeForHostsManyHostsSplitsHydration(t *testing.T) {
	database := SetupTestDB(t)
	seed := seedWB391Jobs(t, database)

	hosts := make([]string, 0, 991)
	for i := range 990 {
		hosts = append(hosts, fmt.Sprintf("wb391-absent-%d", i))
	}
	hosts = append(hosts, "alpha")
	// Bound arguments: every host plus the age cutoff.
	batchSize := jobIDBatchSize(len(hosts) + 1)

	for _, limit := range wb391Limits {
		want, err := referenceListJobsWithMaxAgeForHosts(database, "", hosts, limit, 7, nil, "unprocessed")
		if err != nil {
			t.Fatalf("limit %d: reference: %v", limit, err)
		}
		if limit == 0 && len(want) <= batchSize {
			t.Fatalf("only %d matches for batch size %d; hydration would not split", len(want), batchSize)
		}
		got, err := ListJobsWithMaxAgeForHosts(database, "", hosts, limit, 7, nil, "unprocessed")
		if err != nil {
			t.Fatalf("limit %d: %v", limit, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("limit %d: result differs from the load-all reference\ngot:%s\nwant:%s",
				limit, wb391Describe(got, seed.labels), wb391Describe(want, seed.labels))
		}
	}
}

func TestJobMatchesTagFilterMatchesHasTag(t *testing.T) {
	for _, tc := range []struct {
		name            string
		tags            []string
		filterTags      []string
		processedFilter string
		want            bool
	}{
		{"unprocessed keeps untagged", nil, nil, "unprocessed", true},
		{"unprocessed drops padded processed", []string{" processed "}, nil, "unprocessed", false},
		{"processed keeps processed", []string{"processed"}, nil, "processed", true},
		{"processed drops near-miss", []string{"processed-by-x"}, nil, "processed", false},
		{"alias matches canonical", []string{"cloud"}, []string{"rental"}, "", true},
		{"provider case-folds", []string{"Provider:VastAI"}, []string{"provider:vastai"}, "", true},
		{"every tag required", []string{"gpu"}, []string{"gpu", "rental"}, "", false},
		{"unknown filter passes", []string{"gpu"}, nil, "all", true},
	} {
		job := &Job{Tags: tc.tags}
		got := jobMatchesTagFilter(job, normalizeTags(tc.filterTags), tc.processedFilter)
		if got != tc.want {
			t.Errorf("%s: jobMatchesTagFilter = %v, want %v", tc.name, got, tc.want)
		}
		filtered := FilterJobsByTags([]*Job{job}, tc.filterTags, tc.processedFilter)
		if (len(filtered) == 1) != tc.want {
			t.Errorf("%s: FilterJobsByTags kept %d jobs, want match=%v", tc.name, len(filtered), tc.want)
		}
	}
}
