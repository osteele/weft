package db

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/workdir"
)

func TestBackfillProjectRootsUsesVerifiedCachedFilesystemEvidence(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	repoRoot := filepath.Join(home, "code", "project")
	nested := filepath.Join(repoRoot, "experiments", "one")
	if err := os.MkdirAll(filepath.Join(repoRoot, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(nested, 0o755); err != nil {
		t.Fatal(err)
	}
	database := SetupTestDB(t)
	record := func(workingDir, project string) int64 {
		t.Helper()
		id, err := RecordQueued(database, "cool30", workingDir, "echo ok", project)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := database.Exec(`UPDATE jobs SET project = ?, project_root = NULL WHERE id = ?`, project, id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	matchingA := record("~/code/project/experiments/one", "project")
	matchingB := record("~/code/project/experiments/one", "project")
	mismatch := record("~/code/project/experiments/one", "logical-owner")
	missing := record("~/code/missing", "missing")
	oldResolver := projectRepoRootResolver
	resolverCalls := 0
	projectRepoRootResolver = func(dir string) string {
		resolverCalls++
		return workdir.DetectRepoRootMarkers(dir)
	}
	t.Cleanup(func() { projectRepoRootResolver = oldResolver })
	if err := backfillProjectRoots(database); err != nil {
		t.Fatalf("backfillProjectRoots: %v", err)
	}
	canonicalRoot, err := workdir.CanonicalPath(repoRoot)
	if err != nil {
		t.Fatal(err)
	}
	readRoot := func(id int64) sql.NullString {
		t.Helper()
		var root sql.NullString
		if err := database.QueryRow(`SELECT project_root FROM jobs WHERE id = ?`, id).Scan(&root); err != nil {
			t.Fatal(err)
		}
		return root
	}
	for _, id := range []int64{matchingA, matchingB} {
		if got := readRoot(id); !got.Valid || got.String != canonicalRoot {
			t.Errorf("job %d project_root = %+v, want %q", id, got, canonicalRoot)
		}
	}
	for _, id := range []int64{mismatch, missing} {
		if got := readRoot(id); got.Valid {
			t.Errorf("job %d project_root = %q, want NULL", id, got.String)
		}
	}
	if resolverCalls != 1 {
		t.Fatalf("repo-root resolver calls = %d, want 1 for one existing directory", resolverCalls)
	}
	if !projectRootRepairAttempted(t, database, missing) {
		t.Fatal("unrepairable row was not marked attempted")
	}
	if err := backfillProjectRoots(database); err != nil {
		t.Fatalf("second backfillProjectRoots: %v", err)
	}
	if resolverCalls != 1 {
		t.Fatalf("repo-root resolver calls after second repair = %d, want 1", resolverCalls)
	}
}

func TestBackfillProjectRootsDerivesTerminalRootWithoutFilesystemAccess(t *testing.T) {
	database := SetupTestDB(t)
	id, err := RecordQueued(database, "cool30", "/definitely/nonexistent/terminal/nested", "echo ok", "terminal")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET project = 'terminal' WHERE id = ?`, id); err != nil {
		t.Fatal(err)
	}
	setTestJobStatusWithEndTime(database, id, "completed", 1)
	var status string
	if err := database.QueryRow(`SELECT status FROM job_status WHERE id = ?`, id).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "completed" {
		t.Fatalf("terminal fixture status = %q, want completed", status)
	}
	var project string
	var initialRoot sql.NullString
	if err := database.QueryRow(`SELECT project, project_root FROM jobs WHERE id = ?`, id).Scan(&project, &initialRoot); err != nil {
		t.Fatal(err)
	}
	if project != "terminal" || initialRoot.Valid {
		t.Fatalf("terminal fixture project/root = %q/%+v", project, initialRoot)
	}
	oldResolver := projectRepoRootResolver
	projectRepoRootResolver = func(string) string {
		t.Fatal("terminal job reached repository resolver")
		return ""
	}
	oldCanonical := projectRootCanonicalPathResolver
	canonicalCalls := 0
	projectRootCanonicalPathResolver = func(path string) (string, error) {
		canonicalCalls++
		return path, nil
	}
	t.Cleanup(func() {
		projectRepoRootResolver = oldResolver
		projectRootCanonicalPathResolver = oldCanonical
	})
	if err := backfillProjectRoots(database); err != nil {
		t.Fatal(err)
	}
	if canonicalCalls != 0 {
		t.Fatalf("terminal working directory was accessed %d times, want 0", canonicalCalls)
	}
	var root sql.NullString
	if err := database.QueryRow(`SELECT project_root FROM jobs WHERE id = ?`, id).Scan(&root); err != nil {
		t.Fatal(err)
	}
	if !root.Valid || root.String != "/definitely/nonexistent/terminal" {
		t.Fatalf("terminal project_root = %+v, want string-derived /definitely/nonexistent/terminal", root)
	}
	if !projectRootRepairAttempted(t, database, id) {
		t.Fatal("terminal job was not marked attempted")
	}
	if _, err := database.Exec(`UPDATE jobs SET project_root = NULL WHERE id = ?`, id); err != nil {
		t.Fatal(err)
	}
	if err := backfillProjectRoots(database); err != nil {
		t.Fatal(err)
	}
	if err := database.QueryRow(`SELECT project_root FROM jobs WHERE id = ?`, id).Scan(&root); err != nil {
		t.Fatal(err)
	}
	if root.Valid {
		t.Fatalf("second terminal repair restored root %q despite attempted marker", root.String)
	}

}

func TestBackfillProjectRootsDerivesCanonicalHomeRootsForDeadAndSkippedJobs(t *testing.T) {
	database := SetupTestDB(t)
	home := filepath.Join(t.TempDir(), "home")
	t.Setenv("HOME", home)
	root := filepath.Join(home, "Documents", "project")
	var ids []int64
	for i, terminalStatus := range []string{"dead", "skipped"} {
		id, err := RecordQueued(database, "cool30", "/tmp", "echo ok", "temporary")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := database.Exec(`UPDATE jobs SET working_dir = ?, project = ?, project_root = NULL WHERE id = ?`,
			"~/Documents/project/nested", "project", id); err != nil {
			t.Fatal(err)
		}
		setTestJobStatusWithEndTime(database, id, terminalStatus, int64(i+1))
		if terminalStatus == "skipped" {
			if _, err := database.Exec(`UPDATE jobs SET requested_status = 'skipped' WHERE id = ?`, id); err != nil {
				t.Fatal(err)
			}
		}
		var gotStatus string
		if err := database.QueryRow(`SELECT status FROM job_status WHERE id = ?`, id).Scan(&gotStatus); err != nil {
			t.Fatal(err)
		}
		if gotStatus != terminalStatus {
			t.Fatalf("fixture job status = %q, want %q", gotStatus, terminalStatus)
		}
		ids = append(ids, id)
	}

	oldResolver := projectRepoRootResolver
	projectRepoRootResolver = func(string) string {
		t.Fatal("terminal job reached repository resolver")
		return ""
	}
	oldCanonical := projectRootCanonicalPathResolver
	canonicalCalls := 0
	projectRootCanonicalPathResolver = func(path string) (string, error) {
		canonicalCalls++
		return path, nil
	}
	t.Cleanup(func() {
		projectRepoRootResolver = oldResolver
		projectRootCanonicalPathResolver = oldCanonical
	})

	if err := backfillProjectRoots(database); err != nil {
		t.Fatal(err)
	}
	if canonicalCalls != 0 {
		t.Fatalf("terminal working directories were accessed %d times, want 0", canonicalCalls)
	}
	for _, id := range ids {
		var got sql.NullString
		if err := database.QueryRow(`SELECT project_root FROM jobs WHERE id = ?`, id).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if !got.Valid || got.String != root {
			t.Errorf("job %d project_root = %+v, want %q", id, got, root)
		}
		if !projectRootRepairAttempted(t, database, id) {
			t.Errorf("job %d was not marked attempted", id)
		}
	}
}

func projectRootRepairAttempted(t *testing.T, database *sql.DB, id int64) bool {
	t.Helper()
	var value int
	if err := database.QueryRow(`SELECT project_root_repair_attempted FROM jobs WHERE id = ?`, id).Scan(&value); err != nil {
		t.Fatal(err)
	}
	return value != 0
}
