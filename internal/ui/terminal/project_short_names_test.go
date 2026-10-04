package terminal

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
)

func shortNameTestJob(project, root string) *db.Job {
	return &db.Job{ID: 1, Project: project, ProjectRoot: root}
}

func TestProjectShortNamerUserBeatsProject(t *testing.T) {
	n := newProjectShortNamer(
		map[string]string{"llm-performance-models": "user-short"},
		func(string) string { return "proj-short" },
	)
	job := shortNameTestJob("llm-performance-models", "/tmp/augur")
	if got := n.Name(job); got != "user-short" {
		t.Fatalf("Name() = %q, want user-short", got)
	}
}

func TestProjectShortNamerProjectBeatsRealName(t *testing.T) {
	n := newProjectShortNamer(nil, func(string) string { return "augur" })
	job := shortNameTestJob("llm-performance-models", "/tmp/augur")
	if got := n.Name(job); got != "augur" {
		t.Fatalf("Name() = %q, want augur", got)
	}
}

func TestProjectShortNamerUnknownProjectYieldsRealName(t *testing.T) {
	n := newProjectShortNamer(nil, func(string) string { return "" })
	job := shortNameTestJob("contour-pareto", "/tmp/contour")
	if got := n.Name(job); got != "contour-pareto" {
		t.Fatalf("Name() = %q, want contour-pareto", got)
	}
}

func TestProjectShortNamerEmptyRootYieldsRealName(t *testing.T) {
	loads := 0
	n := newProjectShortNamer(nil, func(string) string { loads++; return "augur" })
	job := shortNameTestJob("llm-performance-models", "")
	if got := n.Name(job); got != "llm-performance-models" {
		t.Fatalf("Name() = %q, want llm-performance-models", got)
	}
	if loads != 0 {
		t.Fatalf("load called %d times for empty root, want 0", loads)
	}
}

func TestProjectShortNamerCachesPerRoot(t *testing.T) {
	loads := 0
	n := newProjectShortNamer(nil, func(string) string { loads++; return "augur" })
	job := shortNameTestJob("llm-performance-models", "/tmp/augur")

	if got := n.Name(job); got != "augur" {
		t.Fatalf("first Name() = %q, want augur", got)
	}
	if got := n.Name(job); got != "augur" {
		t.Fatalf("second Name() = %q, want augur", got)
	}
	if loads != 1 {
		t.Fatalf("load called %d times, want 1 (cached)", loads)
	}
}

func TestProjectShortNamerPrewarm(t *testing.T) {
	loads := 0
	n := newProjectShortNamer(nil, func(string) string { loads++; return "augur" })
	jobs := []*db.Job{
		shortNameTestJob("a", "/tmp/a"),
		shortNameTestJob("b", "/tmp/a"),
		shortNameTestJob("c", "/tmp/c"),
	}
	n.Prewarm(jobs)
	if loads != 2 {
		t.Fatalf("load called %d times, want 2 (one per distinct root)", loads)
	}
}

func TestProjectShortNamerMalformedProjectConfig(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".weft.toml"), []byte("[project\nshort_name = "), 0644); err != nil {
		t.Fatal(err)
	}
	n := NewProjectShortNamer(nil)
	job := shortNameTestJob("llm-performance-models", dir)
	if got := n.Name(job); got != "llm-performance-models" {
		t.Fatalf("Name() = %q, want real name for malformed config", got)
	}
}

func TestProjectShortNamerReadsProjectShortName(t *testing.T) {
	dir := t.TempDir()
	content := "[project]\nshort_name = \"augur\"\n"
	if err := os.WriteFile(filepath.Join(dir, ".weft.toml"), []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	n := NewProjectShortNamer(nil)
	job := shortNameTestJob("llm-performance-models", dir)
	if got := n.Name(job); got != "augur" {
		t.Fatalf("Name() = %q, want augur", got)
	}
}

func TestFilterJobsByProjectDisplayMatchesShortAndReal(t *testing.T) {
	prev := currentProjectShortNamer.Load()
	t.Cleanup(func() { SetProjectShortNamer(prev) })
	SetProjectShortNamer(newProjectShortNamer(
		map[string]string{"llm-performance-models": "augur"},
		func(string) string { return "" },
	))

	jobs := []*db.Job{
		shortNameTestJob("llm-performance-models", ""),
		shortNameTestJob("contour-pareto", ""),
	}

	if got := FilterJobsByProjectDisplay(jobs, "augur"); len(got) != 1 || got[0].Project != "llm-performance-models" {
		t.Fatalf("filter by short name = %v, want the llm-performance-models job", got)
	}
	if got := FilterJobsByProjectDisplay(jobs, "llm-performance-models"); len(got) != 1 {
		t.Fatalf("filter by real name = %d jobs, want 1", len(got))
	}
	if got := FilterJobsByProjectDisplay(jobs, "contour-pareto"); len(got) != 1 {
		t.Fatalf("filter by other real name = %d jobs, want 1", len(got))
	}
	if got := FilterJobsByProjectDisplay(jobs, "nope"); len(got) != 0 {
		t.Fatalf("filter by unknown name = %d jobs, want 0", len(got))
	}
	if got := FilterJobsByProjectDisplay(jobs, ""); len(got) != 2 {
		t.Fatalf("empty filter = %d jobs, want all 2", len(got))
	}
}

func TestInstallProjectShortNames(t *testing.T) {
	prev := currentProjectShortNamer.Load()
	t.Cleanup(func() { SetProjectShortNamer(prev) })

	cfg := &config.Config{ProjectShortNames: map[string]string{"llm-performance-models": "augur"}}
	InstallProjectShortNames(cfg, nil)
	if got := DisplayProjectName(shortNameTestJob("llm-performance-models", "")); got != "augur" {
		t.Fatalf("DisplayProjectName() = %q, want augur", got)
	}
	InstallProjectShortNames(nil, nil)
	if got := DisplayProjectName(shortNameTestJob("llm-performance-models", "")); got != "llm-performance-models" {
		t.Fatalf("DisplayProjectName() after nil install = %q, want real name", got)
	}
}

func setTestShortNamer(t *testing.T, userNames map[string]string) {
	t.Helper()
	prev := currentProjectShortNamer.Load()
	t.Cleanup(func() { SetProjectShortNamer(prev) })
	SetProjectShortNamer(newProjectShortNamer(userNames, nil))
}

func TestGroupedStatusRowsUseDisplayShortName(t *testing.T) {
	setTestShortNamer(t, map[string]string{"llm-performance-models": "augur"})

	jobs := []*db.Job{
		{ID: 42, Status: db.StatusCompleted, Project: "llm-performance-models", Description: "eval sweep"},
		{ID: 43, Status: db.StatusCompleted, Project: "contour-pareto", Description: "pareto sweep"},
	}
	out := stripANSI(renderJobListGroupedStatusPlainAt(jobs, 0, nil, nil, nil, nil, nil, time.Now()))

	if !strings.Contains(out, "augur") {
		t.Fatalf("grouped output missing short name:\n%s", out)
	}
	if strings.Contains(out, "llm-performance-models") {
		t.Fatalf("grouped output should not contain the long project name:\n%s", out)
	}
	// The uniform project column width is computed from the displayed short
	// names (5 and 14 cells), not the 21-cell real name.
	if got := computeProjectColumnWidth(jobs, 0); got != len("contour-pareto") {
		t.Fatalf("computeProjectColumnWidth() = %d, want %d (widest displayed name)", got, len("contour-pareto"))
	}
}

func TestFlatListUsesDisplayShortName(t *testing.T) {
	setTestShortNamer(t, map[string]string{"llm-performance-models": "augur"})

	jobs := []*db.Job{
		{ID: 42, Status: db.StatusRunning, Project: "llm-performance-models", StartTime: 1_700_000_000, Description: "train"},
	}
	out := renderJobListPlain(jobs, 120)
	if !strings.Contains(out, "augur") {
		t.Fatalf("flat list missing short name:\n%s", out)
	}
	if strings.Contains(out, "llm-performance-models") {
		t.Fatalf("flat list should not contain the long project name:\n%s", out)
	}
}

func TestProjectGroupLabelUsesDisplayShortName(t *testing.T) {
	setTestShortNamer(t, map[string]string{"llm-performance-models": "augur"})
	job := shortNameTestJob("llm-performance-models", "")
	if got := projectGroupLabel(job); got != "augur" {
		t.Fatalf("projectGroupLabel() = %q, want augur", got)
	}
}

// A job with no project and no working directory labels as "—"; grouping
// must call that "(no project)", not a project named "—".
func TestProjectGroupLabelNoProjectNoDirectory(t *testing.T) {
	setTestShortNamer(t, nil)
	if got := projectGroupLabel(&db.Job{ID: 1}); got != "(no project)" {
		t.Fatalf("projectGroupLabel() = %q, want (no project)", got)
	}
}

// The list accepts a --project filter by short name, then hands the same
// value to launch and instance-watch scoping; those must match it too.
func TestLaunchAndWatchScopingMatchShortName(t *testing.T) {
	setTestShortNamer(t, map[string]string{"llm-performance-models": "augur"})
	jobs := []*db.Job{shortNameTestJob("llm-performance-models", ""), shortNameTestJob("other", "")}
	for name, got := range map[string][]*db.Job{
		"launch scope":   filterLaunchJobsForScope(jobs, "augur"),
		"instance watch": filterInstanceModeUnplacedJobs(jobs, "augur"),
	} {
		if len(got) != 1 || got[0].Project != "llm-performance-models" {
			t.Fatalf("%s with short name = %v, want the one llm-performance-models job", name, got)
		}
	}
	if got := filterLaunchJobsForScope(jobs, "llm-performance-models"); len(got) != 1 {
		t.Fatalf("launch scope with real name = %d jobs, want 1", len(got))
	}
}

func TestMachineProjectColumnKeepsRealName(t *testing.T) {
	setTestShortNamer(t, map[string]string{"llm-performance-models": "augur"})

	// JSON/TSV columns resolve through resolveColumns, not the table layout;
	// the project column must keep the real name there.
	cols, err := resolveColumns(nil, defaultJSONColumnKeys)
	if err != nil {
		t.Fatalf("resolveColumns: %v", err)
	}
	for _, col := range cols {
		if col.key != "project" {
			continue
		}
		if got := col.value(shortNameTestJob("llm-performance-models", "")); got != "llm-performance-models" {
			t.Fatalf("JSON project column = %q, want real name", got)
		}
		return
	}
	t.Fatalf("project column not found in default JSON columns")
}

// Project watch groups jobs under their display label; a filter naming the
// real project must still find the group.
func TestFilterProjectGroupsMatchesRealNameUnderShortLabel(t *testing.T) {
	setTestShortNamer(t, map[string]string{"llm-performance-models": "augur"})
	job := shortNameTestJob("llm-performance-models", "")
	groups := []projectGroup{{Label: projectGroupLabel(job), Jobs: []*db.Job{job}}, {Label: "other"}}
	for _, filter := range []string{"augur", "llm-performance-models"} {
		if got := filterProjectGroups(groups, filter); len(got) != 1 || got[0].Label != "augur" {
			t.Fatalf("filterProjectGroups(%q) = %v, want the augur group", filter, got)
		}
	}
}

// Instance-watch scoping loads unplaced jobs itself; it must load their
// project roots so a project-config short name matches.
func TestInstanceWatchUnplacedJobsMatchProjectConfigShortName(t *testing.T) {
	database := db.SetupTestDB(t)
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, ".weft.toml"), []byte("[project]\nshort_name = \"augur\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	id, err := db.RecordQueued(database, "", root, "python train.py", "unplaced")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET project = 'llm-performance-models', project_root = ? WHERE id = ?`, root, id); err != nil {
		t.Fatal(err)
	}
	setTestShortNamer(t, nil)
	SetProjectShortNamer(NewProjectShortNamer(nil))

	jobs, err := listUnplacedJobsWithRoots(database)
	if err != nil {
		t.Fatal(err)
	}
	if got := filterInstanceModeUnplacedJobs(jobs, "augur"); len(got) != 1 || got[0].ID != id {
		t.Fatalf("instance-watch scope augur = %v, want job %d", got, id)
	}
}
