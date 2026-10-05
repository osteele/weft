package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

func setupPruneTestDB(t *testing.T) *sql.DB {
	t.Helper()
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	return db.SetupTestDB(t)
}

func prunePlanForTest(t *testing.T, database *sql.DB, scope string, outputs, includeArtifacts bool, filter pruneTimeFilter) localPrunePlan {
	t.Helper()
	jobs, err := db.ListJobsByStatuses(database, nil, "", "", 0, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	planner := localPrunePlanner{
		database: database, jobs: jobs, scopes: []string{scope},
		includeOutputs: outputs, includeArtifacts: includeArtifacts,
		filter: filter, now: time.Now(),
	}
	plan, err := planner.plan(context.Background(), scope)
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

func TestParsePruneTimeFilter_MutuallyExclusive(t *testing.T) {
	_, err := parsePruneTimeFilter("7d", "2026-01-01", time.Now())
	if err == nil {
		t.Fatal("expected error when both --older-than and --since are set")
	}
}

func TestParseOlderThanDuration(t *testing.T) {
	d, err := parseOlderThanDuration("7")
	if err != nil {
		t.Fatalf("parse older-than integer days: %v", err)
	}
	if d != 7*24*time.Hour {
		t.Fatalf("duration = %s, want %s", d, 7*24*time.Hour)
	}

	d, err = parseOlderThanDuration("36h")
	if err != nil {
		t.Fatalf("parse older-than duration: %v", err)
	}
	if d != 36*time.Hour {
		t.Fatalf("duration = %s, want %s", d, 36*time.Hour)
	}
}

func TestBuildLocalPrunePlan_SelectsOnlyRestorableFiles(t *testing.T) {
	database := setupPruneTestDB(t)
	scopeRoot := t.TempDir()

	outputDir := filepath.Join(scopeRoot, "output")
	dataDir := filepath.Join(scopeRoot, "data")
	if err := os.MkdirAll(outputDir, 0o755); err != nil {
		t.Fatalf("mkdir output: %v", err)
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		t.Fatalf("mkdir data: %v", err)
	}
	if err := os.WriteFile(filepath.Join(outputDir, "keep.txt"), []byte("x"), 0o644); err != nil {
		t.Fatalf("write keep.txt: %v", err)
	}
	if err := os.WriteFile(filepath.Join(outputDir, "skip.txt"), []byte("x"), 0o644); err != nil {
		t.Fatalf("write skip.txt: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "artifact.json"), []byte("{}"), 0o644); err != nil {
		t.Fatalf("write artifact.json: %v", err)
	}

	jobID, err := db.RecordQueued(database, "host-a", scopeRoot, "echo hi", "desc")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := dataloc.RecordAsset(database, dataloc.HostDataEntry{
		Host: "host-a",
		Asset: dataloc.DataAsset{
			Kind: dataloc.AssetJobOutput,
			ID:   strconv.FormatInt(jobID, 10) + "/output/skip.txt",
		},
		Path:      "output/skip.txt",
		SizeBytes: 1,
		LastSeen:  time.Now(),
	}); err != nil {
		t.Fatalf("RecordAsset: %v", err)
	}
	for _, rel := range []string{"output/keep.txt", "data/artifact.json"} {
		if err := artifacts.StoreLocalArtifact(database, jobID, rel, filepath.Join(scopeRoot, rel)); err != nil {
			t.Fatal(err)
		}
	}

	plan := prunePlanForTest(t, database, scopeRoot, true, true, pruneTimeFilter{})

	got := map[string]bool{}
	for _, f := range plan.Files {
		got[f.RelPath] = true
	}
	if !got["output/keep.txt"] {
		t.Fatalf("expected output/keep.txt in prune plan: %+v", plan.Files)
	}
	if !got["data/artifact.json"] {
		t.Fatalf("expected data/artifact.json in prune plan: %+v", plan.Files)
	}
	if got["output/skip.txt"] {
		t.Fatalf("did not expect output/skip.txt in prune plan: %+v", plan.Files)
	}
}

func TestBuildLocalPrunePlan_OlderThanFilter(t *testing.T) {
	database := setupPruneTestDB(t)
	scopeRoot := t.TempDir()
	outputDir := filepath.Join(scopeRoot, "output")
	if err := os.MkdirAll(outputDir, 0o755); err != nil {
		t.Fatalf("mkdir output: %v", err)
	}
	oldFile := filepath.Join(outputDir, "old.txt")
	newFile := filepath.Join(outputDir, "new.txt")
	if err := os.WriteFile(oldFile, []byte("x"), 0o644); err != nil {
		t.Fatalf("write old: %v", err)
	}
	if err := os.WriteFile(newFile, []byte("x"), 0o644); err != nil {
		t.Fatalf("write new: %v", err)
	}
	now := time.Now()
	if err := os.Chtimes(oldFile, now.Add(-48*time.Hour), now.Add(-48*time.Hour)); err != nil {
		t.Fatalf("chtimes old: %v", err)
	}
	if err := os.Chtimes(newFile, now.Add(-2*time.Hour), now.Add(-2*time.Hour)); err != nil {
		t.Fatalf("chtimes new: %v", err)
	}

	jobID, err := db.RecordQueued(database, "host-a", scopeRoot, "echo hi", "desc")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	for _, rel := range []string{"output/old.txt", "output/new.txt"} {
		if err := artifacts.StoreLocalArtifact(database, jobID, rel, filepath.Join(scopeRoot, rel)); err != nil {
			t.Fatal(err)
		}
	}
	plan := prunePlanForTest(t, database, scopeRoot, true, false, pruneTimeFilter{olderThan: 24 * time.Hour})
	if len(plan.Files) != 1 || plan.Files[0].RelPath != "output/old.txt" {
		t.Fatalf("unexpected filtered files: %+v", plan.Files)
	}
}

// writeRestorableOutput stores an independent recoverable copy of an output.
func writeRestorableOutput(t *testing.T, database *sql.DB, scopeRoot, name string, size int) int64 {
	t.Helper()
	outputDir := filepath.Join(scopeRoot, "output")
	if err := os.MkdirAll(outputDir, 0o755); err != nil {
		t.Fatalf("mkdir output: %v", err)
	}
	if err := os.WriteFile(filepath.Join(outputDir, name), bytes.Repeat([]byte("x"), size), 0o644); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
	jobID, err := db.RecordQueued(database, "host-a", scopeRoot, "echo hi", "desc")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := artifacts.StoreLocalArtifact(database, jobID, "output/"+name, filepath.Join(outputDir, name)); err != nil {
		t.Fatalf("StoreLocalArtifact: %v", err)
	}
	return jobID
}

func TestPruneOneScope_ReturnsEffectiveTotals(t *testing.T) {
	database := setupPruneTestDB(t)

	scopeA := t.TempDir()
	scopeB := t.TempDir()
	writeRestorableOutput(t, database, scopeA, "a.bin", 10)
	writeRestorableOutput(t, database, scopeB, "b1.bin", 30)
	writeRestorableOutput(t, database, scopeB, "b2.bin", 5)

	cmd := &cobra.Command{}
	cmd.SetContext(context.Background())
	cmd.SetOut(&bytes.Buffer{})
	cmd.SetErr(&bytes.Buffer{})

	planA := prunePlanForTest(t, database, scopeA, true, true, pruneTimeFilter{})
	resA, err := pruneOneScope(cmd, planA, true, nil, []string{scopeA, scopeB})
	if err != nil {
		t.Fatalf("pruneOneScope A: %v", err)
	}
	if resA.Files != 1 || resA.Bytes != 10 {
		t.Fatalf("scope A result = %+v, want Files=1 Bytes=10", resA)
	}
	planB := prunePlanForTest(t, database, scopeB, true, true, pruneTimeFilter{})
	resB, err := pruneOneScope(cmd, planB, true, nil, []string{scopeA, scopeB})
	if err != nil {
		t.Fatalf("pruneOneScope B: %v", err)
	}
	if resB.Files != 2 || resB.Bytes != 35 {
		t.Fatalf("scope B result = %+v, want Files=2 Bytes=35", resB)
	}

	if got := resA.Files + resB.Files; got != 3 {
		t.Fatalf("rollup files = %d, want 3", got)
	}
	if got := resA.Bytes + resB.Bytes; got != 45 {
		t.Fatalf("rollup bytes = %d, want 45", got)
	}
}

func TestFindProjectSubdirs(t *testing.T) {
	database := db.SetupTestDB(t)
	parent := t.TempDir()
	projectA := filepath.Join(parent, "alpha")
	projectB := filepath.Join(parent, "beta")
	deepProject := filepath.Join(parent, "gamma", "nested")
	for _, d := range []string{projectA, projectB, deepProject} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	// Each subdir has a job whose working_dir is that subdir.
	if _, err := db.RecordQueued(database, "host-a", projectA, "echo a", "a"); err != nil {
		t.Fatalf("RecordQueued alpha: %v", err)
	}
	if _, err := db.RecordQueued(database, "host-a", projectB, "echo b", "b"); err != nil {
		t.Fatalf("RecordQueued beta: %v", err)
	}
	// gamma/nested also has a job; its first segment under parent is "gamma".
	if _, err := db.RecordQueued(database, "host-a", deepProject, "echo g", "g"); err != nil {
		t.Fatalf("RecordQueued gamma/nested: %v", err)
	}

	jobs, err := db.ListJobsByStatuses(database, nil, "", "", 0, nil, "")
	if err != nil {
		t.Fatalf("ListJobsByStatuses: %v", err)
	}
	subdirs, scopeIsProject := findProjectSubdirs(jobs, parent)
	if scopeIsProject {
		t.Fatalf("parent should not be a project; jobs only in subdirs")
	}
	want := []string{
		filepath.Join(parent, "alpha"),
		filepath.Join(parent, "beta"),
		filepath.Join(parent, "gamma"),
	}
	if len(subdirs) != len(want) {
		t.Fatalf("subdirs = %v, want %v", subdirs, want)
	}
	for i, w := range want {
		if subdirs[i] != w {
			t.Fatalf("subdirs[%d] = %q, want %q", i, subdirs[i], w)
		}
	}
}

func TestFindProjectSubdirs_ScopeIsProject(t *testing.T) {
	database := db.SetupTestDB(t)
	scope := t.TempDir()
	child := filepath.Join(scope, "child")
	if err := os.MkdirAll(child, 0o755); err != nil {
		t.Fatalf("mkdir child: %v", err)
	}
	if _, err := db.RecordQueued(database, "host-a", scope, "echo s", "s"); err != nil {
		t.Fatalf("RecordQueued scope: %v", err)
	}
	if _, err := db.RecordQueued(database, "host-a", child, "echo c", "c"); err != nil {
		t.Fatalf("RecordQueued child: %v", err)
	}

	jobs, err := db.ListJobsByStatuses(database, nil, "", "", 0, nil, "")
	if err != nil {
		t.Fatalf("ListJobsByStatuses: %v", err)
	}
	subdirs, scopeIsProject := findProjectSubdirs(jobs, scope)
	if !scopeIsProject {
		t.Fatalf("scope should be detected as project")
	}
	want := []string{filepath.Join(scope, "child")}
	if len(subdirs) != 1 || subdirs[0] != want[0] {
		t.Fatalf("subdirs = %v, want %v", subdirs, want)
	}
}

func TestResolvePruneScopes_AutoRecurses(t *testing.T) {
	database := db.SetupTestDB(t)
	parent := t.TempDir()
	a := filepath.Join(parent, "alpha")
	if err := os.MkdirAll(a, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if _, err := db.RecordQueued(database, "host-a", a, "echo a", "a"); err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}

	jobs, err := db.ListJobsByStatuses(database, nil, "", "", 0, nil, "")
	if err != nil {
		t.Fatalf("ListJobsByStatuses: %v", err)
	}
	scopes, err := resolvePruneScopes(jobs, parent, "auto")
	if err != nil {
		t.Fatalf("resolvePruneScopes: %v", err)
	}
	if len(scopes) != 1 || scopes[0] != a {
		t.Fatalf("scopes = %v, want [%s]", scopes, a)
	}
}

func TestResolvePruneScopes_OffStaysSingle(t *testing.T) {
	database := db.SetupTestDB(t)
	parent := t.TempDir()
	a := filepath.Join(parent, "alpha")
	if err := os.MkdirAll(a, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if _, err := db.RecordQueued(database, "host-a", a, "echo a", "a"); err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}

	jobs, err := db.ListJobsByStatuses(database, nil, "", "", 0, nil, "")
	if err != nil {
		t.Fatalf("ListJobsByStatuses: %v", err)
	}
	scopes, err := resolvePruneScopes(jobs, parent, "off")
	if err != nil {
		t.Fatalf("resolvePruneScopes: %v", err)
	}
	if len(scopes) != 1 || scopes[0] != parent {
		t.Fatalf("scopes = %v, want [%s]", scopes, parent)
	}
}

func TestConfirmPruneApply(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  bool
	}{
		{"yes lower", "yes\n", true},
		{"y lower", "y\n", true},
		{"Y upper", "Y\n", true},
		{"no", "no\n", false},
		{"n", "n\n", false},
		{"empty", "\n", false},
		{"EOF", "", false},
		{"maybe", "maybe\n", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := &cobra.Command{}
			cmd.SetIn(strings.NewReader(tt.input))
			var out bytes.Buffer
			cmd.SetOut(&out)
			got, err := confirmPruneApply(cmd)
			if err != nil {
				t.Fatalf("confirmPruneApply: %v", err)
			}
			if got != tt.want {
				t.Fatalf("confirmPruneApply(%q) = %v, want %v", tt.input, got, tt.want)
			}
		})
	}
}

// resetPruneGlobals restores the package-level prune flags used by
// runArtifactPrune so tests do not leak state.
func resetPruneGlobals(t *testing.T) {
	t.Helper()
	old := map[string]any{
		"pruneLocal":       pruneLocal,
		"pruneLocalApply":  pruneLocalApply,
		"pruneLocalDryRun": pruneLocalDryRun,
		"pruneLocalDir":    pruneLocalDir,
		"pruneOutputs":     pruneOutputs,
		"pruneArtifacts":   pruneArtifacts,
		"pruneOlderThan":   pruneOlderThan,
		"pruneSince":       pruneSince,
		"pruneRecursive":   pruneRecursive,
		"pruneRemoveEmpty": pruneRemoveEmpty,
	}
	t.Cleanup(func() {
		pruneLocal = old["pruneLocal"].(bool)
		pruneLocalApply = old["pruneLocalApply"].(bool)
		pruneLocalDryRun = old["pruneLocalDryRun"].(bool)
		pruneLocalDir = old["pruneLocalDir"].(string)
		pruneOutputs = old["pruneOutputs"].(bool)
		pruneArtifacts = old["pruneArtifacts"].(bool)
		pruneOlderThan = old["pruneOlderThan"].(string)
		pruneSince = old["pruneSince"].(string)
		pruneRecursive = old["pruneRecursive"].(string)
		pruneRemoveEmpty = old["pruneRemoveEmpty"].(bool)
	})
	pruneLocal, pruneLocalApply, pruneLocalDryRun = true, false, false
	pruneLocalDir, pruneOlderThan, pruneSince = "", "", ""
	pruneOutputs, pruneArtifacts, pruneRemoveEmpty = true, true, false
	pruneRecursive = "auto"
}

func TestRunArtifactPrune_DryRunPreservesFiles(t *testing.T) {
	database := setupPruneTestDB(t)
	resetPruneGlobals(t)

	scope := t.TempDir()
	writeRestorableOutput(t, database, scope, "a.bin", 10)

	pruneLocal = true
	pruneLocalApply = false
	pruneLocalDryRun = false
	pruneLocalDir = scope
	pruneOutputs = true
	pruneArtifacts = true

	oldPrompt := pruneConfirmApply
	pruneConfirmApply = func(*cobra.Command) (bool, error) { return false, nil }
	t.Cleanup(func() { pruneConfirmApply = oldPrompt })

	cmd := &cobra.Command{}
	cmd.SetContext(context.Background())
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)

	if err := runArtifactPrune(cmd, nil); err != nil {
		t.Fatalf("runArtifactPrune: %v\n%s", err, out.String())
	}

	// File must still exist.
	if _, err := os.Stat(filepath.Join(scope, "output", "a.bin")); err != nil {
		t.Fatalf("expected a.bin to remain after dry run: %v", err)
	}
}

func TestRunArtifactPrune_InteractiveApplyDeletesFiles(t *testing.T) {
	database := setupPruneTestDB(t)
	resetPruneGlobals(t)

	scope := t.TempDir()
	writeRestorableOutput(t, database, scope, "a.bin", 10)

	pruneLocal = true
	pruneLocalApply = false
	pruneLocalDryRun = false
	pruneLocalDir = scope
	pruneOutputs = true
	pruneArtifacts = true

	oldPrompt := pruneConfirmApply
	pruneConfirmApply = func(*cobra.Command) (bool, error) { return true, nil }
	t.Cleanup(func() { pruneConfirmApply = oldPrompt })

	cmd := &cobra.Command{}
	cmd.SetContext(context.Background())
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)

	if err := runArtifactPrune(cmd, nil); err != nil {
		t.Fatalf("runArtifactPrune: %v\n%s", err, out.String())
	}

	if _, err := os.Stat(filepath.Join(scope, "output", "a.bin")); !os.IsNotExist(err) {
		t.Fatalf("expected a.bin to be deleted: %v", err)
	}
}

func TestRunArtifactPrune_RequiresLocalFlag(t *testing.T) {
	setupPruneTestDB(t)
	resetPruneGlobals(t)
	pruneLocal = false
	pruneLocalDir = t.TempDir()

	cmd := &cobra.Command{}
	cmd.SetContext(context.Background())
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)

	err := runArtifactPrune(cmd, nil)
	var usage usageError
	if !errors.As(err, &usage) {
		t.Fatalf("expected a usage error without --local, got %v", err)
	}
}

func TestRunArtifactPrune_PruneLocalAliasImpliesLocal(t *testing.T) {
	database := setupPruneTestDB(t)
	resetPruneGlobals(t)

	scope := t.TempDir()
	writeRestorableOutput(t, database, scope, "a.bin", 10)

	oldPrompt := pruneConfirmApply
	pruneConfirmApply = func(*cobra.Command) (bool, error) { return false, nil }
	t.Cleanup(func() { pruneConfirmApply = oldPrompt })

	oldArgs := os.Args
	t.Cleanup(func() { os.Args = oldArgs })

	rootCmd.SetArgs([]string{"artifact", "prune-local", "--dir", scope})
	var out bytes.Buffer
	rootCmd.SetOut(&out)
	rootCmd.SetErr(&out)

	if err := rootCmd.Execute(); err != nil {
		t.Fatalf("rootCmd.Execute: %v\n%s", err, out.String())
	}
	if _, err := os.Stat(filepath.Join(scope, "output", "a.bin")); err != nil {
		t.Fatalf("alias dry run must retain a.bin: %v", err)
	}
}
