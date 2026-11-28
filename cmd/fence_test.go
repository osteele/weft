package cmd

// Focused behavioral tests for the scoped publication fence CLI and store.
// Every test exercises a real boundary: the live SQLite schema (migration
// 00104 triggers), real files under a real project root, and the real
// kernel-owned lease locks. No JSON-copy, registration, wiring, or
// source-text assertions.

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/osteele/weft/internal/appdirs"
	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

// fenceTestProject creates a real project directory and returns its
// canonical physical path (symlinks resolved, exactly what the fence stores).
func fenceTestProject(t *testing.T) string {
	t.Helper()
	root := filepath.Join(t.TempDir(), "proj")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatalf("create project root: %v", err)
	}
	canonical, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatalf("canonicalize project root: %v", err)
	}
	return filepath.Clean(canonical)
}

func fenceWriteFile(t *testing.T, root, rel, content string, mode os.FileMode) {
	t.Helper()
	path := filepath.Join(root, rel)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("create parent of %s: %v", rel, err)
	}
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatalf("write %s: %v", rel, err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod %s: %v", rel, err)
	}
}

func fenceVector(t *testing.T, root, rel string) *db.PublicationFileVector {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, rel))
	if err != nil {
		t.Fatalf("read %s: %v", rel, err)
	}
	info, err := os.Lstat(filepath.Join(root, rel))
	if err != nil {
		t.Fatalf("stat %s: %v", rel, err)
	}
	return fenceContentVector(data, info.Mode().Perm())
}

func fenceContentVector(content []byte, mode os.FileMode) *db.PublicationFileVector {
	sum := sha256.Sum256(content)
	return &db.PublicationFileVector{
		SHA256: hex.EncodeToString(sum[:]),
		Mode:   fmt.Sprintf("%04o", mode.Perm()),
	}
}

func fenceChangeFile(t *testing.T, entries []db.PublicationPathChange) string {
	t.Helper()
	data, err := json.Marshal(entries)
	if err != nil {
		t.Fatalf("encode change document: %v", err)
	}
	path := filepath.Join(t.TempDir(), "change.json")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write change document: %v", err)
	}
	return path
}

// fenceRunStop drives the real `weft fence stop` runner with the real flag
// globals and returns the decoded success receipt or refusal envelope.
func fenceRunStop(t *testing.T, root string, paths []string, key string, change []db.PublicationPathChange) (*db.PublicationFenceReceipt, *db.PublicationFenceRefusalEnvelope, string, error) {
	t.Helper()
	previous := []string{fenceStopProject, fenceStopKey, fenceStopHolder, fenceStopOwner, fenceStopAuthorizedBy, fenceStopChangeFile}
	previousPaths := fenceStopPaths
	t.Cleanup(func() {
		fenceStopProject, fenceStopKey, fenceStopHolder, fenceStopOwner, fenceStopAuthorizedBy, fenceStopChangeFile =
			previous[0], previous[1], previous[2], previous[3], previous[4], previous[5]
		fenceStopPaths = previousPaths
	})
	fenceStopProject = root
	fenceStopPaths = paths
	fenceStopKey = key
	fenceStopHolder = "holder-" + key
	fenceStopOwner = "owner-" + key
	fenceStopAuthorizedBy = "authorizer-" + key
	fenceStopChangeFile = fenceChangeFile(t, change)

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	err := runFenceStop(cmd, nil)
	return decodeFenceOutput(t, out.String(), err)
}

func fenceRunStatus(t *testing.T, token string) (*db.PublicationFenceReceipt, *db.PublicationFenceRefusalEnvelope, string, error) {
	t.Helper()
	previous := fenceStatusToken
	t.Cleanup(func() { fenceStatusToken = previous })
	fenceStatusToken = token
	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	err := runFenceStatus(cmd, nil)
	return decodeFenceOutput(t, out.String(), err)
}

func fenceRunRelease(t *testing.T, token string, generation int64) (*db.PublicationFenceReceipt, *db.PublicationFenceRefusalEnvelope, string, error) {
	t.Helper()
	previousToken, previousGeneration := fenceReleaseToken, fenceReleaseGeneration
	t.Cleanup(func() { fenceReleaseToken, fenceReleaseGeneration = previousToken, previousGeneration })
	fenceReleaseToken = token
	fenceReleaseGeneration = generation
	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	err := runFenceRelease(cmd, nil)
	return decodeFenceOutput(t, out.String(), err)
}

func decodeFenceOutput(t *testing.T, out string, err error) (*db.PublicationFenceReceipt, *db.PublicationFenceRefusalEnvelope, string, error) {
	t.Helper()
	trimmed := strings.TrimSpace(out)
	if trimmed == "" {
		return nil, nil, out, err
	}
	var receipt db.PublicationFenceReceipt
	if decodeErr := json.Unmarshal([]byte(trimmed), &receipt); decodeErr == nil && receipt.SchemaVersion == db.PublicationFenceSchemaVersion {
		var wire struct {
			Observations map[string]json.RawMessage `json:"observations"`
		}
		if decodeErr := json.Unmarshal([]byte(trimmed), &wire); decodeErr != nil {
			t.Fatal(decodeErr)
		}
		for _, name := range []string{"active", "capture", "read", "legacy_unknown"} {
			var observations []json.RawMessage
			if decodeErr := json.Unmarshal(wire.Observations[name], &observations); decodeErr != nil || observations == nil {
				t.Fatalf("fence observations.%s must be a JSON array: %s (%v)", name, wire.Observations[name], decodeErr)
			}
		}
		return &receipt, nil, out, err
	}
	var refusal db.PublicationFenceRefusalEnvelope
	if decodeErr := json.Unmarshal([]byte(trimmed), &refusal); decodeErr != nil {
		t.Fatalf("fence output is neither a receipt nor a refusal: %v\n%s", decodeErr, out)
	}
	return nil, &refusal, out, err
}

// fenceInsertJob records a positively identified accepted job directly, the
// way pre-fence submissions exist in the ledger.
func fenceInsertJob(t *testing.T, database *sql.DB, project, projectRoot string, createdAt any) int64 {
	t.Helper()
	res, err := database.Exec(`
		INSERT INTO jobs (working_dir, command, requested_status, project, project_root, created_at)
		VALUES (?, 'echo hi', 'queued', ?, ?, ?)`,
		projectRoot, nullIfEmpty(project), nullIfEmpty(projectRoot), createdAt)
	if err != nil {
		t.Fatalf("insert fixture job: %v", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatalf("fixture job id: %v", err)
	}
	return id
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func singleChange(t *testing.T, root, rel string, base, target *db.PublicationFileVector) []db.PublicationPathChange {
	t.Helper()
	_ = root
	return []db.PublicationPathChange{{Path: rel, Base: base, Target: target}}
}

func requireRefusal(t *testing.T, refusal *db.PublicationFenceRefusalEnvelope, code string) {
	t.Helper()
	if refusal == nil {
		t.Fatalf("expected a %s refusal, got none", code)
	}
	if refusal.Code != code {
		t.Fatalf("refusal code = %q, want %q (message: %s)", refusal.Code, code, refusal.Message)
	}
	if refusal.SchemaVersion != db.PublicationFenceRefusalSchemaVersion {
		t.Fatalf("refusal schema_version = %q, want %q", refusal.SchemaVersion, db.PublicationFenceRefusalSchemaVersion)
	}
}

func TestFenceStopCreatesReadyFenceAndRetriesRecoverTheHandle(t *testing.T) {
	db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "data/a.txt", "base contents", 0o644)

	base := fenceVector(t, root, "data/a.txt")
	target := &db.PublicationFileVector{SHA256: base.SHA256, Mode: "0600"}
	change := singleChange(t, root, "data/a.txt", base, target)

	receipt, refusal, _, err := fenceRunStop(t, root, []string{"data/a.txt"}, "ready-key", change)
	if err != nil || refusal != nil {
		t.Fatalf("stop = %v, refusal %+v; want a ready fence", err, refusal)
	}
	if receipt.State != db.PublicationFenceStateReady {
		t.Fatalf("empty project fence state = %q, want ready", receipt.State)
	}
	if receipt.Generation != 0 || receipt.Cutoff <= 0 || receipt.AuthorityID == "" || receipt.Token == "" {
		t.Fatalf("receipt fundamentals wrong: %+v", receipt)
	}
	if receipt.Project != root {
		t.Fatalf("receipt project = %q, want canonical root %q", receipt.Project, root)
	}
	if len(receipt.Paths) != 1 || receipt.Paths[0] != "data/a.txt" {
		t.Fatalf("receipt paths = %v, want the sorted declared path", receipt.Paths)
	}
	if len(receipt.Change) != 1 || receipt.Change[0].Path != "data/a.txt" || receipt.Change[0].Base == nil || receipt.Change[0].Target == nil {
		t.Fatalf("receipt change = %+v, want the declared base/target pair", receipt.Change)
	}
	if _, err := time.Parse(time.RFC3339Nano, receipt.ObservedAt); err != nil {
		t.Fatalf("observed_at %q is not an RFC3339 string: %v", receipt.ObservedAt, err)
	}
	if receipt.FileObservations != nil || receipt.ReleaseOutcome != nil {
		t.Fatalf("unreleased receipt must carry null file_observations and release_outcome: %+v", receipt)
	}

	// Same key + same payload returns the original handle verbatim.
	retried, refusal, _, err := fenceRunStop(t, root, []string{"data/a.txt"}, "ready-key", change)
	if err != nil || refusal != nil {
		t.Fatalf("retry = %v, refusal %+v; want the original handle", err, refusal)
	}
	if retried.Token != receipt.Token || retried.Generation != receipt.Generation {
		t.Fatalf("retry handle = %s/%d, want original %s/%d", retried.Token, retried.Generation, receipt.Token, receipt.Generation)
	}

	// Same key + different payload refuses and reports the actually-held fence.
	otherChange := singleChange(t, root, "data/other.txt", base, target)
	_, refusal, _, err = fenceRunStop(t, root, []string{"data/other.txt"}, "ready-key", otherChange)
	if err == nil {
		t.Fatal("conflicting payload must refuse")
	}
	requireRefusal(t, refusal, db.PublicationRefusalPayloadConflict)
	if refusal.Fence == nil || refusal.Fence.Token != receipt.Token {
		t.Fatalf("conflict refusal must report the actually-held fence: %+v", refusal)
	}
}

func TestFenceStopChecksDeclaredBaseAgainstCreateChmodDeleteAndDrift(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)

	// Create: base declares absence, the file exists.
	fenceWriteFile(t, root, "created.bin", "contents", 0o644)
	change := singleChange(t, root, "created.bin", nil, fenceVector(t, root, "created.bin"))
	_, refusal, _, err := fenceRunStop(t, root, []string{"created.bin"}, "create-check", change)
	if err == nil {
		t.Fatal("create drift must refuse")
	}
	requireRefusal(t, refusal, db.PublicationRefusalBaseDrift)

	// Delete: base declares content, the file is absent.
	missingBase := &db.PublicationFileVector{SHA256: strings.Repeat("ab", 32), Mode: "0644"}
	change = singleChange(t, root, "absent.bin", missingBase, nil)
	_, refusal, _, err = fenceRunStop(t, root, []string{"absent.bin"}, "delete-check", change)
	if err == nil {
		t.Fatal("delete drift must refuse")
	}
	requireRefusal(t, refusal, db.PublicationRefusalBaseDrift)

	// Chmod: content matches, permission bits do not.
	fenceWriteFile(t, root, "modes.bin", "contents", 0o600)
	wrongMode := &db.PublicationFileVector{SHA256: fenceVector(t, root, "modes.bin").SHA256, Mode: "0644"}
	change = singleChange(t, root, "modes.bin", wrongMode, nil)
	_, refusal, _, err = fenceRunStop(t, root, []string{"modes.bin"}, "chmod-check", change)
	if err == nil {
		t.Fatal("mode drift must refuse")
	}
	requireRefusal(t, refusal, db.PublicationRefusalBaseDrift)

	// Content drift.
	fenceWriteFile(t, root, "drift.bin", "actual", 0o644)
	staleBase := &db.PublicationFileVector{SHA256: strings.Repeat("cd", 32), Mode: "0644"}
	change = singleChange(t, root, "drift.bin", staleBase, nil)
	_, refusal, _, err = fenceRunStop(t, root, []string{"drift.bin"}, "content-check", change)
	if err == nil {
		t.Fatal("content drift must refuse")
	}
	requireRefusal(t, refusal, db.PublicationRefusalBaseDrift)
	if len(refusal.FileObservations) != 1 || refusal.FileObservations[0].State != db.PublicationFileStateDrift {
		t.Fatalf("drift refusal should carry the file observation: %+v", refusal)
	}

	// No refused stop may have registered a fence.
	var fences int
	if err := database.QueryRow(`SELECT COUNT(*) FROM publication_fences`).Scan(&fences); err != nil {
		t.Fatalf("count fences: %v", err)
	}
	if fences != 0 {
		t.Fatalf("%d fences registered by refused stops, want 0", fences)
	}
}

func TestFenceStopRefusesSymlinkAliasesWithUnknownObservation(t *testing.T) {
	db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "real.txt", "contents", 0o644)
	realVector := fenceVector(t, root, "real.txt")
	change := singleChange(t, root, "link.txt", realVector, nil)
	if err := os.Symlink(filepath.Join(root, "real.txt"), filepath.Join(root, "link.txt")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	_, refusal, _, err := fenceRunStop(t, root, []string{"link.txt"}, "symlink-check", change)
	if err == nil {
		t.Fatal("symlink alias must refuse")
	}
	requireRefusal(t, refusal, db.PublicationRefusalUnknownObservation)

	// A symlinked parent directory is equally unknown.
	if err := os.MkdirAll(filepath.Join(root, "realdir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(root, "realdir"), filepath.Join(root, "linkdir")); err != nil {
		t.Fatal(err)
	}
	fenceWriteFile(t, filepath.Join(root, "realdir"), "nested.txt", "n", 0o644)
	nested := fenceVector(t, root, filepath.Join("realdir", "nested.txt"))
	change = singleChange(t, root, filepath.Join("linkdir", "nested.txt"), nested, nil)
	_, refusal, _, err = fenceRunStop(t, root, []string{"linkdir/nested.txt"}, "symlink-dir-check", change)
	if err == nil {
		t.Fatal("symlinked parent must refuse")
	}
	requireRefusal(t, refusal, db.PublicationRefusalUnknownObservation)
}

func TestFenceHeldStateSurvivesReopenAndReportsAcceptedWork(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "payload", 0o644)
	jobID := fenceInsertJob(t, database, filepath.Base(root), root, time.Now().Unix()-60)

	base := fenceVector(t, root, "a.bin")
	change := singleChange(t, root, "a.bin", base, nil)
	receipt, refusal, _, err := fenceRunStop(t, root, []string{"a.bin"}, "reopen-key", change)
	if err != nil || refusal != nil {
		t.Fatalf("stop = %v, refusal %+v; want a held fence over the accepted job", err, refusal)
	}
	if receipt.State != db.PublicationFenceStateHeld {
		t.Fatalf("state = %q, want held while accepted work is active", receipt.State)
	}
	if len(receipt.Observations.Active) != 1 || receipt.Observations.Active[0].JobID != jobID {
		t.Fatalf("active observations = %+v, want job %d", receipt.Observations.Active, jobID)
	}

	// Held custody survives a full close/reopen cycle.
	database.Close()
	reopened, err := db.Open()
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	status, refusal, _, err := fenceRunStatus(t, receipt.Token)
	if err != nil || refusal != nil {
		t.Fatalf("status after reopen = %v, refusal %+v", err, refusal)
	}
	if status.Token != receipt.Token || status.State != db.PublicationFenceStateHeld || status.Generation != receipt.Generation {
		t.Fatalf("status after reopen = %+v, want the same held handle", status)
	}

	// Drain the accepted work honestly: it leaves through its own status
	// transition, never by expiry or terminalization from the fence.
	if _, err := reopened.Exec(`UPDATE jobs SET requested_status = 'canceled' WHERE id = ?`, jobID); err != nil {
		t.Fatalf("drain job: %v", err)
	}
	drained, refusal, _, err := fenceRunStatus(t, receipt.Token)
	if err != nil || refusal != nil {
		t.Fatalf("status after drain = %v, refusal %+v", err, refusal)
	}
	if drained.State != db.PublicationFenceStateReady {
		t.Fatalf("state after drain = %q, want ready", drained.State)
	}
	if len(drained.Observations.Active) != 0 || len(drained.Observations.LegacyUnknown) != 0 {
		t.Fatalf("drained observations = %+v, want every collection empty", drained.Observations)
	}
}

func TestFenceEnumeratesLegacyUnknownWithoutOmittingThem(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "payload", 0o644)
	project := filepath.Base(root)

	// Old rootless job whose working_dir and claimed name point at this
	// project: uncertain scope, never omitted, never counted as empty.
	rootless := filepath.Join(root, "raw-workdir")
	res, err := database.Exec(`
		INSERT INTO jobs (working_dir, command, requested_status, project, project_root)
		VALUES (?, 'echo hi', 'queued', ?, NULL)`, rootless, project)
	if err != nil {
		t.Fatalf("insert rootless job: %v", err)
	}
	rootlessID, _ := res.LastInsertId()
	// In-scope row of unknown age.
	res, err = database.Exec(`
		INSERT INTO jobs (working_dir, command, requested_status, project, project_root, created_at)
		VALUES (?, 'echo hi', 'queued', ?, ?, 0)`, root, project, root)
	if err != nil {
		t.Fatalf("insert unknown-age job: %v", err)
	}
	unknownAgeID, _ := res.LastInsertId()
	// A genuinely unrelated anonymous job must not be enumerated.
	if _, err := database.Exec(`
		INSERT INTO jobs (working_dir, command, requested_status)
		VALUES ('/elsewhere', 'echo hi', 'queued')`); err != nil {
		t.Fatalf("insert unrelated job: %v", err)
	}

	base := fenceVector(t, root, "a.bin")
	receipt, refusal, _, err := fenceRunStop(t, root, []string{"a.bin"}, "legacy-key", singleChange(t, root, "a.bin", base, nil))
	if err != nil || refusal != nil {
		t.Fatalf("stop = %v, refusal %+v", err, refusal)
	}
	if receipt.State != db.PublicationFenceStateHeld {
		t.Fatalf("state = %q, want held while legacy_unknown entries remain", receipt.State)
	}
	reasons := map[int64]string{}
	for _, entry := range receipt.Observations.LegacyUnknown {
		reasons[entry.JobID] = entry.Reason
	}
	if reasons[rootlessID] != db.PublicationLegacyReasonUnprovenRoot {
		t.Fatalf("rootless job %d reason = %q, want %q (all: %v)", rootlessID, reasons[rootlessID], db.PublicationLegacyReasonUnprovenRoot, reasons)
	}
	if reasons[unknownAgeID] != db.PublicationLegacyReasonUnknownAge {
		t.Fatalf("unknown-age job %d reason = %q, want %q (all: %v)", unknownAgeID, reasons[unknownAgeID], db.PublicationLegacyReasonUnknownAge, reasons)
	}
	if len(receipt.Observations.Active) != 0 {
		t.Fatalf("active = %+v, want none (no positively identified work)", receipt.Observations.Active)
	}
}

func TestFenceReleaseChecksWholeTreeAndRetainsOnFailure(t *testing.T) {
	db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "one.bin", "one", 0o644)
	fenceWriteFile(t, root, "two.bin", "two", 0o644)
	baseOne, baseTwo := fenceVector(t, root, "one.bin"), fenceVector(t, root, "two.bin")
	targetOne := fenceContentVector([]byte("published"), 0o644)
	targetTwo := fenceContentVector([]byte("published-two"), 0o644)

	change := []db.PublicationPathChange{
		{Path: "one.bin", Base: baseOne, Target: targetOne},
		{Path: "two.bin", Base: baseTwo, Target: targetTwo},
	}
	receipt, refusal, _, err := fenceRunStop(t, root, []string{"one.bin", "two.bin"}, "release-key", change)
	if err != nil || refusal != nil {
		t.Fatalf("stop = %v, refusal %+v", err, refusal)
	}

	// Partial publication: one file at target, one at base.
	fenceWriteFile(t, root, "one.bin", "published", 0o644)
	_, refusal, _, err = fenceRunRelease(t, receipt.Token, 0)
	if err == nil {
		t.Fatal("partial publication must refuse")
	}
	requireRefusal(t, refusal, db.PublicationRefusalPartialPublication)
	if refusal.Fence == nil || refusal.Fence.Token != receipt.Token || refusal.Fence.State == db.PublicationFenceStateReleased {
		t.Fatalf("failed release must report the retained fence: %+v", refusal)
	}
	// The handle survives the failed release.
	status, refusal, _, err := fenceRunStatus(t, receipt.Token)
	if err != nil || refusal != nil || status.State == db.PublicationFenceStateReleased {
		t.Fatalf("status after failed release = %+v, refusal %+v; want the fence retained", status, refusal)
	}

	// A symlink observed in place of a fenced file is unknown, and unknown
	// refuses without losing the handle.
	if err := os.Rename(filepath.Join(root, "two.bin"), filepath.Join(root, "two.real")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(root, "two.real"), filepath.Join(root, "two.bin")); err != nil {
		t.Fatal(err)
	}
	_, refusal, _, err = fenceRunRelease(t, receipt.Token, 0)
	if err == nil {
		t.Fatal("symlink observation must refuse release")
	}
	requireRefusal(t, refusal, db.PublicationRefusalUnknownObservation)
	status, refusal, _, err = fenceRunStatus(t, receipt.Token)
	if err != nil || refusal != nil || status.State == db.PublicationFenceStateReleased {
		t.Fatalf("handle lost after unknown release: %+v %+v", status, refusal)
	}

	// Complete the publication honestly (real file again, both at target).
	if err := os.Remove(filepath.Join(root, "two.bin")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(root, "two.real"), filepath.Join(root, "two.bin")); err != nil {
		t.Fatal(err)
	}
	fenceWriteFile(t, root, "two.bin", "published-two", 0o644)
	released, refusal, _, err := fenceRunRelease(t, receipt.Token, 0)
	if err != nil || refusal != nil {
		t.Fatalf("release = %v, refusal %+v; want outcome target", err, refusal)
	}
	if released.ReleaseOutcome == nil || *released.ReleaseOutcome != db.PublicationFenceReleaseOutcomeTarget {
		t.Fatalf("release_outcome = %v, want target", released.ReleaseOutcome)
	}
	if released.State != db.PublicationFenceStateReleased || released.FileObservations == nil {
		t.Fatalf("released receipt = %+v, want released state with file observations", released)
	}
	if released.Generation != 0 {
		t.Fatalf("released generation = %d, want the unchanged 0", released.Generation)
	}

	// Sticky and exact: wrong generation refuses, right one is idempotent.
	_, refusal, _, err = fenceRunRelease(t, receipt.Token, 1)
	if err == nil {
		t.Fatal("wrong generation must refuse")
	}
	requireRefusal(t, refusal, db.PublicationRefusalGenerationMismatch)
	again, refusal, _, err := fenceRunRelease(t, receipt.Token, 0)
	if err != nil || refusal != nil || again.State != db.PublicationFenceStateReleased {
		t.Fatalf("idempotent release = %+v, refusal %+v", again, refusal)
	}
}

func TestFenceReleaseBackToBaseIsAlsoAnOutcome(t *testing.T) {
	db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "payload", 0o644)
	base := fenceVector(t, root, "a.bin")
	target := &db.PublicationFileVector{SHA256: strings.Repeat("ef", 32), Mode: "0600"}
	receipt, refusal, _, err := fenceRunStop(t, root, []string{"a.bin"}, "base-release-key", singleChange(t, root, "a.bin", base, target))
	if err != nil || refusal != nil {
		t.Fatalf("stop = %v, refusal %+v", err, refusal)
	}
	released, refusal, _, err := fenceRunRelease(t, receipt.Token, 0)
	if err != nil || refusal != nil {
		t.Fatalf("release = %v, refusal %+v", err, refusal)
	}
	if released.ReleaseOutcome == nil || *released.ReleaseOutcome != db.PublicationFenceReleaseOutcomeBase {
		t.Fatalf("release_outcome = %v, want base (nothing published)", released.ReleaseOutcome)
	}
}

func TestFenceStatusAndReleaseRefuseUnknownTokens(t *testing.T) {
	db.SetupTestDBWithOpen(t)
	_, refusal, _, err := fenceRunStatus(t, "wf-not-a-token")
	if err == nil {
		t.Fatal("unknown status token must refuse")
	}
	requireRefusal(t, refusal, db.PublicationRefusalTokenUnknown)
	_, refusal, _, err = fenceRunRelease(t, "wf-not-a-token", 0)
	if err == nil {
		t.Fatal("unknown release token must refuse")
	}
	requireRefusal(t, refusal, db.PublicationRefusalTokenUnknown)
}

func TestFenceRecoveryAfterPublicationUnderItsOwnFence(t *testing.T) {
	db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "base", 0o644)
	base := fenceVector(t, root, "a.bin")
	target := &db.PublicationFileVector{SHA256: base.SHA256, Mode: "0600"}
	change := singleChange(t, root, "a.bin", base, target)
	receipt, refusal, _, err := fenceRunStop(t, root, []string{"a.bin"}, "recover-key", change)
	if err != nil || refusal != nil {
		t.Fatalf("stop = %v, refusal %+v", err, refusal)
	}

	// The publication happens under the fence's own hold: files change.
	fenceWriteFile(t, root, "a.bin", "published", 0o600)
	recovered, refusal, _, err := fenceRunStop(t, root, []string{"a.bin"}, "recover-key", change)
	if err != nil || refusal != nil {
		t.Fatalf("retry after files changed = %v, refusal %+v; want the original handle", err, refusal)
	}
	if recovered.Token != receipt.Token || recovered.Generation != receipt.Generation || recovered.Cutoff != receipt.Cutoff {
		t.Fatalf("recovered handle = %+v, want original %+v", recovered, receipt)
	}
	if recovered.State != db.PublicationFenceStateReady && recovered.State != db.PublicationFenceStateHeld {
		t.Fatalf("recovered state = %q", recovered.State)
	}
}

func TestFenceBusyRefusesConcurrentStopOnTheSameKey(t *testing.T) {
	db.SetupTestDBWithOpen(t)
	root := fenceTestProject(t)
	fenceWriteFile(t, root, "a.bin", "base", 0o644)
	base := fenceVector(t, root, "a.bin")
	change := singleChange(t, root, "a.bin", base, nil)

	// Another live stop owns the key's lease file: refuse, then recover once
	// a positive exclusive lock on the exact retained file proves the former
	// holder gone.
	leaseFile := fenceHoldLeaseManually(t, "busy-key")
	_, refusal, _, err := fenceRunStop(t, root, []string{"a.bin"}, "busy-key", change)
	if err == nil {
		t.Fatal("concurrent stop on the same key must refuse")
	}
	requireRefusal(t, refusal, db.PublicationRefusalFenceBusy)
	_ = leaseFile.Close()
	receipt, refusal, _, err := fenceRunStop(t, root, []string{"a.bin"}, "busy-key", change)
	if err != nil || refusal != nil {
		t.Fatalf("stop after the former holder is provably gone = %v, refusal %+v", err, refusal)
	}
	if receipt.State != db.PublicationFenceStateReady {
		t.Fatalf("state = %q, want ready", receipt.State)
	}
}

// fenceHoldLeaseManually takes the fence key's retained lease lock exactly
// the way the store does, simulating another live stop process.
func fenceHoldLeaseManually(t *testing.T, key string) *os.File {
	t.Helper()
	stateDir, err := appdirs.StateDir()
	if err != nil {
		t.Fatalf("resolve state dir: %v", err)
	}
	sum := sha256.Sum256([]byte(key))
	path := filepath.Join(stateDir, "publication-fences", fmt.Sprintf("fence-%s.lease", hex.EncodeToString(sum[:16])))
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("create lease dir: %v", err)
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		t.Fatalf("open lease file: %v", err)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("lock lease file: %v", err)
	}
	t.Cleanup(func() { _ = file.Close() })
	return file
}
