package db

import (
	"context"
	"database/sql"
	"slices"
	"testing"
	"time"
)

func recordScopedJob(t *testing.T, database *sql.DB, session, root, name string) int64 {
	t.Helper()
	jobID, err := RecordQueued(database, "studio", root, "echo "+name, name)
	if err != nil {
		t.Fatal(err)
	}
	if err := SetJobSubmitterSession(database, jobID, session); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET project_root = ? WHERE id = ?`, root, jobID); err != nil {
		t.Fatal(err)
	}
	return jobID
}

func TestScopedJobsFingerprintTracksOnlyItsScope(t *testing.T) {
	database := SetupTestDB(t)
	const (
		session = "session-a"
		root    = "/projects/weft"
	)
	inScope := recordScopedJob(t, database, session, root, "mine")
	otherSession := recordScopedJob(t, database, "session-b", root, "theirs")
	otherRoot := recordScopedJob(t, database, session, "/projects/other", "elsewhere")

	f, err := NewScopedJobsFingerprinter(database)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	ctx := context.Background()
	version, ids, err := f.Fingerprint(ctx, session, root)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(ids, []int64{inScope}) {
		t.Fatalf("scoped ids = %v, want [%d]", ids, inScope)
	}

	// Jobs outside the scope change without moving the version.
	if err := UpdateAttemptRunning(database, otherSession); err != nil {
		t.Fatal(err)
	}
	if err := UpdateAttemptRunning(database, otherRoot); err != nil {
		t.Fatal(err)
	}
	if again, _, err := f.Fingerprint(ctx, session, root); err != nil || again != version {
		t.Fatalf("version moved on out-of-scope changes: %s -> %s (err %v)", version, again, err)
	}

	// Any change to an in-scope row moves it: a status transition, then a
	// field that is not a status at all.
	if err := UpdateAttemptRunning(database, inScope); err != nil {
		t.Fatal(err)
	}
	running, _, err := f.Fingerprint(ctx, session, root)
	if err != nil || running == version {
		t.Fatalf("version unchanged after in-scope status change (err %v)", err)
	}
	if _, err := database.Exec(`UPDATE jobs SET description = ? WHERE id = ?`, "renamed", inScope); err != nil {
		t.Fatal(err)
	}
	renamed, _, err := f.Fingerprint(ctx, session, root)
	if err != nil || renamed == running {
		t.Fatalf("version unchanged after in-scope description change (err %v)", err)
	}

	// A new job entering the scope moves it too.
	added := recordScopedJob(t, database, session, root, "new")
	withNew, ids, err := f.Fingerprint(ctx, session, root)
	if err != nil || withNew == renamed || !slices.Equal(ids, []int64{inScope, added}) {
		t.Fatalf("new in-scope job: version %s -> %s, ids %v (err %v)", renamed, withNew, ids, err)
	}
	exitCode := 0
	if err := CloseAttempt(database, added, StatusCompleted, &exitCode, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	if done, _, err := f.Fingerprint(ctx, session, root); err != nil || done == withNew {
		t.Fatalf("version unchanged after in-scope completion (err %v)", err)
	}
}

// TestScopedJobsFingerprintMatchesAttributionScope: the fingerprint must
// cover exactly the rows a session-scoped dashboard lists.
func TestScopedJobsFingerprintMatchesAttributionScope(t *testing.T) {
	database := SetupTestDB(t)
	const session, root = "session-a", "/projects/weft"
	for _, name := range []string{"a", "b", "c"} {
		recordScopedJob(t, database, session, root, name)
	}
	recordScopedJob(t, database, "", root, "unattributed")
	listed, err := ListJobsByAttribution(database, session, root, 0)
	if err != nil {
		t.Fatal(err)
	}
	var want []int64
	for _, job := range listed {
		want = append(want, job.ID)
	}
	slices.Sort(want)
	f, err := NewScopedJobsFingerprinter(database)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	_, ids, err := f.Fingerprint(context.Background(), session, root)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(ids, want) {
		t.Fatalf("fingerprint scope %v, attribution scope %v", ids, want)
	}
}

func TestScopedJobsFingerprintDistinguishesNullFromEmpty(t *testing.T) {
	database := SetupTestDB(t)
	const session, root = "session-a", "/projects/weft"
	jobID := recordScopedJob(t, database, session, root, "x")
	f, err := NewScopedJobsFingerprinter(database)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := database.Exec(`UPDATE jobs SET description = NULL WHERE id = ?`, jobID); err != nil {
		t.Fatal(err)
	}
	null, _, err := f.Fingerprint(context.Background(), session, root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET description = '' WHERE id = ?`, jobID); err != nil {
		t.Fatal(err)
	}
	empty, _, err := f.Fingerprint(context.Background(), session, root)
	if err != nil {
		t.Fatal(err)
	}
	if null == empty {
		t.Fatal("NULL and empty description fingerprint identically")
	}
}
