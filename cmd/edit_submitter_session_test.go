package cmd

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/edge"
	"github.com/spf13/cobra"
)

// newSubmitterSessionEditCommand returns an edit-shaped command with the
// --submitter-session flag set to value, exercising the real flag -> RunE path.
func newSubmitterSessionEditCommand(t *testing.T, value string) *cobra.Command {
	t.Helper()
	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("submitter-session", value); err != nil {
		t.Fatalf("set --submitter-session flag: %v", err)
	}
	return cmd
}

// storedJobRowSnapshot reads the execution-relevant columns of the jobs row so
// a routing attachment can be proven not to touch them. Job execution status
// lives on job_attempts and is covered separately by attemptStateSnapshot.
func storedJobRowSnapshot(t *testing.T, database *sql.DB, jobID int64) string {
	t.Helper()
	var (
		workingDir, command, requestedStatus string
		createdAt                            int64
		cliOverrides, gpu, depSpec           string
		tags, inputs, needs, placementHost   string
		metadata, environment                string
	)
	if err := database.QueryRow(
		`SELECT COALESCE(working_dir, ''), COALESCE(command, ''), COALESCE(requested_status, ''),
			COALESCE(created_at, 0), COALESCE(cli_overrides, ''), COALESCE(gpu, ''),
			COALESCE(dep_spec, ''), COALESCE(tags, ''), COALESCE(inputs, ''),
			COALESCE(needs, ''), COALESCE(placement_host, ''),
			COALESCE(job_metadata, ''), COALESCE(env_vars, '')
		FROM jobs WHERE id = ?`, jobID,
	).Scan(&workingDir, &command, &requestedStatus, &createdAt, &cliOverrides,
		&gpu, &depSpec, &tags, &inputs, &needs, &placementHost, &metadata, &environment); err != nil {
		t.Fatalf("read job row snapshot: %v", err)
	}
	return strings.Join([]string{workingDir, command, requestedStatus,
		fmt.Sprint(createdAt), cliOverrides, gpu, depSpec, tags, inputs, needs, placementHost, metadata, environment,
	}, "|")
}

// attemptStateSnapshot reads the job's attempt count and per-attempt statuses.
func attemptStateSnapshot(t *testing.T, database *sql.DB, jobID int64) string {
	t.Helper()
	rows, err := database.Query(`SELECT COALESCE(status, ''), COALESCE(attempt_number, 0), COALESCE(job_metadata, '')
		FROM job_attempts WHERE job_id = ? ORDER BY attempt_number`, jobID)
	if err != nil {
		t.Fatalf("read attempts: %v", err)
	}
	defer rows.Close()
	var parts []string
	for rows.Next() {
		var status string
		var metadata string
		var number int64
		if err := rows.Scan(&status, &number, &metadata); err != nil {
			t.Fatalf("scan attempt: %v", err)
		}
		parts = append(parts, fmt.Sprintf("%d:%s:%s", number, status, metadata))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read attempts: %v", err)
	}
	return strings.Join(parts, ",")
}

func rowCount(t *testing.T, database *sql.DB, query string, args ...any) int {
	t.Helper()
	var n int
	if err := database.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatalf("count %q: %v", query, err)
	}
	return n
}

// Routing repair must preserve execution state even for a placed job.
func TestEditSubmitterSessionAttachesRoutingOnly(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp/project", "python train.py", "routing repair")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if _, err := database.Exec(`UPDATE jobs SET cli_overrides = ? WHERE id = ?`, `{"max_spend_cents":500}`, jobID); err != nil {
		t.Fatalf("seed spend override: %v", err)
	}
	if err := db.SetJobNeeds(database, jobID, []string{"output/ckpt.pt:42"}); err != nil {
		t.Fatalf("seed needs: %v", err)
	}
	if err := db.AddJobTag(database, jobID, "processed"); err != nil {
		t.Fatalf("seed tag: %v", err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{
		WallTimeSeconds: 600,
		Source:          &db.JobSourceMetadata{Hash: "submitted-source", Pin: &db.JobSourcePinMetadata{Hash: "submitted-source"}},
	}); err != nil {
		t.Fatalf("seed protected source: %v", err)
	}
	if _, err := database.Exec(`UPDATE jobs SET env_vars = '["BOUND=original"]' WHERE id = ?`, jobID); err != nil {
		t.Fatalf("seed protected environment: %v", err)
	}
	before := storedJobRowSnapshot(t, database, jobID)
	attemptsBefore := attemptStateSnapshot(t, database, jobID)
	eventsBefore := rowCount(t, database, `SELECT COUNT(*) FROM job_lifecycle_events WHERE job_id = ?`, jobID)

	captureStdout(t, func() {
		cmd := newSubmitterSessionEditCommand(t, "  agent-session-7  ")
		if outErr := runEdit(cmd, []string{fmt.Sprintf("wj%d", jobID)}); outErr != nil {
			t.Fatalf("runEdit --submitter-session: %v", outErr)
		}
	})

	session, err := db.JobSubmitterSession(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if session != "agent-session-7" {
		t.Fatalf("submitter_session = %q, want the trimmed explicit value", session)
	}
	if after := storedJobRowSnapshot(t, database, jobID); after != before {
		t.Fatalf("job row changed by a routing-only attach:\nbefore: %q\nafter:  %q", before, after)
	}
	if after := attemptStateSnapshot(t, database, jobID); after != attemptsBefore {
		t.Fatalf("attempts changed by a routing-only attach:\nbefore: %q\nafter:  %q", attemptsBefore, after)
	}
	if got := rowCount(t, database, `SELECT COUNT(*) FROM job_lifecycle_events WHERE job_id = ?`, jobID); got != eventsBefore {
		t.Fatalf("lifecycle events = %d, want the original %d (no event mutation)", got, eventsBefore)
	}
}

// TestEditSubmitterSessionSameIdentityIsIdempotent re-attaches the exact same
// opaque id: success, no change, no overwrite path taken.
func TestEditSubmitterSessionSameIdentityIsIdempotent(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "idempotent")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}

	captureStdout(t, func() {
		cmd := newSubmitterSessionEditCommand(t, "agent-session-7")
		if outErr := runEdit(cmd, []string{fmt.Sprintf("wj%d", jobID)}); outErr != nil {
			t.Fatalf("first attach: %v", outErr)
		}
	})

	captureStdout(t, func() {
		cmd := newSubmitterSessionEditCommand(t, "agent-session-7")
		if outErr := runEdit(cmd, []string{fmt.Sprintf("wj%d", jobID)}); outErr != nil {
			t.Fatalf("second attach: %v", outErr)
		}
	})
	session, err := db.JobSubmitterSession(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if session != "agent-session-7" {
		t.Fatalf("submitter_session = %q, want the unchanged attachment", session)
	}
}

// TestEditSubmitterSessionDifferentOwnerIsConflict verifies that a job which
// already carries a session is never reassigned by the routing attachment.
func TestEditSubmitterSessionDifferentOwnerIsConflict(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "conflict")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	// Seed the pre-existing owner with the established test fixture; the
	// production routing path itself never uses this unconditional setter.
	if err := db.SetJobSubmitterSession(database, jobID, "owner-a"); err != nil {
		t.Fatalf("seed owner session: %v", err)
	}

	cmd := newSubmitterSessionEditCommand(t, "owner-b")
	err = runEdit(cmd, []string{fmt.Sprintf("wj%d", jobID)})
	if err == nil {
		t.Fatal("expected a conflict error for a different nonempty session")
	}
	if !errors.Is(err, db.ErrSubmitterSessionConflict) {
		t.Fatalf("error = %v, want ErrSubmitterSessionConflict", err)
	}
	session, sessionErr := db.JobSubmitterSession(database, jobID)
	if sessionErr != nil {
		t.Fatal(sessionErr)
	}
	if session != "owner-a" {
		t.Fatalf("submitter_session = %q, want the original owner preserved", session)
	}
}

// TestEditSubmitterSessionNonexistentJobIsExplicitError verifies the missing
// target is a visible error, not a silent success or an accidental create.
func TestEditSubmitterSessionNonexistentJobIsExplicitError(t *testing.T) {
	database := db.SetupTestDB(t)
	cmd := newSubmitterSessionEditCommand(t, "agent-session-7")
	err := runEdit(cmd, []string{"wj424242"})
	if err == nil {
		t.Fatal("expected an error for a nonexistent job ID")
	}
	if !errors.Is(err, db.ErrJobNotFound) {
		t.Fatalf("error = %v, want ErrJobNotFound", err)
	}
	if n := rowCount(t, database, `SELECT COUNT(*) FROM jobs WHERE id = ?`, 424242); n != 0 {
		t.Fatalf("jobs rows for 424242 = %d, want none created", n)
	}
}

// TestEditSubmitterSessionRejectsBlankValue verifies a blank flag value is a
// usage error that leaves the job untouched.
func TestEditSubmitterSessionRejectsBlankValue(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "blank")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}

	cmd := newSubmitterSessionEditCommand(t, "   ")
	err = runEdit(cmd, []string{fmt.Sprintf("wj%d", jobID)})
	if err == nil {
		t.Fatal("expected a usage error for a blank session value")
	}
	if !isUsageError(err) {
		t.Fatalf("error = %v, want a non-blank usage error", err)
	}
	session, sessionErr := db.JobSubmitterSession(database, jobID)
	if sessionErr != nil {
		t.Fatal(sessionErr)
	}
	if session != "" {
		t.Fatalf("submitter_session = %q, want it untouched", session)
	}
}

// TestEditSubmitterSessionRejectsOtherEditFlags verifies the attachment cannot
// be combined with any execution, resource, status, or metadata edit flag. The
// job is placed on a host, so if any combination slipped into the ordinary edit
// body it would attempt remote queue updates or source sync and fail loudly in
// the command-level test harness.
func TestEditSubmitterSessionRejectsOtherEditFlags(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp/project", "echo hi", "conflict flags")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}

	combos := []struct {
		name string
		set  func(cmd *cobra.Command)
	}{
		{"message", func(cmd *cobra.Command) { _ = cmd.Flags().Set("message", "new text") }},
		{"status", func(cmd *cobra.Command) { _ = cmd.Flags().Set("status", "queued") }},
		{"retry", func(cmd *cobra.Command) { _ = cmd.Flags().Set("retry", "true") }},
		{"gpu-class", func(cmd *cobra.Command) { _ = cmd.Flags().Set("gpu-class", "a100") }},
		{"gpu-mem", func(cmd *cobra.Command) { _ = cmd.Flags().Set("gpu-mem", "24") }},
		{"host-mem", func(cmd *cobra.Command) { _ = cmd.Flags().Set("host-mem", "64") }},
		{"max-spend", func(cmd *cobra.Command) { _ = cmd.Flags().Set("max-spend", "5") }},
		{"wall-time", func(cmd *cobra.Command) { _ = cmd.Flags().Set("wall-time", "1h") }},
		{"tag", func(cmd *cobra.Command) { _ = cmd.Flags().Set("tag", "exclusive") }},
		{"env", func(cmd *cobra.Command) { _ = cmd.Flags().Set("env", "FOO=1") }},
		{"input", func(cmd *cobra.Command) { _ = cmd.Flags().Set("input", "hf:gpt2") }},
		{"needs", func(cmd *cobra.Command) { _ = cmd.Flags().Set("needs", "output/x.pt:1") }},
		{"depends-on", func(cmd *cobra.Command) { _ = cmd.Flags().Set("depends-on", "1") }},
		{"provider", func(cmd *cobra.Command) { _ = cmd.Flags().Set("provider", "vastai") }},
		{"clear-env", func(cmd *cobra.Command) { _ = cmd.Flags().Set("clear-env", "true") }},
	}

	for _, combo := range combos {
		t.Run(combo.name, func(t *testing.T) {
			cmd := newSubmitterSessionEditCommand(t, "agent-session-7")
			combo.set(cmd)
			err := runEdit(cmd, []string{fmt.Sprintf("wj%d", jobID)})
			if !errors.Is(err, errFlagConflict) {
				t.Fatalf("error = %v, want errFlagConflict for --%s", err, combo.name)
			}
			session, sessionErr := db.JobSubmitterSession(database, jobID)
			if sessionErr != nil {
				t.Fatal(sessionErr)
			}
			if session != "" {
				t.Fatalf("submitter_session = %q, want no attachment on a rejected combination", session)
			}
		})
	}
}

// TestEditSubmitterSessionGlobalVerboseFlagStillAllowed verifies a harmless
// inherited global flag does not trip the routing-only exclusivity. It runs on
// the real edit command so cobra's parent-persistent-flag merge is in play, the
// way `weft edit wj1 --verbose --submitter-session ID` actually parses.
func TestEditSubmitterSessionGlobalVerboseFlagStillAllowed(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "verbose")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}

	previousVerbose := verbose
	t.Cleanup(func() {
		verbose = previousVerbose
		_ = rootCmd.PersistentFlags().Set("verbose", "false")
		editSubmitterSession = ""
	})
	resetEditState()
	if err := editCmd.ParseFlags([]string{"--verbose", "--submitter-session", "agent-session-7"}); err != nil {
		t.Fatalf("parse global and routing flags: %v", err)
	}
	captureStdout(t, func() {
		if err := runEdit(editCmd, []string{fmt.Sprintf("wj%d", jobID)}); err != nil {
			t.Fatalf("runEdit with global verbose: %v", err)
		}
	})
	session, sessionErr := db.JobSubmitterSession(database, jobID)
	if sessionErr != nil {
		t.Fatal(sessionErr)
	}
	if session != "agent-session-7" {
		t.Fatalf("submitter_session = %q, want the attachment", session)
	}
}

// TestEditSubmitterSessionEdgeRoleRefusesBeforeDispatch verifies the edge role
// gets a visible rejection for the owner-local attachment instead of the flag
// being serialized into an edge job-control payload.
func TestEditSubmitterSessionEdgeRoleRefusesBeforeDispatch(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "edge")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}

	previousRuntime := activeEdgeSubmit
	t.Cleanup(func() { activeEdgeSubmit = previousRuntime })
	activeEdgeSubmit = &edge.Runtime{Role: "edge"}

	cmd := newSubmitterSessionEditCommand(t, "agent-session-7")
	err = runEdit(cmd, []string{fmt.Sprintf("wj%d", jobID)})
	if err == nil {
		t.Fatal("expected a visible refusal in the edge role")
	}
	if !isUsageError(err) {
		t.Fatalf("edge refusal must be a usage error: %v", err)
	}
	session, sessionErr := db.JobSubmitterSession(database, jobID)
	if sessionErr != nil {
		t.Fatal(sessionErr)
	}
	if session != "" {
		t.Fatalf("submitter_session = %q, want no attachment from the refused edge dispatch", session)
	}
}

// TestEditSubmitterSessionRefusedForEdgeJobControlPayload verifies the hub-side
// execution of an edge edit control refuses the flag too: attaching a routing
// identity is owner-local and never a remote peer's call.
func TestEditSubmitterSessionRefusedForEdgeJobControlPayload(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "edge control")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}

	cmd := newSubmitterSessionEditCommand(t, "agent-session-7")
	cmd.SetContext(context.WithValue(context.Background(), killActorContextKey{}, "edge:edge-alpha/key-1"))
	err = runEdit(cmd, []string{fmt.Sprintf("wj%d", jobID)})
	if err == nil {
		t.Fatal("expected a refusal when executing on behalf of an edge job control")
	}
	if !isUsageError(err) {
		t.Fatalf("edge-control refusal must be a usage error: %v", err)
	}
	session, sessionErr := db.JobSubmitterSession(database, jobID)
	if sessionErr != nil {
		t.Fatal(sessionErr)
	}
	if session != "" {
		t.Fatalf("submitter_session = %q, want no attachment via an edge control", session)
	}
}

// TestAttachJobSubmitterSessionContextStates covers the DB contract directly:
// NULL/empty attach, exact-identity idempotence, conflict, unknown job, blank.
func TestAttachJobSubmitterSessionContextStates(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "states")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	attached, err := db.AttachJobSubmitterSessionContext(ctx, database, jobID, "session-x")
	if err != nil || !attached {
		t.Fatalf("first attach = (%t, %v), want a real attachment", attached, err)
	}
	attached, err = db.AttachJobSubmitterSessionContext(ctx, database, jobID, " session-x ")
	if err != nil || attached {
		t.Fatalf("same-identity attach = (%t, %v), want idempotent no-op", attached, err)
	}
	if _, err := db.AttachJobSubmitterSessionContext(ctx, database, jobID, "session-y"); !errors.Is(err, db.ErrSubmitterSessionConflict) {
		t.Fatalf("different-identity attach error = %v, want ErrSubmitterSessionConflict", err)
	}
	if _, err := db.AttachJobSubmitterSessionContext(ctx, database, 424242, "session-x"); !errors.Is(err, db.ErrJobNotFound) {
		t.Fatalf("unknown job attach error = %v, want ErrJobNotFound", err)
	}
	if _, err := db.AttachJobSubmitterSessionContext(ctx, database, jobID, "   "); err == nil {
		t.Fatal("blank session attach unexpectedly succeeded")
	}
	session, err := db.JobSubmitterSession(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if session != "session-x" {
		t.Fatalf("submitter_session = %q, want session-x preserved through every rejected path", session)
	}
}

func TestAttachJobSubmitterSessionPreservesOpaqueExistingIdentity(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "true", "opaque routing")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET submitter_session = '   ' WHERE id = ?`, jobID); err != nil {
		t.Fatal(err)
	}
	attached, err := db.AttachJobSubmitterSessionContext(context.Background(), database, jobID, "new-owner")
	if attached || !errors.Is(err, db.ErrSubmitterSessionConflict) {
		t.Fatalf("existing opaque identity was not reported as a conflict: attached=%t err=%v", attached, err)
	}
	current, err := db.JobSubmitterSession(database, jobID)
	if err != nil || current != "   " {
		t.Fatalf("existing identity changed: session=%q err=%v", current, err)
	}
}

// TestAttachJobSubmitterSessionConcurrentAttachOneWinner drives two real
// concurrent attachments with different sessions against one database: the
// guarded transactional update must admit exactly one and report an explicit
// conflict to the other, leaving one clean winner behind.
func TestAttachJobSubmitterSessionConcurrentAttachOneWinner(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "race")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	type outcome struct {
		attached bool
		err      error
	}
	sessions := []string{"race-session-a", "race-session-b"}
	outcomes := make([]outcome, len(sessions))
	for slot, session := range sessions {
		wg.Add(1)
		go func(slot int, session string) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			<-start
			attached, err := db.AttachJobSubmitterSessionContext(ctx, database, jobID, session)
			outcomes[slot] = outcome{attached: attached, err: err}
		}(slot, session)
	}
	close(start)
	wg.Wait()

	winners := 0
	winningSession := ""
	for slot, res := range outcomes {
		switch {
		case res.err == nil && res.attached:
			winners++
			winningSession = sessions[slot]
		case errors.Is(res.err, db.ErrSubmitterSessionConflict):
			// The explicit loser outcome.
		default:
			t.Fatalf("attach %d returned an unexpected error: %v", slot, res.err)
		}
	}
	if winners != 1 {
		t.Fatalf("winning attachments = %d, want exactly one (outcomes: %+v)", winners, outcomes)
	}
	session, err := db.JobSubmitterSession(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if session != winningSession {
		t.Fatalf("submitter_session = %q, want the single winner %q", session, winningSession)
	}
}

// TestEditSubmitterSessionRepairsRoutingWithoutReplayingEvents proves the
// historical event snapshot stays frozen while future routing (the session
// unprocessed inbox) resolves through the newly attached identity.
func TestEditSubmitterSessionRepairsRoutingWithoutReplayingEvents(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp/project", "echo hi", "snapshot")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	exitZero := 0
	now := time.Now().Unix()
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, &exitZero, now); err != nil {
		t.Fatalf("complete attempt: %v", err)
	}

	var eventSession string
	var eventCount int
	if err := database.QueryRow(
		`SELECT COUNT(*), COALESCE(MIN(submitter_session), '') FROM job_lifecycle_events WHERE job_id = ?`, jobID,
	).Scan(&eventCount, &eventSession); err != nil {
		t.Fatalf("read lifecycle events: %v", err)
	}
	if eventCount == 0 {
		t.Fatal("expected the completion to record a lifecycle event snapshot")
	}
	if eventSession != "" {
		t.Fatalf("event snapshot session = %q, want the empty submission-time value", eventSession)
	}
	if inbox, inboxErr := db.ListUnprocessedTerminalJobs(database, 14, "agent-9"); inboxErr != nil || len(inbox.Jobs) != 0 {
		t.Fatalf("pre-attach routing = (%d jobs, %v), want the session unresolvable before attachment", len(inbox.Jobs), inboxErr)
	}

	captureStdout(t, func() {
		cmd := newSubmitterSessionEditCommand(t, "agent-9")
		if err := runEdit(cmd, []string{fmt.Sprintf("wj%d", jobID)}); err != nil {
			t.Fatalf("runEdit --submitter-session: %v", err)
		}
	})

	if got := rowCount(t, database, `SELECT COUNT(*) FROM job_lifecycle_events WHERE job_id = ?`, jobID); got != eventCount {
		t.Fatalf("lifecycle events = %d, want the historical %d (no backfill or replay)", got, eventCount)
	}
	if err := database.QueryRow(
		`SELECT MIN(submitter_session) FROM job_lifecycle_events WHERE job_id = ?`, jobID,
	).Scan(&eventSession); err != nil {
		t.Fatal(err)
	}
	if eventSession != "" {
		t.Fatalf("historical event snapshot session = %q, want it frozen at the empty original", eventSession)
	}

	inbox, err := db.ListUnprocessedTerminalJobs(database, 14, "agent-9")
	if err != nil {
		t.Fatalf("query session inbox: %v", err)
	}
	if len(inbox.Jobs) != 1 || inbox.Jobs[0].ID != jobID {
		t.Fatalf("future routing for agent-9 = %d jobs, want the repaired job present", len(inbox.Jobs))
	}
	other, err := db.ListUnprocessedTerminalJobs(database, 14, "unrelated-session")
	if err != nil {
		t.Fatalf("query unrelated session inbox: %v", err)
	}
	if len(other.Jobs) != 0 {
		t.Fatalf("unrelated session unexpectedly sees the job (%d rows)", len(other.Jobs))
	}
	if err := db.RequeueFreshAttemptByID(database, jobID, "host-alpha"); err != nil {
		t.Fatalf("create the next execution attempt: %v", err)
	}
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, &exitZero, now+1); err != nil {
		t.Fatalf("complete the next execution attempt: %v", err)
	}
	if err := database.QueryRow(
		`SELECT submitter_session FROM job_lifecycle_events
		 WHERE job_id = ? AND event_kind = 'job.terminal'
		 ORDER BY event_sequence DESC LIMIT 1`, jobID,
	).Scan(&eventSession); err != nil {
		t.Fatal(err)
	}
	if eventSession != "agent-9" {
		t.Fatalf("new terminal event routed to %q, want agent-9", eventSession)
	}
}
