package artifacts

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func payloadRootForTest(t *testing.T) string {
	t.Helper()
	root, _, err := payloadDirs()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	return root
}

func entryFor(t *testing.T, report *PayloadCollectReport, rel string) PayloadEntry {
	t.Helper()
	for _, entry := range report.Entries {
		if entry.Path == rel {
			return entry
		}
	}
	t.Fatalf("no report entry for %s in %+v", rel, report.Entries)
	return PayloadEntry{}
}

func requireExists(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); err != nil {
		t.Fatalf("%s should survive: %v", path, err)
	}
}

func requireGone(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s should be removed (lstat err=%v)", path, err)
	}
}

func TestActiveLockedStageSurvivesCollection(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	stage := newTestStage(t, PayloadStageCapture, "p-active", []byte("in flight"))
	defer stage.Release()
	report, err := CollectPayloadStaging(context.Background(), PayloadCollectOptions{Apply: true, Now: time.Now().Add(48 * time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	entry := entryFor(t, report, stage.StoredPath)
	if entry.Outcome != PayloadOutcomeRetained || entry.Reason != "active_owner" {
		t.Fatalf("active stage entry = %+v", entry)
	}
	requireExists(t, stage.Path)
	requireExists(t, stage.leasePath)
}

func TestInterruptedStageIsReapedOnlyAfterOwnerExitsAndGrace(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	content := []byte("crashed before acceptance")
	stage := newTestStage(t, PayloadStageCapture, "p-crashed", content)
	leasePath := stage.leasePath
	stage.simulateCrash()

	// The owner is gone, but the lease is younger than the creation grace.
	report, err := CollectPayloadStaging(context.Background(), PayloadCollectOptions{Apply: true})
	if err != nil {
		t.Fatal(err)
	}
	if entry := entryFor(t, report, stage.StoredPath); entry.Reason != "stage_grace" || entry.Outcome != PayloadOutcomeRetained {
		t.Fatalf("fresh abandoned stage = %+v", entry)
	}
	requireExists(t, stage.Path)

	// No database and no R2: an abandoned capture stage needs neither.
	report, err = CollectPayloadStaging(context.Background(), PayloadCollectOptions{Apply: true, Now: time.Now().Add(DefaultPayloadStageGrace + time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	entry := entryFor(t, report, stage.StoredPath)
	if entry.Outcome != PayloadOutcomeRemoved || entry.Reason != "abandoned_capture_stage" || entry.Bytes != int64(len(content)) {
		t.Fatalf("abandoned stage = %+v", entry)
	}
	if report.ReclaimedBytes != int64(len(content)) {
		t.Fatalf("reclaimed %d logical bytes, want %d", report.ReclaimedBytes, len(content))
	}
	requireGone(t, stage.Path)
	requireGone(t, leasePath)
}

func TestDryRunCollectionMutatesNothing(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	stage := newTestStage(t, PayloadStageDownload, "p-dry", []byte("download leftover"))
	leasePath := stage.leasePath
	stage.simulateCrash()
	root := payloadRootForTest(t)
	content := []byte("old unreferenced legacy capture")
	digest := fmt.Sprintf("%x", sha256.Sum256(content))
	legacy := filepath.Join(root, digest)
	if err := os.WriteFile(legacy, content, 0o600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-72 * time.Hour)
	if err := os.Chtimes(legacy, old, old); err != nil {
		t.Fatal(err)
	}
	report, err := CollectPayloadStaging(context.Background(), PayloadCollectOptions{DB: database, Now: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if entry := entryFor(t, report, stage.StoredPath); entry.Outcome != PayloadOutcomeEligible || entry.Reason != "abandoned_download_stage" {
		t.Fatalf("download stage = %+v", entry)
	}
	if entry := entryFor(t, report, filepath.Join("payloads", digest)); entry.Outcome != PayloadOutcomeEligible || entry.Reason != "unreferenced_inactive" {
		t.Fatalf("legacy = %+v", entry)
	}
	if report.EligibleBytes != int64(len(content))+int64(len("download leftover")) || report.ReclaimedBytes != 0 {
		t.Fatalf("dry-run bytes eligible=%d reclaimed=%d", report.EligibleBytes, report.ReclaimedBytes)
	}
	requireExists(t, stage.Path)
	requireExists(t, leasePath)
	requireExists(t, legacy)
	for _, name := range []string{payloadSweepLockName, payloadSweepCursorName} {
		requireGone(t, filepath.Join(root, name))
	}
}

// Every accepted job keeps its sole packet; an identical published replica
// releases local staging regardless of the job's current status.
func TestCollectorPreservesAcceptedPacketsUntilProvenRemote(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	root := payloadRootForTest(t)
	remote := newMemoryPayloadRemote()
	old := time.Now().Add(-72 * time.Hour)

	type fixture struct {
		path, digest string
		content      []byte
	}
	write := func(label string) fixture {
		content := []byte("packet for " + label)
		digest := fmt.Sprintf("%x", sha256.Sum256(content))
		path := filepath.Join(root, digest)
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
		return fixture{path: path, digest: digest, content: content}
	}
	associate := func(jobID int64, f fixture) {
		if err := db.InsertJobPayload(database, db.JobPayload{
			JobID: jobID, Name: "input", StoredPath: filepath.Join("payloads", f.digest),
			SizeBytes: int64(len(f.content)), SHA256: f.digest, R2Key: "assets/" + f.digest,
		}); err != nil {
			t.Fatal(err)
		}
	}
	queued := func() int64 {
		id, err := db.RecordQueuedWithGPU(database, "host-alpha", "/tmp/project", "true", "", "")
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	requireStatus := func(id int64, want string) {
		job, err := db.GetJobByID(database, id)
		if err != nil || job.Status != want {
			t.Fatalf("job %d status = %v (%v), want %s", id, job, err, want)
		}
	}

	draftOnly := write("draft")
	draftID, err := db.RecordDraftJobWithGPU(database, "host-alpha", "/tmp/project", "true", "", "")
	if err != nil {
		t.Fatal(err)
	}
	requireStatus(draftID, "draft")
	associate(draftID, draftOnly)

	queuedOnly := write("queued")
	queuedID := queued()
	requireStatus(queuedID, "queued")
	associate(queuedID, queuedOnly)

	queuedPublished := write("queued-published")
	associate(queued(), queuedPublished)
	remote.objects["assets/"+queuedPublished.digest] = queuedPublished.content

	queuedForged := write("queued-forged")
	associate(queued(), queuedForged)
	remote.objects["assets/"+queuedForged.digest] = []byte("packet for queued-XXXXXX")

	finished := write("finished")
	finishedID := queued()
	if _, err := database.Exec(`UPDATE jobs SET requested_status = 'canceled' WHERE id = ?`, finishedID); err != nil {
		t.Fatal(err)
	}
	requireStatus(finishedID, "canceled")
	associate(finishedID, finished)

	explicit := write("explicit")
	if err := db.UpsertNamedAsset(database, db.NamedAsset{Name: "corpus", ContentHash: explicit.digest, SizeBytes: int64(len(explicit.content)), ContentType: "file", TargetPath: "data/corpus"}); err != nil {
		t.Fatal(err)
	}

	report, err := CollectPayloadStaging(context.Background(), PayloadCollectOptions{Apply: true, DB: database, Remote: remote})
	if err != nil {
		t.Fatal(err)
	}
	expect := map[string]struct {
		outcome PayloadOutcome
		reason  string
	}{
		draftOnly.path:       {PayloadOutcomeRetained, "accepted_packet_sole_copy"},
		queuedOnly.path:      {PayloadOutcomeRetained, "accepted_packet_sole_copy"},
		queuedForged.path:    {PayloadOutcomeRetained, "accepted_packet_remote_mismatch"},
		queuedPublished.path: {PayloadOutcomeRemoved, "remote_verified"},
		finished.path:        {PayloadOutcomeRetained, "accepted_packet_sole_copy"},
		explicit.path:        {PayloadOutcomeRetained, "explicit_artifact_sole_copy"},
	}
	for path, want := range expect {
		entry := entryFor(t, report, filepath.Join("payloads", filepath.Base(path)))
		if entry.Outcome != want.outcome || entry.Reason != want.reason {
			t.Errorf("%s: outcome %s/%s, want %s/%s (%+v)", filepath.Base(path)[:8], entry.Outcome, entry.Reason, want.outcome, want.reason, entry)
		}
		if want.outcome == PayloadOutcomeRetained {
			requireExists(t, path)
		} else {
			requireGone(t, path)
		}
	}
	if entry := entryFor(t, report, filepath.Join("payloads", draftOnly.digest)); len(entry.Jobs) != 1 || entry.Jobs[0].JobID != draftID || entry.Jobs[0].Status != "draft" || entry.Remote != "absent" {
		t.Fatalf("draft blocker is not precise: %+v", entry)
	}
	if entry := entryFor(t, report, filepath.Join("payloads", explicit.digest)); len(entry.NamedAssets) != 1 || entry.NamedAssets[0] != "corpus" {
		t.Fatalf("explicit artifact reference not reported: %+v", entry)
	}

	// Without R2 or without a job database, nothing that might be an
	// accepted packet's only copy is treated as abandoned.
	report, err = CollectPayloadStaging(context.Background(), PayloadCollectOptions{Apply: true, DB: database})
	if err != nil {
		t.Fatal(err)
	}
	if entry := entryFor(t, report, filepath.Join("payloads", queuedOnly.digest)); entry.Reason != "accepted_packet_remote_unverified" || entry.Remote != "not_configured" {
		t.Fatalf("no-R2 accepted packet = %+v", entry)
	}
	report, err = CollectPayloadStaging(context.Background(), PayloadCollectOptions{Apply: true, Remote: remote})
	if err != nil {
		t.Fatal(err)
	}
	if entry := entryFor(t, report, filepath.Join("payloads", queuedOnly.digest)); entry.Reason != "custody_unknown" {
		t.Fatalf("no-DB accepted packet = %+v", entry)
	}
	requireExists(t, queuedOnly.path)
	requireExists(t, draftOnly.path)

	// A store that cannot answer is reported as an error, never as absence.
	remote.headErr["assets/"+queuedOnly.digest] = errors.New("TLS handshake timeout")
	report, err = CollectPayloadStaging(context.Background(), PayloadCollectOptions{DB: database, Remote: remote})
	if err != nil {
		t.Fatal(err)
	}
	entry := entryFor(t, report, filepath.Join("payloads", queuedOnly.digest))
	if entry.Outcome != PayloadOutcomeError || entry.Reason != "remote_check_failed" || entry.Remote != "unknown" || len(report.ErrorEntries()) == 0 {
		t.Fatalf("unknown remote = %+v", entry)
	}
	requireExists(t, queuedOnly.path)
}

func TestCollectorReportsUnreadableCustodyAsError(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	broken, err := sql.Open("sqlite", "file:"+filepath.Join(t.TempDir(), "absent", "jobs.db")+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer broken.Close()
	root := payloadRootForTest(t)
	content := []byte("custody cannot be read")
	digest := fmt.Sprintf("%x", sha256.Sum256(content))
	path := filepath.Join(root, digest)
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-72 * time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	report, err := CollectPayloadStaging(context.Background(), PayloadCollectOptions{Apply: true, DB: broken})
	if err != nil {
		t.Fatal(err)
	}
	entry := entryFor(t, report, filepath.Join("payloads", digest))
	if entry.Outcome != PayloadOutcomeError || entry.Reason != "custody_query_failed" || entry.Detail == "" {
		t.Fatalf("unreadable custody = %+v", entry)
	}
	requireExists(t, path)
}

func TestUnownedUnreferencedBodiesNeedInactivity(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	_, staging, _ := payloadDirs()
	if err := os.MkdirAll(staging, 0o700); err != nil {
		t.Fatal(err)
	}
	fresh := filepath.Join(staging, ".capture-123")
	if err := os.WriteFile(fresh, []byte("an earlier client's stage"), 0o600); err != nil {
		t.Fatal(err)
	}
	report, err := CollectPayloadStaging(context.Background(), PayloadCollectOptions{Apply: true, DB: database})
	if err != nil {
		t.Fatal(err)
	}
	if entry := entryFor(t, report, filepath.Join("payloads", "staging", ".capture-123")); entry.Reason != "unreferenced_within_grace" || entry.Class != PayloadClassUnownedStage {
		t.Fatalf("fresh unowned stage = %+v", entry)
	}
	requireExists(t, fresh)
	report, err = CollectPayloadStaging(context.Background(), PayloadCollectOptions{Apply: true, DB: database, Now: time.Now().Add(DefaultUnownedPayloadGrace + time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if entry := entryFor(t, report, filepath.Join("payloads", "staging", ".capture-123")); entry.Outcome != PayloadOutcomeRemoved || entry.Reason != "unreferenced_inactive" {
		t.Fatalf("inactive unowned stage = %+v", entry)
	}
	requireGone(t, fresh)
}

func TestBoundedSweepBoundsEnumerationAndReadsAndSkipsWhenBusy(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	root := payloadRootForTest(t)
	old := time.Now().Add(-72 * time.Hour)
	for i := range 40 {
		content := []byte(fmt.Sprintf("legacy body %02d", i))
		path := filepath.Join(root, fmt.Sprintf("%x", sha256.Sum256(content)))
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
	}
	big := make([]byte, 4096)
	bigDigest := fmt.Sprintf("%x", sha256.Sum256(big))
	bigPath := filepath.Join(root, bigDigest)
	if err := os.WriteFile(bigPath, big, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(bigPath, old, old); err != nil {
		t.Fatal(err)
	}
	queuedID, err := db.RecordQueuedWithGPU(database, "host-alpha", "/tmp/project", "true", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.InsertJobPayload(database, db.JobPayload{JobID: queuedID, Name: "big", StoredPath: filepath.Join("payloads", bigDigest), SizeBytes: int64(len(big)), SHA256: bigDigest, R2Key: "assets/" + bigDigest}); err != nil {
		t.Fatal(err)
	}
	remote := newMemoryPayloadRemote()
	remote.objects["assets/"+bigDigest] = big

	opts := AutomaticPayloadSweepOptions(database, remote)
	opts.MaxEnumerated = 16
	opts.MaxInspected = 50
	opts.MaxReadBytes = 1024
	report, err := CollectPayloadStaging(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if report.Enumerated > 2*opts.MaxEnumerated || report.Complete {
		t.Fatalf("enumerated %d entries (complete=%v) with a %d-entry bound", report.Enumerated, report.Complete, opts.MaxEnumerated)
	}
	if report.ReadBytes > opts.MaxReadBytes {
		t.Fatalf("read %d bytes with a %d-byte budget", report.ReadBytes, opts.MaxReadBytes)
	}

	// A bounded pass never waits for another collector.
	unlock, acquired, err := lockPayloadSweep(root, false)
	if err != nil || !acquired {
		t.Fatalf("take sweep lock: %v", err)
	}
	busy, err := CollectPayloadStaging(context.Background(), opts)
	unlock()
	if err != nil || !busy.Busy || busy.Inspected != 0 {
		t.Fatalf("busy pass = %+v, %v", busy, err)
	}

	// The explicit full collection is not budgeted: it verifies the large
	// accepted packet's remote copy and covers every legacy body.
	full, err := CollectPayloadStaging(context.Background(), PayloadCollectOptions{Apply: true, DB: database, Remote: remote})
	if err != nil {
		t.Fatal(err)
	}
	if !full.Complete {
		t.Fatalf("full collection incomplete: %+v", full)
	}
	if entry := entryFor(t, full, filepath.Join("payloads", bigDigest)); entry.Reason != "remote_verified" {
		t.Fatalf("large packet = %+v", entry)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		switch entry.Name() {
		case payloadSweepLockName, payloadSweepCursorName, payloadStagingDirName:
		default:
			t.Errorf("full collection left %s", entry.Name())
		}
	}
}

func TestBoundedSweepReachesBeyondEnumerationWindow(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	stages := make([]*PayloadStage, 0, 24)
	for i := range 24 {
		stages = append(stages, newTestStage(t, PayloadStageCapture, fmt.Sprintf("p-%04d", i), []byte("stage")))
	}
	defer func() {
		for _, stage := range stages {
			_ = stage.Release()
		}
	}()
	directory, err := os.Open(filepath.Dir(stages[0].Path))
	if err != nil {
		t.Fatal(err)
	}
	first, err := directory.ReadDir(16)
	_ = directory.Close()
	if err != nil {
		t.Fatal(err)
	}
	front := map[string]bool{}
	for _, entry := range first {
		front[payloadUnitName(payloadRegionStaging, entry.Name())] = true
	}
	var abandoned *PayloadStage
	for _, stage := range stages {
		if !front[filepath.Base(stage.Path)] {
			abandoned = stage
			break
		}
	}
	if abandoned == nil {
		t.Fatal("fixture has no stage beyond the first enumeration window")
	}
	abandoned.simulateCrash()
	opts := AutomaticPayloadSweepOptions(nil, nil)
	opts.MaxEnumerated = 16
	opts.MaxInspected = 2
	opts.Now = time.Now().Add(time.Hour)
	for pass := range 80 {
		accumulating := newTestStage(t, PayloadStageDownload, fmt.Sprintf("p-step-%04d", pass), []byte("temporary download"))
		if err := accumulating.Release(); err != nil {
			t.Fatal(err)
		}
		report, err := CollectPayloadStaging(t.Context(), opts)
		if err != nil {
			t.Fatal(err)
		}
		if failures := report.ErrorEntries(); len(failures) > 0 {
			t.Fatalf("native enumeration failure: %+v", failures)
		}
		if report.CursorError != "" {
			t.Fatalf("cursor persistence failed: %s", report.CursorError)
		}
		if report.Enumerated > 2*opts.MaxEnumerated || report.Inspected > 2*opts.MaxInspected {
			t.Fatalf("unbounded pass: %+v", report)
		}
		if _, err := os.Lstat(abandoned.Path); os.IsNotExist(err) {
			for _, stage := range stages {
				if stage != abandoned {
					if body, err := os.ReadFile(stage.Path); err != nil || string(body) != "stage" {
						t.Fatalf("live stage changed: %q %v", body, err)
					}
				}
			}
			return
		}
	}
	t.Fatal("held front window permanently starved abandoned staging")
}

func TestMalformedStageLeaseCannotAuthorizeDeletion(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	stage := newTestStage(t, PayloadStageCapture, "p-malformed", []byte("only local bytes"))
	stage.simulateCrash()
	if err := os.WriteFile(stage.leasePath, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	report, err := CollectPayloadStaging(t.Context(), PayloadCollectOptions{Apply: true, DB: database, Now: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	entry := entryFor(t, report, stage.StoredPath)
	if entry.Outcome != PayloadOutcomeError {
		t.Fatalf("malformed ownership was not reported as unknown: %+v", entry)
	}
	if body, err := os.ReadFile(stage.Path); err != nil || string(body) != "only local bytes" {
		t.Fatalf("unproven stage body changed: %q %v", body, err)
	}
	requireExists(t, stage.leasePath)
}
