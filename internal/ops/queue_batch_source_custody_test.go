package ops

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/remote"
)

func batchSourceCustodyJob(t *testing.T) (*sql.DB, int64) {
	t.Helper()
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp/source-custody", "true", "physical source custody")
	if err != nil {
		t.Fatal(err)
	}
	pin := &db.JobSourcePinMetadata{Hash: strings.Repeat("a", 64), Roots: []db.JobSourcePinRootMetadata{{Hash: strings.Repeat("b", 64)}}}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Source: &db.JobSourceMetadata{Pin: pin}}); err != nil {
		t.Fatal(err)
	}
	return database, jobID
}

func TestBatchSourceVerificationRequiresPhysicalAttemptIdentity(t *testing.T) {
	for _, tc := range []struct {
		name      string
		unbound   bool
		stale     bool
		wrongHash bool
		want      string
	}{
		{name: "unbound matching closure", unbound: true},
		{name: "unbound different closure", unbound: true, wrongHash: true},
		{name: "superseded attempt with matching closure", stale: true},
		{name: "current verified closure", want: db.SourceVerificationVerified},
		{name: "current mismatching closure", wrongHash: true, want: db.SourceVerificationMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database, jobID := batchSourceCustodyJob(t)
			mockSSHFunc(t, func(string, string) (string, string, int) { return "", "", 0 })
			first, err := db.GetJobByID(database, jobID)
			if err != nil || first.LatestRunID == nil {
				t.Fatalf("load physical attempt: job=%+v err=%v", first, err)
			}
			runID := *first.LatestRunID
			if tc.stale {
				if _, err := db.CreateAttempt(database, jobID, "host-alpha", nil, db.StatusQueued); err != nil {
					t.Fatal(err)
				}
				if err := db.SetJobMetadata(database, jobID, first.Metadata); err != nil {
					t.Fatal(err)
				}
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if tc.unbound {
				runID = 0
			}
			observedHash := strings.Repeat("a", 64)
			if tc.wrongHash {
				observedHash = strings.Repeat("c", 64)
			}
			line := fmt.Sprintf("JOB|%d|RUNNING|2|pinned_inventory_manifest|source_manifest_v2|%s|%s|verified|200|agent|1",
				jobID, observedHash, observedHash)
			if runID > 0 {
				line += fmt.Sprintf("|run-v1|%d", runID)
			}
			status := parseQueueBatchStatusOutput(line, 1)[jobID]
			if _, err := applyBatchStatuses(database, []int64{jobID}, map[int64]*db.Job{jobID: job}, map[int64]queueBatchStatus{jobID: status}, time.Second); err != nil {
				t.Fatal(err)
			}
			got, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if got.Metadata.Source.Pin.Hash != strings.Repeat("a", 64) {
				t.Fatal("worker observation changed the submitted closure")
			}
			if tc.want == "" {
				if got.Metadata.Source.Execution != nil {
					t.Fatalf("unattributable observation became current execution evidence: %+v", got.Metadata.Source.Execution)
				}
				if got.GPUDevice() != "" {
					t.Fatalf("unattributable observation reserved a current device: %q", got.GPUDevice())
				}
				return
			}
			if got.Metadata.Source.Execution == nil || got.Metadata.Source.Execution.Verification != tc.want {
				t.Fatalf("physical source verification=%+v, want %s", got.Metadata.Source.Execution, tc.want)
			}
			if got.GPUDevice() != "2" {
				t.Fatalf("exact-run SSH observation lost its occupied device: %q", got.GPUDevice())
			}
		})
	}
}

func TestBatchSourceAndGPUObservationsPreserveFreshAttemptMetadata(t *testing.T) {
	database, jobID := batchSourceCustodyJob(t)
	stale, err := db.GetJobByID(database, jobID)
	if err != nil || stale.LatestRunID == nil {
		t.Fatalf("capture physical attempt: job=%+v err=%v", stale, err)
	}
	freshPin := strings.Repeat("d", 64)
	if _, err := database.Exec(`UPDATE job_attempts SET job_metadata=json_set(job_metadata,
		'$.source.pin.hash', ?, '$.source.future_claim', 'preserve-source',
		'$.resource', json('{"future_metric":42}'), '$.future_namespace', 'preserve-root') WHERE id=?`, freshPin, *stale.LatestRunID); err != nil {
		t.Fatal(err)
	}
	status := queueBatchStatus{State: queueStateRunning, RunID: *stale.LatestRunID,
		FromR2: true, Mtime: time.Now().Unix(), GPUDevices: "2",
		Source: &db.JobSourceExecutionMetadata{
			DispatchMode: "pinned_inventory_manifest", IdentityKind: db.SourceIdentityManifestV2,
			DispatchedSHA256: freshPin, VerifiedSHA256: freshPin, Verification: db.SourceVerificationVerified,
			VerifiedAt: 200, RootCount: 1,
		}}
	if _, err := applyBatchStatuses(database, []int64{jobID}, map[int64]*db.Job{jobID: stale}, map[int64]queueBatchStatus{jobID: status}, time.Second); err != nil {
		t.Fatal(err)
	}
	var pin, submitted, verified, sourceFuture, devices, rootFuture, verification string
	var metric int
	if err := database.QueryRow(`SELECT json_extract(job_metadata,'$.source.pin.hash'),
		json_extract(job_metadata,'$.source.execution.submitted_sha256'),
		json_extract(job_metadata,'$.source.execution.verified_sha256'),
		json_extract(job_metadata,'$.source.execution.verification'),
		json_extract(job_metadata,'$.source.future_claim'),
		json_extract(job_metadata,'$.resource.gpu_devices'),
		json_extract(job_metadata,'$.resource.future_metric'),
		json_extract(job_metadata,'$.future_namespace') FROM job_attempts WHERE id=?`, *stale.LatestRunID).
		Scan(&pin, &submitted, &verified, &verification, &sourceFuture, &devices, &metric, &rootFuture); err != nil {
		t.Fatal(err)
	}
	if pin != freshPin || submitted != freshPin || verified != freshPin || verification != db.SourceVerificationVerified {
		t.Fatalf("observation used/clobbered stale submitted custody: pin=%s submitted=%s verified=%s state=%s", pin, submitted, verified, verification)
	}
	if sourceFuture != "preserve-source" || rootFuture != "preserve-root" || metric != 42 || devices != "2" {
		t.Fatalf("source/GPU observations replaced unrelated current metadata: source=%s root=%s metric=%d devices=%s", sourceFuture, rootFuture, metric, devices)
	}
}

func TestSingleJobGPUObservationRequiresPhysicalMetadataOwner(t *testing.T) {
	for _, mode := range []string{"current", "paused", "concurrent"} {
		for _, owner := range []string{"current", "legacy", "invalid", "other job", "superseded"} {
			t.Run(mode+"/"+owner, func(t *testing.T) {
				database, jobID := batchSourceCustodyJob(t)
				mockSSHFunc(t, func(string, string) (string, string, int) { return "", "", 0 })
				job, err := db.GetJobByID(database, jobID)
				if err != nil || job.LatestRunID == nil {
					t.Fatalf("load physical attempt: job=%+v err=%v", job, err)
				}
				observedRunID := *job.LatestRunID
				var otherID int64
				if owner == "other job" {
					otherID, err = db.RecordQueued(database, "host-alpha", "/tmp/other", "true", "other")
					if err != nil {
						t.Fatal(err)
					}
					other, err := db.GetJobByID(database, otherID)
					if err != nil || other.LatestRunID == nil {
						t.Fatalf("load other attempt: job=%+v err=%v", other, err)
					}
					observedRunID = *other.LatestRunID
				}
				if owner == "superseded" {
					if _, err := db.CreateAttempt(database, jobID, "host-alpha", nil, db.StatusQueued); err != nil {
						t.Fatal(err)
					}
					job, err = db.GetJobByID(database, jobID)
					if err != nil {
						t.Fatal(err)
					}
				}
				metadata := fmt.Sprintf("run_id=%d\ngpu_devices=2\n", observedRunID)
				if owner == "legacy" {
					metadata = "gpu_devices=2\n"
				} else if owner == "invalid" {
					metadata = "run_id=bad\ngpu_devices=2\n"
				}
				restore := setQueueRemoteClientForTesting(mockQueueRemote{metadata: metadata})
				defer restore()
				prober := &remote.MockProber{
					CompletedResult: remote.ProbeFalse,
					CurrentResult:   remote.ProbeTrue,
					ProcessResult:   remote.ProbeUnknown,
				}
				switch mode {
				case "paused":
					prober.CurrentResult = remote.ProbeFalse
					prober.PausedResult = remote.ProbeTrue
				case "concurrent":
					prober.CurrentResult = remote.ProbeFalse
					prober.ProcessResult = remote.ProbeTrue
				}
				if _, err := SyncQueueRunnerJobWithProber(database, job, prober, &remote.MockHost{}, SyncOptions{Timeout: time.Second, SkipSamples: true}); err != nil {
					t.Fatal(err)
				}
				fresh, err := db.GetJobByID(database, jobID)
				if err != nil {
					t.Fatal(err)
				}
				want := ""
				if owner == "current" {
					want = "2"
				}
				if fresh.GPUDevice() != want {
					t.Fatalf("current reservation=%q want %q", fresh.GPUDevice(), want)
				}
				if otherID != 0 {
					other, err := db.GetJobByID(database, otherID)
					if err != nil || other.GPUDevice() != "" {
						t.Fatalf("observation for another job mutated its reservation: job=%+v err=%v", other, err)
					}
				}
			})
		}
	}
}
