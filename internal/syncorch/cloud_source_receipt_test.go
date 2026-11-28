package syncorch

import (
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

func pendingCloudSourceFixture(t *testing.T, hash string) (*sql.DB, int64, int64) {
	t.Helper()
	database := db.SetupTestDB(t)
	jobID, runID := createPlacedCloudJob(t, database, db.LaunchStatusCompleted)
	setCloudAttemptTerminal(t, database, runID, db.StatusCompleted, true)
	metadata := &db.JobMetadata{Source: &db.JobSourceMetadata{
		Pin: &db.JobSourcePinMetadata{Hash: hash, Roots: []db.JobSourcePinRootMetadata{{Hash: "root", R2Key: "sources/root.tar.gz"}}},
		Execution: &db.JobSourceExecutionMetadata{
			SubmittedIdentityKind: db.SourceIdentityManifestV2,
			SubmittedSHA256:       hash,
			DispatchMode:          "pinned_cloud_manifest", IdentityKind: db.SourceIdentityManifestV2,
			DispatchedSHA256: hash, Verification: db.SourceVerificationPending, RootCount: 1,
		},
	}}
	if err := db.SetJobAttemptMetadata(database, jobID, runID, metadata); err != nil {
		t.Fatal(err)
	}
	return database, jobID, runID
}

func cloudSourceReceiptClient(t *testing.T, objects map[string][]byte) (*r2.Client, *[]string) {
	t.Helper()
	var mutations []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodGet && req.URL.Query().Get("list-type") == "2" {
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated></ListBucketResult>`)
			return
		}
		if req.Method == http.MethodPut || req.Method == http.MethodDelete {
			mutations = append(mutations, req.Method+" "+req.URL.Path)
			w.Header().Set("ETag", `"stored"`)
			w.WriteHeader(http.StatusOK)
			return
		}
		body, ok := objects[req.URL.Path]
		if req.Method != http.MethodGet || !ok {
			http.NotFound(w, req)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)
	client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test-bucket", AccessKeyID: "access", SecretAccessKey: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	return client, &mutations
}

func cloudSourceObjects(jobID, runID int64, token, dispatched, verified string) map[string][]byte {
	prefix := "/test-bucket/" + r2keys.JobAttemptResultsPrefix(jobID, runID)
	return map[string][]byte{
		prefix + fmt.Sprintf("%d.completion.json", jobID): fmt.Appendf(nil,
			`{"run_id":%d,"completion_token":"%s","exit_code":0,"start_time":100,"end_time":200}`, runID, token),
		prefix + fmt.Sprintf("%d.meta", jobID): fmt.Appendf(nil,
			"completion_token=%s\njob_id=%d\nsource_dispatch_mode=pinned_cloud_manifest\nsource_identity_kind=%s\nsource_dispatched_sha256=%s\nsource_verified_sha256=%s\nsource_verification=verified\nsource_verified_at=150\nsource_root_count=1\nagent_version=cloud-receipt-test\n",
			token, jobID, db.SourceIdentityManifestV2, dispatched, verified),
	}
}

func cloudSourceExecution(t *testing.T, database *sql.DB, jobID, runID int64) *db.JobSourceExecutionMetadata {
	t.Helper()
	attempts, err := db.ListAttempts(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	for _, attempt := range attempts {
		if attempt.ID == runID {
			return attempt.Metadata.Source.Execution
		}
	}
	t.Fatalf("attempt %d not found", runID)
	return nil
}

func TestTargetedSyncBackfillsSettledCloudSourceReceiptAndConverges(t *testing.T) {
	hash := strings.Repeat("a", 64)
	database, jobID, runID := pendingCloudSourceFixture(t, hash)
	const token = "0123456789abcdef0123456789abcdef"
	client, _ := cloudSourceReceiptClient(t, cloudSourceObjects(jobID, runID, token, hash, hash))

	if updated := SyncTargetedCloudJobResultsWithClient(t.Context(), database, client, []int64{jobID}, false); updated != 1 {
		t.Fatalf("settled source backfill updates = %d, want 1", updated)
	}
	execution := cloudSourceExecution(t, database, jobID, runID)
	if execution.Verification != db.SourceVerificationVerified || execution.VerifiedSHA256 != hash ||
		execution.SubmittedSHA256 != hash || execution.VerifiedAt != 150 || execution.AgentVersion != "cloud-receipt-test" {
		t.Fatalf("ingested source execution = %+v", execution)
	}
	if updated := SyncTargetedCloudJobResultsWithClient(t.Context(), database, client, []int64{jobID}, false); updated != 0 {
		t.Fatalf("repeated settled source backfill updates = %d, want 0", updated)
	}
}

func TestTargetedSyncRefusesUnboundOrForeignCloudSourceEvidence(t *testing.T) {
	for _, tc := range []struct {
		name             string
		mutate           func(jobID, runID int64, hash string, objects map[string][]byte)
		wantVerification string
		wantUpdates      int
	}{
		{name: "missing receipt", mutate: func(jobID, runID int64, _ string, objects map[string][]byte) {
			delete(objects, "/test-bucket/"+r2keys.JobAttemptResultsPrefix(jobID, runID)+fmt.Sprintf("%d.meta", jobID))
		}, wantVerification: db.SourceVerificationPending},
		{name: "wrong token", mutate: func(jobID, runID int64, _ string, objects map[string][]byte) {
			key := "/test-bucket/" + r2keys.JobAttemptResultsPrefix(jobID, runID) + fmt.Sprintf("%d.meta", jobID)
			objects[key] = []byte(strings.Replace(string(objects[key]), "completion_token=", "completion_token=foreign-", 1))
		}, wantVerification: db.SourceVerificationPending},
		{name: "stale attempt", mutate: func(jobID, runID int64, _ string, objects map[string][]byte) {
			key := "/test-bucket/" + r2keys.JobAttemptResultsPrefix(jobID, runID) + fmt.Sprintf("%d.completion.json", jobID)
			objects[key] = []byte(strings.Replace(string(objects[key]), fmt.Sprintf(`"run_id":%d`, runID), fmt.Sprintf(`"run_id":%d`, runID+1), 1))
		}, wantVerification: db.SourceVerificationPending},
		{name: "wrong pin", mutate: func(jobID, runID int64, _ string, objects map[string][]byte) {
			key := "/test-bucket/" + r2keys.JobAttemptResultsPrefix(jobID, runID) + fmt.Sprintf("%d.meta", jobID)
			foreign := strings.Repeat("b", 64)
			objects[key] = []byte(strings.ReplaceAll(string(objects[key]), strings.Repeat("a", 64), foreign))
		}, wantVerification: db.SourceVerificationMismatch, wantUpdates: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hash := strings.Repeat("a", 64)
			database, jobID, runID := pendingCloudSourceFixture(t, hash)
			objects := cloudSourceObjects(jobID, runID, "0123456789abcdef0123456789abcdef", hash, hash)
			tc.mutate(jobID, runID, hash, objects)
			client, mutations := cloudSourceReceiptClient(t, objects)
			if updated := SyncTargetedCloudJobResultsWithClient(t.Context(), database, client, []int64{jobID}, false); updated != tc.wantUpdates {
				t.Fatalf("updates = %d, want %d", updated, tc.wantUpdates)
			}
			execution := cloudSourceExecution(t, database, jobID, runID)
			if execution.Verification != tc.wantVerification || execution.VerifiedSHA256 == hash && tc.wantVerification != db.SourceVerificationVerified || execution.SubmittedSHA256 != hash {
				t.Fatalf("foreign evidence changed source history incorrectly: %+v", execution)
			}
			if len(*mutations) != 0 {
				t.Fatalf("unresolved source receipt was settled: %v", *mutations)
			}
		})
	}
}

func TestRoutineSyncIncludesSettledSourcePendingAttempt(t *testing.T) {
	hash := strings.Repeat("a", 64)
	database, jobID, runID := pendingCloudSourceFixture(t, hash)
	if _, err := db.UpsertAttemptPublicationState(database, &db.AttemptPublicationState{
		AttemptID: runID, JobID: jobID, Sequence: 1, ObservedAt: time.Now().Unix(),
		ExecutionState: db.PublicationExecutionComplete, RequiredArtifactsState: db.PublicationStateReady, DrainState: db.PublicationStateReady,
	}); err != nil {
		t.Fatal(err)
	}
	included := func() bool {
		t.Helper()
		candidates, err := listCloudAttemptSyncCandidates(database, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		for _, candidate := range candidates {
			if candidate.JobID == jobID && candidate.RunID == runID {
				return true
			}
		}
		return false
	}
	if !included() {
		t.Fatal("settled terminal attempt with pending source provenance was skipped")
	}
	execution := cloudSourceExecution(t, database, jobID, runID)
	execution.Verification = db.SourceVerificationVerified
	execution.VerifiedSHA256 = hash
	execution.VerifiedAt = time.Now().Unix()
	if _, err := db.RecordAttemptSourceExecution(t.Context(), database, jobID, runID, *execution); err != nil {
		t.Fatal(err)
	}
	if included() {
		t.Fatal("resolved terminal source provenance remained in routine recovery")
	}
}
