package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/db"
)

func TestRentalRetirementPreservesPendingRequestAndSource(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("HOME", t.TempDir())
	tarballs := t.TempDir()
	writeSourceTarball(t, tarballs, "v1.tar.gz", map[string]string{"version.txt": "original\n"})
	writeSourceTarball(t, tarballs, "v2.tar.gz", map[string]string{"version.txt": "replacement\n"})
	installSourceObjectRclone(t, tarballs)
	resetSourceUpdateState(t)
	store := installFakeGraceStore(t)
	const instanceID int64 = 9921
	job := cloud.AgentJob{ID: 621, RunID: 721}
	workDir := attemptProjectDir(t.TempDir(), job)
	if err := applySourceUpdate("", controlplane.SourceUpdate{RemoteDir: workDir, R2Key: "sources/v1.tar.gz"}); err != nil {
		t.Fatal(err)
	}
	if err := rentalAdmissionFailure("", instanceID); err != nil {
		t.Fatalf("fresh native owner refused: %v", err)
	}
	if err := retireRentalAdmission("", instanceID, 611, 711, db.FailureReasonInfraTorchEnvironmentTimeout); err != nil {
		t.Fatal(err)
	}
	store.putJobsRequest(t, instanceID, "later", pinnedJobsRequest(job, workDir, "sources/v2.tar.gz"))
	requestKey := controlplane.GraceJobRequest(instanceID, "later")
	before := store.objects[requestKey]
	for pass := 0; pass < 2; pass++ {
		if pass == 1 {
			resetGraceJobDecisions(t)
		}
		jobs, err := drainGraceJobRequests("", instanceID, nil)
		if !errors.Is(err, errRentalAdmissionClosed) || len(jobs) != 0 {
			t.Fatalf("retired admission jobs=%+v err=%v", jobs, err)
		}
		body, err := os.ReadFile(filepath.Join(workDir, "version.txt"))
		if err != nil {
			t.Fatal(err)
		}
		if string(body) != "original\n" {
			t.Fatalf("retired rental replaced source with %q", body)
		}
		if body, ok := store.objects[requestKey]; !ok || body != before {
			t.Fatal("retirement discarded or rewrote an unadmitted request")
		}
		if _, ok := store.objects[controlplane.GraceCommandAckKey(instanceID, "later")]; ok {
			t.Fatal("retired rental acknowledged a new attempt")
		}
	}
	// Retirement names one rental, not its bucket or physical machine.
	healthy := cloud.AgentJob{ID: 622, RunID: 722}
	healthyDir := attemptProjectDir(t.TempDir(), healthy)
	store.putJobsRequest(t, instanceID+1, "healthy", pinnedJobsRequest(healthy, healthyDir, "sources/v2.tar.gz"))
	jobs, err := drainGraceJobRequests("", instanceID+1, nil)
	if err != nil || len(jobs) != 1 || jobs[0].RunID != healthy.RunID {
		t.Fatalf("independent native rental lost progress: jobs=%+v err=%v", jobs, err)
	}
	body, err := os.ReadFile(filepath.Join(healthyDir, "version.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "replacement\n" {
		t.Fatalf("healthy rental failed actual source materialization: %q", body)
	}
	if err := rentalAdmissionFailure("other-bucket", instanceID); err != nil {
		t.Fatalf("retirement crossed the R2 namespace: %v", err)
	}
}

func TestRentalAdmissionUnknownOwnershipRetainsEvidence(t *testing.T) {
	for _, tc := range []struct {
		name    string
		alter   func(*rentalRetirement)
		partial bool
	}{
		{name: "incomplete write", partial: true},
		{name: "wrong rental", alter: func(r *rentalRetirement) { r.InstanceID++ }},
		{name: "wrong bucket", alter: func(r *rentalRetirement) { r.Bucket = "different" }},
		{name: "missing physical attempt", alter: func(r *rentalRetirement) { r.RunID = 0 }},
		{name: "unsupported version", alter: func(r *rentalRetirement) { r.Version++ }},
		{name: "user exit is not environment evidence", alter: func(r *rentalRetirement) { r.Reason = "exit_124" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("XDG_STATE_HOME", t.TempDir())
			t.Setenv("HOME", t.TempDir())
			const instanceID int64 = 9931
			record := rentalRetirement{Version: 1, Bucket: "bucket", InstanceID: instanceID, JobID: 631, RunID: 731, Reason: db.FailureReasonInfraTorchEnvironmentTimeout}
			if tc.alter != nil {
				tc.alter(&record)
			}
			body, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			if tc.partial {
				body = []byte("{")
			}
			path, err := rentalRetirementPath("bucket", instanceID)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, body, 0600); err != nil {
				t.Fatal(err)
			}
			if jobs, err := drainGraceJobRequests("bucket", instanceID, nil); err == nil || errors.Is(err, errRentalAdmissionClosed) || len(jobs) != 0 {
				t.Fatalf("unknown owner was treated as usable or confirmed retirement: jobs=%+v err=%v", jobs, err)
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(body, after) {
				t.Fatal("unknown ownership evidence was overwritten")
			}
		})
	}
}
