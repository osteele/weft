package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/controlplane"
)

// Regression coverage for protocol-6 receiver admission (wb281): an agent
// that advertises protocol 6 must not give a pre-cutover or contradictory
// payload shared-layout execution. Every case drives the real receiver
// (drainGraceJobRequests) and checks that a refused request leaves no
// filesystem or command side effect — no source download, no extraction, no
// staging phase — and is decided with the never-started rejection receipt.

// receiverRequest is the jobs request a controller sends for jobs: one
// source update per mount, exactly as reuse payloads are built.
func receiverRequest(jobs ...cloud.AgentJob) controlplane.GraceJobsRequest {
	req := controlplane.GraceJobsRequest{Jobs: jobs}
	for _, job := range jobs {
		for _, mount := range job.SourceMounts {
			req.Sources = append(req.Sources, controlplane.SourceUpdate{RemoteDir: mount.RemoteDir, R2Key: mount.R2Key})
		}
	}
	return req
}

// receiverFixture installs the fake R2 grace store and source objects, and
// records every rclone invocation, so a test can prove nothing was fetched.
func receiverFixture(t *testing.T) (*fakeGraceStore, string) {
	t.Helper()
	invocations := filepath.Join(t.TempDir(), "rclone.log")
	t.Setenv("RCLONE_INVOCATION_LOG", invocations)
	resetSourceUpdateState(t)
	installIsolationPins(t)
	return installFakeGraceStore(t), invocations
}

func TestReceiverRefusesNonProtocol6PayloadsBeforeSideEffects(t *testing.T) {
	for _, tc := range []struct {
		name  string
		build func(base string) controlplane.GraceJobsRequest
	}{
		{"pre-cutover shared project layout", func(base string) controlplane.GraceJobsRequest {
			shared := filepath.Join(base, "workspace", "project")
			return receiverRequest(cloud.AgentJob{ID: 61, RunID: 610, Command: "true", Dir: shared,
				SourceMounts: []cloud.SourceMount{{RemoteDir: shared, R2Key: isolationProjectPin}}})
		}},
		{"protocol-5 payload without a physical attempt id", func(base string) controlplane.GraceJobsRequest {
			job := isolationAttempt(base, 62, 620)
			job.RunID = 0
			return receiverRequest(job)
		}},
		{"missing project directory", func(base string) controlplane.GraceJobsRequest {
			return receiverRequest(cloud.AgentJob{ID: 63, RunID: 630, Command: "true"})
		}},
		{"another job's attempt tree", func(base string) controlplane.GraceJobsRequest {
			job := isolationAttempt(base, 65, 650)
			job.ID = 64
			return receiverRequest(job)
		}},
		{"another physical attempt of the same job", func(base string) controlplane.GraceJobsRequest {
			job := isolationAttempt(base, 66, 660)
			job.RunID = 661
			return receiverRequest(job)
		}},
		{"mount climbing out of the tree", func(base string) controlplane.GraceJobsRequest {
			job := isolationAttempt(base, 67, 670)
			job.SourceMounts[1].RemoteDir = job.Dir + "/../../shared-lib"
			return receiverRequest(job)
		}},
		{"mount outside the tree", func(base string) controlplane.GraceJobsRequest {
			job := isolationAttempt(base, 67, 671)
			job.SourceMounts[1].RemoteDir = filepath.Join(base, "workspace", "lib")
			return receiverRequest(job)
		}},
		{"mount over the attempt environment", func(base string) controlplane.GraceJobsRequest {
			job := isolationAttempt(base, 68, 680)
			job.SourceMounts[1].RemoteDir = filepath.Join(filepath.Dir(job.Dir), cloud.AttemptEnvironmentDirName)
			return receiverRequest(job)
		}},
		{"source update aimed at another tree", func(base string) controlplane.GraceJobsRequest {
			req := receiverRequest(isolationAttempt(base, 69, 690))
			req.Sources = append(req.Sources, controlplane.SourceUpdate{
				RemoteDir: isolationAttempt(base, 70, 700).Dir, R2Key: isolationProjectPin,
			})
			return req
		}},
		{"relative project directory", func(base string) controlplane.GraceJobsRequest {
			return receiverRequest(cloud.AgentJob{ID: 71, RunID: 710, Command: "true",
				Dir: filepath.Join(cloud.AttemptDirName(71, 710), "project")})
		}},
		{"source manifest contradicts its roots", func(base string) controlplane.GraceJobsRequest {
			job := isolationAttempt(base, 72, 720)
			job.SourceManifestSHA256 = strings.Repeat("c", 64)
			job.SourceRootCount = 1
			return receiverRequest(job)
		}},
		{"two jobs naming one tree", func(base string) controlplane.GraceJobsRequest {
			return receiverRequest(isolationAttempt(base, 73, 730), isolationAttempt(base, 73, 730))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, invocations := receiverFixture(t)
			const instanceID int64 = 9601
			base := t.TempDir()
			store.putJobsRequest(t, instanceID, "req-refused", tc.build(base))

			var phases []string
			jobs, err := drainGraceJobRequests("test-bucket", instanceID, func(phase string) { phases = append(phases, phase) })
			if err != nil {
				t.Fatalf("drainGraceJobRequests: %v", err)
			}
			if len(jobs) != 0 {
				t.Fatalf("admitted %+v; a payload without its own exact-attempt tree must never run", jobs)
			}
			ack, ok := store.ack(t, instanceID, "req-refused")
			if !ok || ack.Accepted || ack.Kind != controlplane.GraceCommandJobs || !strings.Contains(ack.Message, "refused before start") {
				t.Fatalf("ack = %+v (present=%v), want the never-started jobs rejection", ack, ok)
			}
			if store.hasJobsRequest(instanceID, "req-refused") {
				t.Fatal("refused request left queued: it would be retried instead of released")
			}
			if len(phases) != 0 {
				t.Fatalf("refused request reported staging phases %v", phases)
			}
			if _, err := os.Stat(invocations); !errors.Is(err, os.ErrNotExist) {
				data, _ := os.ReadFile(invocations)
				t.Fatalf("refused request fetched from R2:\n%s", data)
			}
			entries, err := os.ReadDir(base)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 0 {
				t.Fatalf("refused request created %v under the rental workspace", entries)
			}
		})
	}
}

// A refused request never holds back a well-formed one behind it, and the
// well-formed protocol-6 request is admitted and extracted into exactly its
// own tree.
func TestReceiverAdmitsWellFormedProtocol6Attempt(t *testing.T) {
	store, _ := receiverFixture(t)
	const instanceID int64 = 9602
	base := t.TempDir()
	sharedDir := filepath.Join(base, "workspace", "project")
	store.putJobsRequest(t, instanceID, "1-shared", receiverRequest(cloud.AgentJob{ID: 80, RunID: 800, Command: "true", Dir: sharedDir,
		SourceMounts: []cloud.SourceMount{{RemoteDir: sharedDir, R2Key: isolationProjectPin}}}))
	attempt := isolationAttempt(base, 81, 810)
	attempt.Command = "python train.py"
	store.putJobsRequest(t, instanceID, "2-attempt", receiverRequest(attempt))

	var phases []string
	jobs, err := drainGraceJobRequests("test-bucket", instanceID, func(phase string) { phases = append(phases, phase) })
	if err != nil {
		t.Fatalf("drainGraceJobRequests: %v", err)
	}
	if len(jobs) != 1 || jobs[0].ID != attempt.ID || jobs[0].RunID != attempt.RunID {
		t.Fatalf("jobs = %+v, want only the exact-attempt job %d run %d", jobs, attempt.ID, attempt.RunID)
	}
	store.requireAccepted(t, instanceID, "2-attempt")
	if ack, ok := store.ack(t, instanceID, "1-shared"); !ok || ack.Accepted {
		t.Fatalf("shared-layout ack = %+v (present=%v), want rejection", ack, ok)
	}
	assertAbsent(t, sharedDir, "shared-layout project directory")
	if got := readIsolationFile(t, filepath.Join(attempt.Dir, "train.py")); got != "print('pinned')\n" {
		t.Fatalf("admitted project = %q, want its pinned source", got)
	}
	if got := readIsolationFile(t, filepath.Join(attempt.SourceMounts[1].RemoteDir, "lib.py")); got != "VALUE = 1\n" {
		t.Fatalf("admitted sibling = %q, want its pinned source", got)
	}
	if root := attemptTreeRoot(jobs[0]); root != filepath.Join(base, cloud.AttemptDirName(attempt.ID, attempt.RunID)) {
		t.Fatalf("admitted job's tree = %q", root)
	}
	for _, phase := range phases {
		if phase != "staging:81" {
			t.Fatalf("phases = %v, want only the admitted job's staging", phases)
		}
	}
}
