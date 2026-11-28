package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/runner"
)

// fakeGraceStore is the R2 boundary for the agent's grace control plane:
// an in-memory object store behind graceR2List/Get/Put/Delete. Everything
// above it (request parsing, source application, admission, acks) is the
// real module code.
type fakeGraceStore struct {
	mu         sync.Mutex
	objects    map[string]string
	failPut    func(key string) bool
	failGet    func(key string) bool
	failDelete func(key string) bool
	onList     func(prefix string)
}

func (s *fakeGraceStore) GetObject(_ context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failGet != nil && s.failGet(key) {
		return nil, errors.New("injected R2 get failure")
	}
	body, ok := s.objects[key]
	if !ok {
		return nil, controlplane.ErrControlObjectNotFound
	}
	return []byte(body), nil
}

func (s *fakeGraceStore) PutObject(_ context.Context, key string, reader io.Reader, _ string) error {
	body, err := io.ReadAll(reader)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failPut != nil && s.failPut(key) {
		return errors.New("injected R2 put failure")
	}
	s.objects[key] = string(body)
	return nil
}

func (s *fakeGraceStore) DeleteObject(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failDelete != nil && s.failDelete(key) {
		return errors.New("injected R2 delete failure")
	}
	delete(s.objects, key)
	return nil
}

func resetGraceJobDecisions(t *testing.T) {
	t.Helper()
	graceJobsMu.Lock()
	previous := graceDecidedJobs
	graceDecidedJobs = make(map[string]struct{})
	graceJobsMu.Unlock()
	t.Cleanup(func() {
		graceJobsMu.Lock()
		graceDecidedJobs = previous
		graceJobsMu.Unlock()
	})
}

func installFakeGraceStore(t *testing.T) *fakeGraceStore {
	t.Helper()
	resetGraceJobDecisions(t)
	s := &fakeGraceStore{objects: map[string]string{}}
	prevList, prevRecursive, prevGet, prevPut, prevDelete := graceR2List, graceR2ListRecursive, graceR2Get, graceR2Put, graceR2Delete
	t.Cleanup(func() {
		graceR2List, graceR2ListRecursive, graceR2Get, graceR2Put, graceR2Delete = prevList, prevRecursive, prevGet, prevPut, prevDelete
	})
	list := func(_ string, prefix string, recursive bool) ([]string, error) {
		s.mu.Lock()
		var names []string
		for key := range s.objects {
			if rest, ok := strings.CutPrefix(key, prefix); ok && rest != "" && (recursive || !strings.Contains(rest, "/")) {
				names = append(names, rest)
			}
		}
		hook := s.onList
		s.mu.Unlock()
		sort.Strings(names)
		if hook != nil {
			hook(prefix)
		}
		return names, nil
	}
	graceR2List = func(_ context.Context, bucket, prefix string) ([]string, error) { return list(bucket, prefix, false) }
	graceR2ListRecursive = func(_ context.Context, bucket, prefix string) ([]string, error) { return list(bucket, prefix, true) }
	graceR2Get = func(_ context.Context, _ string, key string) (string, error) {
		body, err := s.GetObject(context.Background(), key)
		if errors.Is(err, controlplane.ErrControlObjectNotFound) {
			return "", nil
		}
		return string(body), err
	}
	graceR2Put = func(_ context.Context, _ string, key, body string) error {
		return s.PutObject(context.Background(), key, strings.NewReader(body), "application/json")
	}
	graceR2Delete = func(_ context.Context, _ string, key string) error {
		return s.DeleteObject(context.Background(), key)
	}
	return s
}

func (s *fakeGraceStore) putJobsRequest(t *testing.T, instanceID int64, requestID string, req controlplane.GraceJobsRequest) {
	t.Helper()
	data, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.objects[controlplane.GraceJobRequest(instanceID, requestID)] = string(data)
	s.mu.Unlock()
}

func (s *fakeGraceStore) hasJobsRequest(instanceID int64, requestID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.objects[controlplane.GraceJobRequest(instanceID, requestID)]
	return ok
}

func (s *fakeGraceStore) jobsRequestCount(instanceID int64) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for key := range s.objects {
		if strings.HasPrefix(key, controlplane.GraceJobsPrefix(instanceID)) {
			n++
		}
	}
	return n
}

func (s *fakeGraceStore) ack(t *testing.T, instanceID int64, requestID string) (controlplane.GraceCommandAck, bool) {
	t.Helper()
	s.mu.Lock()
	body, ok := s.objects[controlplane.GraceCommandAckKey(instanceID, requestID)]
	s.mu.Unlock()
	if !ok {
		return controlplane.GraceCommandAck{}, false
	}
	var ack controlplane.GraceCommandAck
	if err := json.Unmarshal([]byte(body), &ack); err != nil {
		t.Fatalf("decode ack %s: %v", requestID, err)
	}
	return ack, true
}

func (s *fakeGraceStore) requireAccepted(t *testing.T, instanceID int64, requestID string) {
	t.Helper()
	ack, ok := s.ack(t, instanceID, requestID)
	if !ok || !ack.Accepted || ack.RequestID != requestID || ack.Kind != controlplane.GraceCommandJobs {
		t.Fatalf("ack for %s = %+v (present=%v), want exact accepted jobs ack", requestID, ack, ok)
	}
}

func (s *fakeGraceStore) rejectedAcks(t *testing.T, instanceID int64) []controlplane.GraceCommandAck {
	t.Helper()
	s.mu.Lock()
	var bodies []string
	for key, body := range s.objects {
		if strings.HasPrefix(key, controlplane.GraceCommandAcksPrefix(instanceID)) {
			bodies = append(bodies, body)
		}
	}
	s.mu.Unlock()
	var out []controlplane.GraceCommandAck
	for _, body := range bodies {
		var ack controlplane.GraceCommandAck
		if err := json.Unmarshal([]byte(body), &ack); err != nil {
			t.Fatal(err)
		}
		if !ack.Accepted {
			out = append(out, ack)
		}
	}
	return out
}

// installSourceObjectRclone serves source tarballs by basename from
// tarballDir for `rclone copyto` and accepts every other R2 call as a no-op,
// so best-effort diagnostics never reach a network.
func installSourceObjectRclone(t *testing.T, tarballDir string) {
	t.Helper()
	binDir := filepath.Join(t.TempDir(), "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	script := `#!/bin/sh
case "$1" in
  copyto)
    key="${2#*/}"
    mkdir -p "$(dirname "$3")"
    cp "$TARBALL_DIR/$(basename "$key")" "$3"
    ;;
  rcat)
    cat > /dev/null
    ;;
esac
exit 0
`
	if err := os.WriteFile(filepath.Join(binDir, "rclone"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TARBALL_DIR", tarballDir)
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func readFileString(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(data)
}

func pinnedJobsRequest(job cloud.AgentJob, workDir, sourceKey string) controlplane.GraceJobsRequest {
	job.Dir = workDir
	job.SetupPolicy = "none"
	job.SourceMounts = []cloud.SourceMount{{RemoteDir: workDir, R2Key: sourceKey}}
	return controlplane.GraceJobsRequest{
		Jobs:    []cloud.AgentJob{job},
		Sources: []controlplane.SourceUpdate{{RemoteDir: workDir, R2Key: sourceKey}},
	}
}

// attemptProjectDir is job's exact-attempt project directory beneath base,
// the layout a protocol-6 controller names (cloud.AttemptSourceDir).
func attemptProjectDir(base string, job cloud.AgentJob) string {
	return filepath.Join(base, cloud.AttemptDirName(job.ID, job.RunID), "project")
}

// TestPinnedSourceHandoffAcrossActiveJobFinalDrainAndCleanup drives the real
// job sequence through the 2026-10-31 failure shape with every attempt in its
// own exact-attempt tree:
//
//  1. job A runs against source v1 while job B arrives pinned to v2. B names
//     its own tree, so nothing about A's tree blocks it, and A's tree stays
//     v1; B is admitted at the next admission boundary and runs against v2.
//  2. Job C (pinned to v3) arrives during B's post-job upload. The final
//     admission boundary may take it; otherwise it remains in R2 for the
//     next handoff sequence. An accepted job must never disappear between
//     sequences, and all three jobs must execute against their own pins.
//  3. Cleanup removes every attempt's tree and forgets its registry entry, so
//     a late request D with C's source materializes its own tree before it
//     runs.
func TestPinnedSourceHandoffAcrossActiveJobFinalDrainAndCleanup(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	installRetainedPublicationFakes(t)
	tarballDir := t.TempDir()
	for _, v := range []string{"v1", "v2", "v3"} {
		writeSourceTarball(t, tarballDir, v+".tar.gz", map[string]string{"version.txt": v + "\n"})
	}
	installSourceObjectRclone(t, tarballDir)
	resetSourceUpdateState(t)
	store := installFakeGraceStore(t)

	const instanceID int64 = 8909
	base := t.TempDir()
	outDir := t.TempDir()
	startedFifo := filepath.Join(outDir, "a.started")
	releaseFifo := filepath.Join(outDir, "a.release")
	for _, fifo := range []string{startedFifo, releaseFifo} {
		if err := syscall.Mkfifo(fifo, 0o600); err != nil {
			t.Fatalf("mkfifo %s: %v", fifo, err)
		}
	}
	// Every command runs in its own project directory and reports the
	// version its own tree holds.
	catVersion := func(name string) string {
		return fmt.Sprintf("cat version.txt > %q", filepath.Join(outDir, name+".txt"))
	}
	jobA := cloud.AgentJob{ID: 18763, RunID: 1, Command: catVersion("a") +
		fmt.Sprintf(" && printf started > %q && cat %q > /dev/null", startedFifo, releaseFifo)}
	jobB := cloud.AgentJob{ID: 18770, RunID: 2, Command: catVersion("b")}
	jobC := cloud.AgentJob{ID: 18721, RunID: 3, Command: catVersion("c")}
	jobD := cloud.AgentJob{ID: 18724, RunID: 4, Command: catVersion("d")}
	dirA, dirB, dirC, dirD := attemptProjectDir(base, jobA), attemptProjectDir(base, jobB), attemptProjectDir(base, jobC), attemptProjectDir(base, jobD)

	store.putJobsRequest(t, instanceID, "req-a", pinnedJobsRequest(jobA, dirA, "sources/v1.tar.gz"))
	initial, err := drainGraceJobRequests("", instanceID, nil)
	if err != nil || len(initial) != 1 || initial[0].ID != jobA.ID {
		t.Fatalf("initial admission = %+v (%v), want job A", initial, err)
	}
	store.requireAccepted(t, instanceID, "req-a")

	// C arrives during B's diagnostics upload, after its loop-bottom drain
	// has listed the queue. Its arrival may precede or follow the final
	// admission boundary, which deliberately does not wait for unrelated
	// attempts' uploads.
	var readyPhases atomic.Int32
	var armed atomic.Bool
	lastLoopDrain := make(chan struct{})
	var lastLoopDrainOnce sync.Once
	store.onList = func(prefix string) {
		if prefix == controlplane.GraceJobsPrefix(instanceID) && armed.Load() {
			lastLoopDrainOnce.Do(func() { close(lastLoopDrain) })
		}
	}
	fakeResults := uploadJobResultsForAgent
	t.Cleanup(func() { uploadJobResultsForAgent = fakeResults })
	uploadJobResultsForAgent = func(bucket string, jobID, runID int64, logDir string) runner.UploadSummary {
		if jobID == jobB.ID {
			<-lastLoopDrain
			store.putJobsRequest(t, instanceID, "req-c", pinnedJobsRequest(jobC, dirC, "sources/v3.tar.gz"))
		}
		return fakeResults(bucket, jobID, runID, logDir)
	}

	cfg := jobSequenceConfig{
		InstanceID: instanceID, LogDir: t.TempDir(), StartTime: time.Now(),
		OnPhase: func(phase string) {
			// The second ready_for_next_job is B's (A is first; C is not
			// queued yet), and the drain right after it is the last in-loop
			// drain before the final boundary.
			if phase == "ready_for_next_job" && readyPhases.Add(1) == 2 {
				armed.Store(true)
			}
		},
	}
	done := make(chan jobSequenceResult, 1)
	go func() { done <- runJobSequence(initial, cfg) }()

	started := make(chan string, 1)
	go func() {
		data, _ := os.ReadFile(startedFifo)
		started <- string(data)
	}()
	select {
	case <-started:
	case res := <-done:
		t.Fatalf("sequence ended before job A started: %+v", res)
	}

	// A is executing with v1. B (v2) arrives for its own tree; the
	// sequence's next admission boundary takes it.
	store.putJobsRequest(t, instanceID, "req-b", pinnedJobsRequest(jobB, dirB, "sources/v2.tar.gz"))
	if got := readFileString(t, filepath.Join(dirA, "version.txt")); got != "v1\n" {
		t.Fatalf("A's tree changed mid-run: version.txt = %q", got)
	}

	if err := os.WriteFile(releaseFifo, []byte("go"), 0o600); err != nil {
		t.Fatal(err)
	}
	res := <-done
	manifests := []*runner.InstanceCompletionManifest{res.CompletionManifest}
	late, err := drainGraceJobRequests("", instanceID, nil)
	if err != nil {
		t.Fatalf("drain next handoff sequence: %v", err)
	}
	if len(late) > 0 {
		followup := runJobSequence(late, cfg)
		manifests = append(manifests, followup.CompletionManifest)
		mergeJobSequenceResult(&res, followup, nil)
	}
	if res.AnyFailed || res.AnyCanceled || res.StartedJobCount != 3 {
		t.Fatalf("sequence result = %+v, want A, B and C run once each", res)
	}
	for name, want := range map[string]string{"a": "v1\n", "b": "v2\n", "c": "v3\n"} {
		if got := readFileString(t, filepath.Join(outDir, name+".txt")); got != want {
			t.Fatalf("job %s ran against %q, want its own pin %q", name, got, want)
		}
	}
	for _, id := range []string{"req-b", "req-c"} {
		store.requireAccepted(t, instanceID, id)
	}
	if rejected := store.rejectedAcks(t, instanceID); len(rejected) != 0 {
		t.Fatalf("well-formed attempt requests produced rejections: %+v", rejected)
	}
	if n := store.jobsRequestCount(instanceID); n != 0 {
		t.Fatalf("%d jobs request(s) left unconsumed on the completed sequence", n)
	}
	completed := make(map[int64]int)
	for _, manifest := range manifests {
		if manifest == nil {
			t.Fatal("sequence did not publish a completion manifest")
		}
		for _, job := range manifest.Jobs {
			completed[job.JobID] = job.ExitCode
		}
	}
	for _, job := range []cloud.AgentJob{jobA, jobB, jobC} {
		if exitCode, ok := completed[job.ID]; !ok || exitCode != 0 {
			t.Fatalf("job %d completion present=%t exit=%d, want successful completion", job.ID, ok, exitCode)
		}
	}

	// Cleanup removed every attempt's tree and forgot its payload identity.
	for _, dir := range []string{dirA, dirB, dirC} {
		if _, err := os.Stat(filepath.Dir(dir)); !os.IsNotExist(err) {
			t.Fatalf("attempt tree %s survived end-of-sequence cleanup: %v", filepath.Dir(dir), err)
		}
		if src, ok := sources.lookupSource(dir); ok {
			t.Fatalf("registry still claims %s for the removed tree %s", src.r2Key, dir)
		}
	}

	// D: the same source as C, arriving after cleanup, in its own tree.
	store.putJobsRequest(t, instanceID, "req-d", pinnedJobsRequest(jobD, dirD, "sources/v3.tar.gz"))
	late = successHandoffWait(successHandoffWaitConfig{InstanceID: instanceID})
	if len(late) != 1 || late[0].ID != jobD.ID {
		t.Fatalf("handoff jobs = %+v, want late job D", late)
	}
	store.requireAccepted(t, instanceID, "req-d")
	if got := readFileString(t, filepath.Join(dirD, "version.txt")); got != "v3\n" {
		t.Fatalf("late same-source request did not materialize its own tree: version.txt = %q", got)
	}
	followup := runJobSequence(late, jobSequenceConfig{
		InstanceID: instanceID, LogDir: t.TempDir(), StartTime: time.Now(), DisableJobPolling: true,
	})
	if followup.AnyFailed || followup.StartedJobCount != 1 {
		t.Fatalf("follow-up sequence = %+v", followup)
	}
	if got := readFileString(t, filepath.Join(outDir, "d.txt")); got != "v3\n" {
		t.Fatalf("job D ran against %q, want v3", got)
	}
}

// A post-job publication still reads its attempt's outputs from the
// attempt's tree, so a re-sent request for that same attempt with a newer
// source waits for the publication fence, and later requests for the same
// tree wait behind it in order. Other attempts' trees are unaffected.
func TestDrainDefersNewerSourceWhilePublicationReadsWorkdir(t *testing.T) {
	tarballDir := t.TempDir()
	for _, v := range []string{"v1", "v2"} {
		writeSourceTarball(t, tarballDir, v+".tar.gz", map[string]string{"version.txt": v + "\n"})
	}
	installSourceObjectRclone(t, tarballDir)
	resetSourceUpdateState(t)
	store := installFakeGraceStore(t)

	const instanceID int64 = 8901
	base := t.TempDir()
	published := cloud.AgentJob{ID: 1, RunID: 11}
	other := cloud.AgentJob{ID: 3, RunID: 13}
	workDir := attemptProjectDir(base, published)
	otherDir := attemptProjectDir(base, other)
	if err := applySourceUpdate("", controlplane.SourceUpdate{RemoteDir: workDir, R2Key: "sources/v1.tar.gz"}); err != nil {
		t.Fatal(err)
	}

	m := newBGWorkManager(nil, true)
	defer m.Close()
	// The fence StartPostJobWork raises for the finished attempt's tree.
	m.registerUpload(workDir)

	store.putJobsRequest(t, instanceID, "1-newer", pinnedJobsRequest(published, workDir, "sources/v2.tar.gz"))
	store.putJobsRequest(t, instanceID, "2-behind", pinnedJobsRequest(published, workDir, "sources/v2.tar.gz"))
	store.putJobsRequest(t, instanceID, "3-other", pinnedJobsRequest(other, otherDir, "sources/v1.tar.gz"))

	jobs, err := drainGraceJobRequests("", instanceID, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 || jobs[0].ID != other.ID {
		t.Fatalf("jobs while publishing = %+v, want only the other attempt's job", jobs)
	}
	for _, id := range []string{"1-newer", "2-behind"} {
		if _, acked := store.ack(t, instanceID, id); acked || !store.hasJobsRequest(instanceID, id) {
			t.Fatalf("request %s was decided while its attempt's tree was being published", id)
		}
	}
	if got := readFileString(t, filepath.Join(workDir, "version.txt")); got != "v1\n" {
		t.Fatalf("published tree replaced: %q", got)
	}

	m.completeUpload(workDir)
	jobs, err = drainGraceJobRequests("", instanceID, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 2 || jobs[0].ID != published.ID || jobs[1].ID != published.ID {
		t.Fatalf("jobs after publication = %+v, want both deferred requests in arrival order", jobs)
	}
	store.requireAccepted(t, instanceID, "1-newer")
	store.requireAccepted(t, instanceID, "2-behind")
	if got := readFileString(t, filepath.Join(workDir, "version.txt")); got != "v2\n" {
		t.Fatalf("tree after admission = %q, want v2", got)
	}
}

// Stopping the job-request poller never discards work a background drain
// already acknowledged.
func TestJobRequestPollerStopKeepsAcknowledgedJobs(t *testing.T) {
	store := installFakeGraceStore(t)
	const instanceID int64 = 805
	job := cloud.AgentJob{ID: 806, RunID: 8060, Command: "true"}
	job.Dir = attemptProjectDir(cloud.RentalAttemptsDir, job)
	store.putJobsRequest(t, instanceID, "req-1", controlplane.GraceJobsRequest{Jobs: []cloud.AgentJob{job}})

	p := startJobRequestPoller("", instanceID)
	p.drain(nil) // the work of one background tick
	p.Stop()
	store.requireAccepted(t, instanceID, "req-1")
	got := p.TakePending()
	if len(got) != 1 || got[0].ID != 806 {
		t.Fatalf("acknowledged jobs after Stop = %+v, want job 806", got)
	}
}

// The teardown sweep rejects every request it can record a decision for and
// leaves the rest undecided (and in place) rather than deleting them silently.
func TestTeardownSweepRejectsOnlyRecordedRequests(t *testing.T) {
	store := installFakeGraceStore(t)
	const instanceID int64 = 807
	store.putJobsRequest(t, instanceID, "req-1", controlplane.GraceJobsRequest{Jobs: []cloud.AgentJob{{ID: 1}}})
	store.putJobsRequest(t, instanceID, "req-2", controlplane.GraceJobsRequest{Jobs: []cloud.AgentJob{{ID: 2}}})
	store.failPut = func(key string) bool { return key == controlplane.GraceCommandAckKey(instanceID, "req-2") }

	if n := rejectUnadmittedJobRequests("", instanceID, "instance terminating"); n != 1 {
		t.Fatalf("rejected = %d, want 1", n)
	}
	ack, ok := store.ack(t, instanceID, "req-1")
	if !ok || ack.Accepted || ack.RequestID != "req-1" || ack.Kind != controlplane.GraceCommandJobs {
		t.Fatalf("req-1 ack = %+v (%v), want exact rejection", ack, ok)
	}
	if store.hasJobsRequest(instanceID, "req-1") {
		t.Fatal("rejected request was not removed")
	}
	if _, ok := store.ack(t, instanceID, "req-2"); ok || !store.hasJobsRequest(instanceID, "req-2") {
		t.Fatal("request whose rejection failed to record must stay undecided and queued")
	}
}

func TestSuccessHandoffChecksQueuedJobsWithoutLease(t *testing.T) {
	store := installFakeGraceStore(t)
	const instanceID int64 = 803
	job := cloud.AgentJob{ID: 804, RunID: 8040, Command: "printf fixture"}
	job.Dir = attemptProjectDir(cloud.RentalAttemptsDir, job)
	store.putJobsRequest(t, instanceID, "late-job", controlplane.GraceJobsRequest{Jobs: []cloud.AgentJob{job}})

	jobs := successHandoffWait(successHandoffWaitConfig{InstanceID: instanceID, R2Bucket: "bucket"})
	if len(jobs) != 1 || jobs[0].ID != 804 {
		t.Fatalf("jobs = %+v, want late job 804", jobs)
	}
	store.requireAccepted(t, instanceID, "late-job")
	if store.hasJobsRequest(instanceID, "late-job") {
		t.Fatal("admitted request left in the queue")
	}

	// No lease and an empty queue: the caller may terminate immediately.
	if jobs := successHandoffWait(successHandoffWaitConfig{InstanceID: instanceID, R2Bucket: "bucket"}); len(jobs) != 0 {
		t.Fatalf("jobs = %+v, want none", jobs)
	}
}

func TestAdmittedJobRequestSurvivesFailedRequestDeletion(t *testing.T) {
	for _, ackFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("ack_failure=%t", ackFails), func(t *testing.T) {
			store := installFakeGraceStore(t)
			const instanceID int64 = 811
			const requestID = "admitted-delete-failure"
			requestKey := controlplane.GraceJobRequest(instanceID, requestID)
			ackKey := controlplane.GraceCommandAckKey(instanceID, requestID)
			job := cloud.AgentJob{ID: 812, RunID: 8120, Command: "printf admitted"}
			job.Dir = attemptProjectDir(cloud.RentalAttemptsDir, job)
			store.putJobsRequest(t, instanceID, requestID, controlplane.GraceJobsRequest{
				Jobs: []cloud.AgentJob{job},
			})
			store.failDelete = func(key string) bool { return key == requestKey }
			store.failPut = func(key string) bool { return ackFails && key == ackKey }
			jobs, err := drainGraceJobRequests("", instanceID, nil)
			if err != nil || len(jobs) != 1 || jobs[0].ID != 812 {
				t.Fatalf("admission = %+v, %v", jobs, err)
			}
			store.failPut = nil
			if n := rejectUnadmittedJobRequests("", instanceID, "instance terminating"); n != 0 {
				t.Fatalf("teardown rejected %d requests after custody was admitted", n)
			}
			ack, exists := store.ack(t, instanceID, requestID)
			if ackFails {
				if exists {
					t.Fatalf("unknown acknowledgment became a teardown decision: %+v", ack)
				}
			} else if !exists || !ack.Accepted {
				t.Fatalf("accepted decision was reversed: %+v (%v)", ack, exists)
			}
			if replay, err := drainGraceJobRequests("", instanceID, nil); err != nil || len(replay) != 0 {
				t.Fatalf("retained request was admitted twice: %+v, %v", replay, err)
			}
		})
	}
}

func TestControllerAckObservationPreservesDecisionAcrossReceiverReexec(t *testing.T) {
	consumers := map[string]func(context.Context, controlplane.GraceStore, int64, string) (*controlplane.GraceCommandAck, error){
		"wait": controlplane.WaitForGraceCommandAck,
		"check": func(ctx context.Context, store controlplane.GraceStore, instanceID int64, requestID string) (*controlplane.GraceCommandAck, error) {
			ack, found, err := controlplane.CheckGraceCommandAck(ctx, store, instanceID, requestID)
			if err == nil && !found {
				return nil, errors.New("expected the receiver's recorded decision")
			}
			return ack, err
		},
	}
	for name, consume := range consumers {
		t.Run(name, func(t *testing.T) {
			store := installFakeGraceStore(t)
			const instanceID int64 = 817
			const requestID = "controller-observed-before-reexec"
			requestKey := controlplane.GraceJobRequest(instanceID, requestID)
			job := cloud.AgentJob{ID: 818, RunID: 8180, Command: "printf admitted"}
			job.Dir = attemptProjectDir(cloud.RentalAttemptsDir, job)
			store.putJobsRequest(t, instanceID, requestID, controlplane.GraceJobsRequest{
				Jobs: []cloud.AgentJob{job},
			})
			store.failDelete = func(key string) bool { return key == requestKey }
			jobs, err := drainGraceJobRequests("", instanceID, nil)
			if err != nil || len(jobs) != 1 || jobs[0].ID != 818 {
				t.Fatalf("initial admission = %+v, %v", jobs, err)
			}
			observe := func() {
				t.Helper()
				ack, err := consume(context.Background(), store, instanceID, requestID)
				if err != nil || ack == nil || !controlplane.ValidJobsAck(ack, requestID) || !ack.Accepted {
					t.Fatalf("controller observation = %+v, %v", ack, err)
				}
			}
			observe()
			resetGraceJobDecisions(t)
			if replay, err := drainGraceJobRequests("", instanceID, nil); err != nil || len(replay) != 0 {
				t.Errorf("controller observation permitted duplicate admission after re-exec: %+v, %v", replay, err)
			}
			observe()
			resetGraceJobDecisions(t)
			if rejected := rejectUnadmittedJobRequests("", instanceID, "instance terminating"); rejected != 0 {
				t.Errorf("controller observation permitted %d prior acceptances to become teardown rejections", rejected)
			}
			store.requireAccepted(t, instanceID, requestID)
		})
	}
}

func TestTeardownPreservesPreviouslyRecordedJobDecision(t *testing.T) {
	store := installFakeGraceStore(t)
	const instanceID int64 = 813
	const requestID = "accepted-before-reexec"
	store.putJobsRequest(t, instanceID, requestID, controlplane.GraceJobsRequest{
		Jobs: []cloud.AgentJob{{ID: 814, Command: "printf prior"}},
	})
	if err := writeGraceAck(context.Background(), "", instanceID, requestID, controlplane.GraceCommandJobs, true, "received"); err != nil {
		t.Fatal(err)
	}
	if n := rejectUnadmittedJobRequests("", instanceID, "instance terminating"); n != 0 {
		t.Fatalf("teardown reversed %d persisted decisions", n)
	}
	store.requireAccepted(t, instanceID, requestID)
}

func TestExpiredRentalDoesNotAdmitPostCleanupRequest(t *testing.T) {
	store := installFakeGraceStore(t)
	const instanceID int64 = 815
	const requestID = "after-budget"
	store.putJobsRequest(t, instanceID, requestID, controlplane.GraceJobsRequest{
		Jobs: []cloud.AgentJob{{ID: 816, Command: "printf too-late"}},
	})
	jobs := successHandoffWait(successHandoffWaitConfig{
		InstanceID: instanceID, R2Bucket: "bucket",
		StartTime: time.Now().Add(-2 * time.Second), MaxTime: time.Second,
	})
	if len(jobs) != 0 {
		t.Fatalf("expired rental accepted post-cleanup work: %+v", jobs)
	}
	if _, exists := store.ack(t, instanceID, requestID); exists || !store.hasJobsRequest(instanceID, requestID) {
		t.Fatal("expired rental changed request custody before the teardown decision")
	}
	if n := rejectUnadmittedJobRequests("", instanceID, "rental budget expired"); n != 1 {
		t.Fatalf("never-started request was not rejected at teardown: %d", n)
	}
	ack, exists := store.ack(t, instanceID, requestID)
	if !exists || ack.Accepted || ack.Kind != controlplane.GraceCommandJobs {
		t.Fatalf("expired rental decision = %+v (%v)", ack, exists)
	}
}

func TestUnknownJobRequestDecisionPreventsAdmissionAndRejection(t *testing.T) {
	for name, body := range map[string]string{
		"unreachable":    "",
		"malformed":      "{",
		"wrong identity": `{"request_id":"another-request","kind":"jobs","accepted":true}`,
	} {
		t.Run(name, func(t *testing.T) {
			store := installFakeGraceStore(t)
			const instanceID int64 = 817
			const requestID = "unknown-decision"
			ackKey := controlplane.GraceCommandAckKey(instanceID, requestID)
			job := cloud.AgentJob{ID: 818, RunID: 8180, Command: "printf admitted"}
			job.Dir = attemptProjectDir(cloud.RentalAttemptsDir, job)
			store.putJobsRequest(t, instanceID, requestID, controlplane.GraceJobsRequest{
				Jobs: []cloud.AgentJob{job},
			})
			if body == "" {
				store.failGet = func(key string) bool { return key == ackKey }
			} else {
				store.objects[ackKey] = body
			}
			if jobs, _ := drainGraceJobRequests("", instanceID, nil); len(jobs) != 0 {
				t.Fatalf("unknown decision admitted jobs: %+v", jobs)
			}
			if n := rejectUnadmittedJobRequests("", instanceID, "instance terminating"); n != 0 {
				t.Fatalf("unknown decision was replaced by %d teardown rejections", n)
			}
			if !store.hasJobsRequest(instanceID, requestID) {
				t.Fatal("request was lost while its admission outcome was unknown")
			}
			store.failGet = nil
			delete(store.objects, ackKey)
			jobs, err := drainGraceJobRequests("", instanceID, nil)
			if err != nil || len(jobs) != 1 || jobs[0].ID != 818 {
				t.Fatalf("confirmed absent decision did not permit admission: %+v, %v", jobs, err)
			}
			store.requireAccepted(t, instanceID, requestID)
		})
	}
}
