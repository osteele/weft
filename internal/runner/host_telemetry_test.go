package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/hosttelemetry"
	"github.com/osteele/weft/internal/opsqueue"
)

func TestSingleBenchmarkHostStreamIsIndependentAndClosedAtCompletion(t *testing.T) {
	installBenchmarkGPUFixture(t, "idle")
	logs, work := t.TempDir(), t.TempDir()
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID: 73001, LogDir: logs, WorkingDir: work, SkipProbes: true,
		Job: opsqueue.CommandJob{Cmd: "sleep 2.2", Tags: []string{db.TagBenchmark}},
	})
	if err != nil || ei.ExitCode != 0 {
		t.Fatalf("benchmark execution: exit=%+v err=%v", ei, err)
	}
	paths := NewJobPaths(logs, 73001)
	raw, err := os.ReadFile(paths.HostTelemetry)
	if err != nil {
		t.Fatal(err)
	}
	samples, err := hosttelemetry.ParseJSONL(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if len(samples) < 2 || samples[len(samples)-1].ElapsedS < 1 {
		t.Fatalf("host stream followed the 5-second GPU cadence: %+v", samples)
	}
	gpuRaw, err := os.ReadFile(paths.Telemetry)
	if err != nil {
		t.Fatal(err)
	}
	if gpuSamples, err := db.ParseTelemetrySamplesJSONL(bytes.NewReader(gpuRaw), 0, db.JSONLComplete); err != nil || len(gpuSamples) != 1 {
		t.Fatalf("host ticks altered benchmark GPU stream: %+v, %v", gpuSamples, err)
	}
	completionInfo, err := os.Stat(paths.Completion)
	if err != nil {
		t.Fatal(err)
	}
	for _, sample := range samples {
		if sample.TsUnixNano > completionInfo.ModTime().UnixNano() {
			t.Fatalf("host sampling continued beyond completion publication: %+v", sample)
		}
	}
}

func TestHostProfileOptOutOverridesBothEnableSources(t *testing.T) {
	installBenchmarkGPUFixture(t, "idle")
	logs := t.TempDir()
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID: 73002, LogDir: logs, WorkingDir: t.TempDir(), SkipProbes: true,
		Job: opsqueue.CommandJob{Cmd: "echo complete", Tags: []string{db.TagBenchmark, "host-telemetry", "no-host-telemetry"}},
	})
	if err != nil || ei.ExitCode != 0 {
		t.Fatalf("execution: %+v %v", ei, err)
	}
	if _, err := os.Stat(NewJobPaths(logs, 73002).HostTelemetry); !os.IsNotExist(err) {
		t.Fatalf("opt-out did not prevent host collection: %v", err)
	}
}

func TestHostSamplerStaleWaiterCannotStopNewAttempt(t *testing.T) {
	proc, err := StartProcess("sleep 20", t.TempDir(), nil, filepath.Join(t.TempDir(), "job.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { KillProcessGroup(proc.PGID); _ = proc.Wait() }()
	r := New(Config{LogDir: t.TempDir(), QueueDir: t.TempDir(), WithLimitsEnabled: new(bool)})
	r.state = NewState()
	started := time.Now()
	current := RunningJobState{RunID: 202, StartedAt: started.Unix(), HostTelemetryEnabled: true, HostTelemetryStartedAtNano: started.UnixNano()}
	r.state.AddRunning("7", current)
	paths := NewJobPaths(r.logDir, 7)
	r.startRunningHostSampler("7", current, paths, proc.PID, proc.PGID, started)
	defer r.stopHostSamplers()
	r.stopRunningHostSampler("7", RunningJobState{RunID: 201, StartedAt: current.StartedAt})
	time.Sleep(1200 * time.Millisecond)
	r.stopRunningHostSampler("7", current)
	raw, err := os.ReadFile(paths.HostTelemetry)
	if err != nil {
		t.Fatal(err)
	}
	samples, err := hosttelemetry.ParseJSONL(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	continued := false
	for _, sample := range samples {
		if sample.ElapsedS >= 1 {
			continued = true
		}
	}
	if !continued {
		t.Fatal("stale attempt stopped the current attempt's observations")
	}
}

// hostFixtureSample returns one schema-valid host telemetry JSONL record, as a
// consumer parser accepts it, for a controlled collector to append.
func hostFixtureSample(t *testing.T, runID int64, started time.Time, elapsed time.Duration) []byte {
	t.Helper()
	at := started.Add(elapsed)
	encoded, err := json.Marshal(hosttelemetry.Sample{
		Version: hosttelemetry.Version, AttemptID: runID,
		Ts: at.Unix(), TsUnixNano: at.UnixNano(),
		ElapsedS: elapsed.Seconds(), ElapsedClock: "monotonic",
		Observations: []hosttelemetry.Observation{{
			Source: "controlled_collector", Scope: "host", Status: "unavailable", Error: "controlled test collector",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	encoded = append(encoded, '\n')
	if _, err := hosttelemetry.ParseJSONL(bytes.NewReader(encoded)); err != nil {
		t.Fatalf("fixture sample is not a valid host record: %v", err)
	}
	return encoded
}

func appendRawBytes(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// installControlledHostCollector registers a host collector for one exact
// attempt whose stop/join is supplied by the test.
func installControlledHostCollector(r *Runner, jobID string, attempt RunningJobState, stop func()) {
	r.processesMu.Lock()
	defer r.processesMu.Unlock()
	if r.hostSamplers == nil {
		r.hostSamplers = make(map[string]runningHostSampler)
	}
	r.hostSamplers[jobID] = runningHostSampler{runID: attempt.RunID, startedAt: attempt.StartedAt, stop: stop}
}

// rawBasicRichStreams reads the queued runner's basic/rich raw files; an
// absent file is nil.
func rawBasicRichStreams(t *testing.T, paths JobPaths) map[string][]byte {
	t.Helper()
	streams := make(map[string][]byte)
	for _, path := range []string{paths.Samples, paths.Timeseries, paths.Telemetry, paths.Heartbeat} {
		data, err := os.ReadFile(path)
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		streams[filepath.Base(path)] = data
	}
	return streams
}

func startLiveFixtureProcess(t *testing.T) *Process {
	t.Helper()
	proc, err := StartProcess("sleep 30", t.TempDir(), nil, filepath.Join(t.TempDir(), "live.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		KillProcessGroup(proc.PGID)
		_ = proc.Wait()
	})
	return proc
}

func writeAttemptPIDFiles(t *testing.T, paths JobPaths, proc *Process) {
	t.Helper()
	for path, value := range map[string]int{paths.PID: proc.PID, paths.PGID: proc.PGID} {
		if err := os.WriteFile(path, []byte(fmt.Sprintf("%d\n", value)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// Recovery must not make completion visible while the attempt's host
// collector is still making its final append; once it is visible, the raw
// stream holds every byte that collector will ever write.
func TestRecoveryCompletionWaitsForHostCollectorFinalAppend(t *testing.T) {
	for _, tc := range []struct {
		name       string
		freshState bool
		wantExit   int
	}{
		{name: "fresh status recovery", freshState: true, wantExit: 0},
		{name: "orphan recovery", wantExit: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := initTestRunner(t)
			r.nowFunc = time.Now
			const jobID int64 = 7301
			id := strconv.FormatInt(jobID, 10)
			paths := NewJobPaths(r.logDir, jobID)
			started := time.Now().Add(-time.Minute)
			attempt := RunningJobState{
				RunID: 7301, StartedAt: started.Unix(),
				HostTelemetryEnabled: true, HostTelemetryStartedAtNano: started.UnixNano(),
			}
			r.state.AddRunning(id, attempt)
			if tc.freshState {
				if err := WriteStatusFile(paths, ExitInfo{ExitCode: 0}); err != nil {
					t.Fatal(err)
				}
			}
			earlier := hostFixtureSample(t, attempt.RunID, started, time.Second)
			final := hostFixtureSample(t, attempt.RunID, started, 2*time.Second)
			if err := os.WriteFile(paths.HostTelemetry, earlier, 0o600); err != nil {
				t.Fatal(err)
			}

			entered, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			releaseCollector := func() { releaseOnce.Do(func() { close(release) }) }
			defer releaseCollector()
			installControlledHostCollector(r, id, attempt, func() {
				close(entered)
				<-release
				if err := appendRawBytes(paths.HostTelemetry, final); err != nil {
					t.Errorf("final host append: %v", err)
				}
			})

			refreshed := make(chan struct{})
			go func() {
				defer close(refreshed)
				r.refreshRunningJobs()
			}()
			select {
			case <-entered:
			case <-time.After(10 * time.Second):
				t.Fatal("recovery never joined the attempt's host collector")
			}
			// The collector is now blocked inside its stop/join, holding its
			// final valid append.
			if _, err := ReadCompletionRecord(paths); !os.IsNotExist(err) {
				t.Fatalf("completion became visible before the host collector's final append (read error=%v)", err)
			}
			releaseCollector()
			select {
			case <-refreshed:
			case <-time.After(10 * time.Second):
				t.Fatal("recovery did not finish after the host collector stopped")
			}

			rec, err := ReadCompletionRecord(paths)
			if err != nil || rec.RunID != attempt.RunID || rec.ExitCode != tc.wantExit {
				t.Fatalf("recovered completion = %+v, error=%v", rec, err)
			}
			raw, err := os.ReadFile(paths.HostTelemetry)
			if err != nil {
				t.Fatal(err)
			}
			want := append(append([]byte(nil), earlier...), final...)
			if !bytes.Equal(raw, want) {
				t.Fatalf("raw host stream at completion visibility =\n%s\nwant\n%s", raw, want)
			}
			samples, err := hosttelemetry.ParseJSONL(bytes.NewReader(raw))
			if err != nil || len(samples) != 2 || samples[1].ElapsedS != 2 {
				t.Fatalf("consumer parse of sealed host stream = %+v, error=%v", samples, err)
			}
			if _, running := r.state.GetRunning(id); running {
				t.Fatal("recovered attempt retained its running entry")
			}
		})
	}
}

// A persisted completion for the running attempt is stronger than PID
// liveness: sampling must not append even while the recorded PID is alive.
// Unreadable completion evidence is not confirmed absence. A completion for a
// different attempt must not suppress the current attempt.
func TestSampleRunningJobsHonorsPersistedCompletionOverLiveness(t *testing.T) {
	live := startLiveFixtureProcess(t)
	for _, tc := range []struct {
		name       string
		completion func(t *testing.T, paths JobPaths, attempt RunningJobState)
		wantAppend bool
	}{
		{
			name: "matching completion seals despite live PID",
			completion: func(t *testing.T, paths JobPaths, attempt RunningJobState) {
				if err := WriteCompletionRecord(paths, ExitInfo{}, attempt, "", "", attempt.StartedAt, attempt.StartedAt+1, nil, nil); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "unreadable completion is not absence",
			completion: func(t *testing.T, paths JobPaths, _ RunningJobState) {
				if err := os.WriteFile(paths.Completion, []byte("{\"run_id\": "), 0o644); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "wrong-attempt completion does not seal current attempt",
			completion: func(t *testing.T, paths JobPaths, attempt RunningJobState) {
				previous := attempt
				previous.RunID = attempt.RunID - 1
				if err := WriteCompletionRecord(paths, ExitInfo{}, previous, "", "", attempt.StartedAt-60, attempt.StartedAt-30, nil, nil); err != nil {
					t.Fatal(err)
				}
			},
			wantAppend: true,
		},
		{
			name:       "no completion",
			completion: func(*testing.T, JobPaths, RunningJobState) {},
			wantAppend: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := initTestRunner(t)
			const jobID int64 = 7401
			id := strconv.FormatInt(jobID, 10)
			paths := NewJobPaths(r.logDir, jobID)
			writeAttemptPIDFiles(t, paths, live)
			attempt := RunningJobState{RunID: 7401, StartedAt: time.Now().Add(-5 * time.Second).Unix(), TelemetryIntervalSeconds: 1}
			r.state.AddRunning(id, attempt)
			if err := WriteTelemetrySample(paths, TelemetrySample{Ts: attempt.StartedAt + 1, ElapsedS: 1}); err != nil {
				t.Fatal(err)
			}
			if err := WriteTimeseriesSample(paths, TimeseriesSample{Ts: attempt.StartedAt + 1, Tenant: "multi"}); err != nil {
				t.Fatal(err)
			}
			tc.completion(t, paths, attempt)
			if !CheckPIDAlive(live.PID) {
				t.Fatal("fixture PID is not alive")
			}

			before := rawBasicRichStreams(t, paths)
			r.sampleRunningJobs()
			after := rawBasicRichStreams(t, paths)
			current, ok := r.state.GetRunning(id)
			if !ok {
				t.Fatal("sampling removed the running entry")
			}

			if !tc.wantAppend {
				for name, data := range before {
					if !bytes.Equal(after[name], data) {
						t.Fatalf("%s changed after completion evidence:\nbefore=%q\nafter=%q", name, data, after[name])
					}
				}
				if current.LastSample != 0 {
					t.Fatalf("sealed attempt recorded a sample at %d", current.LastSample)
				}
				return
			}
			samples, err := db.ParseTelemetrySamplesJSONL(bytes.NewReader(after[filepath.Base(paths.Telemetry)]), 0, db.JSONLComplete)
			if err != nil {
				t.Fatal(err)
			}
			if len(samples) != 2 || samples[0].Ts != attempt.StartedAt+1 ||
				samples[1].Ts != current.LastSample || samples[1].Ts <= samples[0].Ts || samples[1].ProcRSSKB <= 0 {
				t.Fatalf("current attempt measurements = %+v, running sample time=%d", samples, current.LastSample)
			}
		})
	}
}

// A waiter for an older attempt of the same logical job must neither publish
// completion for, nor stop collectors of, the current attempt.
func TestStaleWaiterCannotSealOrStopCurrentAttempt(t *testing.T) {
	r, _ := initTestRunner(t)
	r.nowFunc = time.Now
	live := startLiveFixtureProcess(t)
	const jobID int64 = 7501
	id := strconv.FormatInt(jobID, 10)
	paths := NewJobPaths(r.logDir, jobID)
	writeAttemptPIDFiles(t, paths, live)
	started := time.Now().Add(-2 * time.Second)
	current := RunningJobState{
		RunID: 7502, StartedAt: started.Unix(), TelemetryIntervalSeconds: 1,
		HostTelemetryEnabled: true, HostTelemetryStartedAtNano: started.UnixNano(),
	}
	r.state.AddRunning(id, current)
	seed := hostFixtureSample(t, current.RunID, started, time.Second)
	if err := os.WriteFile(paths.HostTelemetry, seed, 0o600); err != nil {
		t.Fatal(err)
	}
	final := hostFixtureSample(t, current.RunID, started, 2*time.Second)
	installControlledHostCollector(r, id, current, func() {
		if err := appendRawBytes(paths.HostTelemetry, final); err != nil {
			t.Errorf("final host append: %v", err)
		}
	})
	t.Cleanup(r.stopHostSamplers)
	uploaderStopped := false
	r.processesMu.Lock()
	r.hookStopFuncs[id] = func() { uploaderStopped = true }
	r.processesMu.Unlock()

	stale, err := StartProcess("true", t.TempDir(), nil, filepath.Join(t.TempDir(), "stale.log"))
	if err != nil {
		t.Fatal(err)
	}
	staleDir := t.TempDir()
	staleJob := &opsqueue.CommandJob{ID: jobID, RunID: 7501, Dir: staleDir}
	r.waitForJob(jobID, stale, paths, current.StartedAt-60, &RunnerJob{ID: jobID, Data: staleJob}, staleDir, &processDeadlineState{}, nil)

	if _, err := ReadCompletionRecord(paths); !os.IsNotExist(err) {
		t.Fatalf("stale waiter published completion over the current attempt (read error=%v)", err)
	}
	raw, err := os.ReadFile(paths.HostTelemetry)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, seed) {
		t.Fatalf("stale waiter stopped the current attempt's host collector: %q", raw)
	}
	if uploaderStopped {
		t.Fatal("stale waiter stopped the current attempt's live log uploader")
	}
	if got, ok := r.state.GetRunning(id); !ok || got.RunID != current.RunID || got.StartedAt != current.StartedAt {
		t.Fatalf("stale waiter changed the current attempt: %+v present=%v", got, ok)
	}

	r.sampleRunningJobs()
	after, err := os.ReadFile(paths.Telemetry)
	if err != nil {
		t.Fatalf("current attempt was not sampled after the stale waiter: %v", err)
	}
	samples, err := db.ParseTelemetrySamplesJSONL(bytes.NewReader(after), 0, db.JSONLComplete)
	if err != nil {
		t.Fatal(err)
	}
	observed, ok := r.state.GetRunning(id)
	if !ok || len(samples) != 1 || samples[0].Ts != observed.LastSample || samples[0].ProcRSSKB <= 0 {
		t.Fatalf("current attempt lost resource sampling after stale waiter: samples=%+v running=%+v present=%v", samples, observed, ok)
	}
}
