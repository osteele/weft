//go:build linux

package hosttelemetry

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestCollectMapsCgroupV2AndKeepsObserverScope(t *testing.T) {
	root := newProcFixture(t)
	fixtureWrite(t, root, "stat", "cpu 100 2 30 400 5 6 7 8 0 0\n")
	fixtureWrite(t, root, "loadavg", "1.25 2.50 3.75 1/20 99\n")
	fixtureWrite(t, root, "pressure/cpu", "some avg10=1.00 avg60=2.00 avg300=3.00 total=400\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n")
	fixtureWrite(t, root, "100/cgroup", "0::/tenant/job\n")
	fixtureWrite(t, root, "100/mountinfo", "29 23 0:26 /tenant /sys/fs/cgroup rw - cgroup2 cgroup rw\n")
	fixtureWrite(t, root, "sys/fs/cgroup/job/cpu.stat", "usage_usec 50\nnr_periods 0\nnr_throttled 0\nthrottled_usec 0\n")
	fixtureWrite(t, root, "sys/fs/cgroup/job/cpu.max", "200000 100000\n")
	fixtureWrite(t, root, "sys/fs/cgroup/job/cpuset.cpus.effective", "0-2\n")
	fixtureWrite(t, root, "sys/fs/cgroup/job/cpu.pressure", "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n")
	fixtureProcess(t, root, 100, 1, 100, 500, 1, 2)
	fixtureProcess(t, root, 101, 100, 100, 600, 3, 4)
	fixtureProcess(t, root, 102, 101, 7, 700, 5, 6)
	fixtureProcess(t, root, 200, 1, 200, 800, 100, 200)

	now := time.Now()
	sample := collect(root, 100, 100, now.Add(-time.Second), now)
	if sample.ElapsedClock != "monotonic" || sample.Host.CPUTicks == nil || sample.Host.CPUTicks.IOWait != 5 {
		t.Fatalf("host counters missing or mislabeled: %#v", sample.Host)
	}
	if sample.Cgroup.Version == nil || *sample.Cgroup.Version != 2 || sample.Cgroup.Path != "/tenant/job" {
		t.Fatalf("unexpected cgroup resolution: %#v", sample.Cgroup)
	}
	if sample.Cgroup.ThrottledUS == nil || *sample.Cgroup.ThrottledUS != 0 || sample.Cgroup.Periods == nil || *sample.Cgroup.Periods != 0 {
		t.Fatalf("measured zero throttle counters lost: %#v", sample.Cgroup)
	}
	if sample.Cgroup.QuotaUS == nil || *sample.Cgroup.QuotaUS != 200000 || sample.Cgroup.PeriodUS == nil || *sample.Cgroup.PeriodUS != 100000 {
		t.Fatalf("cpu limits not mapped: %#v", sample.Cgroup)
	}
	if !reflect.DeepEqual(sample.Cgroup.CPUSet, []int{0, 1, 2}) || sample.Cgroup.CPUPSI == nil || sample.Cgroup.CPUPSI.FullTotalUS != nil {
		t.Fatalf("cpuset or unsupported PSI full field incorrect: %#v", sample.Cgroup)
	}
	if sample.Processes.VoluntaryContextSwitches == nil || *sample.Processes.VoluntaryContextSwitches != 9 || len(sample.Processes.Members) != 3 {
		t.Fatalf("process group/descendant boundary incorrect: %#v", sample.Processes)
	}
	for _, member := range sample.Processes.Members {
		if member.PID == 200 {
			t.Fatal("unrelated agent process entered job aggregate")
		}
		if len(member.Threads) != 1 || member.Threads[0].TID != member.PID || member.Threads[0].StartTimeTicks != member.StartTimeTicks {
			t.Fatalf("thread provenance not retained: %#v", member)
		}
	}
	if !hasObservation(sample, "proc_stat", "observer-visible proc") {
		t.Fatal("proc counters must not claim physical-host attribution")
	}
	encoded, err := json.Marshal(sample)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseJSONL(bytes.NewReader(append(encoded, '\n'))); err != nil {
		t.Fatalf("collected sample did not parse: %v", err)
	}
}

func TestCollectMapsCgroupV1HierarchyControllersAndThrottleUnits(t *testing.T) {
	root := newProcFixture(t)
	fixtureWrite(t, root, "100/cgroup", "7:cpu:/docker/job\n9:cpuset:/docker/job\n")
	fixtureWrite(t, root, "cgroups", "#subsys_name hierarchy num_cgroups enabled\ncpu 7 1 1\ncpuset 9 1 1\n")
	fixtureWrite(t, root, "100/mountinfo", "29 23 0:26 /docker /sys/fs/cgroup/cpu rw - cgroup cgroup rw,cpu\n30 23 0:27 /docker /sys/fs/cgroup/cpuset rw - cgroup cgroup rw,cpuset\n")
	fixtureWrite(t, root, "sys/fs/cgroup/cpu/job/cpu.stat", "nr_periods 10\nnr_throttled 2\nthrottled_time 2999\n")
	fixtureWrite(t, root, "sys/fs/cgroup/cpu/job/cpu.cfs_quota_us", "-1\n")
	fixtureWrite(t, root, "sys/fs/cgroup/cpu/job/cpu.cfs_period_us", "100000\n")
	fixtureWrite(t, root, "sys/fs/cgroup/cpuset/job/cpuset.cpus", "2,4-5\n")
	fixtureWrite(t, root, "sys/fs/cgroup/cpu/job/cpu.pressure", "some avg10=0.50 avg60=0.25 avg300=0.10 total=1234\n")
	fixtureProcess(t, root, 100, 1, 100, 500, 1, 2)
	sample := collect(root, 100, 100, time.Now().Round(0), time.Now())
	if sample.Cgroup.Version == nil || *sample.Cgroup.Version != 1 || sample.Cgroup.Path != "/docker/job" {
		t.Fatalf("v1 hierarchy did not resolve: %#v", sample.Cgroup)
	}
	if sample.Cgroup.ThrottledUS == nil || *sample.Cgroup.ThrottledUS != 2 {
		t.Fatalf("nanoseconds were not normalized to microseconds: %#v", sample.Cgroup)
	}
	if sample.Cgroup.QuotaUS == nil || *sample.Cgroup.QuotaUS != -1 || sample.Cgroup.PeriodUS == nil || *sample.Cgroup.PeriodUS != 100000 {
		t.Fatalf("v1 quota values incorrect: %#v", sample.Cgroup)
	}
	if !reflect.DeepEqual(sample.Cgroup.CPUSet, []int{2, 4, 5}) {
		t.Fatalf("cpuset controller mount not resolved: %v", sample.Cgroup.CPUSet)
	}
	if sample.ElapsedClock != "wall_recovered" {
		t.Fatalf("recovered start must not claim monotonic time: %q", sample.ElapsedClock)
	}
}

func TestStartWritesParseableIndependentStreamAndJoinsOnStop(t *testing.T) {
	path := filepath.Join(t.TempDir(), "job.host-telemetry.jsonl")
	started := time.Now()
	stop := Start(path, os.Getpid(), -1, 77, started, nil)
	defer stop()
	var data []byte
	deadline := time.Now().Add(3 * time.Second)
	for {
		data, _ = os.ReadFile(path)
		if len(data) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("sampler did not write its first record")
		}
		time.Sleep(10 * time.Millisecond)
	}
	stop()
	stop()

	samples, err := ParseJSONL(bytes.NewReader(data))
	if err != nil || len(samples) == 0 {
		t.Fatalf("sampler stream invalid or empty: samples=%d err=%v", len(samples), err)
	}
	if samples[0].ElapsedClock != "monotonic" || samples[0].TsUnixNano == 0 || samples[0].CollectionDurationS < 0 {
		t.Fatalf("sampler metadata missing: %#v", samples[0])
	}
}

func newProcFixture(t *testing.T) string {
	t.Helper()
	root := filepath.Join(t.TempDir(), "proc")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	return root
}
func fixtureWrite(t *testing.T, root, name, content string) {
	t.Helper()
	path := filepath.Join(root, name)
	if strings.HasPrefix(name, "sys/") {
		path = filepath.Join(filepath.Dir(root), name)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}
func fixtureProcess(t *testing.T, root string, pid, parent, pgrp int, start uint64, voluntary, nonvoluntary uint64) {
	t.Helper()
	fixtureWrite(t, root, fmt.Sprintf("%d/stat", pid), fixtureStat(pid, parent, pgrp, start))
	fixtureWrite(t, root, fmt.Sprintf("%d/status", pid), fmt.Sprintf("Name:\tworker\nvoluntary_ctxt_switches:\t%d\nnonvoluntary_ctxt_switches:\t%d\n", voluntary, nonvoluntary))
	threadBase := fmt.Sprintf("%d/task/%d", pid, pid)
	fixtureWrite(t, root, threadBase+"/stat", fixtureStat(pid, parent, pgrp, start))
	fixtureWrite(t, root, threadBase+"/status", fmt.Sprintf("Name:\tworker\nvoluntary_ctxt_switches:\t%d\nnonvoluntary_ctxt_switches:\t%d\n", voluntary, nonvoluntary))
}
func fixtureStat(pid, parent, pgrp int, start uint64) string {
	fields := []string{"S", fmt.Sprint(parent), fmt.Sprint(pgrp)}
	for range 16 {
		fields = append(fields, "0")
	}
	fields = append(fields, fmt.Sprint(start))
	return fmt.Sprintf("%d (job (worker)) %s\n", pid, strings.Join(fields, " "))
}
func hasObservation(sample Sample, source, scope string) bool {
	for _, observation := range sample.Observations {
		if observation.Source == source && observation.Scope == scope {
			return true
		}
	}
	return false
}
func TestCollectReportsPartialAndMissingSourcesWithoutZeroSubstitution(t *testing.T) {
	root := newProcFixture(t)
	fixtureWrite(t, root, "100/cgroup", "0::/job\n")
	fixtureWrite(t, root, "100/mountinfo", "29 23 0:26 / /sys/fs/cgroup rw - cgroup2 cgroup rw\n")
	fixtureWrite(t, root, "sys/fs/cgroup/job/cpu.stat", "nr_periods 0\n")
	fixtureWrite(t, root, "100/stat", fixtureStat(100, 1, 100, 500))
	fixtureWrite(t, root, "100/task/100/stat", fixtureStat(100, 1, 100, 501))

	sample := collect(root, 100, 100, time.Now(), time.Now())
	if sample.Host.CPUTicks != nil || sample.Host.CPUPSI != nil || sample.Cgroup.ThrottledUS != nil || sample.Cgroup.QuotaUS != nil {
		t.Fatalf("missing sources were substituted with measurements: %#v", sample)
	}
	if !hasObservationStatus(sample, "cgroup_cpu", "partial") ||
		!hasObservationStatus(sample, "cgroup_cpuset", "unavailable") ||
		!hasObservationStatus(sample, "cgroup_cpu_psi", "unavailable") ||
		!hasObservationStatus(sample, "process_context_switches", "partial") {
		t.Fatalf("missing or reused sources were not independently diagnosed: %#v", sample.Observations)
	}
}

func hasObservationStatus(sample Sample, source, status string) bool {
	for _, observation := range sample.Observations {
		if observation.Source == source && observation.Status == status {
			return true
		}
	}
	return false
}
