//go:build !linux

package hosttelemetry

import (
	"runtime"
	"time"
)

func collect(_ string, _ int, _ int, started, now time.Time) Sample {
	clock := "monotonic"
	if started == started.Round(0) {
		clock = "wall_recovered"
	}
	elapsed := now.Sub(started).Seconds()
	if elapsed < 0 {
		elapsed = 0
	}
	err := "Linux procfs and cgroup telemetry is unsupported on " + runtime.GOOS
	return Sample{
		Version: Version, Ts: now.Unix(), TsUnixNano: now.UnixNano(),
		ElapsedS: elapsed, ElapsedClock: clock,
		Observations: []Observation{
			{Source: "proc_stat", Scope: "host", Status: "unsupported", Error: err},
			{Source: "loadavg", Scope: "host", Status: "unsupported", Error: err},
			{Source: "cpu_psi", Scope: "host", Status: "unsupported", Error: err},
			{Source: "cgroup", Scope: "job process cgroup", Status: "unsupported", Error: err},
			{Source: "process_context_switches", Scope: "job processes", Status: "unsupported", Error: err},
		},
	}
}
