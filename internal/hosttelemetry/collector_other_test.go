//go:build !linux

package hosttelemetry

import (
	"testing"
	"time"
)

func TestUnsupportedCollectorDoesNotInventMeasurements(t *testing.T) {
	now := time.Now()
	sample := collect("", 1, 1, now.Round(0), now)
	if sample.Host.CPUTicks != nil || sample.Host.Load1 != nil || sample.Cgroup.ThrottledUS != nil || sample.Processes.VoluntaryContextSwitches != nil {
		t.Fatalf("unsupported platform fabricated measurements: %#v", sample)
	}
	if sample.ElapsedClock != "wall_recovered" || len(sample.Observations) == 0 || sample.Observations[0].Status != "unsupported" {
		t.Fatalf("unsupported observation metadata missing: %#v", sample)
	}
}
