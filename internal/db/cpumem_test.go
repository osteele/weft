package db

import (
	"database/sql"
	"encoding/json"
	"testing"
)

func TestEffectiveCPUMemGB(t *testing.T) {
	cases := []struct {
		raw    int
		strict bool
		want   int
	}{
		{0, false, 0},
		{0, true, 0},
		{-5, false, 0},
		{32, false, 32 + CPUMemHeadroomGB},
		{32, true, 32},
	}
	for _, c := range cases {
		if got := EffectiveCPUMemGB(c.raw, c.strict); got != c.want {
			t.Errorf("EffectiveCPUMemGB(%d, %v) = %d, want %d", c.raw, c.strict, got, c.want)
		}
	}
}

func TestRequestedCPUMemGB(t *testing.T) {
	mem := 64
	hostMem := 32
	strict := true

	workload := &Job{CLIResourceOverrides: &CLIResourceOverrides{CPUMemGB: &mem}}
	if got := workload.RequestedCPUMemGB(); got != 64+CPUMemHeadroomGB {
		t.Errorf("non-strict workload = %d, want %d", got, 64+CPUMemHeadroomGB)
	}
	if got := workload.RequestedCPUWorkloadMemGB(); got != 64+CPUMemHeadroomGB {
		t.Errorf("workload reservation = %d, want %d", got, 64+CPUMemHeadroomGB)
	}

	exact := &Job{CLIResourceOverrides: &CLIResourceOverrides{CPUMemGB: &mem, CPUMemStrict: &strict}}
	if got := exact.RequestedCPUMemGB(); got != 64 {
		t.Errorf("strict = %d, want 64", got)
	}

	capacityOnly := &Job{CLIResourceOverrides: &CLIResourceOverrides{HostMemGB: &hostMem}}
	if got := capacityOnly.RequestedCPUMemGB(); got != 32 {
		t.Errorf("capacity-only floor = %d, want 32", got)
	}
	if got := capacityOnly.RequestedCPUWorkloadMemGB(); got != 0 {
		t.Errorf("capacity-only workload reservation = %d, want 0", got)
	}

	cpu40, host32 := 40, 32
	combined := &Job{CLIResourceOverrides: &CLIResourceOverrides{CPUMemGB: &cpu40, HostMemGB: &host32}}
	if got := combined.RequestedCPUMemGB(); got != 42 {
		t.Errorf("combined floor = %d, want 42", got)
	}
	cpu16, host64 := 16, 64
	largerCapacity := &Job{CLIResourceOverrides: &CLIResourceOverrides{CPUMemGB: &cpu16, HostMemGB: &host64}}
	if got := largerCapacity.RequestedCPUMemGB(); got != 64 {
		t.Errorf("capacity-dominant floor = %d, want 64", got)
	}
	if got := largerCapacity.RequestedCPUWorkloadMemGB(); got != 18 {
		t.Errorf("capacity-dominant workload reservation = %d, want 18", got)
	}

	if got := (&Job{}).RequestedCPUMemGB(); got != 0 {
		t.Errorf("unset = %d, want 0", got)
	}
}

func TestEffectiveHostMemGB(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cpuMem  int
		strict  bool
		hostMem int
		want    int
	}{
		{name: "capacity floor", hostMem: 32, want: 32},
		{name: "non-strict workload", cpuMem: 32, want: 34},
		{name: "combined maximum", cpuMem: 40, hostMem: 32, want: 42},
		{name: "capacity dominates", cpuMem: 16, hostMem: 64, want: 64},
		{name: "unknown capacity does not round", hostMem: 31, want: 31},
		{name: "negative capacity ignored", cpuMem: 16, strict: true, hostMem: -1, want: 16},
	} {
		if got := EffectiveHostMemGB(tc.cpuMem, tc.strict, tc.hostMem); got != tc.want {
			t.Errorf("%s: EffectiveHostMemGB(%d, %v, %d) = %d, want %d",
				tc.name, tc.cpuMem, tc.strict, tc.hostMem, got, tc.want)
		}
	}
}

func TestHostMemOverrideSurvivesJSONReload(t *testing.T) {
	cpuMem, hostMem := 40, 32
	original := &CLIResourceOverrides{CPUMemGB: &cpuMem, HostMemGB: &hostMem}
	encoded, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	reloaded := decodeCLIResourceOverrides(sql.NullString{String: string(encoded), Valid: true})
	job := &Job{CLIResourceOverrides: reloaded}
	if got := job.RequestedCPUMemGB(); got != 42 {
		t.Fatalf("reloaded placement floor = %d, want 42", got)
	}
	if got := job.RequestedCPUWorkloadMemGB(); got != 42 {
		t.Fatalf("reloaded workload reservation = %d, want 42", got)
	}

	clear := 0
	encoded, err = json.Marshal(&CLIResourceOverrides{HostMemGB: &clear})
	if err != nil {
		t.Fatal(err)
	}
	reloaded = decodeCLIResourceOverrides(sql.NullString{String: string(encoded), Valid: true})
	if reloaded == nil || reloaded.HostMemGB == nil || *reloaded.HostMemGB != 0 {
		t.Fatalf("explicit host-mem clear did not survive reload: %+v", reloaded)
	}
}
