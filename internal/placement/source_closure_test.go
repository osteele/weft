package placement

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
)

// sourceClosureInventory configures fictional hosts: one native queue
// runner, one Slurm cluster, one with no backend evidence at all, and one
// unconfigured host whose queue runner has published state.
func sourceClosureInventory(t *testing.T) []inventory.HostSpec {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.toml")
	body := "[hosts.host-alpha]\nbackend = \"queue-runner\"\n\n[hosts.host-beta]\nbackend = \"slurm\"\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(config.SetConfigPathsForTesting(path, ""))
	host := func(name string) inventory.HostSpec {
		return inventory.HostSpec{Name: name, OS: "linux", Arch: "amd64", CPUCores: 16, Memory: "64GB"}
	}
	return []inventory.HostSpec{host("host-alpha"), host("host-beta"), host("host-gamma"), host("host-delta")}
}

func eligibleHostNames(scores []Score) []string {
	var names []string
	for _, s := range scores {
		if s.Eligible {
			names = append(names, s.Host)
		}
	}
	slices.Sort(names)
	return names
}

func TestSourceClosureAdmitsNativeAndRentalTargetsOnly(t *testing.T) {
	hosts := sourceClosureInventory(t)
	database := db.SetupTestDB(t)
	if err := db.RecordHostAgentRuntime(database, "host-delta", "fixture-agent", 1, time.Now()); err != nil {
		t.Fatal(err)
	}
	// Observation never overrides explicit config: a Slurm host that also
	// published runner state still resolves to Slurm.
	if err := db.RecordHostAgentRuntime(database, "host-beta", "fixture-agent", 1, time.Now()); err != nil {
		t.Fatal(err)
	}
	reuse := Constraints{RequiresPinnedSource: true}

	if got, want := eligibleHostNames(mustHostScores(t, database, hosts, reuse, nil, nil)), []string{"host-alpha", "host-delta"}; !slices.Equal(got, want) {
		t.Fatalf("source-reuse inventory eligibility = %v, want %v", got, want)
	}
	if got := eligibleHostNames(mustHostScores(t, database, hosts, Constraints{}, nil, nil)); len(got) != len(hosts) {
		t.Fatalf("ordinary jobs lost inventory hosts: %v", got)
	}

	for _, tc := range []struct {
		host inventory.HostSpec
		want bool
	}{
		{hosts[0], true},  // configured queue runner
		{hosts[1], false}, // configured Slurm, despite runner observation
		{hosts[2], false}, // no evidence: unknown fails closed
		{hosts[3], true},  // unconfigured, observed queue runner
	} {
		got := CheckHostConstraintsWithActiveJobs(t.Context(), database, tc.host, reuse)
		if got.Eligible != tc.want {
			t.Fatalf("%s: explicit-host eligibility = %v (%v), want %v", tc.host.Name, got.Eligible, got.Messages(), tc.want)
		}
		if !got.Eligible && got.Reasons[0].Kind != ReasonSourceClosure {
			t.Fatalf("%s: rejected on %v, want source_closure", tc.host.Name, got.Reasons)
		}
	}
	// The database-free explicit-host gate has only config evidence.
	if got := CheckHostConstraints(hosts[3], reuse); got.Eligible {
		t.Fatal("observation-only host admitted without the evidence that supports it")
	}
	if got := CheckHostConstraints(hosts[0], reuse); !got.Eligible {
		t.Fatalf("configured queue runner refused: %v", got.Messages())
	}

	// A native target still answers to every other hard constraint.
	if got := CheckHostConstraints(hosts[0], Constraints{RequiresPinnedSource: true, GPUClass: "a100"}); got.Eligible || got.Reasons[0].Kind != ReasonGPUClass {
		t.Fatalf("native host bypassed GPU eligibility: %+v", got)
	}

	for provider, want := range map[string]bool{"vastai": true, "runpod": true, "examplecloud": false} {
		target := TargetSpec{Name: provider + "-offer", Provider: provider, Platform: "linux/amd64", GPUInventoryKnown: true}
		got := EvaluateEligibility(reuse, target)
		if got.Eligible != want {
			t.Fatalf("rental provider %s eligibility = %v (%v), want %v", provider, got.Eligible, got.Messages(), want)
		}
		if !EvaluateEligibility(Constraints{}, target).Eligible {
			t.Fatalf("ordinary rental eligibility changed for %s", provider)
		}
	}
}

func TestPinnedSourceBackendLookupHonorsCallerCancellation(t *testing.T) {
	hosts := sourceClosureInventory(t)
	database := db.SetupTestDB(t)
	host := hosts[3]
	if err := db.RecordHostAgentRuntime(database, host.Name, "fixture-agent", 1, time.Now()); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	if got := inventoryExecutionBackend(t.Context(), database, cfg, host.Name); got != db.BackendQueueRunner {
		t.Fatalf("known runner evidence was unavailable before contention: %q", got)
	}
	database.SetMaxOpenConns(1)
	connection, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	reuse := Constraints{RequiresPinnedSource: true}
	result := make(chan TargetSpec, 1)
	go func() {
		result <- withInventoryExecutionBackend(ctx, TargetSpecFromHostSpec(host, nil, nil), reuse, database, cfg)
	}()
	select {
	case target := <-result:
		if target.ExecutionBackend != "" || EvaluateEligibility(reuse, target).Eligible {
			t.Fatalf("canceled evidence lookup admitted an unverified backend: %+v", target)
		}
	case <-time.After(time.Second):
		t.Fatal("backend lookup ignored caller cancellation while waiting for a database connection")
	}
}

func TestHostScoringCancellationDoesNotAdmitUnknownHost(t *testing.T) {
	host := sourceClosureInventory(t)[0]
	database := db.SetupTestDB(t)
	if score := scoreHost(t.Context(), database, host, Constraints{}, nil, nil); !score.Eligible {
		t.Fatalf("positive control host is ineligible: %+v", score)
	}
	database.SetMaxOpenConns(1)
	connection, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
	defer cancel()
	result := make(chan Score, 1)
	go func() {
		result <- scoreHost(ctx, database, host, Constraints{}, nil, nil)
	}()
	select {
	case score := <-result:
		if score.Eligible {
			t.Fatalf("canceled scoring admitted a host without current evidence: %+v", score)
		}
	case <-time.After(time.Second):
		t.Fatal("host scoring ignored its deadline while waiting for a database connection")
	}
}

func TestPersistedSourceReuseMatchesFreshPlacement(t *testing.T) {
	hosts := sourceClosureInventory(t)
	database := db.SetupTestDB(t)
	workingDir := t.TempDir()
	pin := &db.JobSourcePinMetadata{Hash: "manifest-fixture", Roots: []db.JobSourcePinRootMetadata{{
		MountBasename: "project", Hash: "root-fixture", R2Key: "sources/root-fixture",
	}}}
	fresh, err := ResolveConstraints(ConstraintSource{
		Command: "python train.py", LocalDir: workingDir, RequiresPinnedSource: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	reused := &db.Job{
		ID: 42, Command: "python train.py", WorkingDir: workingDir,
		Metadata: &db.JobMetadata{Source: &db.JobSourceMetadata{
			Hash: pin.Hash, Pin: pin,
			ReusedFrom: &db.JobSourceReuseMetadata{JobID: 7, AttemptID: 11, AttemptNumber: 2},
		}},
	}
	want := eligibleHostNames(mustHostScores(t, database, hosts, fresh.Constraints, nil, nil))
	if !slices.Equal(want, []string{"host-alpha"}) {
		t.Fatalf("fresh source-reuse placement = %v, want only the native host", want)
	}
	if got := eligibleHostNames(mustHostScores(t, database, hosts, ConstraintsFromJob(reused), nil, nil)); !slices.Equal(got, want) {
		t.Fatalf("persisted source-reuse placement = %v, fresh = %v", got, want)
	}

	// A freshly captured pin is not reuse: Slurm and unknown hosts keep
	// their ordinary eligibility.
	freshlyPinned := &db.Job{
		ID: 43, Command: "python train.py", WorkingDir: workingDir,
		Metadata: &db.JobMetadata{Source: &db.JobSourceMetadata{Hash: pin.Hash, Pin: pin}},
	}
	if got := eligibleHostNames(mustHostScores(t, database, hosts, ConstraintsFromJob(freshlyPinned), nil, nil)); len(got) != len(hosts) {
		t.Fatalf("fresh-pin job lost ordinary placement: %v", got)
	}
}
