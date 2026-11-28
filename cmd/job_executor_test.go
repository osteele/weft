package cmd

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/spf13/cobra"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/ssh"
)

func TestQueueJob_PersistsGPUMemMaxGB(t *testing.T) {
	database := db.SetupTestDB(t)

	gpuMem := 24
	gpuMemMax := 48
	result, err := queueJob(database, queueJobOptions{
		Host:        "test-host",
		WorkingDir:  "/tmp/project",
		Command:     "python train.py",
		GPUClass:    "a100",
		GPUMemGB:    &gpuMem,
		GPUMemMaxGB: &gpuMemMax,
	})
	if err != nil {
		t.Fatalf("queueJob failed: %v", err)
	}

	job, err := db.GetJobByID(database, result.JobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.GPUMemMaxGB == nil || *job.GPUMemMaxGB != gpuMemMax {
		t.Fatalf("GPUMemMaxGB = %v, want %d", job.GPUMemMaxGB, gpuMemMax)
	}
}

func TestQueueJobWarnsWhenExplicitHostIsCordoned(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.SetInventoryExecutionTargetCordoned(database, "test-host", true, "planned reboot"); err != nil {
		t.Fatal(err)
	}
	var stderr strings.Builder
	_, err := queueJob(database, queueJobOptions{
		Host:          "test-host",
		WorkingDir:    "/tmp/project",
		Command:       "true",
		CLIOverrides:  &db.CLIResourceOverrides{Host: "test-host"},
		WarningWriter: &stderr,
	})
	if err != nil {
		t.Fatalf("queueJob rejected cordoned pinned host: %v", err)
	}
	if got, want := stderr.String(), "Job is queued and will wait until host test-host is uncordoned.\n"; got != want {
		t.Fatalf("stderr warning = %q, want %q", got, want)
	}
}

func TestQueueJobExplicitSubmitterSessionOverridesEnvironment(t *testing.T) {
	t.Setenv("CLAUDE_CODE_SESSION_ID", "interactive-session")
	database := db.SetupTestDB(t)

	result, err := queueJob(database, queueJobOptions{
		Host:             "test-host",
		WorkingDir:       "/tmp/project",
		Command:          "true",
		SubmitterSession: " agent-review-daemon/v1/assignment-42 ",
	})
	if err != nil {
		t.Fatalf("queueJob failed: %v", err)
	}
	session, err := db.JobSubmitterSession(database, result.JobID)
	if err != nil {
		t.Fatalf("JobSubmitterSession failed: %v", err)
	}
	if session != "agent-review-daemon/v1/assignment-42" {
		t.Fatalf("submitter session = %q", session)
	}
}

func TestQueueJobPEP723HostAxisReachesPinnedHostGate(t *testing.T) {
	inventory.UseTestHosts(t)
	database := db.SetupTestDB(t)
	dir := t.TempDir()
	script := filepath.Join(dir, "train.py")
	if err := os.WriteFile(script, []byte(`# /// script
# [tool.weft]
# cpu-cores = 32
# ///
print("train")
`), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	_, err := queueJob(database, queueJobOptions{
		Host:       "host-beta",
		WorkingDir: dir,
		Command:    "uv run train.py",
	})
	if err == nil {
		t.Fatal("expected PEP 723 CPU floor to reject pinned host")
	}
	if got, want := err.Error(), "cpu gate: host CPU cores 16 below required 32"; got != want {
		t.Fatalf("error = %q, want %q", got, want)
	}
}

func TestQueueJobPEP723HostMemIsCapacityOnly(t *testing.T) {
	database := db.SetupTestDB(t)
	dir := t.TempDir()
	script := filepath.Join(dir, "train.py")
	if err := os.WriteFile(script, []byte(`# /// script
# [tool.weft]
# cpu-mem = 20
# host-mem = 32
# ///
print("train")
`), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	result, err := queueJob(database, queueJobOptions{
		WorkingDir: dir,
		Command:    "uv run train.py",
	})
	if err != nil {
		t.Fatalf("queueJob: %v", err)
	}
	job, err := db.GetJobByID(database, result.JobID)
	if err != nil {
		t.Fatalf("get queued job: %v", err)
	}
	if got := job.RequestedHostMemGB(); got != 32 {
		t.Fatalf("RequestedHostMemGB = %d, want 32", got)
	}
	if got := job.RequestedCPUWorkloadMemGB(); got != 20+db.CPUMemHeadroomGB {
		t.Fatalf("RequestedCPUWorkloadMemGB = %d, want %d", got, 20+db.CPUMemHeadroomGB)
	}
	if got := job.RequestedCPUMemGB(); got != 32 {
		t.Fatalf("combined placement floor = %d, want 32", got)
	}
	if job.CLIResourceOverrides == nil || job.CLIResourceOverrides.HostMemGB == nil || *job.CLIResourceOverrides.HostMemGB != 32 {
		t.Fatalf("HostMemGB override = %+v, want raw 32", job.CLIResourceOverrides)
	}
	zero := 0
	cleared, err := queueJob(database, queueJobOptions{
		WorkingDir: dir,
		Command:    "uv run train.py",
		CLIOverrides: &db.CLIResourceOverrides{
			CPUMemGB:  &zero,
			HostMemGB: &zero,
		},
	})
	if err != nil {
		t.Fatalf("queueJob with explicit zero overrides: %v", err)
	}
	clearedJob, err := db.GetJobByID(database, cleared.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if clearedJob.RequestedCPUWorkloadMemGB() != 0 || clearedJob.RequestedHostMemGB() != 0 {
		t.Fatalf("explicit zero overrides did not clear script RAM: workload=%d host=%d", clearedJob.RequestedCPUWorkloadMemGB(), clearedJob.RequestedHostMemGB())
	}
	capacityOnly, err := queueJob(database, queueJobOptions{
		WorkingDir: dir,
		Command:    "echo capacity-only",
		HostMemGB:  32,
	})
	if err != nil {
		t.Fatal(err)
	}
	capacityJob, err := db.GetJobByID(database, capacityOnly.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if capacityJob.RequestedCPUMemGB() != 32 || capacityJob.RequestedCPUWorkloadMemGB() != 0 {
		t.Fatalf("direct capacity submission lost its RAM intent: %+v", capacityJob.CLIResourceOverrides)
	}
}
func TestResolveArtifactNeedsPlacementUsesPathSpecificPublisher(t *testing.T) {
	database := db.SetupTestDB(t)
	original, err := db.RecordQueued(database, "host-original", "/tmp/project", "produce", "")
	if err != nil {
		t.Fatal(err)
	}
	var specs []string
	for i, host := range []string{"host-retry-a", "host-retry-b"} {
		id, err := db.RecordQueued(database, host, "/tmp/project", "produce", "")
		if err != nil {
			t.Fatal(err)
		}
		spec := fmt.Sprintf("output/result%d:%d", i, original)
		specs = append(specs, spec)
		if err := db.SetJobProduces(database, id, []string{spec}); err != nil {
			t.Fatal(err)
		}
	}
	// Queued declarations need no object-store evidence for path validation;
	// execution admission separately waits for their published attempts.
	locality, got, err := resolveArtifactNeedsPlacement(context.Background(), database, specs[:1], "", nil)
	if err != nil || locality.Host() != "host-retry-a" || len(got) != 1 || got[0] != specs[0] {
		t.Fatalf("selected publisher validation: locality=%+v specs=%v err=%v", locality, got, err)
	}
	// Each path resolves its own publisher: a version-only lookup cache would
	// collapse both specs onto one publisher host.
	locality, _, err = resolveArtifactNeedsPlacement(context.Background(), database, specs, "", nil)
	if err != nil {
		t.Fatalf("automatic consumer with two publishers: %v", err)
	}
	if want := []string{"host-retry-a", "host-retry-b"}; !slices.Equal(locality.Hosts, want) || locality.Host() != "" {
		t.Fatalf("version-only lookup cache hid two different publisher hosts: locality=%+v, want hosts %v and no single preferred host", locality, want)
	}
	// An explicit host still rejects a publisher stored elsewhere.
	if _, _, err := resolveArtifactNeedsPlacement(context.Background(), database, specs, "host-retry-a", nil); err == nil {
		t.Fatal("explicit host accepted a publisher stored on a different host")
	}
}

func TestResolveArtifactNeedsPlacement(t *testing.T) {
	database := db.SetupTestDB(t)

	hostJobID, err := db.RecordQueued(database, "host-a", "/tmp/project", "echo one", "producer")
	if err != nil {
		t.Fatalf("RecordQueued host-a: %v", err)
	}
	hostJobID2, err := db.RecordQueued(database, "host-a", "/tmp/project", "echo two", "producer")
	if err != nil {
		t.Fatalf("RecordQueued host-a second: %v", err)
	}
	otherHostJobID, err := db.RecordQueued(database, "host-b", "/tmp/project", "echo three", "producer")
	if err != nil {
		t.Fatalf("RecordQueued host-b: %v", err)
	}
	cloudJobID, err := db.RecordQueued(database, "", "/tmp/project", "echo cloud", "producer")
	if err != nil {
		t.Fatalf("RecordQueued cloud: %v", err)
	}

	t.Run("report on-prem producer locality without choosing a host", func(t *testing.T) {
		locality, needs, err := resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("results/model.pt:%d", hostJobID),
			fmt.Sprintf("results/metrics.json:%d", hostJobID2),
		}, "", nil)
		if err != nil {
			t.Fatalf("resolveArtifactNeedsPlacement: %v", err)
		}
		if locality.Host() != "host-a" || !slices.Equal(locality.Hosts, []string{"host-a"}) {
			t.Fatalf("locality = %+v, want single host-a", locality)
		}
		if len(needs) != 2 {
			t.Fatalf("needs = %v, want 2 entries", needs)
		}
	})

	t.Run("reject mismatched explicit host", func(t *testing.T) {
		_, _, err := resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("results/model.pt:%d", hostJobID),
		}, "host-b", nil)
		if err == nil {
			t.Fatal("expected host mismatch error")
		}
	})

	t.Run("reject explicit host when producers span hosts", func(t *testing.T) {
		_, _, err := resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("results/model.pt:%d", hostJobID),
			fmt.Sprintf("results/metrics.json:%d", otherHostJobID),
		}, "host-a", nil)
		if err == nil {
			t.Fatal("expected cross-host error for an explicit target")
		}
	})

	t.Run("multiple producer hosts give an automatic consumer no single locality", func(t *testing.T) {
		locality, needs, err := resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("results/model.pt:%d", hostJobID),
			fmt.Sprintf("results/metrics.json:%d", otherHostJobID),
		}, "", nil)
		if err != nil {
			t.Fatalf("resolveArtifactNeedsPlacement: %v", err)
		}
		if locality.Host() != "" || !slices.Equal(locality.Hosts, []string{"host-a", "host-b"}) {
			t.Fatalf("locality = %+v, want both hosts and no single preferred host", locality)
		}
		if len(needs) != 2 {
			t.Fatalf("needs = %v, want 2 entries", needs)
		}
	})

	t.Run("unplaced/rental producer passes through without host pinning", func(t *testing.T) {
		locality, needs, err := resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("results/model.pt:%d", cloudJobID),
		}, "", nil)
		if err != nil {
			t.Fatalf("resolveArtifactNeedsPlacement: %v", err)
		}
		if len(locality.Hosts) != 0 {
			t.Fatalf("locality = %+v, want none", locality)
		}
		if len(needs) != 1 {
			t.Fatalf("needs = %v, want 1 entry", needs)
		}
	})

	t.Run("rental-tagged consumer is not pinned to inventory producer host", func(t *testing.T) {
		locality, _, err := resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("results/model.pt:%d", hostJobID),
		}, "", []string{db.TagRental, "cpu-intensive"})
		if err != nil {
			t.Fatalf("resolveArtifactNeedsPlacement: %v", err)
		}
		if len(locality.Hosts) != 0 {
			t.Fatalf("locality = %+v, want none so the rental job stays unplaced for rental selection", locality)
		}
	})

	t.Run("provider-tagged consumer is not pinned to inventory producer host", func(t *testing.T) {
		providerTag, err := db.ProviderTag("vastai")
		if err != nil {
			t.Fatalf("ProviderTag: %v", err)
		}
		locality, _, err := resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("results/model.pt:%d", hostJobID),
			fmt.Sprintf("results/metrics.json:%d", hostJobID2),
		}, "", []string{providerTag})
		if err != nil {
			t.Fatalf("resolveArtifactNeedsPlacement: %v", err)
		}
		if len(locality.Hosts) != 0 {
			t.Fatalf("locality = %+v, want none so provider placement is not constrained to an inventory host", locality)
		}
	})

	t.Run("rental-tagged consumer keeps explicit rental host instead of producer affinity", func(t *testing.T) {
		const rentalHost = "vast-agent-test"
		locality, _, err := resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("results/model.pt:%d", hostJobID),
		}, rentalHost, []string{db.TagRental})
		if err != nil {
			t.Fatalf("explicit rental host rejected by inventory producer affinity: %v", err)
		}
		if len(locality.Hosts) != 0 {
			t.Fatalf("locality = %+v, want no inventory producer affinity", locality)
		}
	})

	t.Run("rental-tagged consumer still rejects an invalid artifact path", func(t *testing.T) {
		producerID, err := db.RecordQueued(database, "host-a", "/tmp/project", "echo p", "p")
		if err != nil {
			t.Fatalf("RecordQueued: %v", err)
		}
		if err := db.SetJobProduces(database, producerID, []string{"output/exp_021/model.pt"}); err != nil {
			t.Fatalf("SetJobProduces: %v", err)
		}
		_, _, err = resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("output/exp_022/model.pt:%d", producerID), // typo: 022 not 021
		}, "", []string{db.TagRental})
		if err == nil {
			t.Fatal("expected path validation error even when placement intent excludes inventory")
		}
	})

	t.Run("reject path that is not in producer's --produces", func(t *testing.T) {
		producerID, err := db.RecordQueued(database, "", "/tmp/project", "echo p", "p")
		if err != nil {
			t.Fatalf("RecordQueued: %v", err)
		}
		if err := db.SetJobProduces(database, producerID, []string{"output/exp_021/model.pt"}); err != nil {
			t.Fatalf("SetJobProduces: %v", err)
		}
		_, _, err = resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("output/exp_022/model.pt:%d", producerID), // typo: 022 not 021
		}, "", nil)
		if err == nil {
			t.Fatal("expected error for path not in producer's --produces")
		}
	})

	t.Run("accept matching path against producer's --produces", func(t *testing.T) {
		producerID, err := db.RecordQueued(database, "", "/tmp/project", "echo p", "p")
		if err != nil {
			t.Fatalf("RecordQueued: %v", err)
		}
		if err := db.SetJobProduces(database, producerID, []string{"output/exp_021/model.pt"}); err != nil {
			t.Fatalf("SetJobProduces: %v", err)
		}
		_, _, err = resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("output/exp_021/model.pt:%d", producerID),
		}, "", nil)
		if err != nil {
			t.Fatalf("resolveArtifactNeedsPlacement: %v", err)
		}
	})

	t.Run("accept any path when producer has no --produces declared", func(t *testing.T) {
		_, _, err := resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("anything/goes.pt:%d", cloudJobID),
		}, "", nil)
		if err != nil {
			t.Fatalf("resolveArtifactNeedsPlacement: %v", err)
		}
	})

	t.Run("accept conventional output path before producer completes", func(t *testing.T) {
		producerID, err := db.RecordQueued(database, "", "/tmp/project", "echo p", "p")
		if err != nil {
			t.Fatalf("RecordQueued: %v", err)
		}
		if err := db.SetJobProduces(database, producerID, []string{"model.pt"}); err != nil {
			t.Fatalf("SetJobProduces: %v", err)
		}
		if err := db.SetJobOutputDirs(database, producerID, []string{"output/"}); err != nil {
			t.Fatalf("SetJobOutputDirs: %v", err)
		}
		// output/metrics.json is not in --produces but falls under a conventional
		// output dir, so it is accepted while the producer has not yet completed.
		_, _, err = resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("output/metrics.json:%d", producerID),
		}, "", nil)
		if err != nil {
			t.Fatalf("resolveArtifactNeedsPlacement: %v", err)
		}
	})

	t.Run("reject path outside declared and conventional outputs", func(t *testing.T) {
		producerID, err := db.RecordQueued(database, "", "/tmp/project", "echo p", "p")
		if err != nil {
			t.Fatalf("RecordQueued: %v", err)
		}
		if err := db.SetJobProduces(database, producerID, []string{"model.pt"}); err != nil {
			t.Fatalf("SetJobProduces: %v", err)
		}
		if err := db.SetJobOutputDirs(database, producerID, []string{"output/"}); err != nil {
			t.Fatalf("SetJobOutputDirs: %v", err)
		}
		_, _, err = resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("results/model.pt:%d", producerID),
		}, "", nil)
		if err == nil {
			t.Fatal("expected error for path outside declared and conventional outputs")
		}
	})

	t.Run("accept recorded artifact path after producer completes", func(t *testing.T) {
		producerID, err := db.RecordQueued(database, "host-a", "/tmp/project", "echo p", "p")
		if err != nil {
			t.Fatalf("RecordQueued: %v", err)
		}
		completeJob(t, database, producerID)
		if err := db.UpsertArtifact(database, db.Artifact{
			JobID:      producerID,
			Name:       "probe.txt",
			Path:       "output/probe.txt",
			StoredPath: fmt.Sprintf("%d/output/probe.txt", producerID),
		}); err != nil {
			t.Fatalf("UpsertArtifact: %v", err)
		}
		_, _, err = resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("output/probe.txt:%d", producerID),
		}, "", nil)
		if err != nil {
			t.Fatalf("resolveArtifactNeedsPlacement: %v", err)
		}
	})

	t.Run("accept directory need covered by recorded child artifact", func(t *testing.T) {
		producerID, err := db.RecordQueued(database, "host-a", "/tmp/project", "echo p", "p")
		if err != nil {
			t.Fatalf("RecordQueued: %v", err)
		}
		completeJob(t, database, producerID)
		if err := db.UpsertArtifact(database, db.Artifact{
			JobID:      producerID,
			Name:       "weights.bin",
			Path:       "output/model/weights.bin",
			StoredPath: fmt.Sprintf("%d/output/model/weights.bin", producerID),
		}); err != nil {
			t.Fatalf("UpsertArtifact: %v", err)
		}
		_, _, err = resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("output/model:%d", producerID),
		}, "", nil)
		if err != nil {
			t.Fatalf("resolveArtifactNeedsPlacement: %v", err)
		}
	})

	t.Run("reject directory need matching only a sibling prefix", func(t *testing.T) {
		producerID, err := db.RecordQueued(database, "host-a", "/tmp/project", "echo p", "p")
		if err != nil {
			t.Fatalf("RecordQueued: %v", err)
		}
		if err := db.SetJobOutputDirs(database, producerID, []string{"output/"}); err != nil {
			t.Fatalf("SetJobOutputDirs: %v", err)
		}
		completeJob(t, database, producerID)
		if err := db.UpsertArtifact(database, db.Artifact{
			JobID:      producerID,
			Name:       "model.pt",
			Path:       "output/model.pt",
			StoredPath: fmt.Sprintf("%d/output/model.pt", producerID),
		}); err != nil {
			t.Fatalf("UpsertArtifact: %v", err)
		}
		_, _, err = resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("output/model:%d", producerID),
		}, "", nil)
		if err == nil {
			t.Fatal("expected error for sibling-prefix artifact, not a child of output/model")
		}
	})

	t.Run("reject manifest name alias when recorded artifact path differs", func(t *testing.T) {
		producerID, err := db.RecordQueued(database, "host-a", "/tmp/project", "echo p", "p")
		if err != nil {
			t.Fatalf("RecordQueued: %v", err)
		}
		if err := db.SetJobOutputDirs(database, producerID, []string{"output/"}); err != nil {
			t.Fatalf("SetJobOutputDirs: %v", err)
		}
		completeJob(t, database, producerID)
		if err := db.UpsertArtifact(database, db.Artifact{
			JobID:      producerID,
			Name:       "model",
			Path:       "output/model.pt",
			StoredPath: fmt.Sprintf("%d/output/model.pt", producerID),
		}); err != nil {
			t.Fatalf("UpsertArtifact: %v", err)
		}
		_, _, err = resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("model:%d", producerID),
		}, "", nil)
		if err == nil {
			t.Fatal("expected error when manifest name does not match recorded artifact path")
		}
	})

	t.Run("reject path not recorded after producer completes", func(t *testing.T) {
		producerID, err := db.RecordQueued(database, "host-a", "/tmp/project", "echo p", "p")
		if err != nil {
			t.Fatalf("RecordQueued: %v", err)
		}
		if err := db.SetJobOutputDirs(database, producerID, []string{"output/"}); err != nil {
			t.Fatalf("SetJobOutputDirs: %v", err)
		}
		completeJob(t, database, producerID)
		if err := db.UpsertArtifact(database, db.Artifact{
			JobID:      producerID,
			Name:       "probe.txt",
			Path:       "output/probe.txt",
			StoredPath: fmt.Sprintf("%d/output/probe.txt", producerID),
		}); err != nil {
			t.Fatalf("UpsertArtifact: %v", err)
		}
		// output/missing.txt would pass the conventional-dir check, but the
		// producer has completed and did not record it, so it is rejected.
		_, _, err = resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("output/missing.txt:%d", producerID),
		}, "", nil)
		if err == nil {
			t.Fatal("expected error for path not recorded by completed producer")
		}
	})

	t.Run("fall back to conventional check when completed producer has no recorded artifacts", func(t *testing.T) {
		producerID, err := db.RecordQueued(database, "host-a", "/tmp/project", "echo p", "p")
		if err != nil {
			t.Fatalf("RecordQueued: %v", err)
		}
		if err := db.SetJobOutputDirs(database, producerID, []string{"output/"}); err != nil {
			t.Fatalf("SetJobOutputDirs: %v", err)
		}
		completeJob(t, database, producerID)
		// No artifacts recorded (sync lag): fall through to the conventional
		// check, which accepts a path under output/.
		_, _, err = resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("output/result.json:%d", producerID),
		}, "", nil)
		if err != nil {
			t.Fatalf("resolveArtifactNeedsPlacement: %v", err)
		}
	})

	t.Run("accept listed cloud artifacts for completed rental producer (wb213)", func(t *testing.T) {
		database, job := setupLaunchArtifactJobWithDB(t)
		if err := db.SetJobOutputDirs(database, job.ID, []string{"output/"}); err != nil {
			t.Fatalf("SetJobOutputDirs: %v", err)
		}
		completeJob(t, database, job.ID)

		// Record only small files in local database, mimicking completed rental job.
		if err := db.UpsertArtifact(database, db.Artifact{
			JobID:      job.ID,
			Name:       "status.json",
			Path:       "output/exp202/seed123/run-20261012T130645-12291/status.json",
			StoredPath: fmt.Sprintf("%d/output/status.json", job.ID),
		}); err != nil {
			t.Fatalf("UpsertArtifact status.json: %v", err)
		}
		if err := db.UpsertArtifact(database, db.Artifact{
			JobID:      job.ID,
			Name:       "results.json",
			Path:       "output/exp202/seed123/run-20261012T130645-12291/results.json",
			StoredPath: fmt.Sprintf("%d/output/results.json", job.ID),
		}); err != nil {
			t.Fatalf("UpsertArtifact results.json: %v", err)
		}

		cloudRelPath := "output/exp202/seed123/run-20261012T130645-12291/blimp_pairs.json"
		r2Key := r2keys.JobAttemptOutputsPrefix(job.ID, *job.LatestRunID) + cloudRelPath
		store := &fakeCloudArtifactStore{
			objects: map[string][]byte{
				r2Key: []byte(`{"pairs": 42}`),
			},
		}

		oldBuild := buildArtifactR2Client
		buildArtifactR2Client = func() cloudOutputStore { return store }
		t.Cleanup(func() { buildArtifactR2Client = oldBuild })

		// Should accept cloud artifact listed in R2
		_, needs, err := resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("%s:%d", cloudRelPath, job.ID),
		}, "", nil)
		if err != nil {
			t.Fatalf("resolveArtifactNeedsPlacement failed for listed cloud artifact: %v", err)
		}
		if len(needs) != 1 {
			t.Fatalf("needs = %v, want 1 entry", needs)
		}

		// Should reject unlisted file when R2 listing succeeded
		_, _, err = resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("output/exp202/seed123/run-20261012T130645-12291/nonexistent.json:%d", job.ID),
		}, "", nil)
		if err == nil {
			t.Fatal("expected error for nonexistent file not in R2 or local cache")
		}
	})

	t.Run("fall back to conventional check for completed rental producer when R2 is unavailable (wb213)", func(t *testing.T) {
		database, job := setupLaunchArtifactJobWithDB(t)
		if err := db.SetJobOutputDirs(database, job.ID, []string{"output/"}); err != nil {
			t.Fatalf("SetJobOutputDirs: %v", err)
		}
		completeJob(t, database, job.ID)

		// Record only status.json locally
		if err := db.UpsertArtifact(database, db.Artifact{
			JobID:      job.ID,
			Name:       "status.json",
			Path:       "output/status.json",
			StoredPath: fmt.Sprintf("%d/output/status.json", job.ID),
		}); err != nil {
			t.Fatalf("UpsertArtifact status.json: %v", err)
		}

		oldBuild := buildArtifactR2Client
		buildArtifactR2Client = func() cloudOutputStore { return nil }
		t.Cleanup(func() { buildArtifactR2Client = oldBuild })

		// Path under conventional output/ should be accepted (absence of evidence is not evidence of absence)
		_, _, err := resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("output/model.pt:%d", job.ID),
		}, "", nil)
		if err != nil {
			t.Fatalf("expected fallback to accept conventional path when R2 is unavailable, got: %v", err)
		}

		// Path outside conventional dirs should still be rejected
		_, _, err = resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("external/model.pt:%d", job.ID),
		}, "", nil)
		if err == nil {
			t.Fatal("expected error for path outside declared and conventional outputs")
		}
	})

	t.Run("caches R2 artifact resolution across batch of needs (wb213)", func(t *testing.T) {
		database, job := setupLaunchArtifactJobWithDB(t)
		if err := db.SetJobOutputDirs(database, job.ID, []string{"output/"}); err != nil {
			t.Fatalf("SetJobOutputDirs: %v", err)
		}
		completeJob(t, database, job.ID)

		cloudRelPath1 := "output/file1.json"
		cloudRelPath2 := "output/file2.json"
		r2Key1 := r2keys.JobAttemptOutputsPrefix(job.ID, *job.LatestRunID) + cloudRelPath1
		r2Key2 := r2keys.JobAttemptOutputsPrefix(job.ID, *job.LatestRunID) + cloudRelPath2

		store := &countingNeedsCloudStore{
			fakeCloudArtifactStore: &fakeCloudArtifactStore{
				objects: map[string][]byte{
					r2Key1: []byte(`1`),
					r2Key2: []byte(`2`),
				},
			},
		}

		oldBuild := buildArtifactR2Client
		buildArtifactR2Client = func() cloudOutputStore { return store }
		t.Cleanup(func() { buildArtifactR2Client = oldBuild })

		_, needs, err := resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("%s:%d", cloudRelPath1, job.ID),
			fmt.Sprintf("%s:%d", cloudRelPath2, job.ID),
		}, "", nil)
		if err != nil {
			t.Fatalf("resolveArtifactNeedsPlacement: %v", err)
		}
		if len(needs) != 2 {
			t.Fatalf("needs = %v, want 2 entries", needs)
		}

		initialCount := store.listCalls.Load()
		if initialCount == 0 {
			t.Fatal("expected ListObjects to be called")
		}

		store.listCalls.Store(0)
		_, _, err = resolveArtifactNeedsPlacement(context.Background(), database, []string{
			fmt.Sprintf("%s:%d", cloudRelPath1, job.ID),
		}, "", nil)
		if err != nil {
			t.Fatalf("resolveArtifactNeedsPlacement single: %v", err)
		}
		singleCount := store.listCalls.Load()
		if initialCount != singleCount {
			t.Fatalf("batch of 2 needs made %d list calls, single need made %d list calls; expected resolution to be cached per job", initialCount, singleCount)
		}
	})
}

type countingNeedsCloudStore struct {
	*fakeCloudArtifactStore
	listCalls atomic.Int64
}

func (s *countingNeedsCloudStore) ListObjects(ctx context.Context, prefix string) ([]r2.ObjectInfo, error) {
	s.listCalls.Add(1)
	return s.fakeCloudArtifactStore.ListObjects(ctx, prefix)
}

// completeJob transitions a queued job through running to completed.
func completeJob(t *testing.T, database *sql.DB, jobID int64) {
	t.Helper()
	if err := db.UpdateStatusAndLastSynced(database, jobID, db.StatusRunning); err != nil {
		t.Fatalf("UpdateStatusAndLastSynced running: %v", err)
	}
	if err := db.UpdateStatusAndLastSynced(database, jobID, db.StatusCompleted); err != nil {
		t.Fatalf("UpdateStatusAndLastSynced completed: %v", err)
	}
}

func TestResolveDependencyForTarget(t *testing.T) {
	database := db.SetupTestDB(t)

	localDepID, err := db.RecordQueued(database, "host-a", "/tmp/project", "echo local", "local")
	if err != nil {
		t.Fatalf("RecordQueued local: %v", err)
	}
	cloudDepID, err := db.RecordQueued(database, "", "/tmp/project", "echo cloud", "cloud")
	if err != nil {
		t.Fatalf("RecordQueued cloud: %v", err)
	}

	t.Run("local dependency stays local", func(t *testing.T) {
		localDep, cloudDep, err := resolveDependencyForTarget(database, localDepID, "host-a", false)
		if err != nil {
			t.Fatalf("resolveDependencyForTarget: %v", err)
		}
		if localDep == nil || localDep.JobID != localDepID || localDep.AllowFailure {
			t.Fatalf("unexpected local dep: %+v", localDep)
		}
		if cloudDep != nil {
			t.Fatalf("expected no cloud dep, got %+v", cloudDep)
		}
	})

	t.Run("hostless dependency becomes cloud", func(t *testing.T) {
		localDep, cloudDep, err := resolveDependencyForTarget(database, cloudDepID, "host-a", true)
		if err != nil {
			t.Fatalf("resolveDependencyForTarget: %v", err)
		}
		if localDep != nil {
			t.Fatalf("expected no local dep, got %+v", localDep)
		}
		if cloudDep == nil || cloudDep.JobID != cloudDepID || !cloudDep.AllowFailure {
			t.Fatalf("unexpected cloud dep: %+v", cloudDep)
		}
	})
}

func TestQueueJobScriptGPUCapacitySurvivesReservationAndClear(t *testing.T) {
	database := db.SetupTestDB(t)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(`# /// script
# [tool.weft]
# gpu = "nvidia>=24GB"
# gpu-mem = 8
# ///
print("train")
`), 0o644); err != nil {
		t.Fatal(err)
	}
	result, err := queueJob(database, queueJobOptions{WorkingDir: dir, Command: "uv run train.py"})
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, result.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.GPUClass != "nvidia" || job.RequestedGPUCapacityGB() != 24 || job.GPUMemGB == nil || *job.GPUMemGB != 10 {
		t.Fatalf("queued job lost independent constraints: class=%s cap=%d reservation=%v", job.GPUClass, job.RequestedGPUCapacityGB(), job.GPUMemGB)
	}
	if c := placement.ConstraintsFromJob(job); c.GPUCapacityGB != 24 || c.GPUMemGB != 10 {
		t.Fatalf("queued placement constraints: %+v", c)
	}
}

func TestQueueJobPEP723CPUIntentPersistsCanonicalNoGPURequest(t *testing.T) {
	database := db.SetupTestDB(t)
	dir := writeCUDATorchProject(t, `# /// script
# [tool.weft]
# gpu = "cpu"
# ///
import torch
`)
	result, err := queueJob(database, queueJobOptions{
		WorkingDir: dir,
		Command:    "python train.py",
		Tags:       []string{db.TagCPUIntensive},
	})
	if err != nil {
		t.Fatalf("queueJob with PEP 723 gpu = \"cpu\": %v", err)
	}
	job, err := db.GetJobByID(database, result.JobID)
	if err != nil {
		t.Fatal(err)
	}
	requireCanonicalNoGPUJob(t, job)
	if !job.HasTag(db.TagCPUIntensive) {
		t.Fatalf("cpu-intensive tag lost: %v", job.Tags)
	}
}

// A dependent `weft run --gpu cpu --after N` submission reaches queueJob with
// the recorded CPU selector; script GPU defaults must not re-enter there.
func TestQueueJobRecordedCPUIntentOutranksScriptGPU(t *testing.T) {
	database := db.SetupTestDB(t)
	dir := writeCUDATorchProject(t, `# /// script
# [tool.weft]
# gpu = "a100"
# gpu-mem = 40
# ///
import torch
`)
	zero := 0
	result, err := queueJob(database, queueJobOptions{
		WorkingDir:   dir,
		Command:      "python train.py",
		CLIOverrides: &db.CLIResourceOverrides{GPU: "cpu", GPUMemMaxGB: &zero},
	})
	if err != nil {
		t.Fatalf("queueJob with recorded CPU intent: %v", err)
	}
	job, err := db.GetJobByID(database, result.JobID)
	if err != nil {
		t.Fatal(err)
	}
	requireCanonicalNoGPUJob(t, job)
}

func TestQueueJobPEP723NVIDIAKeepsGPURequest(t *testing.T) {
	database := db.SetupTestDB(t)
	dir := writeCUDATorchProject(t, `# /// script
# [tool.weft]
# gpu = "nvidia"
# ///
import torch
`)
	result, err := queueJob(database, queueJobOptions{WorkingDir: dir, Command: "python train.py"})
	if err != nil {
		t.Fatalf("queueJob with PEP 723 gpu = \"nvidia\": %v", err)
	}
	job, err := db.GetJobByID(database, result.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.GPUClass != "nvidia" || !job.RequestsGPU() {
		t.Fatalf("NVIDIA request not persisted: class=%q mem=%v", job.GPUClass, job.GPUMemGB)
	}
	constraints := placement.ConstraintsFromJob(job)
	studio, _, oldNVIDIA, newNVIDIA := cpuIntentHosts()
	for _, host := range []inventory.HostSpec{studio, oldNVIDIA} {
		if verdict := placement.CheckHostConstraints(host, constraints); verdict.Eligible {
			t.Fatalf("NVIDIA job admitted on incompatible host %s", host.Name)
		}
	}
	if verdict := placement.CheckHostConstraints(newNVIDIA, constraints); !verdict.Eligible {
		t.Fatalf("NVIDIA job rejected on compatible host: %v", verdict.Messages())
	}
}

func TestQueueJobRejectsContradictoryCPUIntent(t *testing.T) {
	eight := 8
	for _, tc := range []struct {
		name   string
		script string
		opts   queueJobOptions
	}{
		{"script gpu-mem", "# /// script\n# [tool.weft]\n# gpu = \"cpu\"\n# gpu-mem = 8\n# ///\n", queueJobOptions{}},
		{"script gpus", "# /// script\n# [tool.weft]\n# gpu-class = \"cpu\"\n# gpus = 2\n# ///\n", queueJobOptions{}},
		{"script cpu with explicit gpu-mem", "# /// script\n# [tool.weft]\n# gpu = \"cpu\"\n# ///\n", queueJobOptions{GPUMemGB: &eight}},
		{"script cpu with device pin", "# /// script\n# [tool.weft]\n# gpu = \"cpu\"\n# [tool.weft.env]\n# CUDA_VISIBLE_DEVICES = \"0\"\n# ///\n", queueJobOptions{}},
		{"script cpu with caller device pin", "# /// script\n# [tool.weft]\n# gpu = \"cpu\"\n# ///\n", queueJobOptions{EnvVars: []string{"CUDA_VISIBLE_DEVICES=0"}}},
		{"caller selector conflict", "", queueJobOptions{GPU: "a100", GPUClass: "cpu"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(tc.script+"print('work')\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			opts := tc.opts
			opts.WorkingDir = dir
			opts.Command = "python train.py"
			if _, err := queueJob(database, opts); err == nil {
				t.Fatal("contradictory CPU/GPU request accepted")
			}
			jobs, err := db.ListJobsWithMaxAge(database, "", "", 10, 0, nil, "")
			if err != nil {
				t.Fatal(err)
			}
			if len(jobs) != 0 {
				t.Fatalf("contradictory request persisted %d job(s)", len(jobs))
			}
		})
	}
}

func TestQueueDraftRejectsScriptCPUWithCLIDevicePinBeforePersistence(t *testing.T) {
	inventory.UseTestHosts(t)
	t.Cleanup(ssh.SetRunner(func(string, string) (string, string, error) {
		return "", "", fmt.Errorf("isolated host is offline")
	}))
	database := db.SetupTestDB(t)
	dir := writeCUDATorchProject(t, "# /// script\n# [tool.weft]\n# gpu = \"cpu\"\n# ///\nprint('work')\n")
	originalDir, originalHost, originalDraft, originalEnv := queueDir_, queueHost, queueDraft, queueEnvVars
	t.Cleanup(func() {
		queueDir_, queueHost, queueDraft, queueEnvVars = originalDir, originalHost, originalDraft, originalEnv
	})
	queueDir_, queueHost, queueDraft = dir, "host-alpha", true
	queueEnvVars = []string{"CUDA_VISIBLE_DEVICES=0"}
	cmd := &cobra.Command{}
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	if err := runQueueAdd(cmd, []string{"python train.py"}); err == nil {
		t.Fatal("CPU draft with a CLI GPU device pin was accepted")
	}
	jobs, err := db.ListJobsWithMaxAge(database, "", "", 10, 0, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 0 {
		t.Fatalf("contradictory CPU draft persisted %d jobs", len(jobs))
	}
}
