package cmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/ssh"
	"github.com/osteele/weft/internal/transferbw"
)

// wb300: an ordinary automatic `weft run --needs` submission must not inherit
// the artifact producer's storage host as a mandatory execution target. These
// tests drive the real runRun admission path against a private database and a
// fictional inventory; only external boundaries are isolated (source upload,
// container-image probe, R2 listing, daemon lifecycle).

const (
	localityStudioHost = "studio-fixture"
	localityGPUHost    = "a100-fixture"
	localityArtifact   = "output/exp570/common-pilot-workload-v1.json"
	localityCommand    = "python train.py"
	localityAssetName  = "pilot-prompts"
)

func artifactLocalityInventory() []inventory.HostSpec {
	return []inventory.HostSpec{
		{
			// Apple-only storage host: no NVIDIA driver, no CUDA, no A100.
			Name: localityStudioHost, OS: "darwin", Arch: "arm64", CPUCores: 24, Memory: "192GB",
			GPUs: []inventory.GPUSpec{{Name: "Apple M2 Max (38 cores)", Class: "m2max", Memory: "96GB", Indices: []int{0}}},
		},
		{
			Name: localityGPUHost, OS: "linux", Arch: "amd64", CPUCores: 64, Memory: "512GB",
			NVIDIADriverVersion: "570.86.15", CUDAVersion: "12.8",
			GPUs: []inventory.GPUSpec{{Name: "NVIDIA A100 80GB PCIe", Class: "a100", Memory: "80GB", Indices: []int{0, 1}}},
		},
	}
}

// setupArtifactLocalityRun returns the private fixture database. Callers record
// fixtures, close it, then drive runRun, which opens the same database.
func setupArtifactLocalityRun(t *testing.T) *sql.DB {
	t.Helper()
	database := db.SetupTestDB(t)
	configPath := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(configPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(config.SetConfigPathsForTesting(configPath, ""))
	t.Cleanup(inventory.SetHosts(artifactLocalityInventory()))
	useTempPendingSubmissionsDir(t)
	resetRunGlobals(t) // also replaces the source-upload boundary

	origRecord, origEnsure, origR2 := recordQueuedJobMutationFunc, ensureDaemonStartedFunc, buildArtifactR2Client
	prevJSON, prevOnline, prevKey := runJSON, runIfOnline, runIdempotencyKey
	t.Cleanup(func() {
		recordQueuedJobMutationFunc, ensureDaemonStartedFunc, buildArtifactR2Client = origRecord, origEnsure, origR2
		runJSON, runIfOnline, runIdempotencyKey = prevJSON, prevOnline, prevKey
		validateRentalJobImageFunc = campaign.ValidateJobImageAvailability
	})
	recordQueuedJobMutationFunc = func(_ context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
		return ops.RecordQueuedJob(database, params)
	}
	ensureDaemonStartedFunc = func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
		return daemoncontrol.Status{Live: true}, daemoncontrol.EnsureNoop, nil
	}
	validateRentalJobImageFunc = func(context.Context, *config.Config, string, string) error { return nil }
	buildArtifactR2Client = func() cloudOutputStore { return nil }
	runJSON, runIfOnline, runIdempotencyKey = false, false, ""
	runNoWait = true
	runNoSync = true
	runDir = t.TempDir()
	return database
}

// recordLocalityProducer records a producer on host that declares the workload
// artifact. A completed producer also has the artifact recorded locally, but no
// portable publication evidence.
func recordLocalityProducer(t *testing.T, database *sql.DB, host string, completed bool) (int64, string) {
	t.Helper()
	id, err := db.RecordQueued(database, host, "/tmp/exp570", "python build_workload.py", "exp570 common pilot workload")
	if err != nil {
		t.Fatalf("record producer on %s: %v", host, err)
	}
	if err := db.SetJobProduces(database, id, []string{localityArtifact}); err != nil {
		t.Fatalf("declare producer artifact: %v", err)
	}
	if completed {
		completeJob(t, database, id)
		if err := db.UpsertArtifact(database, db.Artifact{
			JobID:      id,
			Name:       filepath.Base(localityArtifact),
			Path:       localityArtifact,
			StoredPath: fmt.Sprintf("%d/%s", id, localityArtifact),
		}); err != nil {
			t.Fatalf("record producer artifact: %v", err)
		}
	}
	return id, fmt.Sprintf("%s:%d", localityArtifact, id)
}

func recordFreshHostMetrics(t *testing.T, database *sql.DB, hosts ...string) {
	t.Helper()
	now := time.Now().Unix()
	for _, host := range hosts {
		if _, err := database.Exec(`INSERT INTO host_contention_obs (host, gpu_pct, cpu_pct, queue_depth, gpu_jobs_queued, observed_at)
			VALUES (?, ?, ?, ?, ?, ?)`, host, 5, 10, 0, 0, now); err != nil {
			t.Fatalf("insert contention obs for %s: %v", host, err)
		}
	}
}

func runLocalityConsumer(t *testing.T, inputs []string, args ...string) (string, string, error) {
	t.Helper()
	cmd := newRunTestCommand()
	for _, input := range inputs {
		if err := cmd.Flags().Set("input", input); err != nil {
			t.Fatalf("set --input %q: %v", input, err)
		}
	}
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	err := runRun(cmd, args)
	return stdout.String(), stderr.String(), err
}

func openLocalityDB(t *testing.T) *sql.DB {
	t.Helper()
	readDB, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { readDB.Close() })
	return readDB
}

// admittedJobsAfter returns every job recorded after the last fixture job.
func admittedJobsAfter(t *testing.T, readDB *sql.DB, lastFixtureID int64) []*db.Job {
	t.Helper()
	rows, err := readDB.Query(`SELECT id FROM jobs WHERE id > ? ORDER BY id`, lastFixtureID)
	if err != nil {
		t.Fatalf("list admitted jobs: %v", err)
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			t.Fatalf("scan admitted job: %v", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	jobs := make([]*db.Job, 0, len(ids))
	for _, id := range ids {
		job, err := db.GetJobByID(readDB, id)
		if err != nil || job == nil {
			t.Fatalf("read admitted job %d: job=%v err=%v", id, job, err)
		}
		jobs = append(jobs, job)
	}
	return jobs
}

func requireSingleAdmitted(t *testing.T, readDB *sql.DB, lastFixtureID int64) *db.Job {
	t.Helper()
	admitted := admittedJobsAfter(t, readDB, lastFixtureID)
	if len(admitted) != 1 {
		t.Fatalf("admitted %d consumer jobs, want exactly one: %+v", len(admitted), admitted)
	}
	return admitted[0]
}

func requireNoneAdmitted(t *testing.T, lastFixtureID int64) {
	t.Helper()
	if admitted := admittedJobsAfter(t, openLocalityDB(t), lastFixtureID); len(admitted) != 0 {
		t.Fatalf("refused submission admitted %d jobs: %+v", len(admitted), admitted)
	}
}

func requireTags(t *testing.T, job *db.Job, want ...string) {
	t.Helper()
	for _, tag := range want {
		if !slices.Contains(job.Tags, db.CanonicalizeTag(tag)) {
			t.Fatalf("tags = %v, missing %q", job.Tags, tag)
		}
	}
}

// The wb300 shape: no host or rental tag, A100 + CUDA floor, needs from a
// producer whose outputs live on an Apple-only host.
func TestRunAutoConsumerDoesNotTargetIncompatibleArtifactHost(t *testing.T) {
	database := setupArtifactLocalityRun(t)
	producerID, need := recordLocalityProducer(t, database, localityStudioHost, true)
	recordFreshHostMetrics(t, database, localityStudioHost)
	database.Close()

	runGPU = "a100>=80GB"
	runCUDADriverMin = "12.4"
	tags := []string{"benchmark", "pilot", "EXP-570", "open-objective"}
	runTags = append([]string(nil), tags...)
	runNeeds = []string{need}
	inputs := []string{"hf:openai-community/gpt2-xl", "hf:Qwen/Qwen2.5-7B"}
	stdout, stderr, err := runLocalityConsumer(t, inputs, localityCommand)
	if err != nil {
		t.Fatalf("automatic consumer was refused against its artifact storage host: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
	}

	readDB := openLocalityDB(t)
	job := requireSingleAdmitted(t, readDB, producerID)
	if job.Host != "" || job.LaunchID != nil || job.TargetKind() != db.JobTargetUnplaced || !job.IsUnplacedAwaitingPlacement() {
		t.Fatalf("automatic consumer received a forced target: host=%q launch=%v status=%s", job.Host, job.LaunchID, job.Status)
	}
	if !strings.Contains(stderr, localityStudioHost+" is not eligible") {
		t.Fatalf("stderr does not explain why producer locality was not used:\n%s", stderr)
	}

	// Submission intent is recorded as given: nothing relaxed, nothing added.
	if job.Command != localityCommand {
		t.Fatalf("command = %q", job.Command)
	}
	if !slices.Equal(job.Needs, []string{need}) {
		t.Fatalf("needs = %v, want [%s]", job.Needs, need)
	}
	if !slices.Equal(job.Inputs, inputs) {
		t.Fatalf("inputs = %v, want %v", job.Inputs, inputs)
	}
	if job.GPUClass != "a100" || job.GPUMemGB == nil || *job.GPUMemGB != 80 {
		t.Fatalf("GPU request = class %q mem %v, want a100 with 80GB", job.GPUClass, job.GPUMemGB)
	}
	wantFloor, err := placement.ParseCUDADriverFloor(runCUDADriverMin)
	if err != nil {
		t.Fatal(err)
	}
	if job.CLIResourceOverrides == nil || job.CLIResourceOverrides.MinCUDAVersion != wantFloor {
		t.Fatalf("CUDA floor override = %+v, want %s", job.CLIResourceOverrides, wantFloor)
	}
	requireTags(t, job, tags...)
	if db.HasRentalTag(job.Tags) || db.HasInventoryTag(job.Tags) {
		t.Fatalf("placement intent changed: tags = %v", job.Tags)
	}
	if provider, ok := db.RequestedProvider(job.Tags); ok {
		t.Fatalf("provider %q added to an automatic submission", provider)
	}

	// The storage host really is incompatible with the recorded job, so this is
	// the case that used to be pinned there and refused by the host gate.
	studio := inventory.FindHost(localityStudioHost)
	if studio == nil {
		t.Fatal("fixture studio host missing")
	}
	constraints := placement.ConstraintsFromJob(job)
	if verdict := placement.CheckHostConstraints(*studio, constraints); verdict.Eligible {
		t.Fatal("fixture producer host is eligible; test does not exercise an incompatible storage host")
	}

	// Local-only evidence is not promoted to portable readiness: no publication
	// state was minted, and rental launch still refuses to stage the need.
	producer, err := db.GetJobByID(readDB, producerID)
	if err != nil || producer == nil {
		t.Fatalf("read producer: %v", err)
	}
	if producer.LatestRunID != nil {
		state, err := db.GetAttemptPublicationState(readDB, *producer.LatestRunID)
		if err != nil {
			t.Fatalf("read producer publication: %v", err)
		}
		if state != nil && state.Sequence > 0 {
			t.Fatalf("submission minted publication evidence for a local-only artifact: %+v", state)
		}
	}
	if _, err := campaign.ClassifyNeedsForLaunch(context.Background(), readDB, nil, job); err == nil {
		t.Fatal("rental launch resolved a need without portable publication evidence")
	}
}
func TestRunAutoConsumerRejectsPolicyExcludedArtifactHost(t *testing.T) {
	for _, policy := range []string{"cordoned", "opt-in-only"} {
		t.Run(policy, func(t *testing.T) {
			database := setupArtifactLocalityRun(t)
			producerID, need := recordLocalityProducer(t, database, localityGPUHost, true)
			recordFreshHostMetrics(t, database, localityStudioHost, localityGPUHost)
			if policy == "cordoned" {
				if err := db.SetInventoryExecutionTargetCordoned(database, localityGPUHost, true, "maintenance"); err != nil {
					t.Fatal(err)
				}
			} else {
				configPath := filepath.Join(t.TempDir(), "config.toml")
				body := "[hosts.a100-fixture]\nopt_in_only = true\n"
				if err := os.WriteFile(configPath, []byte(body), 0o600); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(config.SetConfigPathsForTesting(configPath, ""))
			}
			database.Close()
			runGPU = ""
			runNeeds = []string{need}
			stdout, stderr, err := runLocalityConsumer(t, nil, localityCommand)
			if err != nil {
				t.Fatalf("automatic submission: %v\n%s\n%s", err, stdout, stderr)
			}
			consumer := requireSingleAdmitted(t, openLocalityDB(t), producerID)
			if consumer.Host == localityGPUHost {
				t.Fatalf("automatic consumer targeted policy-excluded producer host %q", consumer.Host)
			}
			if !slices.Equal(consumer.Needs, []string{need}) {
				t.Fatalf("consumer needs = %v, want %s", consumer.Needs, need)
			}
		})
	}
}

func TestRunAutoConsumerReusesEligibleArtifactHost(t *testing.T) {
	for _, tc := range []struct {
		name         string
		producerHost string
		gpu          string
	}{
		{name: "gpu consumer on compatible GPU producer host", producerHost: localityGPUHost, gpu: "a100>=80GB"},
		{name: "cpu consumer on apple producer host", producerHost: localityStudioHost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupArtifactLocalityRun(t)
			producerID, need := recordLocalityProducer(t, database, tc.producerHost, true)
			recordFreshHostMetrics(t, database, tc.producerHost)
			database.Close()

			runGPU = tc.gpu
			if tc.gpu != "" {
				runCUDADriverMin = "12.4"
			}
			runNeeds = []string{need}
			stdout, stderr, err := runLocalityConsumer(t, nil, localityCommand)
			if err != nil {
				t.Fatalf("runRun: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
			}
			job := requireSingleAdmitted(t, openLocalityDB(t), producerID)
			if job.Host != tc.producerHost {
				t.Fatalf("host = %q, want eligible producer host %q reused", job.Host, tc.producerHost)
			}
			if strings.Contains(stderr, "not preferred") {
				t.Fatalf("eligible producer host was reported as not preferred:\n%s", stderr)
			}
			if db.HasRentalTag(job.Tags) || !slices.Equal(job.Needs, []string{need}) {
				t.Fatalf("intent changed: tags=%v needs=%v", job.Tags, job.Needs)
			}
		})
	}
}

func TestRunExplicitHostKeepsArtifactAndResourceRejection(t *testing.T) {
	for _, tc := range []struct {
		name         string
		flagHost     string
		args         []string
		producerHost string
		wantErr      string
	}{
		{
			name: "explicit incompatible host", flagHost: localityStudioHost,
			args: []string{localityCommand}, producerHost: localityStudioHost, wantErr: "gate",
		},
		{
			name: "positional incompatible host", args: []string{localityStudioHost, localityCommand},
			producerHost: localityStudioHost, wantErr: "gate",
		},
		{
			name: "explicit host away from producer storage", flagHost: localityGPUHost,
			args: []string{localityCommand}, producerHost: localityStudioHost,
			wantErr: "is on host " + localityStudioHost + ", but target host is " + localityGPUHost,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupArtifactLocalityRun(t)
			producerID, need := recordLocalityProducer(t, database, tc.producerHost, true)
			database.Close()

			runHost = tc.flagHost
			runGPU = "a100>=80GB"
			runNeeds = []string{need}
			_, stderr, err := runLocalityConsumer(t, nil, tc.args...)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("runRun error = %v, want %q\nstderr:\n%s", err, tc.wantErr, stderr)
			}
			requireNoneAdmitted(t, producerID)
		})
	}
}

func TestRunInventoryConsumerUsesSharedEligibilityNotStorageHost(t *testing.T) {
	for _, tc := range []struct {
		name     string
		metrics  bool
		wantHost string
	}{
		{name: "fresh metrics place on the eligible inventory host", metrics: true, wantHost: localityGPUHost},
		{name: "stale metrics leave the inventory job unplaced"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupArtifactLocalityRun(t)
			producerID, need := recordLocalityProducer(t, database, localityStudioHost, true)
			if tc.metrics {
				recordFreshHostMetrics(t, database, localityStudioHost, localityGPUHost)
			}
			database.Close()

			runGPU = "a100>=80GB"
			runCUDADriverMin = "12.4"
			runTags = []string{db.TagInventory}
			runNeeds = []string{need}
			stdout, stderr, err := runLocalityConsumer(t, nil, localityCommand)
			if err != nil {
				t.Fatalf("runRun: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
			}
			job := requireSingleAdmitted(t, openLocalityDB(t), producerID)
			if job.Host != tc.wantHost {
				t.Fatalf("host = %q, want %q", job.Host, tc.wantHost)
			}
			if !db.HasInventoryTag(job.Tags) || db.HasRentalTag(job.Tags) {
				t.Fatalf("inventory-only intent changed: tags = %v", job.Tags)
			}
			if _, ok := db.RequestedProvider(job.Tags); ok {
				t.Fatalf("provider added to inventory-only job: tags = %v", job.Tags)
			}
		})
	}
}

func TestRunRentalAndProviderIntentOutrankEligibleArtifactHost(t *testing.T) {
	providerTag, err := db.ProviderTag("vastai")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		tags []string
	}{
		{name: "rental", tags: []string{db.TagRental}},
		{name: "provider", tags: []string{providerTag}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupArtifactLocalityRun(t)
			// The producer host is eligible: rental/provider intent alone keeps
			// the consumer off it.
			producerID, need := recordLocalityProducer(t, database, localityGPUHost, true)
			recordFreshHostMetrics(t, database, localityStudioHost, localityGPUHost)
			database.Close()

			runGPU = "a100>=80GB"
			runTags = append([]string(nil), tc.tags...)
			runNeeds = []string{need}
			stdout, stderr, err := runLocalityConsumer(t, nil, localityCommand)
			if err != nil {
				t.Fatalf("runRun: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
			}
			job := requireSingleAdmitted(t, openLocalityDB(t), producerID)
			if job.Host != "" || job.TargetKind() != db.JobTargetUnplaced {
				t.Fatalf("%s consumer pinned to inventory producer host %q", tc.name, job.Host)
			}
			requireTags(t, job, tc.tags...)
			if db.HasInventoryTag(job.Tags) {
				t.Fatalf("inventory tag added: %v", job.Tags)
			}
		})
	}
}

func TestRunDistinctArtifactHostsDoNotForceAutoConsumer(t *testing.T) {
	setup := func(t *testing.T) (int64, []string) {
		database := setupArtifactLocalityRun(t)
		_, studioNeed := recordLocalityProducer(t, database, localityStudioHost, true)
		lastID, gpuNeed := recordLocalityProducer(t, database, localityGPUHost, true)
		if err := db.UpsertNamedAsset(database, db.NamedAsset{
			Name:        localityAssetName,
			ContentHash: strings.Repeat("ab", 32),
			SizeBytes:   64,
			TargetPath:  "data/pilot-prompts.json",
		}); err != nil {
			t.Fatalf("publish named asset fixture: %v", err)
		}
		database.Close()
		return lastID, []string{studioNeed, gpuNeed, "asset:" + localityAssetName}
	}

	t.Run("automatic", func(t *testing.T) {
		lastID, needs := setup(t)
		runGPU = "a100>=80GB"
		runNeeds = append([]string(nil), needs...)
		stdout, stderr, err := runLocalityConsumer(t, nil, localityCommand)
		if err != nil {
			t.Fatalf("automatic multi-producer consumer refused: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
		}
		job := requireSingleAdmitted(t, openLocalityDB(t), lastID)
		if job.Host != "" {
			t.Fatalf("host = %q, want no storage host forced for multi-host needs", job.Host)
		}
		if !slices.Equal(job.Needs, needs) {
			t.Fatalf("needs = %v, want %v", job.Needs, needs)
		}
		if !strings.Contains(stderr, "several hosts") {
			t.Fatalf("stderr does not explain multi-host locality:\n%s", stderr)
		}
	})

	t.Run("explicit host", func(t *testing.T) {
		lastID, needs := setup(t)
		runHost = localityGPUHost
		runGPU = "a100>=80GB"
		runNeeds = append([]string(nil), needs...)
		_, _, err := runLocalityConsumer(t, nil, localityCommand)
		if err == nil || !strings.Contains(err.Error(), "is on host "+localityStudioHost) {
			t.Fatalf("runRun error = %v, want explicit-host producer mismatch", err)
		}
		requireNoneAdmitted(t, lastID)
	})
}

func TestRunArtifactNeedsNeverBecomeRunnableByInference(t *testing.T) {
	t.Run("unready producer", func(t *testing.T) {
		database := setupArtifactLocalityRun(t)
		producerID, need := recordLocalityProducer(t, database, localityStudioHost, false)
		database.Close()

		runGPU = "a100>=80GB"
		runNeeds = []string{need}
		stdout, stderr, err := runLocalityConsumer(t, nil, localityCommand)
		if err != nil {
			t.Fatalf("runRun: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
		}
		readDB := openLocalityDB(t)
		job := requireSingleAdmitted(t, readDB, producerID)
		if job.Host != "" {
			t.Fatalf("host = %q, want unplaced", job.Host)
		}
		if err := campaign.ValidateJobNeedsReadyForCloud(context.Background(), readDB, job); err == nil {
			t.Fatal("cloud readiness accepted a need whose producer has not completed")
		}
		if _, err := campaign.ClassifyNeedsForLaunch(context.Background(), readDB, nil, job); err == nil || !strings.Contains(err.Error(), "has not completed") {
			t.Fatalf("rental launch classification = %v, want producer-not-completed refusal", err)
		}
	})

	t.Run("missing producer", func(t *testing.T) {
		database := setupArtifactLocalityRun(t)
		producerID, _ := recordLocalityProducer(t, database, localityStudioHost, true)
		database.Close()

		runGPU = "a100>=80GB"
		runNeeds = []string{fmt.Sprintf("%s:%d", localityArtifact, producerID+1000)}
		_, _, err := runLocalityConsumer(t, nil, localityCommand)
		if err == nil || !strings.Contains(err.Error(), "not found") {
			t.Fatalf("runRun error = %v, want missing producer refusal", err)
		}
		requireNoneAdmitted(t, producerID)
	})

	t.Run("tombstoned selected publisher", func(t *testing.T) {
		database := setupArtifactLocalityRun(t)
		_, need := recordLocalityProducer(t, database, localityStudioHost, true)
		replacementID, err := db.RecordQueued(database, localityGPUHost, "/tmp/exp570", "python build_workload.py", "replacement")
		if err != nil {
			t.Fatal(err)
		}
		if err := db.SetJobProduces(database, replacementID, []string{need}); err != nil {
			t.Fatal(err)
		}
		if err := db.TombstoneJob(database, replacementID); err != nil {
			t.Fatal(err)
		}
		database.Close()

		runGPU = "a100>=80GB"
		runNeeds = []string{need}
		_, _, err = runLocalityConsumer(t, nil, localityCommand)
		if err == nil || !strings.Contains(err.Error(), "tombstoned") {
			t.Fatalf("runRun error = %v, want tombstoned publisher refusal", err)
		}
		requireNoneAdmitted(t, replacementID)
	})
}

func recordPublishedLocalityNeed(t *testing.T, database *sql.DB, host string) (int64, string) {
	t.Helper()
	producerID, spec := recordLocalityProducer(t, database, host, true)
	producer, err := db.GetJobByID(database, producerID)
	if err != nil || producer == nil || producer.LatestRunID == nil {
		t.Fatalf("read producer attempt: job=%+v err=%v", producer, err)
	}
	runID := *producer.LatestRunID
	key := r2keys.JobAttemptOutputsPrefix(producerID, runID) + localityArtifact
	now := time.Now().Unix()
	if _, err := db.UpsertAttemptPublicationState(database, &db.AttemptPublicationState{
		AttemptID: runID, JobID: producerID, Sequence: 1, ObservedAt: now,
		ExecutionState: db.PublicationExecutionComplete, ExecutionCompletedAt: &now,
		RequiredArtifactsState: db.PublicationStateReady, RequiredArtifactsReadyAt: &now,
		DrainState: db.PublicationStateReady, DrainCompletedAt: &now,
		Artifacts: []db.AttemptPublicationArtifact{{
			Name: "workload", Path: localityArtifact, State: db.PublicationStateReady,
			ReadyAt: &now, PayloadKey: key,
		}},
	}); err != nil {
		t.Fatalf("record producer publication: %v", err)
	}
	return producerID, spec
}

func needStagingR2Client(t *testing.T, bytes int64) *r2.Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		if req.URL.Query().Get("list-type") != "2" {
			t.Errorf("unexpected R2 request: %s", req.URL)
			http.NotFound(w, req)
			return
		}
		prefix := req.URL.Query().Get("prefix")
		fmt.Fprintf(w, "<ListBucketResult><Contents><Key>%s</Key><Size>%d</Size></Contents></ListBucketResult>", prefix, bytes)
	}))
	t.Cleanup(server.Close)
	client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "fixture", AccessKeyID: "test", SecretAccessKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func recordNeedStagingBandwidth(t *testing.T, database *sql.DB, host string, bytes int64, duration time.Duration) {
	t.Helper()
	for i := range 2 {
		if err := transferbw.RecordAttemptObservation(
			database, transferbw.R2Endpoint(), transferbw.OnPremEndpoint(host),
			bytes, duration, fmt.Sprintf("placement-fixture-%s-%d", host, i),
		); err != nil {
			t.Fatalf("record %s bandwidth: %v", host, err)
		}
	}
}

func TestRunAutoPlacementUsesNeedStagingGate(t *testing.T) {
	database := setupArtifactLocalityRun(t)
	slowHost, fastHost := "slow-a100-fixture", "fast-a100-fixture"
	t.Cleanup(inventory.SetHosts([]inventory.HostSpec{
		{Name: slowHost, OS: "linux", Arch: "amd64", CPUCores: 64, Memory: "512GB", NVIDIADriverVersion: "570.86.15", CUDAVersion: "12.8", GPUs: []inventory.GPUSpec{{Name: "NVIDIA A100 80GB", Class: "a100", Memory: "80GB", Indices: []int{0}}}},
		{Name: fastHost, OS: "linux", Arch: "amd64", CPUCores: 64, Memory: "512GB", NVIDIADriverVersion: "570.86.15", CUDAVersion: "12.8", GPUs: []inventory.GPUSpec{{Name: "NVIDIA A100 80GB", Class: "a100", Memory: "80GB", Indices: []int{0}}}},
	}))
	_, slowNeed := recordPublishedLocalityNeed(t, database, slowHost)
	lastID, fastNeed := recordPublishedLocalityNeed(t, database, fastHost)
	recordFreshHostMetrics(t, database, slowHost, fastHost)
	recordNeedStagingBandwidth(t, database, slowHost, 10_000, time.Second)
	recordNeedStagingBandwidth(t, database, fastHost, 100_000_000, time.Second)
	database.Close()

	oldBuilder := buildRunPlacementR2Client
	t.Cleanup(func() { buildRunPlacementR2Client = oldBuilder })
	buildRunPlacementR2Client = func(*config.Config) (*r2.Client, error) {
		return needStagingR2Client(t, 440_000_000), nil
	}
	runGPU = "a100>=80GB"
	runNeeds = []string{slowNeed, fastNeed}
	if stdout, stderr, err := runLocalityConsumer(t, nil, localityCommand); err != nil {
		t.Fatalf("automatic consumer submission failed: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
	}
	job := requireSingleAdmitted(t, openLocalityDB(t), lastID)
	if job.Host != fastHost {
		t.Fatalf("selected host = %q, want fast host %q (slow host %q must be gated)", job.Host, fastHost, slowHost)
	}
}

func TestRunDependencyAutoPlacementUsesNeedStagingGate(t *testing.T) {
	database := setupArtifactLocalityRun(t)
	slowHost, fastHost := "slow-after-fixture", "fast-after-fixture"
	t.Cleanup(inventory.SetHosts([]inventory.HostSpec{
		{Name: slowHost, OS: "linux", Arch: "amd64", CPUCores: 64, Memory: "512GB", NVIDIADriverVersion: "570.86.15", CUDAVersion: "12.8", GPUs: []inventory.GPUSpec{{Name: "NVIDIA A100 80GB", Class: "a100", Memory: "80GB", Indices: []int{0}}}},
		{Name: fastHost, OS: "linux", Arch: "amd64", CPUCores: 64, Memory: "512GB", NVIDIADriverVersion: "570.86.15", CUDAVersion: "12.8", GPUs: []inventory.GPUSpec{{Name: "NVIDIA A100 80GB", Class: "a100", Memory: "80GB", Indices: []int{0}}}},
	}))
	_, slowNeed := recordPublishedLocalityNeed(t, database, slowHost)
	_, fastNeed := recordPublishedLocalityNeed(t, database, fastHost)
	dependencyID, err := db.RecordQueued(database, "", "/tmp/dependency", "true", "dependency")
	if err != nil {
		t.Fatal(err)
	}
	recordFreshHostMetrics(t, database, slowHost, fastHost)
	recordNeedStagingBandwidth(t, database, slowHost, 10_000, time.Second)
	recordNeedStagingBandwidth(t, database, fastHost, 100_000_000, time.Second)
	database.Close()

	oldBuilder, oldSourceBuilder := buildRunPlacementR2Client, buildRunDependencyOnPremSource
	t.Cleanup(func() {
		buildRunPlacementR2Client, buildRunDependencyOnPremSource = oldBuilder, oldSourceBuilder
	})
	buildRunPlacementR2Client = func(*config.Config) (*r2.Client, error) {
		return needStagingR2Client(t, 440_000_000), nil
	}
	buildRunDependencyOnPremSource = func(client *r2.Client) placement.CandidateSource {
		return &placement.OnPremSource{
			R2Client: client,
			Metrics:  map[string]*placement.HostMetrics{slowHost: {}, fastHost: {}},
		}
	}
	runGPU = "a100>=80GB"
	runNeeds = []string{slowNeed, fastNeed}
	runAfterRaw = []string{fmt.Sprint(dependencyID)}
	if stdout, stderr, err := runLocalityConsumer(t, nil, localityCommand); err != nil {
		t.Fatalf("dependency consumer submission failed: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
	}
	job := requireSingleAdmitted(t, openLocalityDB(t), dependencyID)
	if job.Host != fastHost {
		t.Fatalf("selected host = %q, want fast host %q (slow host %q must be gated)", job.Host, fastHost, slowHost)
	}
}

func TestRunDryRunExplicitHostBuildsNeedSizeClient(t *testing.T) {
	t.Cleanup(ssh.SetRunner(func(_, _ string) (string, string, error) { return "", "", nil }))
	database := setupArtifactLocalityRun(t)
	_, need := recordPublishedLocalityNeed(t, database, localityGPUHost)
	database.Close()
	oldBuilder := buildRunPlacementR2Client
	called := false
	t.Cleanup(func() { buildRunPlacementR2Client = oldBuilder })
	buildRunPlacementR2Client = func(*config.Config) (*r2.Client, error) {
		called = true
		return needStagingR2Client(t, 440_000_000), nil
	}
	runHost = localityGPUHost
	runGPU = "a100>=80GB"
	runNeeds = []string{need}
	runDryRun = true
	if stdout, stderr, err := runLocalityConsumer(t, nil, localityCommand); err != nil {
		t.Fatalf("explicit-host dry-run failed: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
	}
	if !called {
		t.Fatal("explicit-host dry-run did not build the need-size R2 client")
	}
}

func TestRunFromInheritedPayloadDoesNotPreferUnobservedProducerHost(t *testing.T) {
	database := setupArtifactLocalityRun(t)
	_, need := recordLocalityProducer(t, database, localityStudioHost, true)
	donorID, err := db.RecordQueued(database, localityGPUHost, "/tmp/donor", "python donor.py", "payload donor")
	if err != nil {
		t.Fatal(err)
	}
	content := []byte("inherited payload")
	digest := fmt.Sprintf("%x", sha256.Sum256(content))
	payload := db.JobPayload{
		JobID: donorID, Name: "config", StoredPath: "payloads/" + digest,
		SizeBytes: int64(len(content)), SHA256: digest, R2Key: "payloads/" + digest,
	}
	if err := db.InsertJobPayload(database, payload); err != nil {
		t.Fatal(err)
	}
	recordFreshHostMetrics(t, database, localityStudioHost, localityGPUHost)
	database.Close()

	usePayloadStore(t, &memoryPayloadStore{objects: map[string][]byte{payload.R2Key: content}})
	runFromRaw = fmt.Sprintf("%d", donorID)
	runNeeds = []string{need}
	runTags = []string{db.TagInventory}
	stdout, stderr, err := runLocalityConsumer(t, nil, localityCommand)
	if err != nil {
		t.Fatalf("runRun: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
	}
	requireSingleAdmitted(t, openLocalityDB(t), donorID)
	if !strings.Contains(stderr, "this host cannot dispatch until it publishes again") {
		t.Fatalf("inherited payload did not prevent locality binding:\n%s", stderr)
	}
	if strings.Contains(stderr, "dispatch is held") {
		t.Fatalf("locality note incorrectly says dispatch is held:\n%s", stderr)
	}
}

func TestRunArtifactLocalityRequiresRecentHostObservation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		stale bool
	}{
		{name: "missing observation"},
		{name: "stale observation", stale: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupArtifactLocalityRun(t)
			producerID, need := recordLocalityProducer(t, database, localityStudioHost, true)
			recordFreshHostMetrics(t, database, localityGPUHost)
			if tc.stale {
				if _, err := database.Exec(`INSERT INTO host_contention_obs (host, gpu_pct, cpu_pct, queue_depth, gpu_jobs_queued, observed_at) VALUES (?, 5, 10, 0, 0, ?)`, localityStudioHost, time.Now().Add(-db.HostInfoStaleThreshold-time.Minute).Unix()); err != nil {
					t.Fatal(err)
				}
			}
			database.Close()
			runGPU = ""
			runTags = []string{db.TagInventory}
			runNeeds = []string{need}
			stdout, stderr, err := runLocalityConsumer(t, nil, localityCommand)
			if err != nil {
				t.Fatalf("runRun: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
			}
			job := requireSingleAdmitted(t, openLocalityDB(t), producerID)
			if job.Host == localityStudioHost {
				t.Fatalf("stale/missing producer observation bound job to producer host")
			}
			if !strings.Contains(stderr, "availability unknown, not preferred") {
				t.Fatalf("missing explanatory locality note:\n%s", stderr)
			}
		})
	}
}

func TestArtifactLocalityRequiresDispatchRunnerObservation(t *testing.T) {
	database := setupArtifactLocalityRun(t)
	recordFreshHostMetrics(t, database, localityGPUHost)
	locality := artifactLocality{Hosts: []string{localityGPUHost}}
	constraints := placement.Constraints{}
	if host, reason, err := artifactLocalityTarget(t.Context(), database, locality, constraints, nil, true); err != nil || host != "" || !strings.Contains(reason, "this host cannot dispatch") {
		t.Fatalf("locality without runner state = (%q, %q, %v), want no preference for unknown runner", host, reason, err)
	}
	if err := db.RecordHostAgentRuntime(database, localityGPUHost, "agent", 1, time.Now().Add(-hostAgentRuntimeFreshness-time.Minute)); err != nil {
		t.Fatal(err)
	}
	if host, reason, err := artifactLocalityTarget(t.Context(), database, locality, constraints, nil, true); err != nil || host != "" || !strings.Contains(reason, "this host cannot dispatch") {
		t.Fatalf("locality with stale runner state = (%q, %q, %v), want no preference", host, reason, err)
	}
	if err := db.RecordHostAgentRuntime(database, localityGPUHost, "agent", 1, time.Now()); err != nil {
		t.Fatal(err)
	}
	if host, reason, err := artifactLocalityTarget(t.Context(), database, locality, constraints, nil, true); err != nil || host != localityGPUHost || reason != "" {
		t.Fatalf("locality with fresh runner state = (%q, %q, %v), want producer preference", host, reason, err)
	}
}
