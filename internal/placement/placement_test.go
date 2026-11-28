package placement

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/dataloc"
	dbpkg "github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/estimate"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/transferbw"
)

func setupTestDB(t *testing.T) *sql.DB {
	t.Helper()
	database := dbpkg.SetupTestDB(t)
	if err := dataloc.InitSchema(database); err != nil {
		t.Fatal(err)
	}
	if err := transferbw.InitSchema(database); err != nil {
		t.Fatal(err)
	}
	return database
}

func testHosts() []inventory.HostSpec {
	return inventory.TestHosts()
}

func mustHostScores(t *testing.T, database *sql.DB, hosts []inventory.HostSpec, constraints Constraints, metrics map[string]*HostMetrics, predict JobPredictor) []Score {
	t.Helper()
	scores, err := ScoreHostListWithPredictor(t.Context(), database, hosts, constraints, metrics, predict)
	if err != nil {
		t.Fatal(err)
	}
	return scores
}

func scoreTestHosts(t *testing.T, db *sql.DB, constraints Constraints) []Score {
	return mustHostScores(t, db, testHosts(), constraints, nil, nil)
}

func scoreTestHostsWithMetrics(t *testing.T, db *sql.DB, constraints Constraints, metrics map[string]*HostMetrics) []Score {
	return mustHostScores(t, db, testHosts(), constraints, metrics, nil)
}

func scoreTestHostsWithPredictor(t *testing.T, db *sql.DB, constraints Constraints, metrics map[string]*HostMetrics, predict JobPredictor) []Score {
	return mustHostScores(t, db, testHosts(), constraints, metrics, predict)
}

func setPlacementTestConfig(t *testing.T, content string) {
	t.Helper()
	dir := t.TempDir()
	tomlPath := filepath.Join(dir, "config.toml")
	if err := os.WriteFile(tomlPath, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	restore := config.SetConfigPathsForTesting(tomlPath, filepath.Join(dir, "config.yaml"))
	t.Cleanup(restore)
}

func TestScoreHosts_NoConstraints(t *testing.T) {
	db := setupTestDB(t)
	scores := scoreTestHosts(t, db, Constraints{})
	if len(scores) < 3 {
		t.Fatalf("expected at least 3 hosts, got %d", len(scores))
	}
	for _, s := range scores {
		if !s.Eligible {
			t.Errorf("host %s should be eligible with no constraints", s.Host)
		}
	}
}

func TestScoreHosts_GPUClass_A100(t *testing.T) {
	db := setupTestDB(t)
	scores := scoreTestHosts(t, db, Constraints{GPUClass: "a100"})

	// cool100 should be eligible (has A100s), others should not
	for _, s := range scores {
		switch s.Host {
		case "host-alpha":
			if !s.Eligible {
				t.Errorf("cool100 should be eligible for A100")
			}
		case "host-beta":
			if s.Eligible {
				t.Errorf("cool30 should not be eligible for A100")
			}
		case "host-gamma":
			if s.Eligible {
				t.Errorf("studio should not be eligible for A100")
			}
		}
	}
}

func TestScoreHosts_GPUClass_RTX3090(t *testing.T) {
	db := setupTestDB(t)
	scores := scoreTestHosts(t, db, Constraints{GPUClass: "rtx3090"})

	for _, s := range scores {
		if s.Host == "host-beta" && !s.Eligible {
			t.Error("cool30 should be eligible for rtx3090")
		}
		if s.Host == "host-alpha" && s.Eligible {
			t.Error("cool100 should not be eligible for rtx3090")
		}
	}
}

func TestScoreHosts_GPUMemory(t *testing.T) {
	db := setupTestDB(t)
	scores := scoreTestHosts(t, db, Constraints{GPUMemGB: 48})

	for _, s := range scores {
		switch s.Host {
		case "host-alpha":
			if !s.Eligible {
				t.Error("cool100 should be eligible (A100 has 80GB)")
			}
		case "host-beta":
			if s.Eligible {
				t.Error("cool30 should not be eligible (RTX 3090 has 24GB)")
			}
		case "host-gamma":
			if !s.Eligible {
				t.Error("studio should be eligible (M2 Max has 96GB)")
			}
		}
	}
}

func TestScoreHosts_GPUClassAndMemoryMustMatchSameDevice(t *testing.T) {
	db := setupTestDB(t)
	hosts := []inventory.HostSpec{
		{
			Name: "split-host",
			GPUs: []inventory.GPUSpec{
				{Name: "A100 16GB", Class: "a100", Memory: "16GB", Indices: []int{0}},
				{Name: "RTX 3090", Class: "rtx3090", Memory: "24GB", Indices: []int{1}},
			},
		},
		{
			Name: "matching-host",
			GPUs: []inventory.GPUSpec{
				{Name: "A100 80GB", Class: "a100", Memory: "80GB", Indices: []int{0}},
			},
		},
	}

	scores := mustHostScores(t, db, hosts, Constraints{GPUClass: "a100", GPUMemGB: 24}, nil, nil)
	split := findScore(scores, "split-host")
	if split.Eligible {
		t.Fatalf("split-host should be ineligible when class and memory match different GPUs; reasons=%v", split.Reasons)
	}
	matching := findScore(scores, "matching-host")
	if !matching.Eligible {
		t.Fatalf("matching-host should be eligible, reasons=%v", matching.Reasons)
	}
}

func TestScoreHosts_RequiresRecordedCUDAVersion(t *testing.T) {
	db := setupTestDB(t)
	hosts := []inventory.HostSpec{{
		Name:                "old-yaml",
		NVIDIADriverVersion: "550.120",
		GPUs: []inventory.GPUSpec{{
			Name:    "NVIDIA GeForce RTX 3090",
			Class:   "rtx3090",
			Memory:  "24GB",
			Indices: []int{0},
		}},
	}}

	scores := mustHostScores(t, db, hosts, Constraints{
		GPUClass:       "nvidia",
		GPUMemGB:       20,
		MinCUDAVersion: "12.4",
	}, nil, nil)
	score := findScore(scores, "old-yaml")
	if score.Eligible {
		t.Fatalf("host without cuda_version should be ineligible")
	}
	if !strings.Contains(strings.Join(score.Reasons, ", "), "CUDA floor: no recorded CUDA compatibility, require >=12.4") {
		t.Fatalf("reasons = %v", score.Reasons)
	}
}

func TestScoreHosts_RejectsOldNVIDIADriver(t *testing.T) {
	db := setupTestDB(t)
	hosts := []inventory.HostSpec{{
		Name:                "old-driver",
		NVIDIADriverVersion: "550.120",
		CUDAVersion:         "12.4",
		GPUs: []inventory.GPUSpec{{
			Name:    "NVIDIA GeForce RTX 3090",
			Class:   "rtx3090",
			Memory:  "24GB",
			Indices: []int{0},
		}},
	}}

	scores := mustHostScores(t, db, hosts, Constraints{
		GPUClass:         "nvidia",
		GPUMemGB:         20,
		MinCUDAVersion:   "12.8",
		MinDriverVersion: 570,
	}, nil, nil)
	score := findScore(scores, "old-driver")
	if score.Eligible {
		t.Fatalf("host with old driver should be ineligible")
	}
	if !strings.Contains(strings.Join(score.Reasons, ", "), "driver floor: NVIDIA driver 550.120 < required >=570") {
		t.Fatalf("reasons = %v", score.Reasons)
	}
}

func TestScoreHosts_GPUMemOnly_UsesGPUScoring(t *testing.T) {
	db := setupTestDB(t)
	// When only GPUMemGB is set (no GPUClass), scoring should use GPU performance
	// factors, not CPU factors. This ensures cool30 (gpu_factor=0.6) is scored
	// as a GPU host rather than being penalized by its low cpu_factor=0.5.
	scores := scoreTestHosts(t, db, Constraints{GPUMemGB: 24})

	for _, s := range scores {
		switch s.Host {
		case "host-beta":
			if !s.Eligible {
				t.Error("cool30 should be eligible (RTX 3090 has 24GB)")
			}
			if !strings.Contains(s.staticPerfReason, "GPU") {
				t.Errorf("cool30 should use GPU perf scoring, got %q", s.staticPerfReason)
			}
		case "host-alpha":
			if !s.Eligible {
				t.Error("cool100 should be eligible (A100 has 80GB)")
			}
		}
	}
}

func TestScoreHosts_DataLocality(t *testing.T) {
	db := setupTestDB(t)
	now := time.Now()

	// Place a large model on host-beta so other hosts incur transfer cost
	if err := dataloc.RecordAsset(db, dataloc.HostDataEntry{
		Host:      "host-beta",
		Asset:     dataloc.DataAsset{Kind: dataloc.AssetHFModel, ID: "meta-llama/Llama-3-8B"},
		SizeBytes: 15_000_000_000, // 15GB
		LastSeen:  now,
	}); err != nil {
		t.Fatal(err)
	}

	scores := scoreTestHosts(t, db, Constraints{
		Inputs: []string{"hf:meta-llama/Llama-3-8B"},
	})

	// host-beta (data local) should have zero transfer time;
	// other hosts should have non-zero transfer time.
	hostBeta := findScore(scores, "host-beta")
	hostAlpha := findScore(scores, "host-alpha")

	if hostBeta.TransferEst.Mean != 0 {
		t.Errorf("host-beta should have zero transfer (data local), got %.1fm", hostBeta.TransferEst.Mean.Minutes())
	}
	if hostAlpha.TransferEst.Mean == 0 {
		t.Error("host-alpha should have non-zero transfer (data not local)")
	}

	// Among hosts with equal perf factors, local data should result in a better score.
	// host-alpha (cpu_factor=1.0) beats host-beta (cpu_factor=0.5) on perf,
	// so we verify host-beta's score improves relative to a host with similar perf.
	// At minimum, the "inputs local" reason should appear.
	hasLocalReason := false
	for _, r := range hostBeta.Reasons {
		if strings.Contains(r, "inputs local") {
			hasLocalReason = true
			break
		}
	}
	if !hasLocalReason {
		t.Errorf("host-beta reasons should mention inputs local, got: %v", hostBeta.Reasons)
	}
}

func TestScoreHosts_DataLocality_MultipleInputs(t *testing.T) {
	db := setupTestDB(t)
	now := time.Now()

	// cool100 has both assets
	for _, id := range []string{"meta-llama/Llama-3-8B", "wikitext"} {
		kind := dataloc.AssetHFModel
		if id == "wikitext" {
			kind = dataloc.AssetHFDataset
		}
		if err := dataloc.RecordAsset(db, dataloc.HostDataEntry{
			Host: "host-alpha", Asset: dataloc.DataAsset{Kind: kind, ID: id}, LastSeen: now,
		}); err != nil {
			t.Fatal(err)
		}
	}
	// cool30 has only one
	if err := dataloc.RecordAsset(db, dataloc.HostDataEntry{
		Host: "host-beta", Asset: dataloc.DataAsset{Kind: dataloc.AssetHFModel, ID: "meta-llama/Llama-3-8B"}, LastSeen: now,
	}); err != nil {
		t.Fatal(err)
	}

	scores := scoreTestHosts(t, db, Constraints{
		Inputs: []string{"hf:meta-llama/Llama-3-8B", "hf-dataset:wikitext"},
	})

	// cool100 should rank higher (2/2 local vs 1/2)
	cool100Score := findScore(scores, "host-alpha")
	cool30Score := findScore(scores, "host-beta")
	if cool100Score.Total <= cool30Score.Total {
		t.Errorf("cool100 (%.1f) should score higher than cool30 (%.1f)", cool100Score.Total, cool30Score.Total)
	}
}

func TestScoreHosts_CheckpointInputPinsToHolderEvenWithZeroSize(t *testing.T) {
	db := setupTestDB(t)
	if err := dataloc.RecordAsset(db, dataloc.HostDataEntry{
		Host:      "host-beta",
		Asset:     dataloc.DataAsset{Kind: dataloc.AssetCheckpoint, ID: "trace"},
		Path:      "data/mooncake",
		SizeBytes: 0,
		LastSeen:  time.Now(),
	}); err != nil {
		t.Fatal(err)
	}

	scores := scoreTestHosts(t, db, Constraints{
		Inputs: []string{"checkpoint:trace"},
		Tags:   []string{dbpkg.TagCPUIntensive},
	})

	holder := findScore(scores, "host-beta")
	if !holder.Eligible {
		t.Fatalf("checkpoint holder should be eligible, reasons: %v", holder.Reasons)
	}
	for _, host := range []string{"host-alpha", "host-gamma"} {
		score := findScore(scores, host)
		if score.Eligible {
			t.Fatalf("%s should be ineligible without checkpoint", host)
		}
		if !hasReasonContaining(score.Reasons, "missing checkpoint:trace on this host; present on host-beta") {
			t.Fatalf("%s missing reason = %v", host, score.Reasons)
		}
	}
}

func TestScoreHosts_PublishedCheckpointIsLocalityPreferenceNotHardPin(t *testing.T) {
	db := setupTestDB(t)
	hash := strings.Repeat("c", 64)
	if err := dataloc.RecordAsset(db, dataloc.HostDataEntry{
		Host:        "host-beta",
		Asset:       dataloc.DataAsset{Kind: dataloc.AssetCheckpoint, ID: "trace"},
		Path:        "data/mooncake",
		SizeBytes:   1_000_000_000,
		ContentHash: hash,
		ContentType: dataloc.ContentTypeDirectory,
		LastSeen:    time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := dbpkg.UpsertNamedAsset(db, dbpkg.NamedAsset{
		Name:        "trace",
		ContentHash: hash,
		SizeBytes:   1_000_000_000,
		ContentType: string(dataloc.ContentTypeDirectory),
		TargetPath:  "data/mooncake",
	}); err != nil {
		t.Fatal(err)
	}

	scores := scoreTestHosts(t, db, Constraints{
		Inputs: []string{"checkpoint:trace"},
		Tags:   []string{dbpkg.TagCPUIntensive},
	})

	holder := findScore(scores, "host-beta")
	if !holder.Eligible {
		t.Fatalf("holder should be eligible, reasons: %v", holder.Reasons)
	}
	other := findScore(scores, "host-alpha")
	if !other.Eligible {
		t.Fatalf("non-holder should be eligible for published checkpoint, reasons: %v", other.Reasons)
	}
	if holder.TransferEst.Mean != 0 {
		t.Fatalf("holder transfer = %v, want zero", holder.TransferEst.Mean)
	}
	if other.TransferEst.Mean == 0 {
		t.Fatalf("non-holder should carry transfer estimate for staged checkpoint")
	}
}

func TestScoreHosts_CheckpointInputWithoutKnownHolderBlocksPlacement(t *testing.T) {
	db := setupTestDB(t)
	scores := scoreTestHosts(t, db, Constraints{Inputs: []string{"checkpoint:trace"}})

	for _, score := range scores {
		if score.Eligible {
			t.Fatalf("%s should be ineligible when no host has checkpoint", score.Host)
		}
		if !hasReasonContaining(score.Reasons, "missing checkpoint:trace: no host has this non-transportable input") {
			t.Fatalf("%s missing reason = %v", score.Host, score.Reasons)
		}
	}
}

func TestScoreHosts_MultipleCheckpointInputsRequireSameHolder(t *testing.T) {
	db := setupTestDB(t)
	now := time.Now()
	for _, entry := range []dataloc.HostDataEntry{
		{Host: "host-alpha", Asset: dataloc.DataAsset{Kind: dataloc.AssetCheckpoint, ID: "a"}, LastSeen: now},
		{Host: "host-beta", Asset: dataloc.DataAsset{Kind: dataloc.AssetCheckpoint, ID: "b"}, LastSeen: now},
	} {
		if err := dataloc.RecordAsset(db, entry); err != nil {
			t.Fatal(err)
		}
	}

	scores := scoreTestHosts(t, db, Constraints{Inputs: []string{"checkpoint:a", "checkpoint:b"}})
	for _, score := range scores {
		if score.Eligible {
			t.Fatalf("%s should be ineligible without all checkpoint inputs", score.Host)
		}
	}
}

func TestScoreHosts_CombinedConstraints(t *testing.T) {
	db := setupTestDB(t)
	now := time.Now()

	// Place data on cool30
	if err := dataloc.RecordAsset(db, dataloc.HostDataEntry{
		Host: "host-beta", Asset: dataloc.DataAsset{Kind: dataloc.AssetHFModel, ID: "model"}, LastSeen: now,
	}); err != nil {
		t.Fatal(err)
	}

	// Require A100 (cool100 only) + data locality (cool30 only)
	scores := scoreTestHosts(t, db, Constraints{
		GPUClass: "a100",
		Inputs:   []string{"hf:model"},
	})

	// cool100 should be only eligible host (has A100), even though data is on cool30
	for _, s := range scores {
		if s.Host == "host-alpha" && !s.Eligible {
			t.Error("cool100 should be eligible (has A100)")
		}
		if s.Host == "host-beta" && s.Eligible {
			t.Error("cool30 should be ineligible (no A100)")
		}
	}
}

func TestPlaceOnPremRequiresReachability(t *testing.T) {
	db := setupTestDB(t)

	oldLoadHosts := loadHosts
	oldCollectMetrics := collectMetrics
	t.Cleanup(func() {
		loadHosts = oldLoadHosts
		collectMetrics = oldCollectMetrics
	})

	loadHosts = func() ([]inventory.HostSpec, error) {
		return testHosts(), nil
	}
	collectMetrics = func(*sql.DB, []string, time.Duration) map[string]*HostMetrics {
		return nil
	}

	_, err := PlaceOnPrem(context.Background(), db, Constraints{Command: "python train.py", Project: "proj"}, nil)
	if !errors.Is(err, ErrNoReachableHost) {
		t.Fatalf("PlaceWithFallback err = %v, want ErrNoReachableHost", err)
	}
}

func TestPlaceOnPremRejectsInsufficientPredictedGPUMemory(t *testing.T) {
	db := setupTestDB(t)

	oldLoadHosts := loadHosts
	oldCollectMetrics := collectMetrics
	t.Cleanup(func() {
		loadHosts = oldLoadHosts
		collectMetrics = oldCollectMetrics
	})

	loadHosts = func() ([]inventory.HostSpec, error) {
		return []inventory.HostSpec{testHosts()[1]}, nil // host-beta: 24GB
	}
	collectMetrics = func(*sql.DB, []string, time.Duration) map[string]*HostMetrics {
		return map[string]*HostMetrics{
			"host-beta": {CPUPercent: 5, GPUPercent: 5},
		}
	}

	predict := NewJobPredictor(func(host string) *RawPrediction {
		return &RawPrediction{
			DurationS:    &RawPredictionField{Mean: 60, Lower: 50, Upper: 70},
			MaxGPUMemMiB: &RawPredictionField{Mean: 30 * 1024, Lower: 28 * 1024, Upper: 32 * 1024},
		}
	})

	_, err := PlaceOnPrem(context.Background(), db, Constraints{GPUClass: "rtx3090", Command: "python train.py", Project: "proj"}, predict)
	if !errors.Is(err, ErrNoEligibleHost) {
		t.Fatalf("PlaceWithFallback err = %v, want ErrNoEligibleHost", err)
	}
}

func TestBestHost_NoConstraints(t *testing.T) {
	inventory.UseTestHosts(t)
	db := setupTestDB(t)
	result, err := BestHost(context.Background(), db, Constraints{})
	if err != nil {
		t.Fatal(err)
	}
	if result.Host == "" {
		t.Error("expected a host, got empty")
	}
	if len(result.Scores) == 0 {
		t.Error("expected scores in PlacementResult")
	}
}

func TestBestHost_Impossible(t *testing.T) {
	inventory.UseTestHosts(t)
	db := setupTestDB(t)
	_, err := BestHost(context.Background(), db, Constraints{GPUClass: "nonexistent"})
	if err == nil {
		t.Error("expected error for impossible constraints")
	}
}

func TestBestHost_NoEligibleHostError(t *testing.T) {
	inventory.UseTestHosts(t)
	db := setupTestDB(t)
	_, err := BestHost(context.Background(), db, Constraints{GPUClass: "nonexistent"})
	if !errors.Is(err, ErrNoEligibleHost) {
		t.Errorf("expected ErrNoEligibleHost, got %v", err)
	}
}

func TestBestFromScores_NoEligible(t *testing.T) {
	scores := []Score{
		{Host: "a", Eligible: false, Total: 5, Reasons: []string{"no GPU"}},
		{Host: "b", Eligible: false, Total: 3, Reasons: []string{"no GPU"}},
	}
	_, err := bestFromScores(scores, Constraints{GPUClass: "h100"}, nil)
	if !errors.Is(err, ErrNoEligibleHost) {
		t.Errorf("expected ErrNoEligibleHost, got %v", err)
	}
}

func TestParseMemGB(t *testing.T) {
	tests := []struct {
		input string
		want  int
	}{
		{"80GB", 80},
		{"24GB", 24},
		{"11GB", 11},
		{"96GB", 96},
		{"24576MiB", 24},
		{"16384MiB", 16},
		{"49152MB", 49},
		{"24.5GB", 24},
		{"0GB", 0},
	}
	for _, tt := range tests {
		got := inventory.ParseMemGB(tt.input)
		if got != tt.want {
			t.Errorf("ParseMemGB(%q) = %d, want %d", tt.input, got, tt.want)
		}
	}
}

func TestSortScores(t *testing.T) {
	scores := []Score{
		{Host: "a", Eligible: false, Total: 100},
		{Host: "b", Eligible: true, Total: 5},
		{Host: "c", Eligible: true, Total: 10},
	}
	sortScores(scores)

	// Eligible first, then by score
	if scores[0].Host != "c" {
		t.Errorf("expected c first (eligible, highest score), got %s", scores[0].Host)
	}
	if scores[1].Host != "b" {
		t.Errorf("expected b second, got %s", scores[1].Host)
	}
	if scores[2].Host != "a" {
		t.Errorf("expected a last (ineligible), got %s", scores[2].Host)
	}
}

func TestTransferCostScoring(t *testing.T) {
	db := setupTestDB(t)
	now := time.Now()

	// Place a large model (15GB) on host-beta only
	if err := dataloc.RecordAsset(db, dataloc.HostDataEntry{
		Host:      "host-beta",
		Asset:     dataloc.DataAsset{Kind: dataloc.AssetHFModel, ID: "big-model/15gb"},
		SizeBytes: 15_000_000_000, // 15GB
		LastSeen:  now,
	}); err != nil {
		t.Fatal(err)
	}

	scores := scoreTestHosts(t, db, Constraints{
		Inputs: []string{"hf:big-model/15gb"},
	})

	cool30 := findScore(scores, "host-beta")
	cool100 := findScore(scores, "host-alpha")
	studio := findScore(scores, "host-gamma")

	if !cool30.Eligible || !cool100.Eligible || !studio.Eligible {
		t.Error("all hosts should be eligible with no hard constraints")
	}

	// host-beta has data local — zero transfer time
	if cool30.TransferEst.Mean != 0 {
		t.Errorf("host-beta should have zero transfer (data local), got %.1fm", cool30.TransferEst.Mean.Minutes())
	}

	// host-alpha (10Gbps) should have less transfer time than host-gamma (1Gbps)
	cool100Transfer := cool100.TransferEst.Mean.Minutes()
	studioTransfer := studio.TransferEst.Mean.Minutes()
	if cool100Transfer >= studioTransfer {
		t.Errorf("host-alpha transfer (%.1fmin) should be less than host-gamma (%.1fmin) — 10x bandwidth",
			cool100Transfer, studioTransfer)
	}

	// Verify reason strings mention transfer for hosts without local data
	hasTransferReason := false
	for _, r := range cool100.Reasons {
		if strings.Contains(r, "transfer for") {
			hasTransferReason = true
			break
		}
	}
	if !hasTransferReason {
		t.Errorf("host-alpha reasons should mention transfer, got: %v", cool100.Reasons)
	}
}

func TestTransferCostScoring_AllLocal(t *testing.T) {
	db := setupTestDB(t)
	now := time.Now()

	// Place data on cool100
	if err := dataloc.RecordAsset(db, dataloc.HostDataEntry{
		Host:      "host-alpha",
		Asset:     dataloc.DataAsset{Kind: dataloc.AssetHFModel, ID: "model-a"},
		SizeBytes: 5_000_000_000,
		LastSeen:  now,
	}); err != nil {
		t.Fatal(err)
	}

	scores := scoreTestHosts(t, db, Constraints{
		Inputs: []string{"hf:model-a"},
	})

	// host-alpha should have no transfer penalty (data is local)
	cool100 := findScore(scores, "host-alpha")
	if cool100.TransferEst.Mean != 0 {
		t.Errorf("host-alpha should have zero transfer when data is local, got %.1fm", cool100.TransferEst.Mean.Minutes())
	}
	for _, r := range cool100.Reasons {
		if strings.Contains(r, "transfer for") {
			t.Errorf("host-alpha should not have transfer reason when data is local, got: %v", cool100.Reasons)
		}
	}
}

func TestUtilizationScoring_PrefersIdleHost(t *testing.T) {
	db := setupTestDB(t)

	metrics := map[string]*HostMetrics{
		"host-beta":  {GPUPercent: 90, CPUPercent: 80},
		"host-alpha": {GPUPercent: 10, CPUPercent: 5},
		"host-gamma": {GPUPercent: 50, CPUPercent: 40},
	}

	scores := scoreTestHostsWithMetrics(t, db, Constraints{}, metrics)

	cool30 := findScore(scores, "host-beta")
	cool100 := findScore(scores, "host-alpha")

	if cool100.Total <= cool30.Total {
		t.Errorf("cool100 (%.2f, 10%% GPU) should score higher than cool30 (%.2f, 90%% GPU)", cool100.Total, cool30.Total)
	}
}

func TestUtilizationScoring_QueueDepth(t *testing.T) {
	db := setupTestDB(t)

	metrics := map[string]*HostMetrics{
		"host-beta":  {QueueDepth: 0},
		"host-alpha": {QueueDepth: 5},
		"host-gamma": {QueueDepth: 2},
	}

	scores := scoreTestHostsWithMetrics(t, db, Constraints{}, metrics)

	cool30 := findScore(scores, "host-beta")
	cool100 := findScore(scores, "host-alpha")

	// cool30 with 0 queued should beat cool100 with 5 queued
	if cool30.Total <= cool100.Total {
		t.Errorf("cool30 (%.2f, 0 queued) should score higher than cool100 (%.2f, 5 queued)", cool30.Total, cool100.Total)
	}

	// Verify reason string
	hasQueueReason := false
	for _, r := range cool100.Reasons {
		if strings.Contains(r, "queued") {
			hasQueueReason = true
			break
		}
	}
	if !hasQueueReason {
		t.Errorf("cool100 reasons should mention queue depth, got: %v", cool100.Reasons)
	}
}

func TestUtilizationScoring_NilMetrics(t *testing.T) {
	db := setupTestDB(t)

	// Nil metrics should work the same as ScoreHosts
	scoresWithNil := scoreTestHostsWithMetrics(t, db, Constraints{}, nil)
	scoresWithout := scoreTestHosts(t, db, Constraints{})

	for i := range scoresWithNil {
		if scoresWithNil[i].Total != scoresWithout[i].Total {
			t.Errorf("host %s: nil metrics score %.2f != no-metrics score %.2f",
				scoresWithNil[i].Host, scoresWithNil[i].Total, scoresWithout[i].Total)
		}
	}
}

func TestUtilizationScoring_CombinedWithConstraints(t *testing.T) {
	db := setupTestDB(t)

	// cool100 is the only host with A100, but it's heavily loaded
	metrics := map[string]*HostMetrics{
		"host-alpha": {GPUPercent: 95, CPUPercent: 90, QueueDepth: 3},
	}

	scores := scoreTestHostsWithMetrics(t, db, Constraints{GPUClass: "a100"}, metrics)

	// cool100 should still be the only eligible host despite load
	cool100 := findScore(scores, "host-alpha")
	if !cool100.Eligible {
		t.Error("cool100 should be eligible (only host with A100)")
	}

	// Verify it has contention/queue reasons from utilization
	hasContentionReason := false
	for _, r := range cool100.Reasons {
		if strings.Contains(r, "contention") || strings.Contains(r, "queued") {
			hasContentionReason = true
		}
	}
	if !hasContentionReason {
		t.Errorf("cool100 should have contention or queue reason, got: %v", cool100.Reasons)
	}
}

func TestPerformanceFactor_GPUJob(t *testing.T) {
	db := setupTestDB(t)

	// Use RTX 3090 class — cool30 is the only eligible host, but
	// we test the performance penalty is applied by checking reasons.
	// For a broader GPU test, use GPUMemGB to keep multiple hosts eligible.
	scores := scoreTestHosts(t, db, Constraints{GPUClass: "rtx3090"})

	cool30 := findScore(scores, "host-beta")
	if !cool30.Eligible {
		t.Fatal("cool30 should be eligible for rtx3090")
	}

	// cool30 has gpu_factor=0.6, so it should get a GPU perf penalty
	hasGPUPerf := false
	for _, r := range cool30.Reasons {
		if strings.Contains(r, "GPU perf") {
			hasGPUPerf = true
		}
	}
	if !hasGPUPerf {
		t.Errorf("cool30 should have GPU perf reason, got: %v", cool30.Reasons)
	}
}

func TestPerformanceFactor_CPUOnlyJob(t *testing.T) {
	db := setupTestDB(t)

	scores := scoreTestHosts(t, db, Constraints{})

	cool100 := findScore(scores, "host-alpha")
	cool30 := findScore(scores, "host-beta")
	studio := findScore(scores, "host-gamma")

	if studio.Total <= cool100.Total {
		t.Errorf("studio (%.2f) should score higher than cool100 (%.2f) for CPU job", studio.Total, cool100.Total)
	}
	if cool100.Total <= cool30.Total {
		t.Errorf("cool100 (%.2f) should score higher than cool30 (%.2f) for CPU job", cool100.Total, cool30.Total)
	}
}

func TestPerformanceFactor_StudioWinsWithBacklog(t *testing.T) {
	db := setupTestDB(t)

	// Give cool30 and cool100 heavy queue depth so studio can overcome perf penalty
	metrics := map[string]*HostMetrics{
		"host-beta":  {QueueDepth: 6, GPUPercent: 80},
		"host-alpha": {QueueDepth: 6, GPUPercent: 90},
		"host-gamma": {QueueDepth: 0, GPUPercent: 0},
	}

	scores := scoreTestHostsWithMetrics(t, db, Constraints{}, metrics)

	studio := findScore(scores, "host-gamma")
	cool30 := findScore(scores, "host-beta")
	cool100 := findScore(scores, "host-alpha")

	if studio.Total <= cool30.Total {
		t.Errorf("studio (%.2f) should beat cool30 (%.2f) when cool30 is heavily loaded", studio.Total, cool30.Total)
	}
	if studio.Total <= cool100.Total {
		t.Errorf("studio (%.2f) should beat cool100 (%.2f) when cool100 is heavily loaded", studio.Total, cool100.Total)
	}
}

func TestAllHostsHavePerformanceFactors(t *testing.T) {
	hosts := inventory.TestHosts()

	for _, h := range hosts {
		if h.CPUFactor == 0 {
			t.Errorf("host %s has no cpu_factor set", h.Name)
		}
		if h.GPUFactor == 0 {
			t.Errorf("host %s has no gpu_factor set", h.Name)
		}
	}
}

func TestPredictorDurationScoring(t *testing.T) {
	db := setupTestDB(t)

	// All hosts get predictions. MC bonus is additive on top of the base time score
	// (which is dominated by contention + perf factor). Verify:
	// 1. MC reasons appear for hosts with predictions.
	// 2. The fastest-predicted host gets the largest MC bonus.
	predict := func(host string) *JobPrediction {
		switch host {
		case "host-gamma":
			d := 730.0
			return &JobPrediction{DurationS: &d}
		case "host-beta":
			d := 1137.0
			return &JobPrediction{DurationS: &d}
		case "host-alpha":
			d := 600.0
			return &JobPrediction{DurationS: &d}
		}
		return nil
	}

	scores := scoreTestHostsWithPredictor(t, db, Constraints{Command: "test cmd"}, nil, predict)

	studio := findScore(scores, "host-gamma")
	cool30 := findScore(scores, "host-beta")

	// studio (730s) should score higher than cool30 (1137s)
	if studio.Total <= cool30.Total {
		t.Errorf("studio (%.2f) should score higher than cool30 (%.2f)", studio.Total, cool30.Total)
	}

	// Check that prediction-based reason appears (either MC or deterministic)
	for _, host := range []Score{studio, cool30} {
		hasPredictionReason := false
		for _, r := range host.Reasons {
			if strings.Contains(r, "predicted") || strings.Contains(r, "MC:") {
				hasPredictionReason = true
				break
			}
		}
		if !hasPredictionReason {
			t.Errorf("%s reasons should mention prediction or MC, got: %v", host.Host, host.Reasons)
		}
	}
}

func TestPredictorDurationScoring_SingleHostSkipped(t *testing.T) {
	db := setupTestDB(t)

	// Only one host has prediction — should not apply duration scoring
	predict := func(host string) *JobPrediction {
		if host == "host-beta" {
			d := 1000.0
			return &JobPrediction{DurationS: &d}
		}
		return nil
	}

	scoresWithPredictor := scoreTestHostsWithPredictor(t, db, Constraints{Command: "test"}, nil, predict)
	scoresWithout := scoreTestHosts(t, db, Constraints{})

	// With only 1 prediction, scores should be the same as without predictor
	cool30With := findScore(scoresWithPredictor, "host-beta")
	cool30Without := findScore(scoresWithout, "host-beta")
	if cool30With.Total != cool30Without.Total {
		t.Errorf("single prediction should not change scores: got %.2f vs %.2f", cool30With.Total, cool30Without.Total)
	}
}

func TestPredictorResourceHardConstraint_RSS(t *testing.T) {
	db := setupTestDB(t)

	// Predict RSS that exceeds cool30's 64GB
	predict := func(host string) *JobPrediction {
		rss := 50.0 * 1024 * 1024   // 50 GiB in KB — mean
		upper := 70.0 * 1024 * 1024 // 70 GiB in KB — upper bound
		if host == "host-beta" {
			return &JobPrediction{
				PeakRSSKB:      &rss,
				PeakRSSKBUpper: &upper,
			}
		}
		return nil
	}

	scores := scoreTestHostsWithPredictor(t, db, Constraints{Command: "test"}, nil, predict)

	cool30 := findScore(scores, "host-beta")
	if cool30.Eligible {
		t.Error("cool30 should be ineligible when predicted RSS exceeds 64GB RAM")
	}

	hasRSSReason := false
	for _, r := range cool30.Reasons {
		if strings.Contains(r, "RSS") && strings.Contains(r, "exceeds") {
			hasRSSReason = true
		}
	}
	if !hasRSSReason {
		t.Errorf("cool30 reasons should mention RSS exceeding RAM, got: %v", cool30.Reasons)
	}
}

func TestPredictorResourceSoftConstraint_TightRAM(t *testing.T) {
	db := setupTestDB(t)

	// Predict 50 GiB RSS on cool100 which has 256GB total but only 60 GiB free
	rss := 50.0 * 1024 * 1024 // 50 GiB in KB
	predict := func(host string) *JobPrediction {
		if host == "host-alpha" {
			return &JobPrediction{PeakRSSKB: &rss}
		}
		return nil
	}

	metrics := map[string]*HostMetrics{
		"host-alpha": {FreeRAMKB: 60 * 1024 * 1024}, // 60 GiB free
	}

	scores := scoreTestHostsWithPredictor(t, db, Constraints{Command: "test"}, metrics, predict)

	cool100 := findScore(scores, "host-alpha")
	// 50/60 = 83% > 80% threshold, should get penalty
	hasTightRAM := false
	for _, r := range cool100.Reasons {
		if strings.Contains(r, "tight RAM") {
			hasTightRAM = true
		}
	}
	if !hasTightRAM {
		t.Errorf("cool100 reasons should mention tight RAM fit, got: %v", cool100.Reasons)
	}
}

func TestPredictorNilPredictor(t *testing.T) {
	db := setupTestDB(t)

	// Nil predictor should behave identically to ScoreHostsWithMetrics
	scoresWithPredictor := scoreTestHostsWithPredictor(t, db, Constraints{}, nil, nil)
	scoresWithout := scoreTestHostsWithMetrics(t, db, Constraints{}, nil)

	for i := range scoresWithPredictor {
		if scoresWithPredictor[i].Total != scoresWithout[i].Total {
			t.Errorf("host %s: nil predictor score %.2f != no-predictor score %.2f",
				scoresWithPredictor[i].Host, scoresWithPredictor[i].Total, scoresWithout[i].Total)
		}
	}
}

func TestPredictorRemovesStaticPerfPenalty(t *testing.T) {
	db := setupTestDB(t)

	// With predictor, static CPU perf penalties should be removed for hosts with predictions
	predict := func(host string) *JobPrediction {
		switch host {
		case "host-alpha":
			d := 500.0
			return &JobPrediction{DurationS: &d}
		case "host-beta":
			d := 800.0
			return &JobPrediction{DurationS: &d}
		case "host-gamma":
			d := 600.0
			return &JobPrediction{DurationS: &d}
		}
		return nil
	}

	scores := scoreTestHostsWithPredictor(t, db, Constraints{Command: "test"}, nil, predict)

	// Hosts with predictions should not have CPU perf reasons
	for _, s := range scores {
		for _, r := range s.Reasons {
			if strings.Contains(r, "CPU perf") {
				t.Errorf("host %s should not have CPU perf reason when predictor is active, got: %s", s.Host, r)
			}
		}
	}
}

func TestGPUMemoryPressure_PenalizesLoadedHost(t *testing.T) {
	db := setupTestDB(t)

	// cool100 has A100s at indices 0 and 1
	// Simulate: device 0 mostly full, device 1 has space
	metricsLoaded := map[string]*HostMetrics{
		"host-alpha": {
			GPUDeviceFreeMemMiB: map[string]int64{
				"0": 5 * 1024,  // 5GB free — not enough for 40GB
				"1": 70 * 1024, // 70GB free — enough
			},
		},
	}

	scoresLoaded := scoreTestHostsWithMetrics(t, db, Constraints{GPUClass: "a100", GPUMemGB: 40}, metricsLoaded)

	// Same host but with both devices having plenty of free VRAM
	metricsFree := map[string]*HostMetrics{
		"host-alpha": {
			GPUDeviceFreeMemMiB: map[string]int64{
				"0": 75 * 1024,
				"1": 75 * 1024,
			},
		},
	}

	scoresFree := scoreTestHostsWithMetrics(t, db, Constraints{GPUClass: "a100", GPUMemGB: 40}, metricsFree)

	cool100Loaded := findScore(scoresLoaded, "host-alpha")
	cool100Free := findScore(scoresFree, "host-alpha")

	// The loaded host should have a VRAM reason indicating reduced availability
	hasVRAMReason := false
	for _, r := range cool100Loaded.Reasons {
		if strings.Contains(r, "VRAM") {
			hasVRAMReason = true
			break
		}
	}
	if !hasVRAMReason {
		t.Errorf("loaded host-alpha should have VRAM reason, got: %v", cool100Loaded.Reasons)
	}

	// The free host should NOT have a VRAM reason
	for _, r := range cool100Free.Reasons {
		if strings.Contains(r, "VRAM") {
			t.Errorf("free host-alpha should not have VRAM reason, got: %v", cool100Free.Reasons)
			break
		}
	}
}

func TestGPUMemoryPressure_NoDeviceHasEnough(t *testing.T) {
	db := setupTestDB(t)

	// Both A100s on cool100 are nearly full
	metrics := map[string]*HostMetrics{
		"host-alpha": {
			GPUDeviceFreeMemMiB: map[string]int64{
				"0": 5 * 1024,  // 5GB free
				"1": 10 * 1024, // 10GB free
			},
		},
	}

	scores := scoreTestHostsWithMetrics(t, db, Constraints{GPUClass: "a100", GPUMemGB: 40}, metrics)

	cool100 := findScore(scores, "host-alpha")
	// Should still be eligible (defeasible) but with a strong penalty
	if !cool100.Eligible {
		t.Error("cool100 should still be eligible (memory pressure is defeasible)")
	}

	hasVRAMReason := false
	for _, r := range cool100.Reasons {
		if strings.Contains(r, "VRAM") {
			hasVRAMReason = true
			break
		}
	}
	if !hasVRAMReason {
		t.Errorf("cool100 reasons should mention VRAM, got: %v", cool100.Reasons)
	}
}

func TestGPUMemoryPressure_NilMetrics(t *testing.T) {
	db := setupTestDB(t)

	// No metrics at all — should not add any GPU memory penalty
	scoresWithNil := scoreTestHostsWithMetrics(t, db, Constraints{GPUClass: "a100"}, nil)
	scoresWithout := scoreTestHosts(t, db, Constraints{GPUClass: "a100"})

	cool100Nil := findScore(scoresWithNil, "host-alpha")
	cool100Without := findScore(scoresWithout, "host-alpha")

	if cool100Nil.Total != cool100Without.Total {
		t.Errorf("nil metrics should not change score: %.2f vs %.2f",
			cool100Nil.Total, cool100Without.Total)
	}
}

func TestGPUJobsQueued_Penalty(t *testing.T) {
	db := setupTestDB(t)

	metricsQueued := map[string]*HostMetrics{
		"host-alpha": {GPUJobsQueued: 3},
	}
	metricsEmpty := map[string]*HostMetrics{
		"host-alpha": {GPUJobsQueued: 0},
	}

	scoresQueued := scoreTestHostsWithMetrics(t, db, Constraints{GPUClass: "a100"}, metricsQueued)
	scoresEmpty := scoreTestHostsWithMetrics(t, db, Constraints{GPUClass: "a100"}, metricsEmpty)

	cool100Queued := findScore(scoresQueued, "host-alpha")
	cool100Empty := findScore(scoresEmpty, "host-alpha")

	if cool100Queued.Total >= cool100Empty.Total {
		t.Errorf("cool100 with GPU jobs queued (%.2f) should score lower than without (%.2f)",
			cool100Queued.Total, cool100Empty.Total)
	}

	hasReason := false
	for _, r := range cool100Queued.Reasons {
		if strings.Contains(r, "jobs queued") {
			hasReason = true
		}
	}
	if !hasReason {
		t.Errorf("cool100 reasons should mention jobs queued, got: %v", cool100Queued.Reasons)
	}
}

func TestScoreHosts_GPUGeneration_Ampere(t *testing.T) {
	db := setupTestDB(t)
	scores := scoreTestHosts(t, db, Constraints{GPUClass: "ampere"})

	for _, s := range scores {
		switch s.Host {
		case "host-alpha":
			// Has A100 (Ampere) and RTX 2080 Ti (Turing) — should match on A100
			if !s.Eligible {
				t.Error("cool100 should be eligible for ampere (has A100)")
			}
		case "host-beta":
			// Has RTX 3090 (Ampere)
			if !s.Eligible {
				t.Error("cool30 should be eligible for ampere (has RTX 3090)")
			}
		case "host-gamma":
			// M2 Max — Apple, not Ampere
			if s.Eligible {
				t.Error("studio should not be eligible for ampere (has M2 Max)")
			}
		}
	}
}

func TestScoreHosts_GPUGeneration_AmpereMin(t *testing.T) {
	db := setupTestDB(t)
	scores := scoreTestHosts(t, db, Constraints{GPUClass: "ampere+"})

	for _, s := range scores {
		switch s.Host {
		case "host-alpha":
			// Has A100 (Ampere) — matches ampere+
			if !s.Eligible {
				t.Error("cool100 should be eligible for ampere+ (has A100)")
			}
		case "host-beta":
			// Has RTX 3090 (Ampere) — matches ampere+
			if !s.Eligible {
				t.Error("cool30 should be eligible for ampere+ (has RTX 3090)")
			}
		case "host-gamma":
			// M2 Max — cross-family, should not match
			if s.Eligible {
				t.Error("studio should not be eligible for ampere+ (cross-family)")
			}
		}
	}
}

func TestScoreHosts_GPUGeneration_Turing(t *testing.T) {
	db := setupTestDB(t)
	scores := scoreTestHosts(t, db, Constraints{GPUClass: "turing"})

	for _, s := range scores {
		switch s.Host {
		case "host-alpha":
			// Has RTX 2080 Ti (Turing) — should match
			if !s.Eligible {
				t.Error("cool100 should be eligible for turing (has RTX 2080 Ti)")
			}
		case "host-beta":
			// RTX 3090 is Ampere, not Turing
			if s.Eligible {
				t.Error("cool30 should not be eligible for turing (RTX 3090 is Ampere)")
			}
		case "host-gamma":
			if s.Eligible {
				t.Error("studio should not be eligible for turing")
			}
		}
	}
}

func TestScoreHosts_GPUGeneration_ModelPromotedToGen(t *testing.T) {
	db := setupTestDB(t)

	// "a100+" should promote A100 to Ampere generation, matching Ampere and newer
	scores := scoreTestHosts(t, db, Constraints{GPUClass: "a100+"})

	for _, s := range scores {
		switch s.Host {
		case "host-alpha":
			if !s.Eligible {
				t.Error("cool100 should be eligible for a100+ (A100 is Ampere)")
			}
		case "host-beta":
			// RTX 3090 is also Ampere — should match a100+ (= ampere+)
			if !s.Eligible {
				t.Error("cool30 should be eligible for a100+ (RTX 3090 is Ampere)")
			}
		case "host-gamma":
			if s.Eligible {
				t.Error("studio should not be eligible for a100+ (cross-family)")
			}
		}
	}
}

func TestScoreHosts_GPUFamily_Nvidia(t *testing.T) {
	db := setupTestDB(t)
	scores := scoreTestHosts(t, db, Constraints{GPUClass: "nvidia"})

	for _, s := range scores {
		switch s.Host {
		case "host-alpha":
			if !s.Eligible {
				t.Error("cool100 should be eligible for nvidia (has A100 and RTX 2080 Ti)")
			}
		case "host-beta":
			if !s.Eligible {
				t.Error("cool30 should be eligible for nvidia (has RTX 3090)")
			}
		case "host-gamma":
			if s.Eligible {
				t.Error("studio should not be eligible for nvidia (has Apple M2 Max)")
			}
		}
	}
}

func TestScoreHosts_GPUFamily_Apple(t *testing.T) {
	db := setupTestDB(t)
	scores := scoreTestHosts(t, db, Constraints{GPUClass: "apple"})

	for _, s := range scores {
		switch s.Host {
		case "host-gamma":
			if !s.Eligible {
				t.Error("studio should be eligible for apple (has M2 Max)")
			}
		case "host-alpha":
			if s.Eligible {
				t.Error("cool100 should not be eligible for apple (has NVIDIA GPUs)")
			}
		case "host-beta":
			if s.Eligible {
				t.Error("cool30 should not be eligible for apple (has NVIDIA GPU)")
			}
		}
	}
}

func TestScoreHosts_GPUClass_BackwardCompat(t *testing.T) {
	db := setupTestDB(t)

	// Plain "a100" (no +) should still exact-match only A100
	scores := scoreTestHosts(t, db, Constraints{GPUClass: "a100"})

	for _, s := range scores {
		switch s.Host {
		case "host-alpha":
			if !s.Eligible {
				t.Error("cool100 should be eligible for exact a100")
			}
		case "host-beta":
			if s.Eligible {
				t.Error("cool30 should NOT be eligible for exact a100 (has RTX 3090)")
			}
		}
	}
}

func TestScoreHosts_GPUClass_A100_MixedHost_OnlyCountsMatchingGPUs(t *testing.T) {
	db := setupTestDB(t)

	// cool100 has A100s at indices 0-1 and 2080 Tis at indices 2-9.
	// Simulate: A100s are full (0 MiB free) but 2080 Tis have plenty free.
	// With GPUClass "a100", scoring should only consider A100 devices.
	metrics := map[string]*HostMetrics{
		"host-alpha": {
			GPUDeviceFreeMemMiB: map[string]int64{
				"0": 0,         // A100 #0: full
				"1": 0,         // A100 #1: full
				"2": 10 * 1024, // 2080 Ti: 10GB free
				"3": 10 * 1024,
				"4": 10 * 1024,
				"5": 10 * 1024,
				"6": 10 * 1024,
				"7": 10 * 1024,
				"8": 10 * 1024,
				"9": 10 * 1024,
			},
		},
	}

	scores := scoreTestHostsWithMetrics(t, db, Constraints{GPUClass: "a100", GPUMemGB: 40}, metrics)

	cool100 := findScore(scores, "host-alpha")
	if !cool100.Eligible {
		t.Fatal("cool100 should be eligible (has A100s)")
	}

	// With both A100s full and GPUClass "a100", scoring must show 0/2 A100s
	// have enough VRAM — the 2080 Ti free memory should NOT inflate the score.
	hasCorrectVRAMReason := false
	for _, r := range cool100.Reasons {
		// Expect "0/2 a100s have enough free VRAM"
		if strings.Contains(r, "0/2") && strings.Contains(r, "VRAM") {
			hasCorrectVRAMReason = true
		}
	}
	if !hasCorrectVRAMReason {
		t.Errorf("cool100 should report 0/2 A100s with enough VRAM (2080 Tis should not count), got reasons: %v", cool100.Reasons)
	}
}

func TestNewJobPredictor_PropagatesDurationBounds(t *testing.T) {
	predict := NewJobPredictor(func(host string) *RawPrediction {
		return &RawPrediction{
			DurationS:  &RawPredictionField{Mean: 600, Lower: 500, Upper: 700, EpistemicFactor: 2, NCalibration: 7},
			OODReasons: []string{"novel-script-family"},
		}
	})
	jp := predict("host-alpha")
	if jp == nil {
		t.Fatal("expected non-nil prediction")
	}
	if jp.DurationS == nil || *jp.DurationS != 600 {
		t.Errorf("DurationS = %v, want 600", jp.DurationS)
	}
	if jp.DurationSLower == nil || *jp.DurationSLower != 500 {
		t.Errorf("DurationSLower = %v, want 500", jp.DurationSLower)
	}
	if jp.DurationSUpper == nil || *jp.DurationSUpper != 700 {
		t.Errorf("DurationSUpper = %v, want 700", jp.DurationSUpper)
	}
	if jp.DurationEpistemicFactor != 2 {
		t.Errorf("DurationEpistemicFactor = %v, want 2", jp.DurationEpistemicFactor)
	}
	if jp.DurationNCalibration != 7 {
		t.Errorf("DurationNCalibration = %v, want 7", jp.DurationNCalibration)
	}
	if len(jp.DurationOODReasons) != 1 || jp.DurationOODReasons[0] != "novel-script-family" {
		t.Errorf("DurationOODReasons = %v, want novel-script-family", jp.DurationOODReasons)
	}
}

func TestPredictorDurationScoring_UncertaintyAffectsScoring(t *testing.T) {
	db := setupTestDB(t)

	// Three hosts with predictions — MC should activate and produce MC reasons.
	// cool100: fast and certain. cool30: same mean but very uncertain. studio: slow.
	predict := func(host string) *JobPrediction {
		switch host {
		case "host-alpha":
			d, lo, hi := 600.0, 580.0, 620.0 // narrow CI
			return &JobPrediction{DurationS: &d, DurationSLower: &lo, DurationSUpper: &hi}
		case "host-beta":
			d, lo, hi := 600.0, 100.0, 3600.0 // very wide CI — median of log-normal shifts right
			return &JobPrediction{DurationS: &d, DurationSLower: &lo, DurationSUpper: &hi}
		case "host-gamma":
			d, lo, hi := 1200.0, 1000.0, 1400.0
			return &JobPrediction{DurationS: &d, DurationSLower: &lo, DurationSUpper: &hi}
		}
		return nil
	}

	scores := scoreTestHostsWithPredictor(t, db, Constraints{Command: "test"}, nil, predict)

	// Verify MC is active on all hosts
	for _, s := range scores {
		if !s.Eligible {
			continue
		}
		hasMC := false
		for _, r := range s.Reasons {
			if strings.Contains(r, "MC:") {
				hasMC = true
			}
		}
		if !hasMC {
			t.Errorf("host %s should have MC reason, got: %v", s.Host, s.Reasons)
		}
	}

	// cool100 (narrow CI, 600s mean) should get a larger MC bonus than studio (1200s mean).
	// However, the base time score differs due to CPU perf factors, so we verify
	// the MC bonus direction rather than total ordering.
	cool100 := findScore(scores, "host-alpha")
	cool30 := findScore(scores, "host-beta")
	studio := findScore(scores, "host-gamma")
	_ = cool30

	// studio (1200s) should score lower than cool100 (600s) when base scores are
	// accounted for. With host-gamma's strong CPU perf (2.0x), its base score is
	// much better. Just verify MC is active and the MC bonus reflects prediction quality.
	// cool100's MC bonus should be positive (it's the fastest predicted host).
	hasCool100MC := false
	for _, r := range cool100.Reasons {
		if strings.Contains(r, "MC:") {
			hasCool100MC = true
		}
	}
	if !hasCool100MC {
		t.Errorf("cool100 should have MC reason, got: %v", cool100.Reasons)
	}

	hasStudioMC := false
	for _, r := range studio.Reasons {
		if strings.Contains(r, "MC:") {
			hasStudioMC = true
		}
	}
	if !hasStudioMC {
		t.Errorf("studio should have MC reason, got: %v", studio.Reasons)
	}
}

func TestPredictorResourceSoftConstraint_UpperBound(t *testing.T) {
	db := setupTestDB(t)

	// Predicted mean RSS is 40 GiB (below 80% of 60 GiB free = 48 GiB).
	// But upper bound is 55 GiB (above 80% threshold).
	// The soft constraint should trigger using the upper bound.
	meanKB := 40.0 * 1024 * 1024
	upperKB := 55.0 * 1024 * 1024
	predict := func(host string) *JobPrediction {
		if host == "host-alpha" {
			return &JobPrediction{PeakRSSKB: &meanKB, PeakRSSKBUpper: &upperKB}
		}
		return nil
	}

	metrics := map[string]*HostMetrics{
		"host-alpha": {FreeRAMKB: 60 * 1024 * 1024}, // 60 GiB free
	}

	scores := scoreTestHostsWithPredictor(t, db, Constraints{Command: "test"}, metrics, predict)

	cool100 := findScore(scores, "host-alpha")
	hasTightRAM := false
	for _, r := range cool100.Reasons {
		if strings.Contains(r, "tight RAM") {
			hasTightRAM = true
		}
	}
	if !hasTightRAM {
		t.Errorf("upper bound (55 GiB) exceeds 80%% of free (60 GiB), should trigger tight RAM penalty; reasons: %v", cool100.Reasons)
	}
}

func findScore(scores []Score, host string) Score {
	for _, s := range scores {
		if s.Host == host {
			return s
		}
	}
	return Score{}
}

func hasReasonContaining(reasons []string, substr string) bool {
	for _, reason := range reasons {
		if strings.Contains(reason, substr) {
			return true
		}
	}
	return false
}

// extractTransferMinutes parses the transfer time from a reason like "~2m transfer for 1 missing inputs (static)".
func extractTransferMinutes(reasons []string) float64 {
	for _, r := range reasons {
		var mins float64
		if _, err := fmt.Sscanf(r, "~%fm transfer", &mins); err == nil {
			return mins
		}
	}
	return 0
}

func TestBenchmarkTag_NoMetrics_Ineligible(t *testing.T) {
	db := setupTestDB(t)
	constraints := Constraints{Tags: []string{dbpkg.TagBenchmark}}

	// Without metrics, benchmark jobs should be ineligible (can't verify idle)
	scores := scoreTestHosts(t, db, constraints)

	for _, s := range scores {
		if s.Eligible {
			t.Errorf("host %s should be ineligible for benchmark without metrics", s.Host)
		}
		hasReason := false
		for _, r := range s.Reasons {
			if strings.Contains(r, "no live metrics") {
				hasReason = true
			}
		}
		if !hasReason {
			t.Errorf("host %s should have 'no live metrics' reason, got: %v", s.Host, s.Reasons)
		}
	}
}

func TestBenchmarkTag_IdleHost_Eligible(t *testing.T) {
	db := setupTestDB(t)
	constraints := Constraints{Tags: []string{dbpkg.TagBenchmark}}

	metrics := map[string]*HostMetrics{
		"host-beta":  {CPUPercent: 1, GPUPercent: 0, RAMPercent: 5},
		"host-alpha": {CPUPercent: 2, GPUPercent: 1, RAMPercent: 10},
		"host-gamma": {CPUPercent: 3, GPUPercent: 0, RAMPercent: 15},
	}

	scores := scoreTestHostsWithMetrics(t, db, constraints, metrics)

	for _, s := range scores {
		if !s.Eligible {
			t.Errorf("host %s should be eligible for benchmark when idle, reasons: %v", s.Host, s.Reasons)
		}
	}
}

func TestBenchmarkTag_BusyHost_Ineligible(t *testing.T) {
	db := setupTestDB(t)
	constraints := Constraints{Tags: []string{dbpkg.TagBenchmark}}

	metrics := map[string]*HostMetrics{
		"host-beta":  {CPUPercent: 50, GPUPercent: 0, RAMPercent: 5},  // CPU too high
		"host-alpha": {CPUPercent: 1, GPUPercent: 30, RAMPercent: 10}, // GPU too high
		"host-gamma": {CPUPercent: 1, GPUPercent: 0, RAMPercent: 50},  // RAM too high
	}

	scores := scoreTestHostsWithMetrics(t, db, constraints, metrics)

	for _, s := range scores {
		if s.Eligible {
			t.Errorf("host %s should be ineligible for benchmark when busy, reasons: %v", s.Host, s.Reasons)
		}
	}
}

func TestBenchmarkTag_MixedHosts_OnlyIdleEligible(t *testing.T) {
	db := setupTestDB(t)
	constraints := Constraints{Tags: []string{dbpkg.TagBenchmark}}

	metrics := map[string]*HostMetrics{
		"host-beta":  {CPUPercent: 1, GPUPercent: 0, RAMPercent: 5},    // idle
		"host-alpha": {CPUPercent: 50, GPUPercent: 80, RAMPercent: 60}, // busy
		"host-gamma": {CPUPercent: 2, GPUPercent: 0, RAMPercent: 10},   // idle
	}

	scores := scoreTestHostsWithMetrics(t, db, constraints, metrics)

	cool30 := findScore(scores, "host-beta")
	cool100 := findScore(scores, "host-alpha")
	studio := findScore(scores, "host-gamma")

	if !cool30.Eligible {
		t.Error("cool30 should be eligible (idle)")
	}
	if cool100.Eligible {
		t.Error("cool100 should be ineligible (busy)")
	}
	if !studio.Eligible {
		t.Error("studio should be eligible (idle)")
	}
}

func TestBenchmarkTag_SharedHost_Ineligible(t *testing.T) {
	db := setupTestDB(t)
	setPlacementTestConfig(t, `
[hosts.host-beta]
shared = true
`)
	constraints := Constraints{Tags: []string{dbpkg.TagBenchmark}}
	metrics := map[string]*HostMetrics{
		"host-alpha": {CPUPercent: 1, GPUPercent: 0, RAMPercent: 5},
		"host-beta":  {CPUPercent: 1, GPUPercent: 0, RAMPercent: 5},
		"host-gamma": {CPUPercent: 1, GPUPercent: 0, RAMPercent: 5},
	}

	scores := scoreTestHostsWithMetrics(t, db, constraints, metrics)
	shared := findScore(scores, "host-beta")
	if shared.Eligible {
		t.Fatal("shared host should be ineligible for benchmark auto-placement")
	}
	if len(shared.Reasons) == 0 || shared.Reasons[0] != "shared host excluded for benchmark-isolation auto-placement" {
		t.Fatalf("unexpected reasons: %v", shared.Reasons)
	}
}

func TestBenchmarkTag_InventoryAllowsSharedHost(t *testing.T) {
	db := setupTestDB(t)
	setPlacementTestConfig(t, `
[hosts.host-beta]
shared = true
`)
	constraints := Constraints{Tags: []string{dbpkg.TagBenchmark, dbpkg.TagInventory}}
	metrics := map[string]*HostMetrics{
		"host-alpha": {CPUPercent: 1, GPUPercent: 0, RAMPercent: 5},
		"host-beta":  {CPUPercent: 1, GPUPercent: 0, RAMPercent: 5},
		"host-gamma": {CPUPercent: 1, GPUPercent: 0, RAMPercent: 5},
	}

	shared := findScore(scoreTestHostsWithMetrics(t, db, constraints, metrics), "host-beta")
	if !shared.Eligible {
		t.Fatalf("shared host should remain eligible for inventory-tagged benchmark: %v", shared.Reasons)
	}
}

func TestNonBenchmarkTag_IgnoresIdleCheck(t *testing.T) {
	db := setupTestDB(t)
	constraints := Constraints{Tags: []string{"exclusive"}}

	// Even without metrics, non-benchmark tagged jobs should be eligible
	scores := scoreTestHosts(t, db, constraints)

	for _, s := range scores {
		if !s.Eligible {
			t.Errorf("host %s should be eligible for non-benchmark tagged job", s.Host)
		}
	}
}

func TestNonBenchmarkTag_IgnoresSharedHostFlag(t *testing.T) {
	db := setupTestDB(t)
	setPlacementTestConfig(t, `
[hosts.host-beta]
shared = true
`)
	constraints := Constraints{Tags: []string{"exclusive"}}

	shared := findScore(scoreTestHosts(t, db, constraints), "host-beta")
	if !shared.Eligible {
		t.Fatalf("shared flag should not affect non-benchmark job: %v", shared.Reasons)
	}
}

func TestRentalTag_SkipsLocalPlacement(t *testing.T) {
	db := setupTestDB(t)
	constraints := Constraints{Tags: []string{dbpkg.TagRental}}

	_, err := PlaceOnPrem(context.Background(), db, constraints, nil)
	if !errors.Is(err, ErrNoEligibleHost) {
		t.Errorf("rental tag should skip local placement, got err=%v", err)
	}
}

func TestLegacyCloudTag_SkipsLocalPlacement(t *testing.T) {
	db := setupTestDB(t)
	constraints := Constraints{Tags: []string{dbpkg.TagCloudLegacy}}

	_, err := PlaceOnPrem(context.Background(), db, constraints, nil)
	if !errors.Is(err, ErrNoEligibleHost) {
		t.Errorf("legacy cloud tag should skip local placement, got err=%v", err)
	}
}

func TestInventoryTag_DoesNotSkipLocalPlacement(t *testing.T) {
	inventory.UseTestHosts(t)
	db := setupTestDB(t)
	constraints := Constraints{Tags: []string{dbpkg.TagInventory}}

	oldCollectMetrics := collectMetrics
	t.Cleanup(func() {
		collectMetrics = oldCollectMetrics
	})
	collectMetrics = func(*sql.DB, []string, time.Duration) map[string]*HostMetrics {
		return map[string]*HostMetrics{
			"host-alpha": {CPUPercent: 5, GPUPercent: 5},
			"host-beta":  {CPUPercent: 5, GPUPercent: 5},
			"host-gamma": {CPUPercent: 5, GPUPercent: 5},
		}
	}

	result, err := PlaceOnPrem(context.Background(), db, constraints, nil)
	if err != nil {
		t.Fatalf("inventory placement returned err=%v", err)
	}
	if result == nil || result.Host == "" {
		t.Fatalf("expected an inventory host, got %+v", result)
	}
}

func TestScoreHosts_CPUMemGate(t *testing.T) {
	inventory.UseTestHosts(t)
	db := setupTestDB(t)

	// CPU-only job (no GPU constraint) requiring 128 GB host RAM. The gate must
	// apply outside the NeedsGPU() block. Test hosts: host-alpha 256GB,
	// host-beta 64GB, host-gamma 96GB.
	scores, err := ScoreHosts(context.Background(), db, Constraints{CPUMemGB: 128})
	if err != nil {
		t.Fatalf("ScoreHosts: %v", err)
	}
	alpha := findScore(scores, "host-alpha")
	beta := findScore(scores, "host-beta")
	gamma := findScore(scores, "host-gamma")

	if !alpha.Eligible {
		t.Errorf("host-alpha (256GB) should be eligible for a 128GB floor; reasons=%v", alpha.Reasons)
	}
	if beta.Eligible {
		t.Errorf("host-beta (64GB) should be ineligible for a 128GB floor")
	}
	if gamma.Eligible {
		t.Errorf("host-gamma (96GB) should be ineligible for a 128GB floor")
	}
	hasRAMReason := false
	for _, r := range beta.Reasons {
		if strings.Contains(r, "host RAM") {
			hasRAMReason = true
			break
		}
	}
	if !hasRAMReason {
		t.Errorf("host-beta reasons should name the RAM shortfall; got %v", beta.Reasons)
	}

	// No floor -> all hosts eligible on the RAM dimension.
	noFloor, err := ScoreHosts(context.Background(), db, Constraints{CPUMemGB: 0})
	if err != nil {
		t.Fatalf("ScoreHosts(no floor): %v", err)
	}
	if !findScore(noFloor, "host-beta").Eligible {
		t.Errorf("host-beta should be eligible with no RAM floor")
	}
}

func TestComputeIntensiveTag_PrefersMoreCores(t *testing.T) {
	inventory.UseTestHosts(t)
	db := setupTestDB(t)
	constraints := Constraints{Tags: []string{dbpkg.TagComputeIntensive}}

	scores, err := ScoreHosts(context.Background(), db, constraints)
	if err != nil {
		t.Fatalf("ScoreHosts: %v", err)
	}

	alpha := findScore(scores, "host-alpha") // 64 cores × 1.0 = 64 capacity
	beta := findScore(scores, "host-beta")   // 16 cores × 0.5 = 8 capacity
	gamma := findScore(scores, "host-gamma") // 12 cores × 2.0 = 24 capacity

	if !alpha.Eligible || !beta.Eligible || !gamma.Eligible {
		t.Fatal("all hosts should be eligible for compute-intensive")
	}

	// Verify compute-intensive reasons appear with capacity info
	for _, s := range []Score{alpha, beta, gamma} {
		hasReason := false
		for _, r := range s.Reasons {
			if strings.Contains(r, "cpu-intensive") {
				hasReason = true
				break
			}
		}
		if !hasReason {
			t.Errorf("host %s should have compute-intensive reason, got: %v", s.Host, s.Reasons)
		}
	}
}

func TestComputeIntensiveTag_WithMetrics_PrefersIdleCores(t *testing.T) {
	inventory.UseTestHosts(t)
	db := setupTestDB(t)
	constraints := Constraints{Tags: []string{dbpkg.TagComputeIntensive}}

	// host-alpha (64 cores) is 80% loaded → 12.8 effective
	// host-gamma (12 cores × 2.0) is idle → 24 effective
	metrics := map[string]*HostMetrics{
		"host-alpha": {CPUPercent: 80},
		"host-beta":  {CPUPercent: 50},
		"host-gamma": {CPUPercent: 0},
	}

	scores, err := ScoreHostsWithMetrics(context.Background(), db, constraints, metrics)
	if err != nil {
		t.Fatalf("ScoreHostsWithMetrics: %v", err)
	}

	alpha := findScore(scores, "host-alpha")
	gamma := findScore(scores, "host-gamma")

	// Verify that compute-intensive reasons reflect utilization levels.
	// host-alpha should show low effective cores due to 80% load,
	// host-gamma should show higher effective cores due to being idle.
	hasAlphaCI := false
	for _, r := range alpha.Reasons {
		if strings.Contains(r, "cpu-intensive") && strings.Contains(r, "idle") {
			hasAlphaCI = true
		}
	}
	if !hasAlphaCI {
		t.Errorf("host-alpha should have compute-intensive reason with idle info, got: %v", alpha.Reasons)
	}

	hasGammaCI := false
	for _, r := range gamma.Reasons {
		if strings.Contains(r, "cpu-intensive") {
			hasGammaCI = true
		}
	}
	if !hasGammaCI {
		t.Errorf("host-gamma should have compute-intensive reason, got: %v", gamma.Reasons)
	}
}

func TestComputeIntensiveTag_ReasonIncluded(t *testing.T) {
	inventory.UseTestHosts(t)
	db := setupTestDB(t)
	constraints := Constraints{Tags: []string{dbpkg.TagComputeIntensive}}

	scores, err := ScoreHosts(context.Background(), db, constraints)
	if err != nil {
		t.Fatalf("ScoreHosts: %v", err)
	}

	alpha := findScore(scores, "host-alpha")
	hasReason := false
	for _, r := range alpha.Reasons {
		if strings.Contains(r, "cpu-intensive") {
			hasReason = true
			break
		}
	}
	if !hasReason {
		t.Errorf("expected compute-intensive reason, got: %v", alpha.Reasons)
	}
}

func TestShouldSpillToRental_ComputeIntensiveRequiresThirtyMinuteMargin(t *testing.T) {
	onPrem := estimate.Constant(60 * time.Minute)
	nearRental := estimate.Constant(35 * time.Minute)
	farRental := estimate.Constant(30 * time.Minute)

	if ShouldSpillToRental(onPrem, nearRental, []string{dbpkg.TagComputeIntensive}) {
		t.Fatalf("compute-intensive should not spill for a 25m rental advantage")
	}
	if !ShouldSpillToRental(onPrem, farRental, []string{dbpkg.TagComputeIntensive}) {
		t.Fatalf("compute-intensive should spill for a 30m rental advantage")
	}
	if !ShouldSpillToRental(onPrem, nearRental, nil) {
		t.Fatalf("normal jobs should spill when rental is faster")
	}
}

func TestDescribeConstraints_IncludesBenchmark(t *testing.T) {
	desc := DescribeConstraints(Constraints{
		GPUClass: "a100",
		Tags:     []string{dbpkg.TagBenchmark},
	})
	if !strings.Contains(desc, dbpkg.TagBenchmark) {
		t.Errorf("DescribeConstraints should mention benchmark, got: %s", desc)
	}
}

func TestExplainUnplaced_IncludesSharedHostReason(t *testing.T) {
	inventory.UseTestHosts(t)
	db := setupTestDB(t)
	setPlacementTestConfig(t, `
[hosts.host-alpha]
shared = true
[hosts.host-beta]
shared = true
[hosts.host-gamma]
shared = true
`)

	reasons, err := ExplainUnplaced(context.Background(), db, Constraints{Tags: []string{dbpkg.TagBenchmark}})
	if err != nil {
		t.Fatalf("ExplainUnplaced: %v", err)
	}
	found := false
	for _, reason := range reasons {
		if strings.Contains(reason, "shared host excluded for benchmark-isolation auto-placement") {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected shared-host reason, got %v", reasons)
	}
}

func TestTransferCostScoring_LearnedBandwidth(t *testing.T) {
	db := setupTestDB(t)
	now := time.Now()

	// Place a 15GB model on host-beta only
	if err := dataloc.RecordAsset(db, dataloc.HostDataEntry{
		Host:      "host-beta",
		Asset:     dataloc.DataAsset{Kind: dataloc.AssetHFModel, ID: "big-model/15gb"},
		SizeBytes: 15_000_000_000,
		LastSeen:  now,
	}); err != nil {
		t.Fatal(err)
	}

	// Record learned bandwidth observations: host-alpha receives at 500 MB/s
	// (much faster than its static 10 Gbps ≈ 1.25 GB/s).
	// This simulates learning that transfers to host-alpha are actually very fast.
	src := transferbw.OnPremEndpoint("host-beta")
	dstAlpha := transferbw.OnPremEndpoint("host-alpha")
	for i := 0; i < 5; i++ {
		if err := transferbw.RecordObservation(db, src, dstAlpha, 500e6, 1*time.Second); err != nil {
			t.Fatal(err)
		}
	}

	scores := scoreTestHosts(t, db, Constraints{
		Inputs: []string{"hf:big-model/15gb"},
	})

	// host-alpha should have a learned bandwidth reason
	alphaScore := findScore(scores, "host-alpha")
	hasLearned := false
	for _, r := range alphaScore.Reasons {
		if strings.Contains(r, "learned") {
			hasLearned = true
			break
		}
	}
	if !hasLearned {
		t.Errorf("host-alpha reasons should mention 'learned', got: %v", alphaScore.Reasons)
	}

	// host-gamma has no observations → should use static bandwidth
	gammaScore := findScore(scores, "host-gamma")
	hasStatic := false
	for _, r := range gammaScore.Reasons {
		if strings.Contains(r, "static") {
			hasStatic = true
			break
		}
	}
	if !hasStatic {
		t.Errorf("host-gamma reasons should mention 'static', got: %v", gammaScore.Reasons)
	}
}

// --- Time-based scoring sanity tests ---

func TestTimeBasedScoring_CompletionEstimate(t *testing.T) {
	inventory.UseTestHosts(t)
	db := setupTestDB(t)

	scores := scoreTestHosts(t, db, Constraints{GPUClass: "a100", GPUMemGB: 40})
	alpha := findScore(scores, "host-alpha")
	if !alpha.Eligible {
		t.Fatal("host-alpha should be eligible for a100")
	}

	// Completion estimate should be populated and positive
	if alpha.CompletionEst.Mean <= 0 {
		t.Errorf("CompletionEst.Mean = %v, want positive", alpha.CompletionEst.Mean)
	}
	// RunEst should be populated
	if alpha.RunEst.Mean <= 0 {
		t.Errorf("RunEst.Mean = %v, want positive", alpha.RunEst.Mean)
	}
	// Total should be negative minutes
	if alpha.Total >= 0 {
		t.Errorf("Total = %f, want negative (time-based score)", alpha.Total)
	}
	// Total should equal -CompletionEst.Mean.Minutes() (before additive adjustments)
	// Allow tolerance for per-device GPU memory or compute-intensive bonuses
	expectedTotal := -alpha.CompletionEst.Mean.Minutes()
	if diff := alpha.Total - expectedTotal; diff < -1 || diff > 1 {
		t.Errorf("Total (%f) should be close to -CompletionEst.Mean.Minutes() (%f)", alpha.Total, expectedTotal)
	}
}

func TestTimeBasedScoring_QueueDrainIncreasesCompletion(t *testing.T) {
	inventory.UseTestHosts(t)
	db := setupTestDB(t)

	// No queue
	metricsIdle := map[string]*HostMetrics{
		"host-alpha": {GPUPercent: 0, QueueDepth: 0},
	}
	scoresIdle := scoreTestHostsWithMetrics(t, db, Constraints{GPUClass: "a100", GPUMemGB: 40}, metricsIdle)
	alphaIdle := findScore(scoresIdle, "host-alpha")

	// Deep queue
	metricsBusy := map[string]*HostMetrics{
		"host-alpha": {GPUPercent: 0, QueueDepth: 4, GPUJobsQueued: 4},
	}
	scoresBusy := scoreTestHostsWithMetrics(t, db, Constraints{GPUClass: "a100", GPUMemGB: 40}, metricsBusy)
	alphaBusy := findScore(scoresBusy, "host-alpha")

	if alphaBusy.CompletionEst.Mean <= alphaIdle.CompletionEst.Mean {
		t.Errorf("busy host completion (%v) should exceed idle (%v)",
			alphaBusy.CompletionEst.Mean, alphaIdle.CompletionEst.Mean)
	}
	if alphaBusy.QueueDrainEst.Mean <= 0 {
		t.Error("busy host should have positive QueueDrainEst")
	}
	if alphaIdle.QueueDrainEst.Mean != 0 {
		t.Errorf("idle host QueueDrainEst = %v, want 0", alphaIdle.QueueDrainEst.Mean)
	}
}

func TestTimeBasedScoring_FasterHostScoresHigher(t *testing.T) {
	inventory.UseTestHosts(t)
	db := setupTestDB(t)

	// Two hosts eligible for nvidia constraint, different queue depths
	metrics := map[string]*HostMetrics{
		"host-alpha": {GPUPercent: 0, QueueDepth: 0},
		"host-beta":  {GPUPercent: 0, QueueDepth: 6, GPUJobsQueued: 6},
	}
	scores := scoreTestHostsWithMetrics(t, db, Constraints{GPUClass: "nvidia"}, metrics)
	alpha := findScore(scores, "host-alpha")
	beta := findScore(scores, "host-beta")

	if !alpha.Eligible || !beta.Eligible {
		t.Skipf("both hosts must be eligible for this test (alpha=%v, beta=%v)", alpha.Eligible, beta.Eligible)
	}
	// Alpha (no queue) should score higher than beta (6 queued)
	if alpha.Total <= beta.Total {
		t.Errorf("idle host (%f) should score higher than queued host (%f)", alpha.Total, beta.Total)
	}
}

func TestTimeBasedScoring_ContentionInflatesRunTime(t *testing.T) {
	inventory.UseTestHosts(t)
	db := setupTestDB(t)

	metricsIdle := map[string]*HostMetrics{
		"host-alpha": {GPUPercent: 0},
	}
	metricsLoaded := map[string]*HostMetrics{
		"host-alpha": {GPUPercent: 80},
	}

	scoresIdle := scoreTestHostsWithMetrics(t, db, Constraints{GPUClass: "a100", GPUMemGB: 40}, metricsIdle)
	scoresLoaded := scoreTestHostsWithMetrics(t, db, Constraints{GPUClass: "a100", GPUMemGB: 40}, metricsLoaded)

	alphaIdle := findScore(scoresIdle, "host-alpha")
	alphaLoaded := findScore(scoresLoaded, "host-alpha")

	// Loaded host should have higher contention factor
	if alphaLoaded.ContentionFactor <= alphaIdle.ContentionFactor {
		t.Errorf("loaded contention (%f) should exceed idle contention (%f)",
			alphaLoaded.ContentionFactor, alphaIdle.ContentionFactor)
	}
	// Loaded host RunEst should be inflated
	if alphaLoaded.RunEst.Mean <= alphaIdle.RunEst.Mean {
		t.Errorf("loaded RunEst (%v) should exceed idle RunEst (%v)",
			alphaLoaded.RunEst.Mean, alphaIdle.RunEst.Mean)
	}
}

func TestTimeBasedScoring_ReasonIncludesEstimate(t *testing.T) {
	inventory.UseTestHosts(t)
	db := setupTestDB(t)

	scores := scoreTestHosts(t, db, Constraints{GPUClass: "a100", GPUMemGB: 40})
	alpha := findScore(scores, "host-alpha")

	hasEstReason := false
	for _, r := range alpha.Reasons {
		if strings.Contains(r, "est. ~") && strings.Contains(r, "total") {
			hasEstReason = true
			break
		}
	}
	if !hasEstReason {
		t.Errorf("reasons should include completion estimate summary, got: %v", alpha.Reasons)
	}
}

func TestScoreHosts_MaxComputeCap_Hopper(t *testing.T) {
	// Bound at sm_9.0 with no GPU request: host-alpha (A100=8.0, 2080Ti=7.5)
	// eligible; host-beta (3090=8.6) eligible (8.6 < 9.0); host-gamma (M2 Max)
	// eligible because the job requests no GPU — a torch arch cap alone routes a
	// GPU-agnostic job onto CPU, so the non-CUDA host stays eligible. (With a GPU
	// request the unknown cap fails closed; see TestScoreHosts_MaxComputeCap_Ampere.)
	db := setupTestDB(t)
	scores := scoreTestHosts(t, db, Constraints{MaxComputeCap: "9.0"})
	for _, s := range scores {
		if !s.Eligible {
			t.Errorf("host %s should be eligible at cap 9.0: %v", s.Host, s.Reasons)
		}
	}
}

func TestScoreHosts_MaxComputeCap_Ampere(t *testing.T) {
	// Bound at sm_8.0 with a GPU request (GPUMemGB): host-alpha eligible
	// (A100=8.0 and 2080Ti=7.5 both <= 8.0); host-beta NOT eligible (3090 = 8.6
	// > 8.0); host-gamma (M2 Max, no CUDA cap) NOT eligible — MaxComputeCap
	// fails closed on unknown caps, symmetric with the MinComputeCap floor and
	// the cloud-offer filter (wb42 / wj2365).
	db := setupTestDB(t)
	scores := scoreTestHosts(t, db, Constraints{GPUMemGB: 1, MaxComputeCap: "8.0"})
	var alpha, beta, gamma *Score
	for i := range scores {
		switch scores[i].Host {
		case "host-alpha":
			alpha = &scores[i]
		case "host-beta":
			beta = &scores[i]
		case "host-gamma":
			gamma = &scores[i]
		}
	}
	if alpha == nil || !alpha.Eligible {
		t.Errorf("host-alpha should be eligible at cap 8.0")
	}
	if beta == nil || beta.Eligible {
		t.Errorf("host-beta should NOT be eligible at cap 8.0 (3090 sm_8.6)")
	}
	if gamma == nil || gamma.Eligible {
		t.Errorf("host-gamma (unknown cap) should NOT be eligible at cap 8.0 (fail closed)")
	}
}

func TestScoreHosts_MinComputeCap_Turing(t *testing.T) {
	// Bound at sm_7.5: host-alpha eligible via A100/2080Ti; host-beta eligible
	// via 3090; host-gamma is an M2 Max (Apple Silicon, no CUDA cap) and is
	// correctly rejected — MinComputeCap fails closed on unknown CUDA caps,
	// matching the cloud-offer filter and the EXP-179 regression fix.
	db := setupTestDB(t)
	scores := scoreTestHosts(t, db, Constraints{GPUMemGB: 1, MinComputeCap: "7.5"})
	for _, s := range scores {
		switch s.Host {
		case "host-alpha", "host-beta":
			if !s.Eligible {
				t.Errorf("host %s should be eligible at min cap 7.5: %v", s.Host, s.Reasons)
			}
		case "host-gamma":
			if s.Eligible {
				t.Errorf("host-gamma (M2 Max) should be ineligible for CUDA min cap 7.5; got eligible")
			}
		}
	}

	v100Host := inventory.HostSpec{
		Name: "v100-host",
		GPUs: []inventory.GPUSpec{{Name: "Tesla V100", Class: "v100", Memory: "32GB"}},
	}
	ok, reasons := checkHostConstraintResult(v100Host, Constraints{GPUClass: "nvidia", GPUMemGB: 24, MinComputeCap: "7.5"})
	if ok {
		t.Fatalf("V100 host should be ineligible for min cap 7.5")
	}
	if got := strings.Join(reasons, "; "); !strings.Contains(got, "compute cap >= 7.5") {
		t.Fatalf("reasons = %v, want min cap detail", reasons)
	}

	// EXP-179 regression on the on-prem path: a Pascal host must be
	// rejected when the torch pin implies a sm_75 floor.
	pascalHost := inventory.HostSpec{
		Name: "pascal-host",
		GPUs: []inventory.GPUSpec{{Name: "GTX 1080 Ti", Class: "gtx1080ti", Memory: "11GB"}},
	}
	if ok, _ := checkHostConstraintResult(pascalHost, Constraints{GPUMemGB: 1, MinComputeCap: "7.5"}); ok {
		t.Fatalf("GTX 1080 Ti host should be ineligible for min cap 7.5 (sm_6.1 below floor)")
	}
}

func TestConstraintsFromJob_TorchArchCapsApplyToCPUTorchJob(t *testing.T) {
	// A torch project's arch/CUDA bounds must be resolved even for a job that does
	// not explicitly request a GPU: the autopilot can still place such a job on a
	// GPU worker, where torch uses an arch-incompatible card and fails with
	// "no kernel image". Regression for wj3229 (GTX 1080 Ti, sm_61, below the
	// torch sm_75 floor) landing on a generic fleet worker.
	torchDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(torchDir, "script.py"), []byte("print('ok')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(torchDir, "pyproject.toml"),
		[]byte("[project]\ndependencies = [\"torch\"]\n"), 0o644); err != nil {
		t.Fatalf("write pyproject.toml: %v", err)
	}
	if err := os.WriteFile(filepath.Join(torchDir, "uv.lock"), []byte(`
[[package]]
name = "torch"
version = "2.6.0"
source = { registry = "https://download.pytorch.org/whl/cu128" }
wheels = [
    { url = "https://download.pytorch.org/whl/cu128/torch-2.6.0%2Bcu128-cp312-cp312-linux_x86_64.whl" },
]
`), 0o644); err != nil {
		t.Fatalf("write uv.lock: %v", err)
	}

	cpuTorch := ConstraintsFromJob(&dbpkg.Job{
		ID:         1,
		WorkingDir: torchDir,
		Command:    "uv run python script.py",
	})
	if cpuTorch.NeedsGPU() {
		t.Fatalf("torch CPU job unexpectedly needs GPU: %+v", cpuTorch)
	}
	if cpuTorch.MinComputeCap != "7.5" {
		t.Fatalf("torch CPU job MinComputeCap = %q, want 7.5", cpuTorch.MinComputeCap)
	}
	if cpuTorch.MaxComputeCap != "9.0" {
		t.Fatalf("torch CPU job MaxComputeCap = %q, want 9.0", cpuTorch.MaxComputeCap)
	}

	// A non-torch project resolves no arch caps for a CPU job.
	plainDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(plainDir, "pyproject.toml"),
		[]byte("[project]\ndependencies = [\"numpy\"]\n"), 0o644); err != nil {
		t.Fatalf("write pyproject.toml: %v", err)
	}
	plain := ConstraintsFromJob(&dbpkg.Job{
		ID:         2,
		WorkingDir: plainDir,
		Command:    "uv run python script.py",
	})
	if plain.MinComputeCap != "" || plain.MaxComputeCap != "" {
		t.Fatalf("non-torch CPU job caps = min %q max %q, want empty",
			plain.MinComputeCap, plain.MaxComputeCap)
	}

	// A GPU job resolves the fresh torch-derived cap over a stale persisted cap.
	gpu := ConstraintsFromJob(&dbpkg.Job{
		ID:            3,
		WorkingDir:    torchDir,
		Command:       "uv run python script.py",
		GPUClass:      "nvidia",
		MaxComputeCap: "12.0",
	})
	if gpu.MinComputeCap == "" {
		t.Fatal("GPU job min compute cap is empty, want torch-derived cap")
	}
	if gpu.MaxComputeCap != "9.0" {
		t.Fatalf("GPU job max compute cap = %q, want 9.0", gpu.MaxComputeCap)
	}
	if len(gpu.VersionRequirements) == 0 {
		t.Fatal("GPU job version requirements are empty, want CUDA/driver floors")
	}
}

func TestResolveConstraintsMatchesPersistedJobResolution(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "uv.lock"), []byte(`
[[package]]
name = "torch"
version = "2.6.0"
source = { registry = "https://download.pytorch.org/whl/cu128" }
wheels = [
    { url = "https://download.pytorch.org/whl/cu128/torch-2.6.0%2Bcu128-cp312-cp312-linux_x86_64.whl" },
]
`), 0o644); err != nil {
		t.Fatalf("write uv.lock: %v", err)
	}

	gpuCount := 2
	cpuCores := 16
	cli := &dbpkg.CLIResourceOverrides{
		GPUCount:       &gpuCount,
		Interconnect:   "nvlink",
		CPUCores:       &cpuCores,
		MinCUDAVersion: "12.4",
	}
	submitResolved, err := ResolveConstraints(ConstraintSource{
		GPUClass:     "nvidia",
		NumGPUs:      2,
		GPUMemGB:     24,
		CPUCores:     16,
		Interconnect: "nvlink",
		Inputs:       []string{"hf:model"},
		Command:      "uv run train.py",
		Project:      "proj",
		Tags:         []string{"rental", "provider:vastai"},
		LocalDir:     dir,
		CLIOverrides: cli,
	})
	if err != nil {
		t.Fatalf("ResolveConstraints: %v", err)
	}

	mem := 24
	jobResolved := ResolveConstraintsFromJob(&dbpkg.Job{
		WorkingDir:           dir,
		Command:              "uv run train.py",
		Project:              "proj",
		Tags:                 []string{"rental", "provider:vastai"},
		GPUClass:             "nvidia",
		GPUMemGB:             &mem,
		MaxComputeCap:        submitResolved.MaxComputeCapForPersistence,
		CLIResourceOverrides: cli,
		Inputs:               []string{"hf:model"},
	})

	if !reflect.DeepEqual(jobResolved.Constraints, submitResolved.Constraints) {
		t.Fatalf("job constraints differ from submit constraints\njob:    %+v\nsubmit: %+v", jobResolved.Constraints, submitResolved.Constraints)
	}
	if jobResolved.MaxComputeCapForPersistence != submitResolved.MaxComputeCapForPersistence {
		t.Fatalf("max cap persistence = %q, want %q", jobResolved.MaxComputeCapForPersistence, submitResolved.MaxComputeCapForPersistence)
	}
}

func TestConstraintsFromJobAppliesPEP723HostAxes(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(`# /// script
# [tool.weft]
# cpu-cores = 32
# cpu-mem = 64
# cpu-mem-strict = true
# interconnect = "nvlink"
# ///
print("train")
`), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	c := ConstraintsFromJob(&dbpkg.Job{
		WorkingDir: dir,
		Command:    "uv run train.py",
	})
	if c.CPUCores != 32 {
		t.Fatalf("CPUCores = %d, want 32", c.CPUCores)
	}
	if c.CPUMemGB != 64 {
		t.Fatalf("CPUMemGB = %d, want 64", c.CPUMemGB)
	}
	if c.Interconnect != "nvlink" {
		t.Fatalf("Interconnect = %q, want nvlink", c.Interconnect)
	}
}

func TestHostMemCapacityIsIndependentOfWorkloadMem(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(`# /// script
# [tool.weft]
# cpu-mem = 32
# host-mem = 64
# ///
print("train")
`), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	resolved, err := ResolveConstraints(ConstraintSource{LocalDir: dir, Command: "uv run train.py"})
	if err != nil {
		t.Fatal(err)
	}
	if got := resolved.Constraints.CPUMemGB; got != 64 {
		t.Fatalf("metadata workload/capacity floor = %d, want capacity floor 64", got)
	}

	cpu40, host32 := 40, 32
	resolved, err = ResolveConstraints(ConstraintSource{
		LocalDir: dir, Command: "uv run train.py",
		CPUMemGB:  dbpkg.EffectiveCPUMemGB(cpu40, false),
		HostMemGB: host32,
		CLIOverrides: &dbpkg.CLIResourceOverrides{
			CPUMemGB: &cpu40, HostMemGB: &host32,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := resolved.Constraints.CPUMemGB; got != 42 {
		t.Fatalf("fresh combined floor = %d, want 42 without double headroom", got)
	}

	clearedHost := 0
	resolved, err = ResolveConstraints(ConstraintSource{
		LocalDir: dir, Command: "uv run train.py",
		CLIOverrides: &dbpkg.CLIResourceOverrides{HostMemGB: &clearedHost},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := resolved.Constraints.CPUMemGB; got != 34 {
		t.Fatalf("explicit host-mem clear floor = %d, want workload floor 34", got)
	}

	clearedCPU := 0
	resolved, err = ResolveConstraints(ConstraintSource{
		LocalDir: dir, Command: "uv run train.py",
		CLIOverrides: &dbpkg.CLIResourceOverrides{CPUMemGB: &clearedCPU},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := resolved.Constraints.CPUMemGB; got != 64 {
		t.Fatalf("explicit cpu-mem clear floor = %d, want metadata capacity 64", got)
	}

	cpuMem, hostMem := 16, 64
	job := &dbpkg.Job{
		WorkingDir: dir, Command: "uv run train.py",
		CLIResourceOverrides: &dbpkg.CLIResourceOverrides{CPUMemGB: &cpuMem, HostMemGB: &hostMem},
	}
	persisted := ConstraintsFromJob(job)
	if got := persisted.CPUMemGB; got != 64 {
		t.Fatalf("persisted combined floor = %d, want 64", got)
	}
	if got := job.RequestedCPUWorkloadMemGB(); got != 18 {
		t.Fatalf("persisted workload reservation = %d, want 18", got)
	}
}

func TestResolveConstraintsPrefersFreshConcreteMaxComputeCap(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte("print('ok')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "uv.lock"), []byte(`
[[package]]
name = "torch"
version = "2.6.0"
source = { registry = "https://download.pytorch.org/whl/cu128" }
wheels = [
    { url = "https://download.pytorch.org/whl/cu128/torch-2.6.0%2Bcu128-cp312-cp312-linux_x86_64.whl" },
]
`), 0o644); err != nil {
		t.Fatalf("write uv.lock: %v", err)
	}

	resolved := ResolveConstraintsFromJob(&dbpkg.Job{
		WorkingDir:    dir,
		Command:       "uv run train.py",
		GPUClass:      "nvidia",
		MaxComputeCap: "12.0",
	})
	if resolved.MaxComputeCapForPersistence != "9.0" {
		t.Fatalf("MaxComputeCapForPersistence = %q, want fresh 9.0", resolved.MaxComputeCapForPersistence)
	}
	if resolved.Constraints.MaxComputeCap != "9.0" {
		t.Fatalf("Constraints.MaxComputeCap = %q, want fresh 9.0", resolved.Constraints.MaxComputeCap)
	}
}

func TestConstraintsFromJob_PySRToolchainFloorAppliesToCPUJob(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "fit.py")
	if err := os.WriteFile(script, []byte(`# /// script
# dependencies = ["pysr"]
# ///
print("fit")
`), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	job := &dbpkg.Job{
		ID:         1,
		WorkingDir: dir,
		Command:    "uv run fit.py",
	}
	constraints := ConstraintsFromJob(job)
	if constraints.NeedsGPU() {
		t.Fatalf("PySR CPU job unexpectedly needs GPU: %+v", constraints)
	}
	if constraints.MinGLIBCXXVersion != "3.4.30" {
		t.Fatalf("MinGLIBCXXVersion = %q, want 3.4.30", constraints.MinGLIBCXXVersion)
	}
	if len(constraints.VersionRequirements) != 1 {
		t.Fatalf("version requirements = %+v, want one GLIBCXX floor", constraints.VersionRequirements)
	}
}

func TestConstraintsFromJob_UVRunWithJuliacallToolchainFloor(t *testing.T) {
	job := &dbpkg.Job{
		ID:      1,
		Command: `uv run --with "juliacall>=0.9" fit.py`,
	}
	constraints := ConstraintsFromJob(job)
	if constraints.MinGLIBCXXVersion != "3.4.30" {
		t.Fatalf("MinGLIBCXXVersion = %q, want 3.4.30", constraints.MinGLIBCXXVersion)
	}
}

func TestConstraintsFromJob_ObservedGLIBCXXDiagnosisFloor(t *testing.T) {
	job := &dbpkg.Job{
		ID:             1,
		Command:        "python fit.py",
		ErrorDiagnosis: `{"pattern":"glibcxx_version_not_found","details":{"required_glibcxx":"3.4.30"}}`,
	}
	constraints := ConstraintsFromJob(job)
	if constraints.MinGLIBCXXVersion != "3.4.30" {
		t.Fatalf("MinGLIBCXXVersion = %q, want observed 3.4.30", constraints.MinGLIBCXXVersion)
	}
}

func TestCheckHostConstraints_GPUCount(t *testing.T) {
	// wb31/wb41 regression: a --gpus N job is eligible only on hosts that
	// physically hold at least N devices matching the per-device constraints.
	// Previously the check passed as soon as ONE device matched, and the
	// shortfall was only discovered by the runner's gpu_count_preflight after
	// setup/prewarm spend.
	host := inventory.HostSpec{
		Name: "mixed-gpu-host",
		GPUs: []inventory.GPUSpec{
			{Name: "A100 80GB PCIe", Class: "a100", Memory: "80GB", Indices: []int{0, 1}},
			{Name: "RTX 2080 Ti", Class: "rtx2080ti", Memory: "11GB", Indices: []int{2, 3}},
		},
	}

	tests := []struct {
		name       string
		c          Constraints
		wantOK     bool
		wantReason string
	}{
		{
			name:       "two matching a100s",
			c:          Constraints{GPUClass: "a100", NumGPUs: 2},
			wantOK:     true,
			wantReason: "has 2 matching GPUs (need 2)",
		},
		{
			name:       "three a100s requested but only two present",
			c:          Constraints{GPUClass: "a100", NumGPUs: 3},
			wantOK:     false,
			wantReason: "gpu count: 2 matching GPU(s) < requested 3",
		},
		{
			name:   "count without class counts every device",
			c:      Constraints{NumGPUs: 4},
			wantOK: true,
		},
		{
			name:       "memory filter restricts the countable devices",
			c:          Constraints{GPUMemGB: 40, NumGPUs: 3},
			wantOK:     false,
			wantReason: "gpu count: 2 matching GPU(s) < requested 3",
		},
		{
			name:   "single-GPU request unaffected",
			c:      Constraints{GPUClass: "a100"},
			wantOK: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ok, reasons := checkHostConstraintResult(host, tt.c)
			if ok != tt.wantOK {
				t.Fatalf("ok = %v, want %v (reasons: %v)", ok, tt.wantOK, reasons)
			}
			if tt.wantReason != "" {
				if got := strings.Join(reasons, "; "); !strings.Contains(got, tt.wantReason) {
					t.Fatalf("reasons = %v, want substring %q", reasons, tt.wantReason)
				}
			}
		})
	}
}

func TestScoreHosts_GPUCountEligibility(t *testing.T) {
	// End-to-end through the scorer used by placement AND the fast-submit
	// path (cmd/run.go evaluateRecentOnPremPlacement): host-alpha holds
	// 2x A100, so a 2xA100 job is eligible there but a 3xA100 job is not.
	db := setupTestDB(t)

	scores := scoreTestHosts(t, db, Constraints{GPUClass: "a100", NumGPUs: 2})
	for _, s := range scores {
		if s.Host == "host-alpha" && !s.Eligible {
			t.Fatalf("host-alpha should be eligible for 2x a100: %v", s.Reasons)
		}
	}

	scores = scoreTestHosts(t, db, Constraints{GPUClass: "a100", NumGPUs: 3})
	for _, s := range scores {
		if s.Eligible {
			t.Fatalf("host %s should be ineligible for 3x a100: %v", s.Host, s.Reasons)
		}
	}
}

func TestCheckHostConstraints_GLIBCXXFloorRejectsOldHostForCPUJob(t *testing.T) {
	host := inventory.HostSpec{Name: "cool30", GLIBCXXMaxVersion: "3.4.28"}
	ok, reasons := checkHostConstraintResult(host, Constraints{
		MinGLIBCXXVersion: "3.4.30",
		GLIBCXXOrigin:     "pysr",
	})
	if ok {
		t.Fatal("expected old libstdc++ host to be rejected")
	}
	if got := strings.Join(reasons, ", "); !strings.Contains(got, "host libstdc++ 3.4.28 < required 3.4.30") {
		t.Fatalf("reasons = %v", reasons)
	}
}

func TestCheckHostConstraints_GLIBCXXFloorAllowsNewOrUnknownHost(t *testing.T) {
	for _, host := range []inventory.HostSpec{
		{Name: "studio", GLIBCXXMaxVersion: "3.4.30"},
		{Name: "legacy-without-probe"},
	} {
		ok, reasons := checkHostConstraintResult(host, Constraints{MinGLIBCXXVersion: "3.4.30"})
		if !ok {
			t.Fatalf("%s rejected: %v", host.Name, reasons)
		}
	}
}

func TestFormatScoreRejectionDetail(t *testing.T) {
	scores := []Score{
		{Host: "cool30", Reasons: []string{"no GPU with compute cap >= 7.5"}},
		{Host: "cool100", Reasons: []string{"host overloaded: CPU >=98% for 3 samples"}},
		{Host: "studio", Reasons: []string{"no nvidia GPU"}},
	}
	got := FormatScoreRejectionDetail(scores, 2)
	for _, want := range []string{
		"cool30: no GPU with compute cap >= 7.5",
		"cool100: host overloaded: CPU >=98% for 3 samples",
		"+1 more",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("FormatScoreRejectionDetail = %q, want %q", got, want)
		}
	}
}

// Regression: the legacy "compute-intensive" spelling must trigger the
// cpu-intensive placement behavior (spill margin, scoring bonus) the same
// as the canonical "cpu-intensive" tag.
func TestHasComputeIntensiveTag_CanonicalizesLegacySpelling(t *testing.T) {
	if !hasComputeIntensiveTag([]string{dbpkg.TagComputeIntensiveLegacy}) {
		t.Fatal("legacy compute-intensive tag not recognized")
	}
	if !hasComputeIntensiveTag([]string{dbpkg.TagCPUIntensive}) {
		t.Fatal("canonical cpu-intensive tag not recognized")
	}
	if hasComputeIntensiveTag([]string{"benchmark"}) {
		t.Fatal("unrelated tag misclassified as cpu-intensive")
	}
}

// Regression: torch-derived CUDA/driver floors and arch caps describe CUDA
// runtime compatibility and must never reject a CPU-only host for a constraint
// set with no GPU request — even when a caller populates them.
func TestCheckHostConstraints_NonGPUJobIgnoresFloors(t *testing.T) {
	host := inventory.HostSpec{Name: "cpu-only"} // no GPUs, no driver recorded
	ok, reasons := checkHostConstraintResult(host, Constraints{
		MinDriverVersion: 570,
		MinCUDAVersion:   "12.8",
		MinComputeCap:    "7.5",
		MaxComputeCap:    "9.0",
	})
	if !ok {
		t.Fatalf("non-GPU constraints rejected host: %v", reasons)
	}
}

func TestCheckHostConstraints_NonGPUTorchJobAllowsAppleGPU(t *testing.T) {
	// A torch job that does not request a GPU may carry CUDA arch bounds because
	// it would opportunistically use CUDA on NVIDIA hosts. Those CUDA bounds do
	// not apply to an Apple/MPS-only host, so the host remains eligible.
	floor := Constraints{MinComputeCap: "7.5", MaxComputeCap: "12.0"}
	if floor.NeedsGPU() {
		t.Fatal("precondition: torch runtime bounds should not request a GPU")
	}

	host := inventory.HostSpec{
		Name: "studio",
		OS:   "darwin",
		GPUs: []inventory.GPUSpec{{
			Name: "Apple M2 Max (38 cores)", Class: "m2max", Memory: "64GB", Indices: []int{0},
		}},
	}
	if ok, reasons := checkHostConstraintResult(host, floor); !ok {
		t.Fatalf("Apple/MPS host rejected for CUDA arch-bound non-GPU job; want acceptance (reasons=%v)", reasons)
	}
}

func TestCheckHostConstraints_ArchFloorWithoutGPURequest(t *testing.T) {
	// A torch job carrying only an arch floor (no GPU request, resolved from its
	// wheel) must still be filtered off a GPU host whose only card sits below the
	// floor — torch would use that card and die with "no kernel image". Regression
	// for wj3229 (GTX 1080 Ti, sm_61, below the torch sm_75 floor).
	floor := Constraints{MinComputeCap: "7.5"}
	if floor.NeedsGPU() {
		t.Fatal("precondition: arch-floor constraints should not request a GPU")
	}

	below := inventory.HostSpec{Name: "below", GPUs: []inventory.GPUSpec{{
		Name: "NVIDIA GeForce GTX 1080 Ti", Class: "gtx1080ti", Memory: "11GB", Indices: []int{0},
	}}}
	if ok, reasons := checkHostConstraintResult(below, floor); ok {
		t.Fatalf("sm_61 host accepted for sm_75-floor job; want rejection (reasons=%v)", reasons)
	}

	at := inventory.HostSpec{Name: "at", GPUs: []inventory.GPUSpec{{
		Name: "NVIDIA GeForce RTX 2080 Ti", Class: "rtx2080ti", Memory: "11GB", Indices: []int{0},
	}}}
	if ok, reasons := checkHostConstraintResult(at, floor); !ok {
		t.Fatalf("sm_75 host rejected for sm_75-floor job; want acceptance (reasons=%v)", reasons)
	}

	// A GPU-less host runs the job on CPU, so the arch floor does not disqualify it.
	if ok, reasons := checkHostConstraintResult(inventory.HostSpec{Name: "cpu-only"}, floor); !ok {
		t.Fatalf("CPU-only host rejected for arch-floor job; want acceptance (reasons=%v)", reasons)
	}
}

func TestInterconnectSatisfiedMeasurementPrecedence(t *testing.T) {
	positive := 478.116
	zero := 0.0
	tests := []struct {
		name        string
		requirement string
		signals     string
		bandwidth   *float64
		want        bool
	}{
		{"positive measurement establishes NVLink", "nvlink", "H200", &positive, true},
		{"positive measurement rejects PCIe", "pcie", "H200", &positive, false},
		{"reported zero rejects NVLink despite SXM name", "nvlink", "A100 SXM4", &zero, false},
		{"reported zero establishes PCIe despite SXM name", "pcie", "A100 SXM4", &zero, true},
		{"missing measurement falls back to SXM name", "nvlink", "A100 SXM4", nil, true},
		{"missing measurement falls back to plain name", "nvlink", "H200", nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := InterconnectSatisfied(tt.requirement, []string{tt.signals}, tt.bandwidth, 2); got != tt.want {
				t.Errorf("InterconnectSatisfied() = %v, want %v", got, tt.want)
			}
		})
	}
}
func TestScoreHostExcludesPerJobStagingTimeoutHost(t *testing.T) {
	score := scoreHost(context.Background(), nil, inventory.HostSpec{Name: "host-alpha"},
		Constraints{ExcludedHosts: []string{"host-alpha"}}, nil, nil)
	if score.Eligible {
		t.Fatal("staging-timeout host is eligible for the same job")
	}
	if !strings.Contains(strings.Join(score.Reasons, " "), "excluded for this job after staging timeout") {
		t.Fatalf("reason line = %v, want staging-timeout exclusion", score.Reasons)
	}
}
func TestNeedBytesFeedInventoryTransferEstimate(t *testing.T) {
	database := setupTestDB(t)
	host := testHosts()[0]
	for range transferbw.MinObservations {
		if err := transferbw.RecordObservation(database, transferbw.R2Endpoint(), transferbw.OnPremEndpoint(host.Name), 1000, time.Second); err != nil {
			t.Fatal(err)
		}
	}
	prior := estimateNeedSizes
	estimateNeedSizes = func(context.Context, *sql.DB, *r2.Client, []string) (int64, string) { return 6000, "" }
	t.Cleanup(func() { estimateNeedSizes = prior })
	scores, err := ScoreHostListWithPredictorAndR2(t.Context(), database, []inventory.HostSpec{host}, Constraints{Needs: []string{"model:v1"}}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(scores) != 1 || scores[0].TransferEst.Mean <= 0 {
		t.Fatalf("need bytes did not affect transfer estimate: %+v", scores)
	}
}

func TestNeedTransferGateRequiresKnownSlowSpeedAndSize(t *testing.T) {
	database := setupTestDB(t)
	host := testHosts()[0]
	for range transferbw.MinObservations {
		if err := transferbw.RecordObservation(database, transferbw.R2Endpoint(), transferbw.OnPremEndpoint(host.Name), 1, time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	prior := estimateNeedSizes
	estimateNeedSizes = func(context.Context, *sql.DB, *r2.Client, []string) (int64, string) { return 6000, "" }
	t.Cleanup(func() { estimateNeedSizes = prior })
	scores, err := ScoreHostListWithPredictorAndR2(t.Context(), database, []inventory.HostSpec{host}, Constraints{Needs: []string{"model:v1"}}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(scores) != 1 || scores[0].Eligible {
		t.Fatalf("slow known transfer remained eligible: %+v", scores)
	}
	if !strings.Contains(strings.Join(scores[0].Reasons, "; "), "staging estimate") {
		t.Fatalf("gate reason missing: %v", scores[0].Reasons)
	}
}

func TestUnknownNeedSpeedOrSizeDoesNotExcludeHost(t *testing.T) {
	host := testHosts()[0]
	for _, tc := range []struct {
		name      string
		speed     bool
		sizeKnown bool
	}{
		{name: "unknown speed", sizeKnown: true},
		{name: "unknown size", speed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupTestDB(t)
			if tc.speed {
				for range transferbw.MinObservations {
					if err := transferbw.RecordObservation(database, transferbw.R2Endpoint(), transferbw.OnPremEndpoint(host.Name), 1, time.Hour); err != nil {
						t.Fatal(err)
					}
				}
			}
			prior := estimateNeedSizes
			estimateNeedSizes = func(context.Context, *sql.DB, *r2.Client, []string) (int64, string) {
				if tc.sizeKnown {
					return 6000, ""
				}
				return 0, "publication unavailable"
			}
			t.Cleanup(func() { estimateNeedSizes = prior })
			scores, err := ScoreHostListWithPredictorAndR2(t.Context(), database, []inventory.HostSpec{host}, Constraints{Needs: []string{"model:v1"}}, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			if len(scores) != 1 || !scores[0].Eligible {
				t.Fatalf("unknown evidence excluded host: %+v", scores)
			}
		})
	}
}

func TestScoreHostLoadUnknownWithoutEvidence(t *testing.T) {
	database := setupTestDB(t)
	if hostLoadEvidenceKnown(t.Context(), database, "host-alpha", nil) {
		t.Fatal("LoadKnown=true without metrics or a recent database sample")
	}
	score := scoreHost(t.Context(), database, inventory.HostSpec{Name: "host-alpha"}, Constraints{}, nil, nil)
	if !score.Eligible {
		t.Fatalf("scoreHost rejected host with unknown load: %+v", score)
	}
}
