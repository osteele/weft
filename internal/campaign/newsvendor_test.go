package campaign

import (
	"database/sql"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/bidding"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/estimate"
	"github.com/osteele/weft/internal/predictor"
	_ "modernc.org/sqlite"
)

func TestRecommendInstanceCountClampsToOfferGroups(t *testing.T) {
	estimates := []CostEstimate{
		newsvendorTestEstimate(2*time.Hour, 1*time.Hour, 4*time.Hour, 0.50),
		newsvendorTestEstimate(2*time.Hour, 1*time.Hour, 4*time.Hour, 0.50),
	}
	rec := RecommendInstanceCount(estimates, bidding.StrategyFast.Profile())
	if rec == nil {
		t.Fatal("expected recommendation")
	}
	if rec.Quantity != 2 {
		t.Fatalf("quantity = %d, want 2", rec.Quantity)
	}
	if rec.CriticalFractile <= 0.5 {
		t.Fatalf("critical fractile = %.3f, want fast strategy above median", rec.CriticalFractile)
	}
	if line := FormatNewsvendorRecommendation(rec); !strings.Contains(line, "launch 2 instance(s)") {
		t.Fatalf("formatted line = %q", line)
	}
}

func TestRecommendInstanceCountCheapCanChooseLowerQuantile(t *testing.T) {
	estimates := []CostEstimate{
		newsvendorTestEstimate(1*time.Hour, 30*time.Minute, 3*time.Hour, 10.0),
		newsvendorTestEstimate(1*time.Hour, 30*time.Minute, 3*time.Hour, 10.0),
		newsvendorTestEstimate(1*time.Hour, 30*time.Minute, 3*time.Hour, 10.0),
	}
	rec := RecommendInstanceCount(estimates, bidding.StrategyCheap.Profile())
	if rec == nil {
		t.Fatal("expected recommendation")
	}
	if rec.Quantity >= len(estimates) {
		t.Fatalf("quantity = %d, want cheap strategy below all groups", rec.Quantity)
	}
}

func TestRecommendInstanceCountUsesDurationQuantiles(t *testing.T) {
	estimates := []CostEstimate{
		newsvendorQuantileEstimate(1, map[string]float64{"0.5": 3600, "0.9": 3 * 3600}),
		newsvendorQuantileEstimate(2, map[string]float64{"0.5": 3600, "0.9": 3 * 3600}),
	}
	profile := bidding.ScoreProfile{ID: "test", Weights_: bidding.StrategyWeights{Cost: 1, Time: 9}}
	rec := RecommendInstanceCount(estimates, profile)
	if rec == nil {
		t.Fatal("expected recommendation")
	}
	if rec.DemandHours != 6 {
		t.Fatalf("demand hours = %.2f, want 6.00 from p90 job quantiles", rec.DemandHours)
	}
}

func TestRecommendInstanceCountUsesHybridCampaignEffect(t *testing.T) {
	estimates := []CostEstimate{
		newsvendorQuantileEstimate(1, map[string]float64{"0.5": 3600, "0.9": 3600}),
		newsvendorQuantileEstimate(2, map[string]float64{"0.5": 3600, "0.9": 3600}),
	}
	effect := &CampaignEffect{Tau2: 0.5, SigmaW2: 0.01, NCampaigns: 4}
	for i := range estimates {
		estimates[i].CampaignEffect = effect
	}
	profile := bidding.ScoreProfile{ID: "test", Weights_: bidding.StrategyWeights{Cost: 1, Time: 9}}
	rec := RecommendInstanceCount(estimates, profile)
	if rec == nil {
		t.Fatal("expected recommendation")
	}
	if rec.DemandHours <= 2.5 {
		t.Fatalf("demand hours = %.2f, want hybrid shared-effect demand above independent p90 baseline", rec.DemandHours)
	}
}

func newsvendorTestEstimate(mean, lower, upper time.Duration, rate float64) CostEstimate {
	offer := &cloud.Offer{CostPerHour: rate, GPUName: "A100"}
	return CostEstimate{
		Offer: GroupOffer{Offer: offer},
		Breakdown: estimate.Breakdown{
			Total: estimate.Estimate{Mean: mean, Lower: lower, Upper: upper},
		},
		TotalTime: mean,
	}
}

func newsvendorQuantileEstimate(id int64, quantiles map[string]float64) CostEstimate {
	offer := &cloud.Offer{CostPerHour: 1, GPUName: "A100"}
	job := &db.Job{ID: id}
	return CostEstimate{
		Group: InstanceGroup{Jobs: []*db.Job{job}},
		Offer: GroupOffer{Offer: offer},
		Breakdown: estimate.Breakdown{
			Run:   estimate.Constant(time.Hour),
			Total: estimate.Constant(time.Hour),
		},
		JobDurations: map[int64]time.Duration{id: time.Hour},
		JobDurationQuantiles: map[int64]*predictor.QuantilePrediction{
			id: &predictor.QuantilePrediction{Quantiles: quantiles, Source: "command", N: 8, MeanLog: math.Log(3600)},
		},
		TotalTime: time.Hour,
	}
}

func campaignEffectHistory(t *testing.T) *sql.DB {
	t.Helper()
	database := db.SetupTestDB(t)
	if _, err := database.Exec(`
		INSERT INTO launches (id, status, provider, created_at, resolved_gpu_name, num_gpus) VALUES
			(101, 'completed', 'vastai', 900, 'A100-SXM4-80GB', 2),
			(102, 'completed', 'vastai', 950, 'NVIDIA GeForce RTX 4090', 1);
		INSERT INTO host_info_cache (name, gpus_json, last_updated) VALUES
			('host-alpha', '[{"Index":0,"Name":"A100-SXM4-80GB","MemTotal":"81559MiB"},{"Index":1,"Name":"A100-SXM4-80GB","MemTotal":"81559MiB"}]', 1000);
		INSERT INTO jobs (id, working_dir, command) VALUES
			(1, '/tmp/proj', 'python train.py'),
			(2, '/tmp/proj', 'python train.py'),
			(3, '/tmp/proj', 'python eval.py');
		INSERT INTO job_attempts (job_id, attempt_number, host, launch_id, status, start_time, end_time, exit_code) VALUES
			(1, 1, '', 101, 'completed', 1000, 1600, 0),
			(1, 2, '', 101, 'completed', 2000, 2900, NULL),
			(1, 3, '', 101, 'failed', 3000, 3400, 2),
			(2, 1, '', 102, 'completed', 5000, 5800, 0),
			(2, 2, '', 102, 'completed', 6000, 7200, 0),
			(3, 1, 'host-alpha', NULL, 'completed', 7000, 7300, 0),
			(3, 2, '', 101, 'completed', NULL, 7500, 0),
			(3, 3, '', 101, 'completed', 7600, NULL, 0),
			(3, 4, '', 101, 'completed', 7700, 7700, 0),
			(3, 5, '', 101, 'completed', 8000, 7900, 0);
	`); err != nil {
		t.Fatalf("seed attempt history: %v", err)
	}
	return database
}

func TestEstimateCampaignEffectPreservesAttemptEligibility(t *testing.T) {
	database := campaignEffectHistory(t)
	type sample struct {
		launchID  int64
		durationS float64
	}
	rows, err := database.Query(`
		SELECT launch_id, duration_s FROM training_examples
		WHERE launch_id IS NOT NULL AND duration_s > 0
		  AND (exit_code IS NULL OR exit_code = 0)
		ORDER BY launch_id, duration_s
	`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var fromView []sample
	for rows.Next() {
		var value sample
		if err := rows.Scan(&value.launchID, &value.durationS); err != nil {
			t.Fatal(err)
		}
		fromView = append(fromView, value)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := []sample{{101, 600}, {101, 900}, {102, 800}, {102, 1200}}
	if len(fromView) != len(want) {
		t.Fatalf("view eligibility = %v, want %v", fromView, want)
	}
	for i := range want {
		if fromView[i] != want[i] {
			t.Fatalf("view sample %d = %v, want %v", i, fromView[i], want[i])
		}
	}
	effect, err := EstimateCampaignEffect(database)
	if err != nil {
		t.Fatal(err)
	}
	if effect == nil {
		t.Fatal("missing statistic for two multi-attempt launches")
	}
	sigmaW2 := math.Pow(math.Log(2.0/3.0), 2) / 2
	tau2 := math.Pow(math.Log(0.5625)/2, 2) / 2
	if effect.NCampaigns != 2 || math.Abs(effect.Tau2-tau2) > 1e-9 ||
		math.Abs(effect.SigmaW2-sigmaW2) > 1e-9 ||
		math.Abs(effect.ICC-tau2/(tau2+sigmaW2)) > 1e-9 {
		t.Fatalf("attempt eligibility changed the statistic: %+v", effect)
	}
}

func TestCachedCampaignEffectRetainsSlowEstimateUntilCompletionTTL(t *testing.T) {
	database := campaignEffectHistory(t)
	originalClock := campaignEffectNow
	t.Cleanup(func() {
		campaignEffectNow = originalClock
		campaignEffectCache.Lock()
		delete(campaignEffectCache.entries, database)
		campaignEffectCache.Unlock()
	})
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	now := base.Add(6 * time.Minute)
	firstRead := true
	campaignEffectNow = func() time.Time {
		if firstRead {
			firstRead = false
			return base
		}
		return now
	}
	initial, err := cachedCampaignEffect(database)
	if err != nil {
		t.Fatal(err)
	}
	if initial == nil {
		t.Fatal("missing initial statistic")
	}
	if _, err := database.Exec(`UPDATE job_attempts SET end_time = start_time + 2*(end_time-start_time) WHERE launch_id = 102`); err != nil {
		t.Fatal(err)
	}
	changed, err := EstimateCampaignEffect(database)
	if err != nil {
		t.Fatal(err)
	}
	if changed == nil || math.Abs(changed.Tau2-initial.Tau2) < 1e-9 {
		t.Fatal("history mutation did not change the uncached statistic")
	}
	fresh, err := cachedCampaignEffect(database)
	if err != nil {
		t.Fatal(err)
	}
	if fresh == nil || math.Abs(fresh.Tau2-initial.Tau2) > 1e-9 {
		t.Fatal("slow estimate expired before its completion-based freshness window")
	}
	now = now.Add(5 * time.Minute)
	expired, err := cachedCampaignEffect(database)
	if err != nil {
		t.Fatal(err)
	}
	if expired == nil || math.Abs(expired.Tau2-changed.Tau2) > 1e-9 {
		t.Fatal("changed history was not observed when the completion-based TTL expired")
	}
}
