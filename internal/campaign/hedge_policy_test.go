package campaign

import (
	"context"
	"math"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/osteele/weft/internal/bidding"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
)

func TestHedgeGroupRequiresEveryJobToAuthorizeDuplication(t *testing.T) {
	safe := &db.Job{Tags: []string{"hedge-safe"}}
	for _, tc := range []struct {
		name string
		jobs []*db.Job
		want bool
	}{
		{"empty", nil, false},
		{"safe", []*db.Job{safe, safe}, true},
		{"mixed", []*db.Job{safe, {}}, false},
		{"missing", []*db.Job{safe, nil}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := hedgeGroupEligible(InstanceGroup{Jobs: tc.jobs}); got != tc.want {
				t.Fatalf("eligible = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestHedgeOfferAdmission(t *testing.T) {
	h := config.HedgeConfig{Enabled: true, MaxCostPerHour: 0.25}
	base := cloud.Offer{Provider: cloud.ProviderVastai, MachineID: "machine-a", GPUName: "RTX_3090", CostPerHour: 0.20}
	for _, tc := range []struct {
		name string
		edit func(*cloud.Offer)
		want bool
	}{
		{"cheap", func(o *cloud.Offer) {}, true},
		{"price boundary", func(o *cloud.Offer) { o.CostPerHour = .25 }, true},
		{"over price", func(o *cloud.Offer) { o.CostPerHour = math.Nextafter(.25, 1) }, false},
		{"unknown price", func(o *cloud.Offer) { o.CostPerHour = 0 }, false},
		{"negative price", func(o *cloud.Offer) { o.CostPerHour = -.1 }, false},
		{"nan price", func(o *cloud.Offer) { o.CostPerHour = math.NaN() }, false},
		{"infinite price", func(o *cloud.Offer) { o.CostPerHour = math.Inf(1) }, false},
		{"unknown machine", func(o *cloud.Offer) { o.MachineID = "  " }, false},
		{"unknown provider", func(o *cloud.Offer) { o.Provider = "" }, false},
		{"unknown GPU", func(o *cloud.Offer) { o.GPUName = "" }, false},
		{"cheap A100 PCIe", func(o *cloud.Offer) { o.GPUName = "NVIDIA A100-PCIE-40GB" }, false},
		{"cheap A100 SXM", func(o *cloud.Offer) { o.GPUName = "A100_SXM4" }, false},
		{"cheap H200", func(o *cloud.Offer) { o.GPUName = "NVIDIA H200 SXM" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			offer := base
			tc.edit(&offer)
			if got := hedgeOfferEligible(h, offer); got != tc.want {
				t.Fatalf("eligible = %v, want %v for %+v", got, tc.want, offer)
			}
		})
	}
	if hedgeOfferEligible(config.HedgeConfig{}, base) {
		t.Fatal("disabled hedging admitted an offer")
	}
	base.GPUName = "A100_SXM4"
	h.ExcludedGPUClasses = []string{}
	if !hedgeOfferEligible(h, base) {
		t.Fatal("explicitly empty exclusion list did not permit price-only policy")
	}
	h.ExcludedGPUClasses = []string{"ampere"}
	if hedgeOfferEligible(h, base) {
		t.Fatal("generation exclusion did not use placement GPU matching")
	}
}

func TestHedgeDeadlineReservesWholeCohortBudget(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	h := config.HedgeConfig{Enabled: true, Count: 3, MaxCostPerHour: .25, MaxSpeculativeCost: .05, MaxStartupMinutes: 20}
	offers := []cloud.Offer{
		{Provider: cloud.ProviderVastai, MachineID: "a", GPUName: "RTX_3090", CostPerHour: .20},
		{Provider: cloud.ProviderVastai, MachineID: "b", GPUName: "RTX_3090", CostPerHour: .20},
		{Provider: cloud.ProviderVastai, MachineID: "c", GPUName: "RTX_3090", CostPerHour: .20},
	}
	deadline := hedgeStartupDeadline(h, offers, now)
	// Floating point can conservatively round down one second.
	if d := deadline.Sub(now); d > 5*time.Minute || d < 5*time.Minute-time.Second {
		t.Fatalf("whole-cohort budget deadline = %v, want <=5m", d)
	}
	h.MaxSpeculativeCost = 1
	if got := hedgeStartupDeadline(h, offers, now); !got.Equal(now.Add(20 * time.Minute)) {
		t.Fatalf("startup ceiling = %v, want %v", got, now.Add(20*time.Minute))
	}
	offers[1].MachineID = "a"
	if got := hedgeStartupDeadline(h, offers, now); got.After(now) {
		t.Fatalf("same physical machine authorized until %v", got)
	}
	offers[1].Provider = cloud.ProviderRunpod
	if got := hedgeStartupDeadline(h, offers, now); !got.After(now) {
		t.Fatal("provider-local machine IDs collided across providers")
	}
	h.Count = 2
	if got := hedgeStartupDeadline(h, offers, now); got.After(now) {
		t.Fatal("cohort exceeded the configured multiplicity")
	}
}

func TestHedgeBudgetSimulationNeverOverauthorizes(t *testing.T) {
	rng := rand.New(rand.NewPCG(71531, 90717))
	for scenario := range 2000 {
		count := 2 + rng.IntN(2)
		h := config.HedgeConfig{Enabled: true, Count: count, MaxCostPerHour: .25, MaxSpeculativeCost: .001 + rng.Float64(), MaxStartupMinutes: 1 + rng.IntN(120)}
		now := time.Unix(1_800_000_000, rng.Int64N(int64(time.Second)))
		offers := make([]cloud.Offer, count)
		var rate float64
		for i := range offers {
			offers[i] = cloud.Offer{Provider: cloud.ProviderVastai, MachineID: string(rune('a' + i)), GPUName: "RTX_3090", CostPerHour: .01 + .24*rng.Float64()}
			rate += offers[i].CostPerHour
		}
		deadline := hedgeStartupDeadline(h, offers, now)
		window := deadline.Sub(now)
		if window.Hours()*rate > h.MaxSpeculativeCost+1e-12 || window > time.Duration(h.MaxStartupMinutes)*time.Minute {
			t.Fatalf("scenario %d authorizes %v at $%g/h against $%g and %dm", scenario, window, rate, h.MaxSpeculativeCost, h.MaxStartupMinutes)
		}
		if !deadline.After(now) {
			t.Fatalf("scenario %d rejected feasible bounded cohort", scenario)
		}
	}
}

type hedgeOfferSearchFixture struct {
	cloud.Client
	offers []cloud.Offer
}

func (c hedgeOfferSearchFixture) Provider() cloud.Provider { return cloud.ProviderVastai }

func (c hedgeOfferSearchFixture) SearchOffers(cloud.OfferConstraints) ([]cloud.Offer, error) {
	return append([]cloud.Offer(nil), c.offers...), nil
}

func TestHedgeOfferSelectionFiltersBeforeTruncatingRankedCandidates(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp", "true", "hedge search")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AddJobTag(database, jobID, "hedge-safe"); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	primary := cloud.Offer{Provider: cloud.ProviderVastai, ProviderID: "primary", MachineID: "machine-a", GPUName: "RTX_3090", NumGPUs: 1, GPUMemGB: 24, CostPerHour: .01, Reliability: .99, DLPerf: 100}
	sameMachine := primary
	sameMachine.ProviderID = "same-machine-cheaper"
	sameMachine.CostPerHour = .005
	excluded := primary
	excluded.ProviderID, excluded.MachineID, excluded.GPUName = "excluded-family", "machine-b", "A100"
	excluded.CostPerHour = .008
	distinct := primary
	distinct.ProviderID, distinct.MachineID, distinct.CostPerHour = "distinct", "machine-c", .02
	client := hedgeOfferSearchFixture{offers: []cloud.Offer{sameMachine, excluded, distinct}}
	cfg := &config.Config{}
	cfg.Campaign.Hedge.Enabled = true
	cfg.Campaign.Hedge.Count = 2
	offers, deadline := hedgeOffersForGroup(context.Background(), database, cfg, InstanceGroup{Jobs: []*db.Job{job}}, primary, []cloud.Client{client}, nil, bidding.SelectionStrategy("cheap"), 0, nil, nil)
	if len(offers) != 2 || offers[1].MachineID != distinct.MachineID || !deadline.After(time.Now()) {
		t.Fatalf("valid distinct rental hidden by cheaper ineligible offers: offers=%+v deadline=%v", offers, deadline)
	}
}

func TestHedgeOfferSelectionFindsKnownMachinesWhenOrdinaryPrimaryIsUnknown(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp", "true", "hedge known alternatives")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AddJobTag(database, jobID, "hedge-safe"); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	primary := cloud.Offer{Provider: cloud.ProviderRunpod, ProviderID: "unknown-machine", GPUName: "RTX_3070", NumGPUs: 1, GPUMemGB: 8, CostPerHour: .01, Reliability: .99, DLPerf: 100}
	first := cloud.Offer{Provider: cloud.ProviderVastai, ProviderID: "known-first", MachineID: "machine-a", GPUName: "RTX_3070", NumGPUs: 1, GPUMemGB: 8, CostPerHour: .02, Reliability: .99, DLPerf: 100}
	second := first
	second.ProviderID, second.MachineID, second.CostPerHour = "known-second", "machine-b", .03
	client := hedgeOfferSearchFixture{offers: []cloud.Offer{first, second}}
	cfg := &config.Config{}
	cfg.Campaign.Hedge.Enabled = true
	cfg.Campaign.Hedge.Count = 2
	offers, deadline := hedgeOffersForGroup(context.Background(), database, cfg, InstanceGroup{Jobs: []*db.Job{job}}, primary, []cloud.Client{client}, nil, bidding.SelectionStrategy("cheap"), 0, nil, nil)
	if len(offers) != 2 || offers[0].MachineID != first.MachineID || offers[1].MachineID != second.MachineID || !deadline.After(time.Now()) {
		t.Fatalf("known distinct alternatives were suppressed by an unidentifiable primary: offers=%+v deadline=%v", offers, deadline)
	}
}
