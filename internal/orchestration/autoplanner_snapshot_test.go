package orchestration

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
)

func TestOfferRefreshFailureCannotReviveExpiredPriceEvidence(t *testing.T) {
	for _, mode := range []string{"client unavailable", "provider failure"} {
		t.Run(mode, func(t *testing.T) {
			database := db.SetupTestDB(t)
			memory := 24
			jobID, err := ops.RecordQueuedJob(database, ops.QueueJobParams{
				WorkingDir: t.TempDir(), Command: "python train.py", GPUClass: "nvidia", GPUMemGB: &memory,
			})
			if err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			cfg := config.DefaultConfig()
			groups, err := autoPilotOfferSnapshotGroups(context.Background(), database, cfg, []*db.Job{job})
			if err != nil {
				t.Fatal(err)
			}
			if len(groups) == 0 {
				t.Fatal("fixture did not create a placement candidate")
			}
			originalClients := autoPilotBuildCloudClients
			autoPilotOfferSnapshotCache.Lock()
			originalCache := autoPilotOfferSnapshotCache.entries
			autoPilotOfferSnapshotCache.entries = make(map[string]autoPilotOfferSnapshotEntry)
			autoPilotOfferSnapshotCache.Unlock()
			t.Cleanup(func() {
				autoPilotBuildCloudClients = originalClients
				autoPilotOfferSnapshotCache.Lock()
				autoPilotOfferSnapshotCache.entries = originalCache
				autoPilotOfferSnapshotCache.Unlock()
			})
			providerErr := errors.New("private provider quote unavailable")
			autoPilotBuildCloudClients = func(*config.Config) ([]cloud.Client, error) {
				if mode == "client unavailable" {
					return nil, providerErr
				}
				return []cloud.Client{&cloud.MockClient{
					ProviderVal:      cloud.ProviderVastai,
					SearchOffersFunc: func(cloud.OfferConstraints) ([]cloud.Offer, error) { return nil, providerErr },
				}}, nil
			}
			seed := func(age time.Duration) {
				autoPilotOfferSnapshotCache.Lock()
				defer autoPilotOfferSnapshotCache.Unlock()
				for _, group := range groups {
					key := campaign.GroupRawOfferCacheKey(group, cfg.CampaignReliability())
					autoPilotOfferSnapshotCache.entries[key] = autoPilotOfferSnapshotEntry{
						raw:       campaign.GroupRawOffers{Group: group, Offers: []cloud.Offer{{Provider: cloud.ProviderVastai, ProviderID: "old-over-cap", GPUName: "RTX 4090", GPUMemGB: 24, CostPerHour: 2}}},
						fetchedAt: time.Now().Add(-age),
					}
				}
			}
			seed(0)
			fresh, err := fetchAutoPilotOfferSnapshot(context.Background(), database, cfg, []*db.Job{job})
			if err != nil {
				t.Fatal(err)
			}
			for _, raw := range fresh {
				if raw.Err != nil || len(raw.Offers) != 1 || raw.Offers[0].ProviderID != "old-over-cap" {
					t.Fatalf("fresh cache positive control: %+v", raw)
				}
			}
			seed(2 * cfg.AutopilotOfferSnapshotTTL())
			stale, err := fetchAutoPilotOfferSnapshot(context.Background(), database, cfg, []*db.Job{job})
			if err != nil {
				t.Fatal(err)
			}
			for _, raw := range stale {
				if !errors.Is(raw.Err, campaign.ErrOfferSnapshotUnavailable) || len(raw.Offers) != 0 {
					t.Fatalf("expired price evidence revived after %s: error=%v offers=%+v", mode, raw.Err, raw.Offers)
				}
			}
		})
	}
}
