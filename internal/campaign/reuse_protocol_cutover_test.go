package campaign

import (
	"context"
	"database/sql"
	"slices"
	"testing"
	"time"

	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
)

type receiverProtocolCase struct {
	name       string
	protocol   int
	heartbeat  int64
	agentReady bool
	wantReuse  bool
}

// receiverProtocolCases exercises compatible, older, unknown and stale rental
// receivers. A ready timestamp never substitutes for a compatible heartbeat.
func receiverProtocolCases(now time.Time) []receiverProtocolCase {
	freshHeartbeat := now.Add(-time.Minute).Unix()
	staleHeartbeat := now.Add(-2 * time.Hour).Unix()
	const compatible = controlplane.AgentProtocolVersion
	return []receiverProtocolCase{
		{name: "current private-workspace receiver", protocol: compatible, heartbeat: freshHeartbeat, agentReady: true, wantReuse: true},
		{name: "fresh shared-JIT protocol6 receiver", protocol: 6, heartbeat: freshHeartbeat, agentReady: true},
		{name: "fresh shared-JIT protocol6 before ready timestamp", protocol: 6, heartbeat: freshHeartbeat},
		{name: "fresh pre-handoff protocol4 receiver", protocol: 4, heartbeat: freshHeartbeat, agentReady: true},
		{name: "fresh shared-layout protocol5 receiver", protocol: 5, heartbeat: freshHeartbeat, agentReady: true},
		{name: "fresh protocol5 receiver before ready timestamp", protocol: 5, heartbeat: freshHeartbeat},
		{name: "unknown receiver protocol", heartbeat: freshHeartbeat, agentReady: true},
		{name: "missing heartbeat", agentReady: true},
		{name: "stale compatible heartbeat", protocol: compatible, heartbeat: staleHeartbeat, agentReady: true},
		{name: "stale compatible heartbeat before ready timestamp", protocol: compatible, heartbeat: staleHeartbeat},
		{name: "unobserved startup"},
		{name: "compatible heartbeat before ready timestamp", protocol: compatible, heartbeat: freshHeartbeat, wantReuse: true},
	}
}

func createReceiverProtocolLaunch(t *testing.T, database *sql.DB, status string, tc receiverProtocolCase, now time.Time) int64 {
	t.Helper()
	deadline := now.Add(time.Hour).Unix()
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:        status,
		Provider:      "vastai",
		GPUSpec:       "RTX_3090",
		GraceDeadline: &deadline,
	})
	if err != nil {
		t.Fatal(err)
	}
	if tc.agentReady {
		if err := db.SetLaunchAgentReadyAtIfUnset(database, instanceID, now.Add(-time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	if tc.heartbeat != 0 {
		if _, err := db.UpsertLaunchLiveState(database, db.LaunchLiveState{
			LaunchID:      instanceID,
			HeartbeatTS:   tc.heartbeat,
			AgentProtocol: tc.protocol,
		}); err != nil {
			t.Fatal(err)
		}
	}
	return instanceID
}

func TestFindReusableInstancesRequiresHandoffProtocol(t *testing.T) {
	now := time.Now()

	for _, status := range []string{db.LaunchStatusRunning, db.LaunchStatusGrace} {
		t.Run(status, func(t *testing.T) {
			for _, tc := range receiverProtocolCases(now) {
				t.Run(tc.name, func(t *testing.T) {
					database := db.SetupTestDB(t)
					instanceID := createReceiverProtocolLaunch(t, database, status, tc, now)

					instances, err := FindReusableInstances(context.Background(), database)
					if err != nil {
						t.Fatal(err)
					}
					gotIDs := make([]int64, 0, len(instances))
					for _, instance := range instances {
						gotIDs = append(gotIDs, instance.Instance.ID)
					}
					var wantIDs []int64
					if tc.wantReuse {
						wantIDs = []int64{instanceID}
					}
					if !slices.Equal(gotIDs, wantIDs) {
						t.Fatalf("reusable instance IDs = %v, want %v", gotIDs, wantIDs)
					}
				})
			}
		})
	}
}

// The submit path re-checks the receiver for both running and grace
// instances before any claim: an incompatible or stale receiver is refused
// with nothing claimed, and the job stays unplaced.
func TestSubmitJobsToInstanceRefusesIncompatibleReceiverBeforeClaim(t *testing.T) {
	now := time.Now()
	for _, status := range []string{db.LaunchStatusRunning, db.LaunchStatusGrace} {
		t.Run(status, func(t *testing.T) {
			for _, tc := range receiverProtocolCases(now) {
				if tc.wantReuse {
					continue
				}
				t.Run(tc.name, func(t *testing.T) {
					database := db.SetupTestDB(t)
					instanceID := createReceiverProtocolLaunch(t, database, status, tc, now)
					jobID, err := db.RecordQueuedWithGPU(database, "", testProjectDir(t), "python train.py", "job", "")
					if err != nil {
						t.Fatal(err)
					}
					result, err := SubmitJobsToInstance(context.Background(), database, &r2.Client{}, instanceID, []*db.Job{mustJob(t, database, jobID)})
					if err == nil || len(result.SubmittedJobIDs) != 0 {
						t.Fatalf("submission to %s receiver = %v, %v; want refusal", tc.name, result.SubmittedJobIDs, err)
					}
					if job := mustJob(t, database, jobID); job.LaunchID != nil {
						t.Fatalf("job claimed onto incompatible receiver %d", *job.LaunchID)
					}
				})
			}
		})
	}
}
