package ops

import (
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/opsqueue"
)

// The held destination of an open automatic handoff is pending on the target
// runner while the job's authoritative host is still the source. The stale-
// pending sweep must leave it for the handoff ledger to cancel, and must still
// cancel an entry that no open intent explains.
func TestPruneStaleRunnerPendingsKeepsTheHeldDestinationOfAnAutomaticHandoff(t *testing.T) {
	const source, target = "host-alpha", "host-beta"
	for _, tc := range []struct {
		name      string
		handoff   bool
		wantPrune bool
	}{
		{name: "pending entry explained by an open automatic handoff", handoff: true, wantPrune: false},
		{name: "pending entry queued on another host with no handoff", handoff: false, wantPrune: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			originalLoad, originalSSH := loadQueueConfig, appendQueueCommandSSH
			t.Cleanup(func() { loadQueueConfig, appendQueueCommandSSH = originalLoad, originalSSH })
			loadQueueConfig = func() (*config.Config, error) { return &config.Config{}, nil }
			var canceled []int64
			appendQueueCommandSSH = func(_ string, command opsqueue.QueueCommand, _ opsqueue.AppendCommandOptions) error {
				if command.Op == opsqueue.OpCancel {
					canceled = append(canceled, command.JobID)
				}
				return nil
			}

			jobID, err := db.RecordQueued(database, source, t.TempDir(), "python train.py", "held destination")
			if err != nil {
				t.Fatal(err)
			}
			if tc.handoff {
				if err := db.SetInventoryExecutionTargetCordoned(database, source, true, "drain"); err != nil {
					t.Fatal(err)
				}
				admission, err := db.GetInventoryHostAdmission(t.Context(), database, source)
				if err != nil || admission == nil {
					t.Fatalf("source admission = %+v, %v", admission, err)
				}
				observed := time.Now().Add(-time.Minute)
				if _, err := db.CreateMoveIntent(database, db.CreateMoveIntentParams{
					JobID:         jobID,
					TargetKind:    db.MoveTargetExisting,
					TargetHost:    target,
					CutoverPolicy: db.MoveCutoverAutomaticDrain,
					AutomaticHandoff: &db.AutomaticHandoffOpening{
						SourcePolicyGeneration: admission.Generation,
						Admission: db.AutomaticMoveQualification{
							JobID: jobID, SourceHost: source, TargetHost: target,
							ObservedAt: observed, ExpiresAt: observed.Add(time.Hour),
							Evidence: json.RawMessage(`{"fixture":"opaque-validated-native-evidence"}`),
						},
					},
				}); err != nil {
					t.Fatalf("open automatic handoff: %v", err)
				}
			}

			state := &opsqueue.RunnerState{Pending: []int64{jobID}}
			pruneStaleRunnerPendings(database, target, state, nil, nil, time.Second, slog.Default())

			pruned := len(canceled) == 1 && canceled[0] == jobID
			if pruned != tc.wantPrune {
				t.Fatalf("pruned = %t (cancels %v), want %t", pruned, canceled, tc.wantPrune)
			}
		})
	}
}
