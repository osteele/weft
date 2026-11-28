package ops

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/placementintent"
)

// A wedged host is auto-cordoned and its queued jobs are returned to the
// unplaced pool. A pool-intent job must stay queued there instead: it has no
// Host override to bring it back, so ordinary placement would send it to any
// host without qualification. Because it then waits on a wedged host, its
// placement reason must say so, once however often the wedge is handled.
func TestSourceSyncWedgeLeavesPoolIntentJobsQueuedAndExplainsWhy(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "wedge-host"
	poolJobID, err := db.RecordQueued(database, host, "/tmp", "echo pool", "pool intent job")
	if err != nil {
		t.Fatalf("record pool job: %v", err)
	}
	overrides := &db.CLIResourceOverrides{HostPlacementIntent: &placementintent.Intent{Mode: "pool"}}
	if err := db.SetJobCLIResourceOverrides(database, poolJobID, overrides); err != nil {
		t.Fatalf("attach intent: %v", err)
	}
	plainJobID, err := db.RecordQueued(database, host, "/tmp", "echo plain", "ordinary job")
	if err != nil {
		t.Fatalf("record ordinary job: %v", err)
	}
	mockSSHFunc(t, func(_, _ string) (string, string, int) { return "", "", 0 })

	recordWedgeStreak(t, database, host, sourceSyncWedgeThreshold)
	maybeHandleSourceSyncWedge(database, host, slog.Default())
	// The wedge is handled again on a later pass.
	unplaceQueuedInventoryJobsOnHost(database, host, slog.Default())

	cordoned, _, err := db.IsInventoryExecutionTargetCordoned(t.Context(), database, host)
	if err != nil {
		t.Fatalf("cordon lookup: %v", err)
	}
	if !cordoned {
		t.Fatal("host was not auto-cordoned after the wedge threshold")
	}
	pool, err := db.GetJobByID(database, poolJobID)
	if err != nil {
		t.Fatal(err)
	}
	if !pool.HasInventoryHost() || pool.Host != host {
		t.Fatalf("pool-intent job was unplaced from %s (host=%q): only the qualified relocation may move it", host, pool.Host)
	}
	held := 0
	for _, reason := range pool.PlacementReasons {
		if strings.Contains(reason, "held on "+host+": source sync wedged") {
			held++
		}
	}
	if held != 1 {
		t.Fatalf("pool-intent job has %d held reasons, want exactly 1 (reasons: %v)", held, pool.PlacementReasons)
	}
	plain, err := db.GetJobByID(database, plainJobID)
	if err != nil {
		t.Fatal(err)
	}
	if plain.HasInventoryHost() {
		t.Fatalf("job without an intent was not replanned off %s (host=%q)", host, plain.Host)
	}
}
