package syncorch

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
)

// TestDefaultSyncHostsIncludesIdleHostWithSettlingPublication: once a host's
// last job finishes, only its unsettled publication brings a sync pass to it.
func TestDefaultSyncHostsIncludesIdleHostWithSettlingPublication(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.toml")
	if err := os.WriteFile(cfgPath, []byte("[hosts.studio]\nqueue_transport = \"r2_pull\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(config.SetConfigPathsForTesting(cfgPath, filepath.Join(dir, "config.yaml")))
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "studio", "/tmp", "true", "finished, still uploading")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	report := fmt.Appendf(nil, `{"sequence":2,"observed_at_unix":%d,"facets":{"execution_state":"complete","required_artifacts_state":"ready","drain_state":"pending"}}`, now)
	if _, err := db.IngestAttemptPublicationReport(database, report, jobID, *job.LatestRunID); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordCompletionByID(database, jobID, 0, now); err != nil {
		t.Fatal(err)
	}

	hosts, err := DefaultSyncHosts(context.Background(), database)
	if err != nil {
		t.Fatal(err)
	}
	if len(hosts) != 1 || hosts[0] != "studio" {
		t.Fatalf("default sync hosts = %v, want [studio]", hosts)
	}
}
