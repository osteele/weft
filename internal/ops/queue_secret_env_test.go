package ops

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventoryqueue"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/secrets"
)

func TestInitialInventoryQueueResolvesSecretsBeforeExecution(t *testing.T) {
	for _, present := range []bool{true, false} {
		name := "resolved"
		if !present {
			name = "missing-reference"
		}
		t.Run(name, func(t *testing.T) {
			t.Setenv("WEFT_SECRET_BACKEND", "file")
			t.Setenv("WEFT_SECRET_STORE", filepath.Join(t.TempDir(), "secrets.json"))
			if present {
				if err := secrets.Set("queue-canary", "synthetic-queue-value"); err != nil {
					t.Fatal(err)
				}
			}
			database, store, _ := setupR2QueueNeeds(t)
			originalEnv := []string{"WEFT_SECRET_CANARY=secret:queue-canary", "WEFT_LITERAL_CANARY=literal-value"}
			id, err := RecordQueuedJob(database, QueueJobParams{
				Host: "host-alpha", WorkingDir: t.TempDir(),
				Command: `test "$WEFT_SECRET_CANARY" = 'synthetic-queue-value' && test "$WEFT_LITERAL_CANARY" = 'literal-value'`,
				EnvVars: originalEnv,
				Metadata: &db.JobMetadata{Source: &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{
					Hash:  strings.Repeat("a", 64),
					Roots: []db.JobSourcePinRootMetadata{{MountBasename: "consumer", Hash: strings.Repeat("b", 64), R2Key: "sources/root.tar.gz"}},
				}}},
			})
			if err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			mockQueueSourceSync(t, "")
			err = QueueJobToRemote(database, job, time.Second)
			if present && err != nil {
				t.Fatal(err)
			}
			if !present && err == nil {
				t.Fatal("published initial execution with an unresolved secret")
			}
			executed := 0
			for key, data := range store.objects {
				if !strings.Contains(key, "/inbox/") {
					continue
				}
				if !present {
					t.Fatal("missing credential admitted a remote queue request")
				}
				var request inventoryqueue.Request
				if err := json.Unmarshal(data, &request); err != nil {
					t.Fatal(err)
				}
				if request.Command.Op != opsqueue.OpAdd || request.Command.Job == nil {
					t.Fatalf("unexpected execution request: %+v", request.Command)
				}
				consumer := exec.Command("sh", "-c", request.Command.Job.Cmd)
				consumer.Env = append(os.Environ(), request.Command.Job.Env...)
				if output, err := consumer.CombinedOutput(); err != nil {
					t.Fatalf("consumer did not receive the resolved secret and unchanged literal: %v, %s", err, output)
				}
				executed++
			}
			if present && executed != 1 {
				t.Fatalf("executed %d published consumers, want exactly one", executed)
			}
			stored, err := db.GetJobByID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(stored.EnvVars, originalEnv) {
				t.Fatal("dispatch changed persisted secret references")
			}
		})
	}
}
