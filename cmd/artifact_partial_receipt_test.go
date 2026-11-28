package cmd

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

func TestCloudDownloadReceiptSurvivesArtifactRegistrationFailure(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())
	localDir := t.TempDir()
	jobID, err := db.RecordQueued(database, "host-alpha", localDir, "true", "partial download receipt")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("recorded attempt: job=%v err=%v", job, err)
	}
	runID := *job.LatestRunID
	newerRunID, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	prefix := r2keys.JobAttemptOutputsPrefix(jobID, runID)
	paths := []string{"output/first.txt", "output/second.txt"}
	bodies := []string{"first output", "second output"}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodGet && req.URL.Query().Get("list-type") == "2" {
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0"?><ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated>`)
			for i, path := range paths {
				key := prefix + path
				if strings.HasPrefix(key, req.URL.Query().Get("prefix")) {
					fmt.Fprintf(w, "<Contents><Key>%s</Key><Size>%d</Size></Contents>", key, len(bodies[i]))
				}
			}
			fmt.Fprint(w, "</ListBucketResult>")
			return
		}
		for i, path := range paths {
			if req.URL.Path == "/test-bucket/"+prefix+path {
				w.Header().Set("Content-Length", fmt.Sprint(len(bodies[i])))
				if req.Method != http.MethodHead {
					fmt.Fprint(w, bodies[i])
				}
				return
			}
		}
		http.NotFound(w, req)
	}))
	t.Cleanup(server.Close)
	client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test-bucket", AccessKeyID: "fixture", SecretAccessKey: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`CREATE TRIGGER refuse_first_download_receipt BEFORE INSERT ON artifacts
		WHEN NEW.path = 'output/first.txt'
		BEGIN SELECT RAISE(ABORT, 'fixture metadata write refusal'); END`); err != nil {
		t.Fatal(err)
	}

	result, err := downloadCloudPrefix(database, client, prefix, localDir, jobID, runID)
	if err == nil {
		t.Fatal("metadata registration failure was hidden")
	}
	if result.Downloaded != 2 || result.DownloadedBytes != int64(len(bodies[0])+len(bodies[1])) || result.Added != 1 {
		t.Fatalf("partial receipt = %+v, want both transfers and only the later registered output", result)
	}
	for i, path := range paths {
		body, err := os.ReadFile(filepath.Join(localDir, filepath.FromSlash(path)))
		if err != nil || string(body) != bodies[i] {
			t.Fatalf("downloaded %s = %q, err=%v", path, body, err)
		}
	}
	rows, err := db.ListArtifactsByRun(database, runID)
	if err != nil || len(rows) != 1 || rows[0].Path != paths[1] {
		t.Fatalf("registered outputs after partial failure = %+v, err=%v", rows, err)
	}
	if _, err := database.Exec(`DROP TRIGGER refuse_first_download_receipt`); err != nil {
		t.Fatal(err)
	}
	result, err = downloadCloudPrefix(database, client, prefix, localDir, jobID, runID)
	if err != nil || result.Downloaded != 2 || result.Added != 2 {
		t.Fatalf("recovery receipt = %+v, err=%v", result, err)
	}
	rows, err = db.ListArtifactsByRun(database, runID)
	if err != nil || len(rows) != 2 {
		t.Fatalf("recovered attempt artifacts = %+v, err=%v", rows, err)
	}
	newerRows, err := db.ListArtifactsByRun(database, newerRunID)
	if err != nil || len(newerRows) != 0 {
		t.Fatalf("download was attributed to newer attempt: rows=%+v err=%v", newerRows, err)
	}
}
