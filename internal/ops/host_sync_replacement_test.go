package ops

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifactspec"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/ssh"
)

func TestReplacementProbeRequiresPositiveAttestation(t *testing.T) {
	need := pendingNeed{markerName: "artifact-1-file.satisfied", remotePath: "~/project/file", publisherStamp: "weft-publisher-v1:destination:identity"}
	for _, tc := range []struct {
		name      string
		row       string
		wantError bool
		wantStamp bool
	}{
		{"legacy row", "0\tartifact-1-file.satisfied\t1\t10\t-1\n", true, false},
		{"unreadable digest", "0\tartifact-1-file.satisfied\t1\t10\t-1\tunknown\n", true, false},
		{"missing destination", "0\tartifact-1-file.satisfied\t1\t-1\t-1\t1\n", false, false},
		{"stale identity or bytes", "0\tartifact-1-file.satisfied\t1\t10\t-1\t0\n", false, false},
		{"positive attestation", "0\tartifact-1-file.satisfied\t1\t10\t-1\t1\n", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockSSHFunc(t, func(string, string) (string, string, int) { return tc.row, "", 0 })
			state, err := probeRemoteNeedsState("host", []pendingNeed{need}, time.Second)
			if (err != nil) != tc.wantError {
				t.Fatalf("probe error = %v", err)
			}
			if got := state[need.stateKey()].publisherStamp != ""; got != tc.wantStamp {
				t.Fatalf("positive stamp = %v, want %v", got, tc.wantStamp)
			}
		})
	}
}

func TestCanonicalNonReplacementMarkerNeedsNeitherCompletionNorR2(t *testing.T) {
	database := db.SetupTestDB(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	producerID, err := db.RecordQueued(database, "", "/tmp/producer", "produce", "")
	if err != nil {
		t.Fatal(err)
	}
	const artifactPath = "outputs/result.bin"
	spec := fmt.Sprintf("%s:%d", artifactPath, producerID)
	root := filepath.Join(home, "project")
	marker := filepath.Join(home, ".cache", "weft", "logs", fmt.Sprintf("artifact-%d-%s.satisfied", producerID, url.PathEscape(artifactPath)))
	for path, data := range map[string]string{marker: "0\n", filepath.Join(root, artifactPath): "legacy bytes"} {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(ssh.SetRunner(func(_ string, command string) (string, string, error) {
		cmd := exec.CommandContext(t.Context(), "bash", "-c", command)
		cmd.Dir = home
		out, err := cmd.CombinedOutput()
		return string(out), "", err
	}))
	getR2 := func() (*r2.Client, error) {
		t.Fatal("ordinary satisfied marker unexpectedly required R2/publication")
		return nil, nil
	}
	for _, backend := range []string{db.BackendQueueRunner, db.BackendSlurm} {
		consumer := &db.Job{ID: producerID + 1, Host: "host-consumer", WorkingDir: root, Needs: []string{spec}}
		for pass := 0; pass < 2; pass++ {
			if failed := stageArtifactNeedsForHost(database, consumer.Host, backend, []*db.Job{consumer}, time.Second, getR2, nil); len(failed) != 0 {
				t.Fatalf("%s pass %d: %v", backend, pass, failed)
			}
		}
	}
}

// Exercise the resolver, batched shell probe, download, copy, rename and marker
// across independent passes. Only transport is replaced: S3 is loopback and
// SSH/SCP operate on a disposable local filesystem.
func TestReplacementCanonicalStagingAcrossPasses(t *testing.T) {
	for _, backend := range []string{db.BackendQueueRunner, db.BackendSlurm} {
		t.Run(backend, func(t *testing.T) {
			database, store, _ := setupR2QueueNeeds(t)
			loadQueueConfig = func() (*config.Config, error) { return &config.Config{}, nil }
			home := t.TempDir()
			t.Setenv("HOME", home)
			root := filepath.Join(home, "project")
			originalSpec, _, _ := recordNeedProducerWithoutPublication(t, database, "host-original")
			original, err := artifactspec.ParseNeedsSpec(originalSpec)
			if err != nil {
				t.Fatal(err)
			}
			publisherSpec, key, attempt := recordNeedProducerWithoutPublication(t, database, "host-publisher")
			publisher, err := artifactspec.ParseNeedsSpec(publisherSpec)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobProduces(database, publisher.Version, []string{originalSpec}); err != nil {
				t.Fatal(err)
			}
			publishNeedProducer(t, database, publisherSpec, key, attempt)
			body := []byte("published producer bytes")
			consumerHost := fmt.Sprintf("host-consumer-%d", os.Getpid())
			id, err := db.RecordQueued(database, consumerHost, root, "cat outputs/result.bin", "")
			if err != nil {
				t.Fatal(err)
			}
			prefixedNeed := fmt.Sprintf("%s:wj%d", original.Path, original.Version)
			if err := db.SetJobNeeds(database, id, []string{prefixedNeed}); err != nil {
				t.Fatal(err)
			}
			consumer, err := db.GetJobByID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			var downloads atomic.Int64
			var downloadKey atomic.Value
			downloadKey.Store(key)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.Method != http.MethodGet {
					t.Errorf("unexpected object operation %s", req.Method)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if want := "/test-bucket/" + downloadKey.Load().(string); req.URL.Path != want {
					t.Errorf("download key = %q, want %q", req.URL.Path, want)
					w.WriteHeader(http.StatusNotFound)
					return
				}
				downloads.Add(1)
				w.Header().Set("Content-Length", fmt.Sprint(len(body)))
				_, _ = w.Write(body)
			}))
			t.Cleanup(server.Close)
			client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test-bucket", AccessKeyID: "test", SecretAccessKey: "test"})
			if err != nil {
				t.Fatal(err)
			}
			getR2 := func() (*r2.Client, error) { return client, nil }
			t.Cleanup(ssh.SetRunner(func(host, command string) (string, string, error) {
				if host != consumer.Host {
					t.Fatalf("unexpected SSH host %q", host)
				}
				cmd := exec.CommandContext(t.Context(), "bash", "-c", command)
				cmd.Dir = home // An SSH session starts in the remote home directory.
				out, err := cmd.CombinedOutput()
				return string(out), "", err
			}))
			bin := t.TempDir()
			copyLog := filepath.Join(bin, "copies")
			t.Setenv("WEFT_TEST_SCP_COUNT", copyLog)
			t.Setenv("WEFT_TEST_SCP_HOST", consumerHost)
			// CopyTo invokes scp directly, not ssh's runner/exec seam.
			fakeSCP := `#!/bin/sh
previous=; last=
for arg in "$@"; do previous="$last"; last="$arg"; done
case "$last" in "$WEFT_TEST_SCP_HOST":*) target=${last#*:};; *) exit 90;; esac
case "$target" in '~/'*) target="$HOME/${target#??}";; esac
cp "$previous" "$target" || exit
printf x >> "$WEFT_TEST_SCP_COUNT"
`
			if err := os.WriteFile(filepath.Join(bin, "scp"), []byte(fakeSCP), 0o755); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			copies := func() int {
				data, _ := os.ReadFile(copyLog)
				return len(data)
			}
			dest := filepath.Join(root, original.Path)
			marker := filepath.Join(home, ".cache", "weft", "logs", fmt.Sprintf("artifact-%d-%s.satisfied", original.Version, url.PathEscape(original.Path)))
			write := func(path string, data []byte) {
				t.Helper()
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, data, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			stage := func(writes map[string]bool, want int) {
				t.Helper()
				downloadKey.Store(key)
				failed := stageArtifactNeedsForHost(database, consumer.Host, backend, []*db.Job{consumer}, 10*time.Second, getR2, writes)
				if len(failed) != 0 {
					t.Fatalf("stage failures: %v", failed)
				}
				if copies() != want || downloads.Load() != int64(want) {
					t.Fatalf("copies/downloads = %d/%d, want %d", copies(), downloads.Load(), want)
				}
				got, err := os.ReadFile(dest)
				if err != nil || string(got) != string(body) {
					t.Fatalf("destination = %q, %v", got, err)
				}
			}
			// Generic marker and same-size final/staging bytes are not provenance.
			write(marker, []byte("0\n"))
			write(dest, []byte(strings.Repeat("x", len(body))))
			write(dest+".weft-staging", []byte(strings.Repeat("y", len(body))))
			stage(nil, 1)
			stage(nil, 1)
			stage(nil, 1)

			// New physical attempt, identical bytes: transfer once again.
			attempt, err = db.CreateAttempt(database, publisher.Version, "host-publisher", nil, db.StatusRunning)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE job_attempts SET status = 'completed', exit_code = 0, end_time = ? WHERE id = ?`, time.Now().Unix(), attempt); err != nil {
				t.Fatal(err)
			}
			key = r2keys.JobAttemptOutputsPrefix(publisher.Version, attempt) + original.Path
			publishNeedProducer(t, database, publisherSpec, key, attempt)
			stage(nil, 2)
			stage(nil, 2)

			// Same attempt, changed authoritative payload binding.
			publication, err := db.GetAttemptPublicationState(database, attempt)
			if err != nil {
				t.Fatal(err)
			}
			key = r2keys.JobAttemptArtifactFilesPrefix(publisher.Version, attempt) + original.Path
			publication.Sequence++
			publication.Artifacts[0].PayloadKey = key
			store.objects[key] = body
			if _, err := db.UpsertAttemptPublicationState(database, publication); err != nil {
				t.Fatal(err)
			}
			stage(nil, 3)
			stage(nil, 3)

			// A source overwrite may survive an earlier failed pass. Preserve
			// size/mtime and omit sourceWrites: durable evidence must notice.
			info, err := os.Stat(dest)
			if err != nil {
				t.Fatal(err)
			}
			write(dest, []byte(strings.Repeat("s", len(body))))
			if err := os.Chtimes(dest, info.ModTime(), info.ModTime()); err != nil {
				t.Fatal(err)
			}
			stage(nil, 4)
			stage(nil, 4)
			stage(map[string]bool{"~/project": true}, 5)
			stage(nil, 5)
			if err := os.Remove(dest); err != nil {
				t.Fatal(err)
			}
			stage(nil, 6)
			stage(nil, 6)

			// A peer-held transfer is pending, not dispatch-failure backoff.
			write(dest, []byte(strings.Repeat("s", len(body))))
			scope := needsStageLeaseScope(consumer.Host, filepath.Base(marker))
			if ok, err := db.AcquireAutoLease(t.Context(), database, scope, "peer", time.Minute); err != nil || !ok {
				t.Fatalf("peer lease = %v, %v", ok, err)
			}
			failed := stageArtifactNeedsForHost(database, consumer.Host, backend, []*db.Job{consumer}, 10*time.Second, getR2, nil)
			if !errors.Is(failed[id], errArtifactNeedsInFlight) || copies() != 6 || downloads.Load() != 6 {
				t.Fatalf("peer transfer: failures=%v copies=%d downloads=%d", failed, copies(), downloads.Load())
			}
			var failures int
			if err := database.QueryRow(`SELECT COUNT(*) FROM lifecycle_events WHERE job_id = ? AND event_kind = ?`, id, db.EventQueueDispatchFailed).Scan(&failures); err != nil || failures != 0 {
				t.Fatalf("peer dispatch failures = %d, %v", failures, err)
			}
			if err := db.ReleaseAutoLease(database, scope, "peer"); err != nil {
				t.Fatal(err)
			}
			stage(nil, 7)
			stage(nil, 7)

			// A newer declaring publisher also supersedes the installed stamp.
			publisherSpec, key, attempt = recordNeedProducerWithoutPublication(t, database, "host-new-publisher")
			publisher, err = artifactspec.ParseNeedsSpec(publisherSpec)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobProduces(database, publisher.Version, []string{originalSpec}); err != nil {
				t.Fatal(err)
			}
			publishNeedProducer(t, database, publisherSpec, key, attempt)
			stage(nil, 8)
			stage(nil, 8)

			// A host-wide version marker must retain provenance for both trees,
			// rather than causing alternating full transfers on successive ticks.
			otherID, err := db.RecordQueued(database, consumer.Host, filepath.Join(home, "other-project"), consumer.Command, "")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobNeeds(database, otherID, []string{originalSpec}); err != nil {
				t.Fatal(err)
			}
			other, err := db.GetJobByID(database, otherID)
			if err != nil {
				t.Fatal(err)
			}
			for pass := 0; pass < 3; pass++ {
				failed := stageArtifactNeedsForHost(database, consumer.Host, backend, []*db.Job{consumer, other}, 10*time.Second, getR2, nil)
				if len(failed) != 0 || copies() != 9 || downloads.Load() != 9 {
					t.Fatalf("two destinations pass %d: failures=%v copies=%d downloads=%d", pass, failed, copies(), downloads.Load())
				}
			}
			stage(nil, 9)

			for _, status := range []string{db.PublicationStateFailed, db.PublicationStatePending, db.PublicationStateUnknown} {
				// Terminal publication is monotonic; use a fresh authoritative
				// attempt rather than attempting to downgrade a ready row.
				attempt, err = db.CreateAttempt(database, publisher.Version, "host-new-publisher", nil, db.StatusRunning)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := database.Exec(`UPDATE job_attempts SET status = 'completed', exit_code = 0, end_time = ? WHERE id = ?`, time.Now().Unix(), attempt); err != nil {
					t.Fatal(err)
				}
				key = r2keys.JobAttemptOutputsPrefix(publisher.Version, attempt) + original.Path
				store.objects[key] = body // Object presence cannot override negative evidence.
				publication.AttemptID, publication.JobID, publication.Sequence = attempt, publisher.Version, 1
				publication.Artifacts[0].State, publication.Artifacts[0].PayloadKey = status, key
				if _, err := db.UpsertAttemptPublicationState(database, publication); err != nil {
					t.Fatal(err)
				}
				failed := stageArtifactNeedsForHost(database, consumer.Host, backend, []*db.Job{consumer}, 10*time.Second, getR2, nil)
				if failed[id] == nil || copies() != 9 || downloads.Load() != 9 {
					t.Fatalf("%s publication reused stamped destination: %v", status, failed)
				}
			}
		})
	}
}
