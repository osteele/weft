package cmd

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

type payloadPruneFixture struct {
	path    string
	digest  string
	content []byte
}

func runPayloadPruneForTest(t *testing.T, apply bool) (payloadPruneJSONDocument, error) {
	t.Helper()
	previousApply, previousJSON := artifactPayloadPruneApply, artifactPayloadPruneJSON
	t.Cleanup(func() { artifactPayloadPruneApply, artifactPayloadPruneJSON = previousApply, previousJSON })
	artifactPayloadPruneApply, artifactPayloadPruneJSON = apply, true
	var out bytes.Buffer
	command := &cobra.Command{}
	command.SetOut(&out)
	runErr := runArtifactPayloadPrune(command, nil)
	var doc payloadPruneJSONDocument
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		t.Fatalf("decode prune JSON: %v\n%s", err, out.String())
	}
	if doc.Version != 1 || doc.Kind != "payload_prune" || doc.Report == nil {
		t.Fatalf("prune document identity = %+v", doc)
	}
	return doc, runErr
}

func pruneEntry(t *testing.T, doc payloadPruneJSONDocument, rel string) artifacts.PayloadEntry {
	t.Helper()
	for _, entry := range doc.Report.Entries {
		if entry.Path == rel {
			return entry
		}
	}
	t.Fatalf("no prune entry for %s", rel)
	return artifacts.PayloadEntry{}
}

// The explicit prune sweeps the whole backlog: it removes abandoned staging
// and remote-backed or finished bodies, keeps draft/queued sole-copy packets
// and explicit artifacts' unverified bytes, and changes nothing in dry run.
func TestArtifactPayloadPruneDryRunThenApply(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	dataRoot, err := artifacts.LocalArtifactsDir()
	if err != nil {
		t.Fatal(err)
	}
	payloadRoot := filepath.Join(dataRoot, "payloads")
	stagingDir := filepath.Join(payloadRoot, "staging")
	if err := os.MkdirAll(stagingDir, 0o700); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-72 * time.Hour)
	write := func(label string) payloadPruneFixture {
		content := []byte("submission packet " + label)
		digest := fmt.Sprintf("%x", sha256.Sum256(content))
		path := filepath.Join(payloadRoot, digest)
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
		return payloadPruneFixture{path: path, digest: digest, content: content}
	}
	associate := func(jobID int64, f payloadPruneFixture) {
		if err := db.InsertJobPayload(database, db.JobPayload{
			JobID: jobID, Name: "input", StoredPath: filepath.Join("payloads", f.digest),
			SizeBytes: int64(len(f.content)), SHA256: f.digest, R2Key: "assets/" + f.digest,
		}); err != nil {
			t.Fatal(err)
		}
	}
	queued := func() int64 {
		id, err := db.RecordQueuedWithGPU(database, "host-alpha", "/tmp/project", "true", "", "")
		if err != nil {
			t.Fatal(err)
		}
		return id
	}

	draftPacket := write("draft")
	draftID, err := db.RecordDraftJobWithGPU(database, "host-alpha", "/tmp/project", "true", "", "")
	if err != nil {
		t.Fatal(err)
	}
	associate(draftID, draftPacket)
	queuedPacket := write("queued")
	associate(queued(), queuedPacket)
	publishedPacket := write("published")
	associate(queued(), publishedPacket)
	finishedPacket := write("finished")
	finishedID := queued()
	if _, err := database.Exec(`UPDATE jobs SET requested_status = 'canceled' WHERE id = ?`, finishedID); err != nil {
		t.Fatal(err)
	}
	associate(finishedID, finishedPacket)
	explicitAsset := write("explicit")
	if err := db.UpsertNamedAsset(database, db.NamedAsset{Name: "corpus", ContentHash: explicitAsset.digest, SizeBytes: int64(len(explicitAsset.content)), ContentType: "file", TargetPath: "data/corpus"}); err != nil {
		t.Fatal(err)
	}
	orphan := write("orphan")

	// An abandoned capture stage of this protocol: a free lease past grace.
	abandonedBody := filepath.Join(stagingDir, "p-abandoned")
	abandonedLease := abandonedBody + ".lease"
	if err := os.WriteFile(abandonedBody, []byte("crashed submission"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(abandonedLease, []byte(fmt.Sprintf(`{"version":1,"kind":"capture","phase":"created","pid":1,"created_unix":%d}`, old.Unix())), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{abandonedBody, abandonedLease} {
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
	}
	unrelated := filepath.Join(payloadRoot, "notes.txt")
	if err := os.WriteFile(unrelated, []byte("not ours"), 0o600); err != nil {
		t.Fatal(err)
	}

	store := &memoryPayloadStore{objects: map[string][]byte{"assets/" + publishedPacket.digest: publishedPacket.content}}
	previousRemote := buildPayloadPruneRemote
	buildPayloadPruneRemote = func() (artifacts.PayloadRemote, error) { return store, nil }
	t.Cleanup(func() { buildPayloadPruneRemote = previousRemote })

	type expectation struct {
		rel      string
		eligible bool
		reason   string
	}
	expect := []expectation{
		{filepath.Join("payloads", draftPacket.digest), false, "accepted_packet_sole_copy"},
		{filepath.Join("payloads", queuedPacket.digest), false, "accepted_packet_sole_copy"},
		{filepath.Join("payloads", publishedPacket.digest), true, "remote_verified"},
		{filepath.Join("payloads", finishedPacket.digest), false, "accepted_packet_sole_copy"},
		{filepath.Join("payloads", explicitAsset.digest), false, "explicit_artifact_sole_copy"},
		{filepath.Join("payloads", orphan.digest), true, "unreferenced_inactive"},
		{filepath.Join("payloads", "staging", "p-abandoned"), true, "abandoned_capture_stage"},
		{filepath.Join("payloads", "notes.txt"), false, "unrecognized_entry"},
	}
	all := []string{draftPacket.path, queuedPacket.path, publishedPacket.path, finishedPacket.path, explicitAsset.path, orphan.path, abandonedBody, abandonedLease, unrelated}

	dry, err := runPayloadPruneForTest(t, false)
	if err != nil {
		t.Fatalf("dry run: %v", err)
	}
	if !dry.DryRun || dry.Remote != "configured" || !dry.Report.Complete {
		t.Fatalf("dry run document = %+v", dry)
	}
	var wantEligible int64
	for _, want := range expect {
		entry := pruneEntry(t, dry, want.rel)
		wantOutcome := artifacts.PayloadOutcomeRetained
		if want.eligible {
			wantOutcome = artifacts.PayloadOutcomeEligible
			wantEligible += entry.Bytes
		}
		if entry.Outcome != wantOutcome || entry.Reason != want.reason {
			t.Errorf("dry run %s = %s/%s, want %s/%s", want.rel, entry.Outcome, entry.Reason, wantOutcome, want.reason)
		}
	}
	if dry.Report.EligibleBytes != wantEligible || dry.Report.ReclaimedBytes != 0 {
		t.Fatalf("dry run bytes eligible=%d (want %d) reclaimed=%d", dry.Report.EligibleBytes, wantEligible, dry.Report.ReclaimedBytes)
	}
	for _, path := range all {
		if _, err := os.Lstat(path); err != nil {
			t.Fatalf("dry run removed %s: %v", path, err)
		}
	}
	for _, name := range []string{".sweep.lock", ".sweep-cursor"} {
		if _, err := os.Lstat(filepath.Join(payloadRoot, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("dry run created %s", name)
		}
	}

	applied, err := runPayloadPruneForTest(t, true)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if applied.DryRun || applied.Report.ReclaimedBytes != wantEligible {
		t.Fatalf("apply reclaimed %d logical bytes, want %d", applied.Report.ReclaimedBytes, wantEligible)
	}
	for _, want := range expect {
		entry := pruneEntry(t, applied, want.rel)
		_, statErr := os.Lstat(filepath.Join(dataRoot, want.rel))
		if want.eligible {
			if entry.Outcome != artifacts.PayloadOutcomeRemoved || !errors.Is(statErr, os.ErrNotExist) {
				t.Errorf("apply %s: outcome %s, lstat %v; want removed", want.rel, entry.Outcome, statErr)
			}
		} else if entry.Outcome != artifacts.PayloadOutcomeRetained || statErr != nil {
			t.Errorf("apply %s: outcome %s, lstat %v; want retained", want.rel, entry.Outcome, statErr)
		}
	}
	if _, err := os.Lstat(abandonedLease); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("abandoned stage lease survived: %v", err)
	}
	draft := pruneEntry(t, applied, filepath.Join("payloads", draftPacket.digest))
	if len(draft.Jobs) != 1 || draft.Jobs[0].Status != "draft" || draft.Remote != "absent" {
		t.Fatalf("draft blocker is not precise: %+v", draft)
	}
}

func TestArtifactPayloadPruneReportsUnknownRemoteAndMissingR2(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	dataRoot, err := artifacts.LocalArtifactsDir()
	if err != nil {
		t.Fatal(err)
	}
	content := []byte("queued packet with an unreachable remote")
	digest := fmt.Sprintf("%x", sha256.Sum256(content))
	path := filepath.Join(dataRoot, "payloads", digest)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "host-alpha", "/tmp/project", "true", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.InsertJobPayload(database, db.JobPayload{JobID: jobID, Name: "input", StoredPath: filepath.Join("payloads", digest), SizeBytes: int64(len(content)), SHA256: digest, R2Key: "assets/" + digest}); err != nil {
		t.Fatal(err)
	}
	store := &memoryPayloadStore{objects: map[string][]byte{}, headErr: map[string]error{"assets/" + digest: errors.New("403 SignatureDoesNotMatch")}}
	previousRemote := buildPayloadPruneRemote
	buildPayloadPruneRemote = func() (artifacts.PayloadRemote, error) { return store, nil }
	t.Cleanup(func() { buildPayloadPruneRemote = previousRemote })

	doc, err := runPayloadPruneForTest(t, true)
	if err == nil || !strings.Contains(err.Error(), "could not be classified or removed") {
		t.Fatalf("unknown remote did not fail the prune: %v", err)
	}
	entry := pruneEntry(t, doc, filepath.Join("payloads", digest))
	if entry.Outcome != artifacts.PayloadOutcomeError || entry.Reason != "remote_check_failed" || !strings.Contains(entry.Detail, "SignatureDoesNotMatch") {
		t.Fatalf("unknown remote entry = %+v", entry)
	}
	if _, err := os.Lstat(path); err != nil {
		t.Fatalf("unknown remote removed the packet: %v", err)
	}

	buildPayloadPruneRemote = func() (artifacts.PayloadRemote, error) { return nil, nil }
	doc, err = runPayloadPruneForTest(t, true)
	if err != nil {
		t.Fatalf("prune without R2: %v", err)
	}
	if doc.Remote != "not_configured" {
		t.Fatalf("remote state = %q", doc.Remote)
	}
	if entry := pruneEntry(t, doc, filepath.Join("payloads", digest)); entry.Reason != "accepted_packet_remote_unverified" || entry.Outcome != artifacts.PayloadOutcomeRetained {
		t.Fatalf("no-R2 entry = %+v", entry)
	}
	if _, err := os.Lstat(path); err != nil {
		t.Fatalf("prune without R2 removed the packet: %v", err)
	}
}
