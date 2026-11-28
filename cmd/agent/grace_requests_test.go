package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/r2keys"
)

func TestTerminalSweepRejectsOrphanedCheckpointRequestAfterRestart(t *testing.T) {
	resetGraceJobDecisions(t)
	instanceID := int64(731)
	artifactKey, _ := controlplane.AllocationCheckpointArtifactKey(instanceID, "hold_01")
	checkpoint := controlplane.AllocationCheckpoint{Schema: controlplane.AllocationCheckpointSchema, ID: "hold_01", InstanceID: instanceID, ProducerJobID: 91, ProducerRunID: 1, GPUUUIDs: []string{"GPU-1"}, ArtifactSHA256: strings.Repeat("a", 64), ArtifactR2Key: artifactKey, SourceSHA256: strings.Repeat("b", 64), CreatedAtUnix: 1, ExpiresAtUnix: 9999999999, State: "expired"}
	checkpointData, err := json.Marshal(checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	requestPrefix, _ := controlplane.AllocationCheckpointRequestsPrefix(instanceID, checkpoint.ID)
	objects := map[string]string{"allocation-checkpoints/731/hold_01/status.json": string(checkpointData), path.Join(requestPrefix, "loser.json"): `{"request_id":"loser","action":"continue"}`}
	var written = map[string]string{}
	prevList, prevRecursive, prevGet, prevPut := graceR2List, graceR2ListRecursive, graceR2Get, graceR2Put
	t.Cleanup(func() {
		graceR2List, graceR2ListRecursive, graceR2Get, graceR2Put = prevList, prevRecursive, prevGet, prevPut
	})
	graceR2List = func(_ context.Context, _ string, prefix string) ([]string, error) {
		switch prefix {
		case controlplane.GraceJobsPrefix(instanceID):
			return nil, nil
		case "allocation-checkpoints/731/":
			return []string{"hold_01/status.json"}, nil
		case requestPrefix:
			return []string{"loser.json"}, nil
		default:
			return nil, fmt.Errorf("unexpected prefix %s", prefix)
		}
	}
	graceR2ListRecursive = graceR2List
	graceR2Get = func(_ context.Context, _ string, key string) (string, error) {
		if value, ok := written[key]; ok {
			return value, nil
		}
		return objects[key], nil
	}
	graceR2Put = func(_ context.Context, _ string, key, value string) error { written[key] = value; return nil }
	if got := rejectUnadmittedJobRequests("bucket", instanceID, "teardown"); got != 1 {
		t.Fatalf("rejected = %d, want one", got)
	}
	for _, key := range []string{"allocation-checkpoints/731/hold_01/acks/loser.json", controlplane.GraceCommandAckKey(instanceID, "loser")} {
		var ack controlplane.GraceCommandAck
		if err := json.Unmarshal([]byte(written[key]), &ack); err != nil {
			t.Fatalf("ack %s: %v", key, err)
		}
		if ack.Accepted {
			t.Fatalf("ack %s unexpectedly accepted", key)
		}
	}
}

func TestActiveSuccessHandoffDeadlineAcknowledgesAndRetainsLease(t *testing.T) {
	instanceID := int64(58)
	prefix := controlplane.SuccessHandoffPrefix(instanceID)
	deadline := time.Now().Add(2 * time.Minute).UTC()
	payload, _ := json.Marshal(controlplane.SuccessHandoffRequest{Deadline: deadline.Format(time.RFC3339Nano), DeferredJobIDs: []int64{91}})
	var deleted []string
	var ack controlplane.GraceCommandAck

	prevList, prevGet, prevPut, prevDelete := graceR2List, graceR2Get, graceR2Put, graceR2Delete
	t.Cleanup(func() { graceR2List, graceR2Get, graceR2Put, graceR2Delete = prevList, prevGet, prevPut, prevDelete })
	graceR2List = func(_ context.Context, _ string, gotPrefix string) ([]string, error) {
		if gotPrefix != prefix {
			t.Fatalf("prefix = %q, want %q", gotPrefix, prefix)
		}
		return []string{"deferred-demand.json"}, nil
	}
	graceR2Get = func(_ context.Context, _ string, _ string) (string, error) { return string(payload), nil }
	graceR2Put = func(_ context.Context, _ string, _ string, content string) error {
		return json.Unmarshal([]byte(content), &ack)
	}
	graceR2Delete = func(_ context.Context, _ string, key string) error { deleted = append(deleted, key); return nil }

	got, err := activeSuccessHandoffDeadline("bucket", instanceID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Format(time.RFC3339Nano) != deadline.Format(time.RFC3339Nano) {
		t.Fatalf("deadline = %s, want %s", got, deadline)
	}
	if !ack.Accepted || ack.Kind != controlplane.GraceCommandSuccessHandoff {
		t.Fatalf("ack = %+v", ack)
	}
	if len(deleted) != 0 {
		t.Fatalf("active durable lease was deleted: %v", deleted)
	}
}

func TestDrainGraceJobRequestsAggregatesQueuedPayloads(t *testing.T) {
	instanceID := int64(55)
	prefix := controlplane.GraceJobsPrefix(instanceID)
	objects := map[string]string{}
	acks := map[string]controlplane.GraceCommandAck{}
	var deleted []string

	first := cloud.AgentJob{ID: 1, RunID: 10, Command: "echo 1"}
	first.Dir = attemptProjectDir(cloud.RentalAttemptsDir, first)
	second := cloud.AgentJob{ID: 2, RunID: 20, Command: "echo 2"}
	second.Dir = attemptProjectDir(cloud.RentalAttemptsDir, second)
	payloads := []controlplane.GraceJobsRequest{
		{Jobs: []cloud.AgentJob{first}},
		{Jobs: []cloud.AgentJob{second}},
	}
	for i, payload := range payloads {
		data, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("Marshal payload %d: %v", i, err)
		}
		requestID := []string{"req-a", "req-b"}[i]
		objects[path.Join(prefix, requestID+".json")] = string(data)
	}

	prevList, prevGet, prevPut, prevDelete := graceR2List, graceR2Get, graceR2Put, graceR2Delete
	t.Cleanup(func() {
		graceR2List, graceR2Get, graceR2Put, graceR2Delete = prevList, prevGet, prevPut, prevDelete
	})

	graceR2List = func(_ context.Context, _ string, gotPrefix string) ([]string, error) {
		if gotPrefix != prefix {
			t.Fatalf("prefix = %q, want %q", gotPrefix, prefix)
		}
		return []string{"req-a.json", "req-b.json"}, nil
	}
	graceR2Get = func(_ context.Context, _ string, key string) (string, error) {
		return objects[key], nil
	}
	graceR2Put = func(_ context.Context, _ string, key, content string) error {
		var ack controlplane.GraceCommandAck
		if err := json.Unmarshal([]byte(content), &ack); err != nil {
			t.Fatalf("Unmarshal ack: %v", err)
		}
		acks[key] = ack
		return nil
	}
	graceR2Delete = func(_ context.Context, _ string, key string) error {
		deleted = append(deleted, key)
		return nil
	}

	jobs, err := drainGraceJobRequests("test-bucket", instanceID, nil)
	if err != nil {
		t.Fatalf("drainGraceJobRequests: %v", err)
	}
	if len(jobs) != 2 || jobs[0].ID != 1 || jobs[1].ID != 2 {
		t.Fatalf("jobs = %+v, want IDs [1 2]", jobs)
	}
	if len(deleted) != 2 {
		t.Fatalf("deleted = %v, want both requests removed", deleted)
	}
	if len(acks) != 2 {
		t.Fatalf("acks = %v, want one ack per request", acks)
	}
	for _, ack := range acks {
		if !ack.Accepted || ack.Kind != controlplane.GraceCommandJobs {
			t.Fatalf("ack = %+v, want accepted jobs ack", ack)
		}
	}
}

func TestDrainGraceJobRequestsAppliesSourcesBeforeReturningJobs(t *testing.T) {
	instanceID := int64(56)
	prefix := controlplane.GraceJobsPrefix(instanceID)
	objects := map[string]string{}
	acks := map[string]controlplane.GraceCommandAck{}

	job := cloud.AgentJob{ID: 99, RunID: 990, Command: "python train.py"}
	remoteDir := attemptProjectDir(t.TempDir(), job)
	job.Dir = remoteDir
	payload := controlplane.GraceJobsRequest{
		Jobs: []cloud.AgentJob{job},
		Sources: []controlplane.SourceUpdate{{
			RemoteDir: remoteDir,
			R2Key:     "sources/test.tar.gz",
		}},
	}
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("Marshal payload: %v", err)
	}
	objects[path.Join(prefix, "req-a.json")] = string(data)

	prevCacheDir := sourceCacheDirOverride
	sourceCacheDirOverride = filepath.Join(t.TempDir(), "source-cache")
	t.Cleanup(func() { sourceCacheDirOverride = prevCacheDir })

	binDir := filepath.Join(t.TempDir(), "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatalf("mkdir bin: %v", err)
	}
	rclonePath := filepath.Join(binDir, "rclone")
	rcloneScript := `#!/bin/sh
if [ "$1" != "copyto" ]; then
  echo "unexpected rclone command: $*" >&2
  exit 1
fi
dest="$3"
mkdir -p "$(dirname "$dest")"
printf 'stub' > "$dest"
`
	if err := os.WriteFile(rclonePath, []byte(rcloneScript), 0o755); err != nil {
		t.Fatalf("write fake rclone: %v", err)
	}
	tarPath := filepath.Join(binDir, "tar")
	tarScript := `#!/bin/sh
if [ "$1" != "xzf" ] || [ "$3" != "-C" ]; then
  echo "unexpected tar command: $*" >&2
  exit 1
fi
dir="$4"
mkdir -p "$dir"
printf 'ok' > "$dir/source-applied.txt"
`
	if err := os.WriteFile(tarPath, []byte(tarScript), 0o755); err != nil {
		t.Fatalf("write fake tar: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	prevList, prevGet, prevPut, prevDelete := graceR2List, graceR2Get, graceR2Put, graceR2Delete
	t.Cleanup(func() {
		graceR2List, graceR2Get, graceR2Put, graceR2Delete = prevList, prevGet, prevPut, prevDelete
	})

	graceR2List = func(_ context.Context, _ string, gotPrefix string) ([]string, error) {
		if gotPrefix != prefix {
			t.Fatalf("prefix = %q, want %q", gotPrefix, prefix)
		}
		return []string{"req-a.json"}, nil
	}
	graceR2Get = func(_ context.Context, _ string, key string) (string, error) {
		return objects[key], nil
	}
	graceR2Put = func(_ context.Context, _ string, key, content string) error {
		var ack controlplane.GraceCommandAck
		if err := json.Unmarshal([]byte(content), &ack); err != nil {
			t.Fatalf("Unmarshal ack: %v", err)
		}
		acks[key] = ack
		return nil
	}
	graceR2Delete = func(_ context.Context, _ string, _ string) error { return nil }

	var phases []string
	jobs, err := drainGraceJobRequests("test-bucket", instanceID, func(phase string) {
		phases = append(phases, phase)
	})
	if err != nil {
		t.Fatalf("drainGraceJobRequests: %v", err)
	}
	if len(jobs) != 1 || jobs[0].ID != 99 {
		t.Fatalf("jobs = %+v, want one job id=99", jobs)
	}
	marker := filepath.Join(remoteDir, "source-applied.txt")
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("expected source marker %s: %v", marker, err)
	}
	if len(acks) != 1 {
		t.Fatalf("acks = %v, want one", acks)
	}
	for _, ack := range acks {
		if !ack.Accepted {
			t.Fatalf("ack = %+v, want accepted", ack)
		}
	}
	// Sources applied for a grace job before its .started marker are staging,
	// not setup: the setup timers of the reconciler and the on-instance
	// supervisor both start at .started.
	for i, phase := range phases {
		if phase != "staging:99" {
			t.Fatalf("phase[%d] = %q, want staging:99 in %v", i, phase, phases)
		}
	}
	if len(phases) == 0 {
		t.Fatal("phases is empty, want staging attribution")
	}
}

func TestDrainGraceJobRequestsRejectsInvalidSourceUpdate(t *testing.T) {
	instanceID := int64(57)
	prefix := controlplane.GraceJobsPrefix(instanceID)
	objects := map[string]string{}
	acks := map[string]controlplane.GraceCommandAck{}

	payload := controlplane.GraceJobsRequest{
		Jobs: []cloud.AgentJob{{ID: 100, Command: "python train.py"}},
		Sources: []controlplane.SourceUpdate{{
			RemoteDir: "",
			R2Key:     "sources/test.tar.gz",
		}},
	}
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("Marshal payload: %v", err)
	}
	objects[path.Join(prefix, "req-a.json")] = string(data)

	prevList, prevGet, prevPut, prevDelete := graceR2List, graceR2Get, graceR2Put, graceR2Delete
	t.Cleanup(func() {
		graceR2List, graceR2Get, graceR2Put, graceR2Delete = prevList, prevGet, prevPut, prevDelete
	})

	graceR2List = func(_ context.Context, _ string, _ string) ([]string, error) { return []string{"req-a.json"}, nil }
	graceR2Get = func(_ context.Context, _ string, key string) (string, error) { return objects[key], nil }
	graceR2Put = func(_ context.Context, _ string, key, content string) error {
		var ack controlplane.GraceCommandAck
		if err := json.Unmarshal([]byte(content), &ack); err != nil {
			t.Fatalf("Unmarshal ack: %v", err)
		}
		acks[key] = ack
		return nil
	}
	graceR2Delete = func(_ context.Context, _ string, _ string) error { return nil }

	jobs, err := drainGraceJobRequests("test-bucket", instanceID, nil)
	if err != nil {
		t.Fatalf("drainGraceJobRequests: %v", err)
	}
	if len(jobs) != 0 {
		t.Fatalf("jobs = %+v, want none", jobs)
	}
	if len(acks) != 1 {
		t.Fatalf("acks = %v, want one", acks)
	}
	for _, ack := range acks {
		if ack.Accepted {
			t.Fatalf("ack = %+v, want rejected", ack)
		}
	}
}

func TestApplySourceUpdateSameKeyDoesNotReextract(t *testing.T) {
	tarballDir := t.TempDir()
	writeSourceTarball(t, tarballDir, "same.tar.gz", map[string]string{
		"tracked.txt": "from tarball\n",
	})
	installFakeRcloneForSourceTarballs(t, tarballDir)
	resetSourceUpdateState(t)

	remoteDir := filepath.Join(t.TempDir(), "workspace", "project")
	upd := controlplane.SourceUpdate{RemoteDir: remoteDir, R2Key: "sources/same.tar.gz"}
	if err := applySourceUpdate("test-bucket", upd); err != nil {
		t.Fatalf("first applySourceUpdate: %v", err)
	}

	trackedPath := filepath.Join(remoteDir, "tracked.txt")
	if err := os.WriteFile(trackedPath, []byte("edited after extract\n"), 0o644); err != nil {
		t.Fatalf("edit extracted file: %v", err)
	}
	if err := applySourceUpdate("test-bucket", upd); err != nil {
		t.Fatalf("second applySourceUpdate: %v", err)
	}
	got, err := os.ReadFile(trackedPath)
	if err != nil {
		t.Fatalf("read tracked file: %v", err)
	}
	if string(got) != "edited after extract\n" {
		t.Fatalf("tracked.txt = %q, want edited content to survive same-key update", got)
	}
}

func TestApplySourceUpdateDifferentKeyCleansStaleFiles(t *testing.T) {
	tarballDir := t.TempDir()
	writeSourceTarball(t, tarballDir, "first.tar.gz", map[string]string{
		"current.txt": "first\n",
		"stale.txt":   "stale\n",
	})
	writeSourceTarball(t, tarballDir, "second.tar.gz", map[string]string{
		"current.txt": "second\n",
	})
	installFakeRcloneForSourceTarballs(t, tarballDir)
	resetSourceUpdateState(t)

	remoteDir := filepath.Join(t.TempDir(), "workspace", "project")
	if err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: remoteDir, R2Key: "sources/first.tar.gz"}); err != nil {
		t.Fatalf("first applySourceUpdate: %v", err)
	}
	if err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: remoteDir, R2Key: "sources/second.tar.gz"}); err != nil {
		t.Fatalf("second applySourceUpdate: %v", err)
	}

	if _, err := os.Stat(filepath.Join(remoteDir, "stale.txt")); !os.IsNotExist(err) {
		t.Fatalf("stale.txt stat error = %v, want file absent after different-key update", err)
	}
	got, err := os.ReadFile(filepath.Join(remoteDir, "current.txt"))
	if err != nil {
		t.Fatalf("read current file: %v", err)
	}
	if string(got) != "second\n" {
		t.Fatalf("current.txt = %q, want second tarball content", got)
	}
}

func TestApplySourceUpdateRejectsDifferentKeyForRunningJobWorkdir(t *testing.T) {
	tarballDir := t.TempDir()
	writeSourceTarball(t, tarballDir, "first.tar.gz", map[string]string{
		"current.txt": "first\n",
	})
	writeSourceTarball(t, tarballDir, "second.tar.gz", map[string]string{
		"current.txt": "second\n",
	})
	installFakeRcloneForSourceTarballs(t, tarballDir)
	resetSourceUpdateState(t)

	remoteDir := filepath.Join(t.TempDir(), "workspace", "project")
	if err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: remoteDir, R2Key: "sources/first.tar.gz"}); err != nil {
		t.Fatalf("first applySourceUpdate: %v", err)
	}
	doneUsingSource := activeSourceWorkdirs.begin(4242, remoteDir)
	defer doneUsingSource()

	err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: remoteDir, R2Key: "sources/second.tar.gz"})
	if err == nil {
		t.Fatal("applySourceUpdate returned nil, want running-job workdir rejection")
	}
	if !strings.Contains(err.Error(), "running job 4242") {
		t.Fatalf("error = %q, want running job id", err)
	}
	got, readErr := os.ReadFile(filepath.Join(remoteDir, "current.txt"))
	if readErr != nil {
		t.Fatalf("read current file: %v", readErr)
	}
	if string(got) != "first\n" {
		t.Fatalf("current.txt = %q, want original tree to remain", got)
	}
}

func TestDrainGraceCancelAttemptRequestsAggregatesIDs(t *testing.T) {
	instanceID := int64(99)
	prefix := controlplane.GraceCancelAttemptsPrefix(instanceID)

	payloads := []controlplane.GraceCancelAttemptsRequest{
		{AttemptIDs: []int64{1001, 1002}},
		{AttemptIDs: []int64{1003}},
	}
	objects := map[string]string{}
	for i, payload := range payloads {
		data, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("marshal %d: %v", i, err)
		}
		objects[path.Join(prefix, []string{"req-a", "req-b"}[i]+".json")] = string(data)
	}

	prevList, prevGet, prevPut, prevDelete := graceR2List, graceR2Get, graceR2Put, graceR2Delete
	t.Cleanup(func() {
		graceR2List, graceR2Get, graceR2Put, graceR2Delete = prevList, prevGet, prevPut, prevDelete
	})
	graceR2List = func(_ context.Context, _ string, _ string) ([]string, error) {
		return []string{"req-a.json", "req-b.json"}, nil
	}
	graceR2Get = func(_ context.Context, _ string, key string) (string, error) { return objects[key], nil }
	graceR2Put = func(_ context.Context, _ string, _, _ string) error { return nil }
	graceR2Delete = func(_ context.Context, _ string, _ string) error { return nil }

	got, err := drainGraceCancelAttemptRequests(context.Background(), "test-bucket", instanceID, nil)
	if err != nil {
		t.Fatalf("drainGraceCancelAttemptRequests: %v", err)
	}
	for _, want := range []int64{1001, 1002, 1003} {
		if _, ok := got[want]; !ok {
			t.Errorf("missing canceled attempt id %d in %v", want, got)
		}
	}
}

func resetSourceUpdateState(t *testing.T) {
	t.Helper()
	resetGraceJobDecisions(t)
	prevCacheDir := sourceCacheDirOverride
	prevSources := sources
	prevActive := activeSourceWorkdirs
	sourceCacheDirOverride = filepath.Join(t.TempDir(), "source-cache")
	sources = &sourceRegistry{latest: map[string]registeredSource{}}
	activeSourceWorkdirs = &activeSourceWorkdirTracker{users: map[string]map[int64]int{}}
	t.Cleanup(func() {
		sourceCacheDirOverride = prevCacheDir
		sources = prevSources
		activeSourceWorkdirs = prevActive
	})
}

func writeSourceTarball(t *testing.T, tarballDir, name string, files map[string]string) {
	t.Helper()
	srcDir := filepath.Join(t.TempDir(), "src")
	for name, content := range files {
		filePath := filepath.Join(srcDir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(filePath), 0o755); err != nil {
			t.Fatalf("mkdir source parent: %v", err)
		}
		if err := os.WriteFile(filePath, []byte(content), 0o644); err != nil {
			t.Fatalf("write source file: %v", err)
		}
	}
	dest := filepath.Join(tarballDir, name)
	cmd := exec.Command("tar", "czf", dest, "-C", srcDir, ".")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("create source tarball %s: %v\n%s", name, err, output)
	}
}

func installFakeRcloneForSourceTarballs(t *testing.T, tarballDir string) {
	t.Helper()
	binDir := filepath.Join(t.TempDir(), "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatalf("mkdir bin: %v", err)
	}
	rclonePath := filepath.Join(binDir, "rclone")
	rcloneScript := `#!/bin/sh
set -eu
if [ -n "${RCLONE_INVOCATION_LOG:-}" ]; then
  printf '%s\n' "$*" >> "$RCLONE_INVOCATION_LOG"
fi
source_for_key() {
  key="$1"
  source="$TARBALL_DIR/$key"
  if [ ! -f "$source" ]; then
    source="$TARBALL_DIR/${key##*/}"
  fi
  printf '%s\n' "$source"
}
copy_key() {
  key="$1"
  dest="$2"
  if [ "${RCLONE_PARTIAL_FAIL_KEY:-}" = "$key" ]; then
    mkdir -p "$(dirname "$dest")"
    printf 'partial download' > "$dest"
    echo "forced partial failure for $key" >&2
    return 1
  fi
  if [ "${RCLONE_FAIL_KEY:-}" = "$key" ]; then
    echo "forced failure for $key" >&2
    return 1
  fi
  if [ "${RCLONE_BLOCK_KEY:-}" = "$key" ]; then
    : > "$RCLONE_STARTED_FILE"
    while [ ! -e "$RCLONE_RELEASE_FILE" ]; do sleep 0.01; done
  fi
  source="$(source_for_key "$key")"
  mkdir -p "$(dirname "$dest")"
  cp "$source" "$dest"
}
case "$1" in
  cat)
    if [ "$2" != "--no-traverse" ]; then
      echo "missing --no-traverse: $*" >&2
      exit 1
    fi
    ;;
  copyto)
    shift
    if [ "$1" = "--checksum" ]; then shift; fi
    src="$1"
    dest="$2"
    key="${src#*/}"
    copy_key "$key" "$dest"
    ;;
  copy)
    if [ "${RCLONE_FAIL_BATCH:-}" = "1" ]; then
      echo "forced batch failure" >&2
      exit 1
    fi
    dest="$3"
    if [ "$4" != "--files-from" ]; then
      echo "missing --files-from: $*" >&2
      exit 1
    fi
    while IFS= read -r key; do
      [ -n "$key" ] || continue
      copy_key "$key" "$dest/$key"
    done < "$5"
    ;;
  *)
    echo "unexpected rclone command: $*" >&2
    exit 1
    ;;
esac
`
	if err := os.WriteFile(rclonePath, []byte(rcloneScript), 0o755); err != nil {
		t.Fatalf("write fake rclone: %v", err)
	}
	t.Setenv("TARBALL_DIR", tarballDir)
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func writeFakeR2Object(t *testing.T, objectDir, key, content string) {
	t.Helper()
	filename := filepath.Join(objectDir, filepath.FromSlash(key))
	if err := os.MkdirAll(filepath.Dir(filename), 0o755); err != nil {
		t.Fatalf("mkdir fake R2 object parent: %v", err)
	}
	if err := os.WriteFile(filename, []byte(content), 0o644); err != nil {
		t.Fatalf("write fake R2 object: %v", err)
	}
}

func contentSHA256(content string) string {
	sum := sha256.Sum256([]byte(content))
	return fmt.Sprintf("%x", sum)
}

func TestApplySourceUpdateMaterializesBlob(t *testing.T) {
	objectDir := t.TempDir()
	writeSourceTarball(t, objectDir, "source.tar.gz", map[string]string{"main.py": "print('ok')\n"})
	blobContent := "large immutable input\n"
	blobHash := contentSHA256(blobContent)
	blobKey := "assets/" + blobHash
	writeFakeR2Object(t, objectDir, blobKey, blobContent)
	installFakeRcloneForSourceTarballs(t, objectDir)
	resetSourceUpdateState(t)

	remoteDir := filepath.Join(t.TempDir(), "workspace", "project")
	upd := controlplane.SourceUpdate{
		RemoteDir: remoteDir,
		R2Key:     "sources/source.tar.gz",
		Blobs: []controlplane.SourceBlob{{
			R2Key:   blobKey,
			RelPath: "data/training.bin",
			SHA256:  blobHash,
		}},
	}
	if err := applySourceUpdate("test-bucket", upd); err != nil {
		t.Fatalf("applySourceUpdate: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(remoteDir, "data", "training.bin"))
	if err != nil {
		t.Fatalf("read materialized blob: %v", err)
	}
	if string(got) != blobContent {
		t.Fatalf("materialized blob = %q, want %q", got, blobContent)
	}
}

func TestApplySourceUpdateReusesCachedBlobAcrossUpdates(t *testing.T) {
	objectDir := t.TempDir()
	writeSourceTarball(t, objectDir, "first.tar.gz", map[string]string{"version.txt": "first\n"})
	writeSourceTarball(t, objectDir, "second.tar.gz", map[string]string{"version.txt": "second\n"})
	blobContent := "shared blob\n"
	blobHash := contentSHA256(blobContent)
	blobKey := "assets/" + blobHash
	writeFakeR2Object(t, objectDir, blobKey, blobContent)
	invocationLog := filepath.Join(t.TempDir(), "rclone.log")
	t.Setenv("RCLONE_INVOCATION_LOG", invocationLog)
	installFakeRcloneForSourceTarballs(t, objectDir)
	resetSourceUpdateState(t)

	remoteDir := filepath.Join(t.TempDir(), "workspace", "project")
	blobs := []controlplane.SourceBlob{{R2Key: blobKey, RelPath: "data/shared.bin", SHA256: blobHash}}
	if err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: remoteDir, R2Key: "sources/first.tar.gz", Blobs: blobs}); err != nil {
		t.Fatalf("applySourceUpdate first source: %v", err)
	}
	materializedPath := filepath.Join(remoteDir, "data", "shared.bin")
	if err := os.WriteFile(materializedPath, []byte("job mutated its input\n"), 0o644); err != nil {
		t.Fatalf("mutate materialized blob: %v", err)
	}
	if err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: remoteDir, R2Key: "sources/second.tar.gz", Blobs: blobs}); err != nil {
		t.Fatalf("applySourceUpdate second source: %v", err)
	}
	data, err := os.ReadFile(invocationLog)
	if err != nil {
		t.Fatalf("read rclone invocation log: %v", err)
	}
	batchCopies := 0
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if strings.HasPrefix(line, "copy ") {
			batchCopies++
		}
	}
	if batchCopies != 1 {
		t.Fatalf("blob batch download count = %d, want 1; invocations:\n%s", batchCopies, data)
	}
	got, err := os.ReadFile(materializedPath)
	if err != nil {
		t.Fatalf("read rematerialized blob: %v", err)
	}
	if string(got) != blobContent {
		t.Fatalf("rematerialized blob = %q, want cached content %q", got, blobContent)
	}
}

func TestApplySourceUpdateRefetchesCorruptedCachedBlob(t *testing.T) {
	objectDir := t.TempDir()
	writeSourceTarball(t, objectDir, "first.tar.gz", map[string]string{"version.txt": "first\n"})
	writeSourceTarball(t, objectDir, "second.tar.gz", map[string]string{"version.txt": "second\n"})
	blobContent := "trusted blob\n"
	blobHash := contentSHA256(blobContent)
	blobKey := "assets/" + blobHash
	writeFakeR2Object(t, objectDir, blobKey, blobContent)
	invocationLog := filepath.Join(t.TempDir(), "rclone.log")
	t.Setenv("RCLONE_INVOCATION_LOG", invocationLog)
	installFakeRcloneForSourceTarballs(t, objectDir)
	resetSourceUpdateState(t)

	remoteDir := filepath.Join(t.TempDir(), "workspace", "project")
	blobs := []controlplane.SourceBlob{{R2Key: blobKey, RelPath: "data/blob.bin", SHA256: blobHash}}
	if err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: remoteDir, R2Key: "sources/first.tar.gz", Blobs: blobs}); err != nil {
		t.Fatalf("first applySourceUpdate: %v", err)
	}
	if err := os.WriteFile(sourceBlobCachePath(blobHash), []byte("corrupted cache\n"), 0o644); err != nil {
		t.Fatalf("corrupt blob cache: %v", err)
	}
	if err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: remoteDir, R2Key: "sources/second.tar.gz", Blobs: blobs}); err != nil {
		t.Fatalf("second applySourceUpdate: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(remoteDir, "data", "blob.bin"))
	if err != nil {
		t.Fatalf("read rematerialized blob: %v", err)
	}
	if string(got) != blobContent {
		t.Fatalf("rematerialized blob = %q, want %q", got, blobContent)
	}
	data, err := os.ReadFile(invocationLog)
	if err != nil {
		t.Fatalf("read rclone invocation log: %v", err)
	}
	batchCopies := 0
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if strings.HasPrefix(line, "copy ") {
			batchCopies++
		}
	}
	if batchCopies != 2 {
		t.Fatalf("blob batch download count = %d, want 2 after cache corruption; invocations:\n%s", batchCopies, data)
	}
}

func TestDrainGraceJobRequestsRejectsBlobHashMismatch(t *testing.T) {
	objectDir := t.TempDir()
	writeSourceTarball(t, objectDir, "source.tar.gz", map[string]string{"main.py": "print('ok')\n"})
	declaredHash := contentSHA256("expected bytes")
	blobKey := "assets/" + declaredHash
	writeFakeR2Object(t, objectDir, blobKey, "corrupted bytes")
	installFakeRcloneForSourceTarballs(t, objectDir)
	resetSourceUpdateState(t)

	instanceID := int64(58)
	prefix := controlplane.GraceJobsPrefix(instanceID)
	job := cloud.AgentJob{ID: 101, RunID: 1010, Command: "python main.py"}
	job.Dir = attemptProjectDir(t.TempDir(), job)
	payload := controlplane.GraceJobsRequest{
		Jobs: []cloud.AgentJob{job},
		Sources: []controlplane.SourceUpdate{{
			RemoteDir: job.Dir,
			R2Key:     "sources/source.tar.gz",
			Blobs: []controlplane.SourceBlob{{
				R2Key: blobKey, RelPath: "data/input.bin", SHA256: declaredHash,
			}},
		}},
	}
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("Marshal payload: %v", err)
	}
	objects := map[string]string{path.Join(prefix, "req-a.json"): string(data)}
	var ack controlplane.GraceCommandAck
	prevList, prevGet, prevPut, prevDelete := graceR2List, graceR2Get, graceR2Put, graceR2Delete
	t.Cleanup(func() { graceR2List, graceR2Get, graceR2Put, graceR2Delete = prevList, prevGet, prevPut, prevDelete })
	graceR2List = func(_ context.Context, _ string, _ string) ([]string, error) { return []string{"req-a.json"}, nil }
	graceR2Get = func(_ context.Context, _ string, key string) (string, error) { return objects[key], nil }
	graceR2Put = func(_ context.Context, _ string, _ string, content string) error {
		return json.Unmarshal([]byte(content), &ack)
	}
	graceR2Delete = func(_ context.Context, _ string, _ string) error { return nil }

	jobs, err := drainGraceJobRequests("test-bucket", instanceID, nil)
	if err != nil {
		t.Fatalf("drainGraceJobRequests: %v", err)
	}
	if len(jobs) != 0 {
		t.Fatalf("jobs = %+v, want no runnable jobs after blob integrity failure", jobs)
	}
	if ack.Accepted || !strings.Contains(ack.Message, "has SHA-256") {
		t.Fatalf("ack = %+v, want rejected hash-mismatch failure", ack)
	}
}

func TestApplySourceUpdateBatchFailureNamesFailingBlob(t *testing.T) {
	objectDir := t.TempDir()
	writeSourceTarball(t, objectDir, "source.tar.gz", map[string]string{"main.py": "print('ok')\n"})
	goodContent := "good\n"
	goodHash := contentSHA256(goodContent)
	goodKey := "assets/" + goodHash
	badHash := contentSHA256("missing\n")
	badKey := "assets/" + badHash
	writeFakeR2Object(t, objectDir, goodKey, goodContent)
	writeFakeR2Object(t, objectDir, badKey, "missing\n")
	t.Setenv("RCLONE_FAIL_BATCH", "1")
	t.Setenv("RCLONE_FAIL_KEY", badKey)
	installFakeRcloneForSourceTarballs(t, objectDir)
	resetSourceUpdateState(t)

	err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{
		RemoteDir: filepath.Join(t.TempDir(), "workspace", "project"),
		R2Key:     "sources/source.tar.gz",
		Blobs: []controlplane.SourceBlob{
			{R2Key: goodKey, RelPath: "data/good.bin", SHA256: goodHash},
			{R2Key: badKey, RelPath: "data/failing.bin", SHA256: badHash},
		},
	})
	if err == nil {
		t.Fatal("applySourceUpdate returned nil, want blob download failure")
	}
	if !strings.Contains(err.Error(), badKey) || !strings.Contains(err.Error(), "data/failing.bin") {
		t.Fatalf("error = %q, want failing blob key and relative path", err)
	}
}

func TestApplySourceUpdateSamePayloadSkipsBlobWork(t *testing.T) {
	objectDir := t.TempDir()
	writeSourceTarball(t, objectDir, "source.tar.gz", map[string]string{"tracked.txt": "original\n"})
	blobContent := "present blob\n"
	blobHash := contentSHA256(blobContent)
	blobKey := "assets/" + blobHash
	writeFakeR2Object(t, objectDir, blobKey, blobContent)
	invocationLog := filepath.Join(t.TempDir(), "rclone.log")
	t.Setenv("RCLONE_INVOCATION_LOG", invocationLog)
	installFakeRcloneForSourceTarballs(t, objectDir)
	resetSourceUpdateState(t)

	remoteDir := filepath.Join(t.TempDir(), "workspace", "project")
	sourceKey := "sources/source.tar.gz"
	blobs := []controlplane.SourceBlob{{R2Key: blobKey, RelPath: "data/blob.bin", SHA256: blobHash}}
	if err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: remoteDir, R2Key: sourceKey, Blobs: blobs}); err != nil {
		t.Fatalf("first applySourceUpdate: %v", err)
	}
	before, err := os.ReadFile(invocationLog)
	if err != nil {
		t.Fatalf("read first invocation log: %v", err)
	}
	err = applySourceUpdate("test-bucket", controlplane.SourceUpdate{
		RemoteDir: remoteDir,
		R2Key:     sourceKey,
		Blobs:     blobs,
	})
	if err != nil {
		t.Fatalf("same-key applySourceUpdate performed blob work: %v", err)
	}
	after, err := os.ReadFile(invocationLog)
	if err != nil {
		t.Fatalf("read second invocation log: %v", err)
	}
	if string(after) != string(before) {
		t.Fatalf("rclone invocations changed on same-key update:\nbefore: %s\nafter: %s", before, after)
	}
	if got, err := os.ReadFile(filepath.Join(remoteDir, "data", "blob.bin")); err != nil || string(got) != blobContent {
		t.Fatalf("materialized blob = %q, %v; want %q", got, err, blobContent)
	}
}

func TestApplySourceUpdateSameTarballRefreshesChangedBlob(t *testing.T) {
	objectDir := t.TempDir()
	writeSourceTarball(t, objectDir, "source.tar.gz", map[string]string{"main.py": "print('ok')\n"})
	firstContent := "first blob\n"
	secondContent := "second blob\n"
	firstHash := contentSHA256(firstContent)
	secondHash := contentSHA256(secondContent)
	writeFakeR2Object(t, objectDir, "assets/"+firstHash, firstContent)
	writeFakeR2Object(t, objectDir, "assets/"+secondHash, secondContent)
	installFakeRcloneForSourceTarballs(t, objectDir)
	resetSourceUpdateState(t)

	remoteDir := filepath.Join(t.TempDir(), "workspace", "project")
	sourceKey := "sources/source.tar.gz"
	first := controlplane.SourceUpdate{RemoteDir: remoteDir, R2Key: sourceKey, Blobs: []controlplane.SourceBlob{{
		R2Key: "assets/" + firstHash, RelPath: "data/blob.bin", SHA256: firstHash,
	}}}
	if err := applySourceUpdate("test-bucket", first); err != nil {
		t.Fatalf("first applySourceUpdate: %v", err)
	}
	second := controlplane.SourceUpdate{RemoteDir: remoteDir, R2Key: sourceKey, Blobs: []controlplane.SourceBlob{{
		R2Key: "assets/" + secondHash, RelPath: "data/blob.bin", SHA256: secondHash,
	}}}
	if err := applySourceUpdate("test-bucket", second); err != nil {
		t.Fatalf("second applySourceUpdate: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(remoteDir, "data", "blob.bin"))
	if err != nil {
		t.Fatalf("read refreshed blob: %v", err)
	}
	if string(got) != secondContent {
		t.Fatalf("refreshed blob = %q, want %q", got, secondContent)
	}
}

func TestApplySourceUpdateBlobFailurePreservesExistingTree(t *testing.T) {
	objectDir := t.TempDir()
	writeSourceTarball(t, objectDir, "replacement.tar.gz", map[string]string{"replacement.txt": "new tree\n"})
	missingHash := contentSHA256("missing blob")
	missingKey := "assets/" + missingHash
	installFakeRcloneForSourceTarballs(t, objectDir)
	resetSourceUpdateState(t)

	remoteDir := filepath.Join(t.TempDir(), "workspace", "project")
	if err := os.MkdirAll(remoteDir, 0o755); err != nil {
		t.Fatalf("mkdir existing tree: %v", err)
	}
	existingPath := filepath.Join(remoteDir, "existing.txt")
	if err := os.WriteFile(existingPath, []byte("keep me\n"), 0o644); err != nil {
		t.Fatalf("write existing tree: %v", err)
	}

	err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{
		RemoteDir: remoteDir,
		R2Key:     "sources/replacement.tar.gz",
		Blobs: []controlplane.SourceBlob{{
			R2Key: missingKey, RelPath: "data/missing.bin", SHA256: missingHash,
		}},
	})
	if err == nil {
		t.Fatal("applySourceUpdate returned nil, want missing blob failure")
	}
	got, readErr := os.ReadFile(existingPath)
	if readErr != nil {
		t.Fatalf("existing tree was destroyed after blob failure: %v", readErr)
	}
	if string(got) != "keep me\n" {
		t.Fatalf("existing tree content = %q, want preserved content", got)
	}
	if _, statErr := os.Stat(filepath.Join(remoteDir, "replacement.txt")); !os.IsNotExist(statErr) {
		t.Fatalf("replacement tree stat error = %v, want replacement not extracted", statErr)
	}
}

func TestApplySourceUpdateRejectsUpdateToSiblingMountOfRunningJob(t *testing.T) {
	tarballDir := t.TempDir()
	writeSourceTarball(t, tarballDir, "lib-first.tar.gz", map[string]string{
		"lib.py": "first\n",
	})
	writeSourceTarball(t, tarballDir, "lib-second.tar.gz", map[string]string{
		"lib.py": "second\n",
	})
	installFakeRcloneForSourceTarballs(t, tarballDir)
	resetSourceUpdateState(t)

	root := t.TempDir()
	projectDir := filepath.Join(root, "project")
	siblingDir := filepath.Join(root, "shared-lib")
	if err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: siblingDir, R2Key: "sources/lib-first.tar.gz"}); err != nil {
		t.Fatalf("first applySourceUpdate: %v", err)
	}

	// The running job's working directory is projectDir; siblingDir is a uv
	// path dep it imports from. Both must be held.
	job := cloud.AgentJob{
		ID:  7,
		Dir: projectDir,
		SourceMounts: []cloud.SourceMount{
			{RemoteDir: projectDir},
			{RemoteDir: siblingDir},
		},
	}
	doneUsingSource := activeSourceWorkdirs.beginMounts(job.ID, expandedSourceMountsForJob(job))

	err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: siblingDir, R2Key: "sources/lib-second.tar.gz"})
	if err == nil {
		t.Fatal("applySourceUpdate returned nil, want rejection for sibling mount of running job")
	}
	if !strings.Contains(err.Error(), "running job 7") {
		t.Fatalf("error = %q, want running job id", err)
	}
	got, readErr := os.ReadFile(filepath.Join(siblingDir, "lib.py"))
	if readErr != nil {
		t.Fatalf("read sibling file: %v", readErr)
	}
	if string(got) != "first\n" {
		t.Fatalf("lib.py = %q, want sibling tree to remain", got)
	}

	// After the job releases, the same update must succeed.
	doneUsingSource()
	if err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: siblingDir, R2Key: "sources/lib-second.tar.gz"}); err != nil {
		t.Fatalf("applySourceUpdate after release: %v", err)
	}
	got, readErr = os.ReadFile(filepath.Join(siblingDir, "lib.py"))
	if readErr != nil {
		t.Fatalf("read sibling file after release: %v", readErr)
	}
	if string(got) != "second\n" {
		t.Fatalf("lib.py = %q, want updated tree after release", got)
	}
}

// An accepted grace extension rewrites the published authorized end: the
// sidecar's Lifetime rule must move with the extension instead of firing at
// the static launch bound.
func TestApplyGraceExtendRequestsPublishesAuthorizedEnd(t *testing.T) {
	instanceID := int64(77)
	prefix := controlplane.GraceExtendPrefix(instanceID)

	endPath := filepath.Join(t.TempDir(), supervisorAuthorizedEndMarker)
	prevPath := supervisorAuthorizedEndPath
	t.Cleanup(func() { supervisorAuthorizedEndPath = prevPath })
	supervisorAuthorizedEndPath = endPath

	prevList, prevGet, prevPut, prevDelete := graceR2List, graceR2Get, graceR2Put, graceR2Delete
	t.Cleanup(func() { graceR2List, graceR2Get, graceR2Put, graceR2Delete = prevList, prevGet, prevPut, prevDelete })
	graceR2List = func(_ context.Context, _ string, gotPrefix string) ([]string, error) {
		if gotPrefix != prefix {
			t.Fatalf("prefix = %q, want %q", gotPrefix, prefix)
		}
		return []string{"req-a.json"}, nil
	}
	graceR2Get = func(_ context.Context, _ string, _ string) (string, error) { return "2h", nil }
	graceR2Put = func(_ context.Context, _ string, _ string, _ string) error { return nil }
	graceR2Delete = func(_ context.Context, _ string, _ string) error { return nil }

	before := time.Now()
	deadline, err := applyGraceExtendRequests("test-bucket", instanceID, before)
	if err != nil {
		t.Fatal(err)
	}

	published, _ := readSupervisorAuthorizedEnd(endPath)
	if published.IsZero() {
		t.Fatal("accepted extension did not publish an authorized end")
	}
	if published.Unix() != deadline.Unix() {
		t.Fatalf("published end = %s, want the extended deadline %s", published, deadline)
	}
	if !deadline.After(before.Add(2*time.Hour - time.Minute)) {
		t.Fatalf("deadline = %s, want now + the requested 2h", deadline)
	}
}

// An invalid extension is not accepted and moves nothing: no rewrite, no
// published end.
func TestApplyGraceExtendRequestsInvalidDurationPublishesNothing(t *testing.T) {
	instanceID := int64(78)

	endPath := filepath.Join(t.TempDir(), supervisorAuthorizedEndMarker)
	prevPath := supervisorAuthorizedEndPath
	t.Cleanup(func() { supervisorAuthorizedEndPath = prevPath })
	supervisorAuthorizedEndPath = endPath

	prevList, prevGet, prevPut, prevDelete := graceR2List, graceR2Get, graceR2Put, graceR2Delete
	t.Cleanup(func() { graceR2List, graceR2Get, graceR2Put, graceR2Delete = prevList, prevGet, prevPut, prevDelete })
	graceR2List = func(_ context.Context, _ string, _ string) ([]string, error) { return []string{"req-bad.json"}, nil }
	graceR2Get = func(_ context.Context, _ string, _ string) (string, error) { return "soon", nil }
	graceR2Put = func(_ context.Context, _ string, _ string, _ string) error { return nil }
	graceR2Delete = func(_ context.Context, _ string, _ string) error { return nil }

	deadline := time.Now().Add(15 * time.Minute)
	got, err := applyGraceExtendRequests("test-bucket", instanceID, deadline)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Equal(deadline) {
		t.Fatalf("deadline = %s, want unchanged %s", got, deadline)
	}
	if published, _ := readSupervisorAuthorizedEnd(endPath); !published.IsZero() {
		t.Fatalf("rejected extension published an authorized end: %s", published)
	}
}

func TestReadHedgeExecutionStartedRequiresMatchingAttemptIdentity(t *testing.T) {
	prevGet := graceR2Get
	t.Cleanup(func() { graceR2Get = prevGet })
	job := cloud.AgentJob{ID: 91, AttemptID: 902}
	var requestedKey string
	graceR2Get = func(_ context.Context, _ string, key string) (string, error) {
		requestedKey = key
		return `{"job_id":91,"attempt_id":902,"started_unix":1700000000,"observed_live_unix":1700000000}`, nil
	}
	evidence, found, err := readHedgeExecutionStarted("bucket", job.ID, job.AttemptID)
	if err != nil || !found {
		t.Fatalf("read evidence = (%+v, %v, %v), want found", evidence, found, err)
	}
	if evidence.JobID != job.ID || evidence.AttemptID != job.AttemptID ||
		evidence.StartedUnix != 1700000000 || evidence.ObservedLiveUnix != 1700000000 {
		t.Fatalf("evidence = %+v", evidence)
	}
	if requestedKey != r2keys.HedgeExecutionStarted(job.ID, job.AttemptID) {
		t.Fatalf("key = %q, want attempt-specific %q", requestedKey, r2keys.HedgeExecutionStarted(job.ID, job.AttemptID))
	}
	graceR2Get = func(_ context.Context, _ string, _ string) (string, error) {
		return `{"job_id":91,"attempt_id":903,"started_unix":1700000000}`, nil
	}
	if _, _, err := readHedgeExecutionStarted("bucket", job.ID, job.AttemptID); err == nil {
		t.Fatal("accepted execution marker belonging to another attempt")
	}
}

func TestHedgeExecutionLivenessRefreshPreservesStartTime(t *testing.T) {
	prevPut := graceR2Put
	t.Cleanup(func() { graceR2Put = prevPut })
	job := cloud.AgentJob{ID: 91, AttemptID: 902}
	started := time.Unix(1700000000, 0)
	observed := started.Add(10 * time.Second)
	var key string
	var evidence hedgeExecutionEvidence
	graceR2Put = func(_ context.Context, _ string, gotKey string, content string) error {
		key = gotKey
		return json.Unmarshal([]byte(content), &evidence)
	}
	if err := putHedgeExecutionStarted("bucket", job, started); err != nil {
		t.Fatal(err)
	}
	if err := putHedgeExecutionObservedLive("bucket", job, started, observed); err != nil {
		t.Fatal(err)
	}
	if key != r2keys.HedgeExecutionStarted(job.ID, job.AttemptID) {
		t.Fatalf("evidence key = %q", key)
	}
	if evidence.StartedUnix != started.Unix() || evidence.ObservedLiveUnix != observed.Unix() {
		t.Fatalf("refreshed evidence = %+v; start timestamp must remain immutable", evidence)
	}
}

func TestHedgeExecutionAndPublicationGrantsHaveSeparateDeadlines(t *testing.T) {
	prevGet := graceR2Get
	t.Cleanup(func() { graceR2Get = prevGet })
	now := time.Unix(1700000100, 0)
	job := cloud.AgentJob{
		ID: 91, AttemptID: 902, CohortID: 700,
		Speculative: true, SpeculativeDeadlineUnix: 1700000200,
	}
	graceR2Get = func(_ context.Context, _ string, key string) (string, error) {
		switch key {
		case r2keys.HedgeExecutionGrant(job.AttemptID):
			return `{"attempt_id":902,"cohort_id":700,"granted_at_unix":1700000000,"expires_at_unix":1700000200}`, nil
		case r2keys.HedgePublicationGrant(job.AttemptID):
			// A winner's durable authority can outlive speculative startup.
			return `{"attempt_id":902,"cohort_id":700,"authority_epoch":3,"granted_at_unix":1700000050,"expires_at_unix":0}`, nil
		default:
			t.Fatalf("unexpected grant key %q", key)
			return "", nil
		}
	}
	if err := validHedgeExecutionGrant("bucket", job, now); err != nil {
		t.Fatalf("valid execution grant: %v", err)
	}
	if _, err := validHedgePublicationGrant(context.Background(), "bucket", job, now.Add(time.Hour)); err != nil {
		t.Fatalf("durable authority grant expired at startup deadline: %v", err)
	}
}

func TestHedgeRetainedMarkerRequiresPublicationAuthority(t *testing.T) {
	dir := t.TempDir()
	oldDir, oldGet := supervisorMarkerDir, graceR2Get
	t.Cleanup(func() {
		supervisorMarkerDir = oldDir
		graceR2Get = oldGet
	})
	supervisorMarkerDir = dir
	const jobID, attemptID = int64(91), int64(902)
	trackHedgeJobAttempt(jobID, attemptID)
	now := time.Unix(1700000000, 0)
	graceR2Get = func(_ context.Context, _ string, key string) (string, error) {
		if key != r2keys.HedgePublicationGrant(attemptID) {
			t.Fatalf("grant key = %q", key)
		}
		return `{"attempt_id":902,"cohort_id":700,"authority_epoch":2,"granted_at_unix":1699999990,"expires_at_unix":0}`, nil
	}
	if !hedgeRetainedForPhase("bucket", "running:91", now) {
		t.Fatal("selected publication grant did not adopt the running attempt")
	}
	if _, err := os.Stat(hedgeRetainedAttemptMarkerPath(attemptID)); err != nil {
		t.Fatalf("persist retained marker: %v", err)
	}

	_ = os.Remove(hedgeRetainedAttemptMarkerPath(attemptID))
	graceR2Get = func(_ context.Context, _ string, _ string) (string, error) {
		return `{"attempt_id":903,"cohort_id":700,"authority_epoch":2,"granted_at_unix":1699999990,"expires_at_unix":0}`, nil
	}
	if hedgeRetainedForPhase("bucket", "running:91", now) {
		t.Fatal("attempt with a mismatched grant was treated as retained")
	}
}
