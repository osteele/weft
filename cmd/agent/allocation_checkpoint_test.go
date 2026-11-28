package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/dataplane"
)

func TestRejectCheckpointRequestRetriesPartialDualAckWithoutOverwritingDecision(t *testing.T) {
	resetGraceJobDecisions(t)
	checkpoint := controlplane.AllocationCheckpoint{InstanceID: 731, ID: "hold_01"}
	checkpointKey, _ := controlplane.AllocationCheckpointAckKey(731, checkpoint.ID, "req_1")
	commandKey := controlplane.GraceCommandAckKey(731, "req_1")
	objects := map[string]string{}
	puts := 0
	previousGet, previousPut := graceR2Get, graceR2Put
	t.Cleanup(func() { graceR2Get, graceR2Put = previousGet, previousPut })
	graceR2Get = func(_ context.Context, _ string, key string) (string, error) { return objects[key], nil }
	graceR2Put = func(_ context.Context, _ string, key, value string) error {
		puts++
		if puts == 2 {
			return fmt.Errorf("injected second ACK failure")
		}
		objects[key] = value
		return nil
	}
	if _, err := rejectOneCheckpointRequest("bucket", checkpoint, "req_1", "ended"); err == nil {
		t.Fatal("expected partial dual-ack failure")
	}
	if _, ok := objects[checkpointKey]; !ok {
		t.Fatal("checkpoint acknowledgment missing after first write")
	}
	if _, err := rejectOneCheckpointRequest("bucket", checkpoint, "req_1", "ended"); err != nil {
		t.Fatalf("retry: %v", err)
	}
	var checkpointAck, commandAck controlplane.GraceCommandAck
	if err := json.Unmarshal([]byte(objects[checkpointKey]), &checkpointAck); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(objects[commandKey]), &commandAck); err != nil {
		t.Fatal(err)
	}
	if checkpointAck.Accepted || commandAck.Accepted {
		t.Fatalf("expected paired rejection: %+v %+v", checkpointAck, commandAck)
	}

	positive, _ := json.Marshal(controlplane.GraceCommandAck{RequestID: "req_1", Kind: controlplane.GraceCommandJobs, Accepted: true})
	delete(objects, checkpointKey)
	objects[commandKey] = string(positive)
	if _, err := rejectOneCheckpointRequest("bucket", checkpoint, "req_1", "ended"); err != nil {
		t.Fatalf("copy existing positive decision: %v", err)
	}
	if err := json.Unmarshal([]byte(objects[checkpointKey]), &checkpointAck); err != nil {
		t.Fatal(err)
	}
	if !checkpointAck.Accepted {
		t.Fatal("positive durable decision was overwritten")
	}
}

func TestAllocationCheckpointFinalCommandAdmission(t *testing.T) {
	for _, name := range []string{"valid", "missing record", "wrong consumer", "changed artifact", "changed GPU", "expired", "different decision"} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			binary := filepath.Join(root, "nvidia-smi")
			if err := os.WriteFile(binary, []byte("#!/bin/sh\nprintf '0, GPU-original\\n'\n"), 0755); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", root+string(os.PathListSeparator)+os.Getenv("PATH"))
			artifact := []byte("{\"forecast\":42}\n")
			digest := sha256.Sum256(artifact)
			hash := hex.EncodeToString(digest[:])
			file := filepath.Join(root, "forecast.json")
			if err := os.WriteFile(file, artifact, 0600); err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			key, err := controlplane.AllocationCheckpointArtifactKey(731, "hold_01")
			if err != nil {
				t.Fatal(err)
			}
			checkpoint := controlplane.AllocationCheckpoint{
				Schema: controlplane.AllocationCheckpointSchema, ID: "hold_01", InstanceID: 731,
				ProducerJobID: 91, ProducerRunID: 1, ConsumerJobID: 92, ConsumerRunID: 2,
				GPUUUIDs: []string{"GPU-original"}, ArtifactSHA256: hash, ArtifactR2Key: key,
				SourceSHA256: strings.Repeat("a", 64), CreatedAtUnix: now.Add(-time.Minute).Unix(),
				ExpiresAtUnix: now.Add(time.Minute).Unix(), State: "continued", DecisionRequestID: "request_01",
			}
			job := cloud.AgentJob{ID: 92, RunID: 2, Dir: root, CheckpointAdmission: &dataplane.AllocationCheckpointAdmission{
				ID: checkpoint.ID, DecisionRequestID: checkpoint.DecisionRequestID, ArtifactSHA256: hash,
				ArtifactPath: file, ExpiresAtUnix: checkpoint.ExpiresAtUnix, GPUUUIDs: []string{"GPU-original"},
			}}
			job.CheckpointRequirement = &dataplane.CheckpointRequirement{InstanceID: checkpoint.InstanceID, ID: checkpoint.ID, ArtifactSHA256: hash}
			switch name {
			case "wrong consumer":
				checkpoint.ConsumerRunID++
			case "changed artifact":
				if err := os.WriteFile(file, []byte("changed"), 0600); err != nil {
					t.Fatal(err)
				}
			case "changed GPU":
				checkpoint.GPUUUIDs = []string{"GPU-other"}
			case "expired":
				checkpoint.ExpiresAtUnix = now.Add(-time.Second).Unix()
			case "different decision":
				checkpoint.DecisionRequestID = "other_request"
			}
			data, err := json.Marshal(checkpoint)
			if err != nil {
				t.Fatal(err)
			}
			previous := graceR2Get
			t.Cleanup(func() { graceR2Get = previous })
			graceR2Get = func(_ context.Context, _ string, requested string) (string, error) {
				want, keyErr := controlplane.AllocationCheckpointKey(checkpoint.InstanceID, checkpoint.ID)
				if keyErr != nil || requested != want {
					t.Fatalf("unexpected record lookup %q: %v", requested, keyErr)
				}
				if name == "missing record" {
					return "", nil
				}
				return string(data), nil
			}
			got, err := verifyCheckpointCommandAdmission(job, jobSequenceConfig{R2Bucket: "private-test", InstanceID: 731, StartTime: now, MaxTime: time.Minute}, []string{"0"})
			if name == "valid" {
				if err != nil || len(got) != 1 || got[0] != "GPU-original" {
					t.Fatalf("valid admission: UUIDs=%v error=%v", got, err)
				}
			} else if err == nil || got != nil {
				t.Fatalf("unsafe %s admitted: UUIDs=%v error=%v", name, got, err)
			}
		})
	}
}
