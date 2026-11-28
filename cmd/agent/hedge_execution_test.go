package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/r2keys"
)

func TestHedgeAdoptedCommandSurvivesR2OutagePastSpeculativeDeadline(t *testing.T) {
	resetSourceUpdateState(t)
	previousGet, previousList, previousPut := graceR2Get, graceR2List, graceR2Put
	previousAgentPut, previousMarkerDir := r2PutForAgent, supervisorMarkerDir
	supervisorMarkerDir = t.TempDir()
	t.Cleanup(func() {
		graceR2Get, graceR2List, graceR2Put = previousGet, previousList, previousPut
		r2PutForAgent, supervisorMarkerDir = previousAgentPut, previousMarkerDir
	})
	const jobID, attemptID, cohortID = int64(93), int64(904), int64(701)
	var processStarted atomic.Bool
	now := time.Now()
	graceR2Get = func(_ context.Context, _ string, key string) (string, error) {
		if processStarted.Load() {
			return "", errors.New("observer disconnected after command start")
		}
		if key == r2keys.HedgePublicationGrant(attemptID) {
			return fmt.Sprintf(`{"attempt_id":904,"cohort_id":701,"authority_epoch":1,"granted_at_unix":%d,"expires_at_unix":0}`, now.Unix()-1), nil
		}
		return "", errors.New("object absent")
	}
	graceR2List = func(_ context.Context, _ string, _ string) ([]string, error) { return nil, nil }
	graceR2Put = func(_ context.Context, _ string, key, _ string) error {
		if key == r2keys.HedgeExecutionStarted(jobID, attemptID) {
			processStarted.Store(true)
		}
		return nil
	}
	r2PutForAgent = func(string, string, string) error { return nil }
	marker := filepath.Join(t.TempDir(), "command-finished")
	workDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(workDir, "command.sh"), []byte(fmt.Sprintf("sleep 2; printf retained > %q\n", marker)), 0o600); err != nil {
		t.Fatal(err)
	}
	sources.record(workDir, "sources/hedge-execution.tar.gz")
	job := cloud.AgentJob{
		ID: jobID, RunID: attemptID, AttemptID: attemptID, CohortID: cohortID,
		Speculative: true, SpeculativeDeadlineUnix: now.Add(time.Second).Unix(),
		Tags: []string{"hedge-safe"}, Dir: workDir,
		Command: "sh command.sh",
	}
	result := runJobSequence([]cloud.AgentJob{job}, jobSequenceConfig{
		LogDir: t.TempDir(), StartTime: now, DisableJobPolling: true, SkipWorkdirDeletion: true,
	})
	data, err := os.ReadFile(marker)
	if err != nil || string(data) != "retained" || !processStarted.Load() || result.AnyFailed || result.AnyCanceled {
		t.Fatalf("adopted real command did not survive observation outage: bytes=%q error=%v result=%+v", data, err, result)
	}
	if time.Now().Unix() < job.SpeculativeDeadlineUnix {
		t.Fatal("scenario did not cross the speculative deadline")
	}
}
