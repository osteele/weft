package db

import "testing"

func TestJobCompletionMarkerCarriesSemanticFailureAtZeroExit(t *testing.T) {
	semantic := &CompletionSemanticOutcome{SchemaVersion: AgentExecutionWorkerResultSchema, Status: WorkerResultStatusHarnessFailed, Failure: "worker failed"}
	data, err := EncodeJobCompletionMarker(CompletionMarker{ExitCode: 0, RunID: 7, StartTime: 10, EndTime: 20, WorkerResult: semantic})
	if err != nil {
		t.Fatal(err)
	}
	got, err := ParseJobCompletionMarker(data)
	if err != nil || got.ExitCode != 0 || got.RunID != 7 || got.StartTime != 10 || got.EndTime != 20 || got.WorkerResult == nil || !got.WorkerResult.Failed() {
		t.Fatalf("marker=%+v error=%v; want semantic failure with factual exit zero", got, err)
	}
}

func TestJobCompletionMarkerAcceptsLegacyInteger(t *testing.T) {
	got, err := ParseJobCompletionMarker([]byte("0\n"))
	if err != nil || got.ExitCode != 0 || got.RunID != 0 || got.WorkerResult != nil {
		t.Fatalf("legacy marker=%+v error=%v", got, err)
	}
}

func TestJobCompletionMarkerRejectsMalformedOrIncompleteVersionedEvidence(t *testing.T) {
	for _, text := range []string{
		`{"schema_version":"weft.job-attempt-completion/v2","exit_code":0,"worker_result":null}`,
		`{"schema_version":"weft.job-attempt-completion/v1","exit_code":0}`,
		`{broken`,
		``,
	} {
		if _, err := ParseJobCompletionMarker([]byte(text)); err == nil {
			t.Fatalf("accepted marker %q", text)
		}
	}
}
