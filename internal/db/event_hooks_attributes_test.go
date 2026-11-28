package db

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

// The lifecycle hook event payload carries the job's opaque client
// attributes, populated at delivery (claim) time from the job's stored
// metadata — not from an event column.
func TestLifecycleEventPayloadCarriesJobAttributes(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "test-host", t.TempDir(), "true", "attributes hook test")
	if err != nil {
		t.Fatal(err)
	}
	attributes := map[string]string{"submitter": "agent-review", "subject": "weft/11229"}
	if err := SetJobMetadata(database, jobID, &JobMetadata{Attributes: attributes}); err != nil {
		t.Fatal(err)
	}
	exit := 0
	if err := CloseAttempt(database, jobID, StatusCompleted, &exit, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}

	claims, err := ClaimLifecycleHookDeliveries(context.Background(), database, "hook-attrs", jobID, 0, time.Now(), time.Minute, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(claims) == 0 {
		t.Fatal("no deliveries claimed")
	}
	sawTerminal := false
	for _, delivery := range claims {
		if delivery.Event.EventKind != "job.terminal" {
			continue
		}
		sawTerminal = true
		if !reflect.DeepEqual(delivery.Event.Attributes, attributes) {
			t.Fatalf("claimed event attributes = %v, want %v", delivery.Event.Attributes, attributes)
		}
		payload, err := json.Marshal(delivery.Event)
		if err != nil {
			t.Fatal(err)
		}
		var decoded map[string]any
		if err := json.Unmarshal(payload, &decoded); err != nil {
			t.Fatal(err)
		}
		got, ok := decoded["attributes"].(map[string]any)
		if !ok {
			t.Fatalf("event payload %s has no attributes object", payload)
		}
		if got["submitter"] != "agent-review" || got["subject"] != "weft/11229" {
			t.Fatalf("event payload attributes = %v", got)
		}
		if delivery.Event.SchemaVersion != JobEventSchemaVersion {
			t.Fatalf("schema_version = %q, want %q", delivery.Event.SchemaVersion, JobEventSchemaVersion)
		}
	}
	if !sawTerminal {
		t.Fatal("no terminal event claimed")
	}
}

func TestLifecycleEventOmitsEmptyAttributes(t *testing.T) {
	event := JobLifecycleEvent{SchemaVersion: JobEventSchemaVersion, EventKind: "job.terminal"}
	payload, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(payload, []byte("attributes")) {
		t.Fatalf("event without attributes emitted the field: %s", payload)
	}
}
