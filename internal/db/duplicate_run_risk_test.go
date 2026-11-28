package db

import (
	"database/sql"
	"encoding/json"
	"strings"
	"testing"
)

func TestParseJobDuplicateRunRisk(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want JobDuplicateRunRisk
	}{
		{raw: "accept", want: JobDuplicateRunRiskAccept},
		{raw: "avoid", want: JobDuplicateRunRiskAvoid},
		{raw: "  AVOID ", want: JobDuplicateRunRiskAvoid},
	} {
		got, err := ParseJobDuplicateRunRisk(tc.raw)
		if err != nil || got != tc.want {
			t.Fatalf("ParseJobDuplicateRunRisk(%q) = %q, %v; want %q", tc.raw, got, err, tc.want)
		}
	}
	for _, raw := range []string{"", " ", "sometimes", "accepted", "global"} {
		if got, err := ParseJobDuplicateRunRisk(raw); err == nil {
			t.Fatalf("ParseJobDuplicateRunRisk(%q) = %q, want an error", raw, got)
		}
	}
}

func TestJobMetadataDuplicateRunRiskRoundTrip(t *testing.T) {
	encoded, err := json.Marshal(&JobMetadata{DuplicateRunRisk: JobDuplicateRunRiskAvoid})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"duplicate_run_risk":"avoid"`) {
		t.Fatalf("encoded metadata %s does not carry the policy", encoded)
	}
	empty, err := json.Marshal(&JobMetadata{})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(empty), "duplicate_run_risk") {
		t.Fatalf("metadata without a policy encodes one: %s", empty)
	}
}

// A non-string stored value must not erase the rest of the job's metadata,
// and must read as a set-but-invalid policy.
func TestJobDuplicateRunRiskToleratesANonStringStoredValue(t *testing.T) {
	meta := decodeJobMetadata(sql.NullString{Valid: true, String: `{"duplicate_run_risk": 5, "wall_time_seconds": 60}`})
	if meta == nil {
		t.Fatal("a non-string duplicate_run_risk failed the whole metadata decode")
	}
	if meta.WallTimeSeconds != 60 {
		t.Fatalf("wall_time_seconds = %d, want 60 kept", meta.WallTimeSeconds)
	}
	job := &Job{Metadata: meta}
	value, set, valid := job.DuplicateRunRiskOverride()
	if !set || valid || value != "5" {
		t.Fatalf("override = %q (set %t, valid %t), want the raw value set and invalid", value, set, valid)
	}
	if null := decodeJobMetadata(sql.NullString{Valid: true, String: `{"duplicate_run_risk": null}`}); null == nil {
		t.Fatal("null policy failed the decode")
	} else if _, set, _ := (&Job{Metadata: null}).DuplicateRunRiskOverride(); set {
		t.Fatal("a null policy reads as set")
	}
}

func TestJobDuplicateRunRiskOverride(t *testing.T) {
	for _, tc := range []struct {
		name      string
		job       *Job
		wantValue JobDuplicateRunRisk
		wantSet   bool
		wantValid bool
	}{
		{name: "nil job", job: nil},
		{name: "no metadata", job: &Job{}},
		{name: "metadata without a policy", job: &Job{Metadata: &JobMetadata{}}},
		{name: "accept", job: &Job{Metadata: &JobMetadata{DuplicateRunRisk: "accept"}}, wantValue: JobDuplicateRunRiskAccept, wantSet: true, wantValid: true},
		{name: "stored mixed case is canonical", job: &Job{Metadata: &JobMetadata{DuplicateRunRisk: "Avoid"}}, wantValue: JobDuplicateRunRiskAvoid, wantSet: true, wantValid: true},
		{name: "invalid", job: &Job{Metadata: &JobMetadata{DuplicateRunRisk: "sometimes"}}, wantValue: "sometimes", wantSet: true},
		{name: "unreadable metadata", job: &Job{metadataUnreadable: true}, wantSet: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			value, set, valid := tc.job.DuplicateRunRiskOverride()
			if value != tc.wantValue || set != tc.wantSet || valid != tc.wantValid {
				t.Fatalf("DuplicateRunRiskOverride() = %q, %t, %t; want %q, %t, %t", value, set, valid, tc.wantValue, tc.wantSet, tc.wantValid)
			}
		})
	}
}

// Job metadata that cannot be decoded leaves every per-job policy unknown,
// which is not the same as absent.
func TestScannedJobReportsUnreadableMetadata(t *testing.T) {
	database := setupTestDB(t)
	unreadable, readable := int64(4201), int64(4202)
	insertTestJob(t, database, unreadable, "echo a", "/tmp/project", StatusQueued)
	insertTestJob(t, database, readable, "echo b", "/tmp/project", StatusQueued)
	if _, err := database.Exec(`UPDATE job_attempts SET job_metadata = '{not json' WHERE job_id = ?`, unreadable); err != nil {
		t.Fatal(err)
	}
	job, err := GetJobByID(database, unreadable)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID: %+v, %v", job, err)
	}
	if !job.MetadataUnreadable() {
		t.Fatal("undecodable metadata not reported as unreadable")
	}
	if _, set, valid := job.DuplicateRunRiskOverride(); !set || valid {
		t.Fatalf("override set %t valid %t; want set and invalid for unreadable metadata", set, valid)
	}
	other, err := GetJobByID(database, readable)
	if err != nil || other == nil {
		t.Fatalf("GetJobByID: %+v, %v", other, err)
	}
	if other.MetadataUnreadable() {
		t.Fatal("a job without metadata reported as unreadable")
	}
	if _, set, _ := other.DuplicateRunRiskOverride(); set {
		t.Fatal("a job without metadata reports a policy")
	}
}

// The policy is a submission fact: a fresh attempt (requeue, retry,
// re-placement, move) keeps it, from the previous attempt or, for a job that
// was never placed, from the submission record.
func TestDuplicateRunRiskSurvivesFreshAttempts(t *testing.T) {
	t.Run("requeue", func(t *testing.T) {
		database := setupTestDB(t)
		jobID := int64(4203)
		insertTestJob(t, database, jobID, "echo retry-me", "/tmp/project", StatusFailed)
		if err := SetJobMetadata(database, jobID, &JobMetadata{DuplicateRunRisk: JobDuplicateRunRiskAvoid}); err != nil {
			t.Fatal(err)
		}
		if err := RequeueFreshAttemptByID(database, jobID, ""); err != nil {
			t.Fatalf("RequeueFreshAttemptByID: %v", err)
		}
		job, err := GetJobByID(database, jobID)
		if err != nil || job == nil {
			t.Fatalf("GetJobByID: %+v, %v", job, err)
		}
		if value, set, valid := job.DuplicateRunRiskOverride(); !set || !valid || value != JobDuplicateRunRiskAvoid {
			t.Fatalf("policy after requeue = %q (set %t, valid %t), want avoid", value, set, valid)
		}
	})
	t.Run("fresh attempt with no other metadata", func(t *testing.T) {
		database := setupTestDB(t)
		jobID := int64(4204)
		insertTestJob(t, database, jobID, "echo place-me", "/tmp/project", StatusFailed)
		if err := SetJobMetadata(database, jobID, &JobMetadata{DuplicateRunRisk: JobDuplicateRunRiskAccept}); err != nil {
			t.Fatal(err)
		}
		attemptID, err := CreateAttempt(database, jobID, "", nil, StatusQueued)
		if err != nil {
			t.Fatalf("CreateAttempt: %v", err)
		}
		var raw sql.NullString
		if err := database.QueryRow(`SELECT job_metadata FROM job_attempts WHERE id = ?`, attemptID).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		meta := decodeJobMetadata(raw)
		if meta == nil || meta.DuplicateRunRisk != JobDuplicateRunRiskAccept {
			t.Fatalf("fresh attempt metadata = %+v (raw %q), want the policy carried", meta, raw.String)
		}
	})
}
