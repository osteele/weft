package db

import (
	"testing"
	"time"
)

// An unreadable receiver records when it was tried, so callers can bound how
// often it is retried, without disturbing the acknowledgment or the values of
// the latest well-formed read.
func TestUnknownAdmissionReadRecordsAttemptTimeAndKeepsEvidence(t *testing.T) {
	database := SetupTestDB(t)
	ctx := t.Context()
	const host = "host-admission-attempt"
	observedAt := time.Unix(1_800_000_000, 0)
	failedAt := observedAt.Add(3 * time.Minute)
	if err := SetInventoryExecutionTargetCordoned(database, host, true, "drain"); err != nil {
		t.Fatal(err)
	}
	if acknowledged, err := RecordInventoryHostAdmissionObservation(ctx, database, host, 1, true, observedAt); err != nil || !acknowledged {
		t.Fatalf("exact observation acknowledged=%t err=%v", acknowledged, err)
	}
	if err := RecordInventoryHostAdmissionUnobserved(ctx, database, host, HostAdmissionObservationUnknown, "state stale", failedAt); err != nil {
		t.Fatal(err)
	}
	policy, err := GetInventoryHostAdmission(ctx, database, host)
	if err != nil {
		t.Fatal(err)
	}
	if policy.ObservedAt == nil || *policy.ObservedAt != failedAt.Unix() {
		t.Fatalf("unknown read attempt time = %v, want %d", policy.ObservedAt, failedAt.Unix())
	}
	if policy.AcknowledgedAt == nil || *policy.AcknowledgedAt != observedAt.Unix() || policy.AcknowledgedGeneration != 1 {
		t.Fatalf("unknown read moved the acknowledgment: %+v", policy)
	}
	if policy.ObservedGeneration != 1 || policy.ObservedCordoned == nil || !*policy.ObservedCordoned {
		t.Fatalf("unknown read erased the latest well-formed values: %+v", policy)
	}
	if policy.Observation != HostAdmissionObservationUnknown || policy.ObservationDetail != "state stale" {
		t.Fatalf("unknown read not recorded: %+v", policy)
	}
}

// Only hosts cordoned in both the placement flag and the admission policy are
// listed; an uncordoned host and a never-cordoned host are not.
func TestListCordonedInventoryHostAdmissionsRequiresBothCordonRecords(t *testing.T) {
	database := SetupTestDB(t)
	ctx := t.Context()
	for _, host := range []string{"cordoned-a", "cordoned-b", "released"} {
		if err := SetInventoryExecutionTargetCordoned(database, host, true, "drain"); err != nil {
			t.Fatal(err)
		}
	}
	if err := SetInventoryExecutionTargetCordonedManually(database, "released", false, ""); err != nil {
		t.Fatal(err)
	}
	if err := UpsertInventoryExecutionTarget(database, "never-cordoned"); err != nil {
		t.Fatal(err)
	}
	admissions, err := ListCordonedInventoryHostAdmissions(ctx, database)
	if err != nil {
		t.Fatal(err)
	}
	var hosts []string
	for _, admission := range admissions {
		hosts = append(hosts, admission.Host)
	}
	if len(hosts) != 2 || hosts[0] != "cordoned-a" || hosts[1] != "cordoned-b" {
		t.Fatalf("cordoned admissions = %v, want [cordoned-a cordoned-b]", hosts)
	}
}
