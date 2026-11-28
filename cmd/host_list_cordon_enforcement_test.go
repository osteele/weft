package cmd

import (
	"context"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
)

// hostListLegacyRowFields is the host_list row key set before
// cordon_enforcement was added. It must survive unchanged.
var hostListLegacyRowFields = []string{
	"capabilities", "capability_observations", "cordon_schedule", "cordon_schedule_owned",
	"cordon_status", "name", "next_cordon_transition", "ssh_identity_file", "ssh_target", "type",
}

func TestHostListJSONCordonEnforcementIsAdditive(t *testing.T) {
	declared := jsonFieldSet(t, hostListJSONRow{})
	if !slices.Contains(declared, "cordon_enforcement") {
		t.Fatalf("host_list row does not declare cordon_enforcement: %q", declared)
	}
	additive := []string{
		"cordon_enforcement", "cordon_reason", "cordoned_at", "cordon_source", "cordon_until",
		"blackout_windows", "blackout_active",
	}
	legacy := slices.DeleteFunc(slices.Clone(declared), func(name string) bool { return slices.Contains(additive, name) })
	want := slices.Clone(hostListLegacyRowFields)
	slices.Sort(want)
	if !reflect.DeepEqual(legacy, want) {
		t.Fatalf("legacy host_list row fields changed:\n got %q\nwant %q", legacy, want)
	}
	// Additive optional fields stay within version 1 (HostListMachineSurface).
	row := hostListRow{
		Type:         "host",
		Name:         "host-alpha",
		CordonStatus: "cordoned",
		AdmissionEnforcement: &db.HostAdmissionEnforcement{
			State:      db.HostAdmissionEnforcementPending,
			Cordoned:   true,
			Generation: 1,
		},
	}
	doc, raw := decodeHostListJSON(t, []hostListRow{row})
	if doc["kind"] != "host_list" || doc["version"] != float64(1) {
		t.Fatalf("envelope identity changed: %s", raw)
	}
	first := doc["hosts"].([]any)[0].(map[string]any)
	enforcement, _ := first["cordon_enforcement"].(map[string]any)
	if enforcement["state"] != "pending" || enforcement["generation"] != float64(1) || enforcement["cordoned"] != true {
		t.Fatalf("cordon_enforcement = %v: %s", enforcement, raw)
	}
	if first["cordon_status"] != "cordoned" {
		t.Fatalf("cordon_status = %v: %s", first["cordon_status"], raw)
	}
}

func TestHostListJSONPublishesCordonEnforcementFromRecordedEvidence(t *testing.T) {
	database := db.SetupTestDB(t)
	ctx := context.Background()
	hosts := []string{"enf-acked", "enf-published", "enf-pending", "enf-unknown", "enf-ack-then-unknown", "enf-legacy", "enf-open", "enf-uncordoned"}
	specs := make([]inventory.HostSpec, 0, len(hosts))
	for _, host := range hosts {
		specs = append(specs, inventory.HostSpec{Name: host})
	}
	setTestHostInventory(t, specs)
	t.Cleanup(config.SetConfigPathsForTesting(filepath.Join(t.TempDir(), "config.toml"), ""))

	base := time.Now().Add(time.Minute).Truncate(time.Second)
	published, acknowledged, failed := base, base.Add(time.Minute), base.Add(2*time.Minute)
	cordon := func(host string) {
		t.Helper()
		if err := db.SetInventoryExecutionTargetCordoned(database, host, true, "maintenance"); err != nil {
			t.Fatal(err)
		}
	}
	publish := func(host string, generation int64, cordoned bool) {
		t.Helper()
		if ok, err := db.RecordInventoryHostAdmissionPublished(ctx, database, host, generation, cordoned, published); err != nil || !ok {
			t.Fatalf("record publication for %s: %t, %v", host, ok, err)
		}
	}
	observe := func(host string, generation int64, cordoned bool) {
		t.Helper()
		if _, err := db.RecordInventoryHostAdmissionObservation(ctx, database, host, generation, cordoned, acknowledged); err != nil {
			t.Fatal(err)
		}
	}
	unobserved := func(host string, observation db.HostAdmissionObservation, detail string) {
		t.Helper()
		if err := db.RecordInventoryHostAdmissionUnobserved(ctx, database, host, observation, detail, failed); err != nil {
			t.Fatal(err)
		}
	}

	cordon("enf-acked")
	publish("enf-acked", 1, true)
	observe("enf-acked", 1, true)

	cordon("enf-published")
	publish("enf-published", 1, true)

	cordon("enf-pending")

	cordon("enf-unknown")
	unobserved("enf-unknown", db.HostAdmissionObservationUnknown, "ssh: connect to host enf-unknown port 22: Connection refused")

	cordon("enf-ack-then-unknown")
	publish("enf-ack-then-unknown", 1, true)
	observe("enf-ack-then-unknown", 1, true)
	unobserved("enf-ack-then-unknown", db.HostAdmissionObservationUnknown, "queue update receiver has no fresh observation")

	cordon("enf-legacy")
	unobserved("enf-legacy", db.HostAdmissionObservationUnsupported, "queue runner protocol version on enf-legacy is 6, older than required version 7")

	// Cordoned and released: an open policy acknowledged by the runner.
	cordon("enf-uncordoned")
	if err := db.SetInventoryExecutionTargetCordonedManually(database, "enf-uncordoned", false, ""); err != nil {
		t.Fatal(err)
	}
	publish("enf-uncordoned", 2, false)
	observe("enf-uncordoned", 2, false)

	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	rows, err := loadHostListRows(time.Now(), database, cfg)
	if err != nil {
		t.Fatal(err)
	}
	doc, raw := decodeHostListJSON(t, rows)
	if doc["version"] != float64(1) {
		t.Fatalf("version = %v, want 1: %s", doc["version"], raw)
	}
	byName := map[string]map[string]any{}
	for _, entry := range doc["hosts"].([]any) {
		row := entry.(map[string]any)
		byName[row["name"].(string)] = row
	}
	enforcement := func(host string) map[string]any {
		t.Helper()
		row, ok := byName[host]
		if !ok {
			t.Fatalf("host %s missing: %s", host, raw)
		}
		value, ok := row["cordon_enforcement"].(map[string]any)
		if !ok {
			t.Fatalf("host %s has no cordon_enforcement: %v", host, row)
		}
		return value
	}
	unix := func(at time.Time) float64 { return float64(at.Unix()) }

	// cordon_status keeps its meaning: database placement eligibility only.
	for _, host := range []string{"enf-acked", "enf-published", "enf-pending", "enf-unknown", "enf-ack-then-unknown", "enf-legacy"} {
		if byName[host]["cordon_status"] != "cordoned" {
			t.Fatalf("%s cordon_status = %v, want cordoned", host, byName[host]["cordon_status"])
		}
	}
	for _, host := range []string{"enf-open", "enf-uncordoned"} {
		if byName[host]["cordon_status"] != "uncordoned" {
			t.Fatalf("%s cordon_status = %v, want uncordoned", host, byName[host]["cordon_status"])
		}
	}

	acked := enforcement("enf-acked")
	if acked["state"] != "acknowledged" || acked["cordoned"] != true || acked["generation"] != float64(1) ||
		acked["observed_generation"] != float64(1) || acked["checked_at"] != unix(acknowledged) ||
		acked["published_at"] != unix(published) || acked["acknowledged_at"] != unix(acknowledged) {
		t.Fatalf("acknowledged enforcement = %v", acked)
	}
	if _, present := acked["reason"]; present {
		t.Fatalf("acknowledged enforcement carries a reason: %v", acked)
	}

	pub := enforcement("enf-published")
	if pub["state"] != "published" || pub["published_at"] != unix(published) {
		t.Fatalf("published enforcement = %v", pub)
	}
	if _, present := pub["acknowledged_at"]; present {
		t.Fatalf("a publication carries an acknowledgment: %v", pub)
	}

	if pending := enforcement("enf-pending"); pending["state"] != "pending" || pending["generation"] != float64(1) {
		t.Fatalf("pending enforcement = %v", pending)
	}

	unknown := enforcement("enf-unknown")
	if unknown["state"] != "unknown" || unknown["reason"] != "ssh: connect to host enf-unknown port 22: Connection refused" ||
		unknown["checked_at"] != unix(failed) {
		t.Fatalf("unknown enforcement = %v", unknown)
	}
	if _, present := unknown["observed_generation"]; present {
		t.Fatalf("an unreadable runner reported an observed generation: %v", unknown)
	}

	// A persisted acknowledgment followed by an unreadable runner is not
	// current enforcement: unknown, with the acknowledgment kept as evidence.
	stale := enforcement("enf-ack-then-unknown")
	if stale["state"] != "unknown" || stale["acknowledged_at"] != unix(acknowledged) || stale["checked_at"] != unix(failed) {
		t.Fatalf("acknowledged-then-unknown enforcement = %v", stale)
	}
	if _, present := stale["observed_generation"]; present {
		t.Fatalf("stale observation reported as current: %v", stale)
	}

	legacy := enforcement("enf-legacy")
	if legacy["state"] != "not_enforced" || legacy["reason"] != "queue runner protocol version on enf-legacy is 6, older than required version 7" {
		t.Fatalf("legacy enforcement = %v", legacy)
	}

	open := enforcement("enf-uncordoned")
	if open["state"] != "acknowledged" || open["cordoned"] != false || open["generation"] != float64(2) {
		t.Fatalf("open enforcement = %v", open)
	}

	// No policy and no cordon: nothing to enforce, so the field is absent.
	if _, present := byName["enf-open"]["cordon_enforcement"]; present {
		t.Fatalf("never-cordoned host carries cordon_enforcement: %v", byName["enf-open"])
	}
}
