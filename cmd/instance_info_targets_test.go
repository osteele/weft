package cmd

import (
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/spf13/cobra"
)

// seedCordonedInventoryTarget records an inventory execution target the way
// the wb296 report observed it: present in inventory, with an actual cordon.
func seedCordonedInventoryTarget(t *testing.T, host, reason string) {
	t.Helper()
	database, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer database.Close()
	if err := db.UpsertInventoryExecutionTarget(database, host); err != nil {
		t.Fatalf("upsert inventory target %s: %v", host, err)
	}
	if err := db.SetInventoryExecutionTargetCordoned(database, host, true, reason); err != nil {
		t.Fatalf("cordon inventory target %s: %v", host, err)
	}
}

// Every named inventory target is reported in argument order.
func TestInstanceInfoPrintsEveryInventoryTarget(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	seedCordonedInventoryTarget(t, "host-alpha", "held for maintenance")
	seedCordonedInventoryTarget(t, "host-beta", "")
	previousNoSync := instanceStatusNoSync
	instanceStatusNoSync = true
	t.Cleanup(func() { instanceStatusNoSync = previousNoSync })

	var out string
	var commandErr error
	out = captureStdout(t, func() {
		commandErr = runInstanceStatus(&cobra.Command{}, []string{"host-alpha", "host-beta"})
	})
	if commandErr != nil {
		t.Fatalf("multi-target instance info: %v\noutput:\n%s", commandErr, out)
	}
	first := strings.Index(out, "Target host-alpha")
	second := strings.Index(out, "Target host-beta")
	if first < 0 || second < 0 {
		t.Fatalf("multi-target info output is missing a target:\n%s", out)
	}
	if second < first {
		t.Fatalf("targets printed out of order:\n%s", out)
	}
	if !strings.Contains(out, "held for maintenance") {
		t.Fatalf("host-alpha cordon detail missing:\n%s", out)
	}
}

// TestInstanceInfoRejectsUnknownTargetBeforePartialWork: an unknown target ID
// must be rejected before any target is reported; success must never silently
// ignore target IDs or half-report a command line that cannot be served.
func TestInstanceInfoRejectsUnknownTargetBeforePartialWork(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	seedCordonedInventoryTarget(t, "host-alpha", "")

	previousNoSync := instanceStatusNoSync
	instanceStatusNoSync = true
	t.Cleanup(func() { instanceStatusNoSync = previousNoSync })

	var out string
	var commandErr error
	out = captureStdout(t, func() {
		commandErr = runInstanceStatus(&cobra.Command{}, []string{"host-alpha", "host-missing"})
	})
	if commandErr == nil {
		t.Fatal("unknown trailing target was accepted")
	}
	if out != "" {
		t.Fatalf("rejection produced partial output before failing:\n%s", out)
	}
}

// TestInstanceInfoMixedCardinalityReportsBothKinds: the documented <id> [id...]
// cardinality also holds when a cloud instance ID and an inventory host are
// named together — both are reported, neither dropped.
func TestInstanceInfoMixedCardinalityReportsBothKinds(t *testing.T) {
	database := db.SetupTestDB(t)
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusCompleted, Provider: "runpod"})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	database.Close()
	seedCordonedInventoryTarget(t, "host-alpha", "held for maintenance")

	previousNoSync := instanceStatusNoSync
	instanceStatusNoSync = true
	t.Cleanup(func() { instanceStatusNoSync = previousNoSync })

	var out string
	var commandErr error
	out = captureStdout(t, func() {
		commandErr = runInstanceStatus(&cobra.Command{}, []string{ids.FormatInstanceID(launchID), "host-alpha"})
	})
	if commandErr != nil {
		t.Fatalf("mixed-target instance info: %v\noutput:\n%s", commandErr, out)
	}
	if !strings.Contains(out, "Instance "+ids.FormatInstanceID(launchID)) {
		t.Fatalf("cloud instance target missing:\n%s", out)
	}
	if !strings.Contains(out, "Target host-alpha") {
		t.Fatalf("inventory target missing:\n%s", out)
	}
}

// TestInstanceInfoJSONRejectsInventoryTargetBeforeOutput: in --json mode the
// documented JSON object is per cloud instance, so inventory hosts are
// rejected up front and no partial JSON reaches stdout.
func TestInstanceInfoJSONRejectsInventoryTargetBeforeOutput(t *testing.T) {
	database := db.SetupTestDB(t)
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusCompleted, Provider: "runpod"})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	database.Close()
	seedCordonedInventoryTarget(t, "host-alpha", "")

	previousNoSync, previousJSON := instanceStatusNoSync, instanceInfoJSON
	instanceStatusNoSync, instanceInfoJSON = true, true
	t.Cleanup(func() { instanceStatusNoSync, instanceInfoJSON = previousNoSync, previousJSON })

	var out string
	var commandErr error
	out = captureStdout(t, func() {
		commandErr = runInstanceStatus(&cobra.Command{}, []string{ids.FormatInstanceID(launchID), "host-alpha"})
	})
	if commandErr == nil {
		t.Fatal("JSON mode accepted an inventory host target")
	}
	if out != "" {
		t.Fatalf("JSON rejection produced partial stdout:\n%s", out)
	}
}
