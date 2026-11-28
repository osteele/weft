package cmd

import (
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

func TestInstanceInfoJSONRejectsInventoryHost(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.SaveCachedHostInfo(database, &db.CachedHostInfo{Name: "host-alpha", LastUpdated: 123}); err != nil {
		t.Fatal(err)
	}
	previousJSON := instanceInfoJSON
	instanceInfoJSON = true
	t.Cleanup(func() { instanceInfoJSON = previousJSON })

	var commandErr error
	out := captureStdout(t, func() {
		commandErr = runInstanceStatus(&cobra.Command{}, []string{"host-alpha"})
	})
	if commandErr == nil || out != "" {
		t.Fatalf("JSON mode must reject inventory hosts without human output: err=%v stdout=%q", commandErr, out)
	}
}
