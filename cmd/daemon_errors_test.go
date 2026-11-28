package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/logging"
	"github.com/spf13/cobra"
)

func TestDaemonErrorsReportsUnavailableSourceBeforeReturningError(t *testing.T) {
	originalFile, originalLines, originalJSON := daemonErrorsFile, daemonErrorsLines, daemonErrorsJSON
	t.Cleanup(func() {
		daemonErrorsFile, daemonErrorsLines, daemonErrorsJSON = originalFile, originalLines, originalJSON
	})
	daemonErrorsFile, daemonErrorsLines, daemonErrorsJSON = filepath.Join(t.TempDir(), "absent.log"), 10, true
	var output bytes.Buffer
	command := &cobra.Command{}
	command.SetContext(context.Background())
	command.SetOut(&output)
	if err := runDaemonErrors(command, nil); err == nil {
		t.Fatal("unavailable log was reported as a successful census")
	}
	var result logging.Census
	if err := json.Unmarshal(output.Bytes(), &result); err != nil {
		t.Fatalf("unavailable-source result was lost: %v", err)
	}
	if result.Complete || result.SourceSize != nil || result.SourceModified != nil || result.SourceAgeSeconds != nil || result.Diagnostic == "" {
		t.Fatalf("unavailable source became healthy/zero-size/fresh: %+v", result)
	}
	if err := result.Validate(); err != nil {
		t.Fatal(err)
	}
}
