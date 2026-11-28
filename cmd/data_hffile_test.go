package cmd

import (
	"errors"
	"testing"

	"github.com/spf13/cobra"
)

func TestDataFetchPinnedFileRejectsEveryExplicitRevision(t *testing.T) {
	previousHost := dataFetchHost
	t.Cleanup(func() { dataFetchHost = previousHost })
	dataFetchHost = "weft-hf-file-test-invalid-host"
	ref := "hf-file:org/model@0123456789abcdef0123456789abcdef01234567/config.json"
	for _, revision := range []string{"main", "refs/pr/1", ""} {
		t.Run("explicit_"+revision, func(t *testing.T) {
			cmd := &cobra.Command{}
			cmd.Flags().String("revision", "main", "")
			if err := cmd.Flags().Set("revision", revision); err != nil {
				t.Fatal(err)
			}
			err := runDataFetch(cmd, []string{ref})
			var usage usageError
			if !errors.As(err, &usage) {
				t.Fatalf("explicit revision must fail at usage validation, got %v", err)
			}
		})
	}
	cmd := &cobra.Command{}
	cmd.Flags().String("revision", "main", "")
	err := runDataFetch(cmd, []string{ref})
	var usage usageError
	if err == nil || errors.As(err, &usage) {
		t.Fatalf("without --revision a valid pin must reach host validation, got %v", err)
	}
}
