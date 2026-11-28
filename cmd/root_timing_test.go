package cmd

import (
	"testing"

	"github.com/spf13/cobra"
)

func TestTimingOptInBoundariesAndPrecedence(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want bool
	}{
		{"absent", []string{"status"}, false},
		{"enabled before command", []string{"--timings", "status"}, true},
		{"enabled after command", []string{"status", "--timings"}, true},
		{"explicit false", []string{"--timings", "status", "--timings=false"}, false},
		{"re-enabled", []string{"--timings=false", "status", "--timings"}, true},
		{"job argument boundary", []string{"run", "host", "--", "worker", "--timings"}, false},
		{"marker terminates options", []string{"status", "--", "--timings"}, false},
		{"invalid boolean still measures usage failure", []string{"status", "--timings=maybe"}, true},
		{"string flag value is not opt-in", []string{"list", "--format", "--timings"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := timingOptIn(tt.args); got != tt.want {
				t.Fatalf("timingOptIn(%q) = %v, want %v", tt.args, got, tt.want)
			}
		})
	}
}

func TestTimingOptInUsesSelectedCommandFlagScope(t *testing.T) {
	command := &cobra.Command{Use: "timing-scope"}
	command.Flags().Bool("format", false, "")
	rootCmd.AddCommand(command)
	t.Cleanup(func() { rootCmd.RemoveCommand(command) })
	if !timingOptIn([]string{"timing-scope", "--format", "--timings"}) {
		t.Fatal("a string flag on another command consumed the selected command's timing opt-in")
	}
}

func TestTimingOptInDisabledAvoidsRecorderSetupAllocations(t *testing.T) {
	if allocations := testing.AllocsPerRun(20, func() {
		timingOptIn([]string{"status", "--json"})
	}); allocations != 0 {
		t.Fatalf("disabled timing pre-scan allocated %v objects", allocations)
	}
}
