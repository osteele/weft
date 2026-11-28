package cmd

import (
	"fmt"
	"time"

	"github.com/osteele/weft/internal/dataplane"
	"github.com/spf13/cobra"
)

func parseAllocationCheckpointSpec(cmd *cobra.Command, inherited *dataplane.AllocationCheckpointSpec) (*dataplane.AllocationCheckpointSpec, error) {
	spec := inherited
	if cmd.Flags().Changed("allocation-checkpoint") {
		if runAllocationCheckpoint == "" {
			return nil, nil
		}
		spec = &dataplane.AllocationCheckpointSpec{ArtifactPath: runAllocationCheckpoint}
	}
	if spec == nil {
		if cmd.Flags().Changed("allocation-checkpoint-wait") {
			return nil, fmt.Errorf("--allocation-checkpoint-wait requires --allocation-checkpoint")
		}
		return nil, nil
	}
	copy := *spec
	if copy.HoldSeconds == 0 || cmd.Flags().Changed("allocation-checkpoint-wait") {
		duration, err := time.ParseDuration(runAllocationCheckpointWait)
		if err != nil || duration < time.Second || duration%time.Second != 0 {
			return nil, fmt.Errorf("--allocation-checkpoint-wait requires a positive whole-second duration")
		}
		copy.HoldSeconds = int(duration / time.Second)
	}
	if err := copy.Validate(); err != nil {
		return nil, err
	}
	return &copy, nil
}
