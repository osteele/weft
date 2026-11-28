package commandintent

import (
	"errors"
	"os/exec"
	"testing"
)

func TestExecutionGuardsRequireActualAdmissionOrStaging(t *testing.T) {
	cases := []struct{ name, guard, variable, admitted string }{
		{"gpu-capacity", RentalGPUCapacityGuard, "WEFT_GPU_CAPACITY_ADMITTED", "1"},
		{"payload", InventoryPayloadGuard, "WEFT_PAYLOAD_DIR", "/fixture/payload"},
		{"artifact-needs", InventoryArtifactNeedsGuard, "WEFT_ARTIFACT_NEEDS_STAGED", "1"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for _, admitted := range []bool{false, true} {
				value := ""
				if admitted {
					value = c.admitted
				}
				cmd := exec.Command("sh", "-c", c.guard+"printf USER_COMMAND_EXECUTED")
				cmd.Env = []string{c.variable + "=" + value}
				output, err := cmd.Output()
				if admitted {
					if err != nil || string(output) != "USER_COMMAND_EXECUTED" {
						t.Fatalf("admitted workload did not execute: output=%q err=%v", output, err)
					}
				} else {
					var exit *exec.ExitError
					if !errors.As(err, &exit) || exit.ExitCode() != 78 || len(output) != 0 {
						t.Fatalf("unadmitted workload crossed its gate: output=%q err=%v", output, err)
					}
				}
			}
		})
	}
}
