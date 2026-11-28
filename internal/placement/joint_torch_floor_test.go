package placement

import (
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/dataloc"
	dbpkg "github.com/osteele/weft/internal/db"
)

func TestRedirectedScriptAndProjectArchitectureFloor(t *testing.T) {
	for _, source := range []struct {
		name, project, variant, script string
	}{
		{"script imposes floor", "2.6.0", "cu124", "2.9.1"},
		{"project imposes floor", "2.9.1", "cu128", "2.6.0"},
	} {
		for _, policy := range []string{"auto", "none"} {
			t.Run(source.name+"/"+policy, func(t *testing.T) {
				dir := t.TempDir()
				dataloc.WriteTestTorchPin(t, dir, source.project, source.variant)
				writePyproject(t, dir, "[project]\ndependencies = [\"torch=="+source.project+"\"]\n")
				writeScript(t, filepath.Join(dir, "direct.py"), "# /// script\n# dependencies = [\"torch=="+source.script+"\"]\n# ///\n")
				job := &dbpkg.Job{
					WorkingDir:  dir,
					Command:     "uv run direct.py",
					GPUClass:    "nvidia",
					SetupPolicy: policy,
					EnvVars:     []string{"PYTHONPATH=/project"},
				}
				constraints := ResolveConstraintsFromJob(job).Constraints
				target := hostAlphaTarget()
				target.CUDAVersion = "13.0"
				target.NVIDIADriverMajor = 580
				target.Devices[0].ComputeCap = "7.0"
				if verdict := EvaluateEligibility(constraints, target); verdict.Eligible || !hasReason(verdict, ReasonComputeCapMin) {
					t.Fatalf("device below the joint architecture floor was not rejected by that floor: %+v", verdict)
				}
				if constraints.MinComputeCap != "7.5" {
					t.Fatalf("joint minimum compute capability = %q, want 7.5", constraints.MinComputeCap)
				}
				target.Devices[0].ComputeCap = "7.5"
				if verdict := EvaluateEligibility(constraints, target); !verdict.Eligible {
					t.Fatalf("device at the joint floor was rejected: %+v", verdict)
				}
			})
		}
	}
}
