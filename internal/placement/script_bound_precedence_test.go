package placement

import (
	"path/filepath"
	"testing"
)

func TestSetupNoneRetainsScriptBoundAfterMissingOutputArgument(t *testing.T) {
	dir := writeInspectedTorchProject(t)
	writeScript(t, filepath.Join(dir, "bounded.py"), "# /// script\n# dependencies = []\n# [tool.weft]\n# gpu-arch-max = '8.6'\n# ///\n")
	resolved, err := ResolveConstraints(ConstraintSource{
		Command:     "review-worker --serve --plan generated.py --worker bounded.py",
		LocalDir:    dir,
		SetupPolicy: "none",
		GPUClass:    "nvidia",
		NumGPUs:     1,
		GPUMemGB:    8,
	})
	if err != nil {
		t.Fatal(err)
	}
	if resolved.Constraints.MaxComputeCap != "8.6" || resolved.MaxComputeCapForPersistence != "8.6" {
		t.Fatalf("missing output argument consumed the readable script's bound: %+v", resolved)
	}
}
