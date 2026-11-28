package placement

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/dataloc"
	dbpkg "github.com/osteele/weft/internal/db"
)

// an installed, self-owned review worker — submitted on inventory with
// a CPU reservation and `--setup none`, no GPU flags — must not inherit the
// GPU architecture cap or CUDA/driver floor of the immutable torch project it
// inspects. That project's environment is data for such a worker, not its
// execution environment. The bounds still bind jobs whose commands can
// actually import a torch-bearing environment: project Python (declared or
// provable), PEP 723 script environments, and explicit GPU requests.

// writeInspectedTorchProject mirrors the retained wb233 manifest shape: a
// pyproject declaring torch>=2.6,<2.7 over a uv.lock pinning torch 2.6.0 with
// the cu12 runtime family.
func writeInspectedTorchProject(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	dataloc.WriteTestTorchPin(t, dir, "2.6.0", "cu124")
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte("[project]\nname = \"inspected\"\ndependencies = [\"torch>=2.6,<2.7\"]\n"), 0o644); err != nil {
		t.Fatalf("write pyproject.toml: %v", err)
	}
	return dir
}

// hostAlphaTarget mirrors the retained rejection surface: the host reports CUDA
// 12.4 / driver 550 facts that satisfy the project's family floor, but its
// device's compute capability is unknown, so an inherited max cap fails
// closed. Inventory hosts normalize with MaxComputeCapUnknownFailsClosed.
func hostAlphaTarget() TargetSpec {
	return TargetSpec{
		Name:                            "host-alpha",
		CPUCores:                        16,
		CPUMemGB:                        64,
		CUDAVersion:                     "12.4",
		NVIDIADriverMajor:               550,
		GPUInventoryKnown:               true,
		MaxComputeCapUnknownFailsClosed: true,
		Devices: []TargetDevice{{
			Name:     "host-alpha GPU",
			Class:    "host-alpha-gpu",
			Family:   "nvidia",
			MemoryGB: 16,
			Count:    1,
		}},
	}
}

func hostBetaTarget() TargetSpec {
	return TargetSpec{
		Name:                            "host-beta",
		CPUCores:                        16,
		CPUMemGB:                        64,
		GPUInventoryKnown:               true,
		MaxComputeCapUnknownFailsClosed: true,
	}
}

func assertNoLeakedProjectGPUBounds(t *testing.T, c Constraints) {
	t.Helper()
	if c.MaxComputeCap != "" || c.MinComputeCap != "" {
		t.Fatalf("arch caps leaked from inspected project: max=%q min=%q", c.MaxComputeCap, c.MinComputeCap)
	}
	if c.MinCUDAVersion != "" || c.MinDriverVersion != 0 {
		t.Fatalf("CUDA/driver floors leaked from inspected project: cuda=%q driver=%d", c.MinCUDAVersion, c.MinDriverVersion)
	}
	if c.HasGPURuntimeBounds() {
		t.Fatalf("constraints carry GPU runtime bounds: %+v", c)
	}
}

func TestPersistedScriptCapWithUnavailableMetadata(t *testing.T) {
	for _, tc := range []struct {
		name, replacement, want string
		remove, redirected      bool
	}{
		{"missing", "", "9.0", true, false},
		{"malformed", "# /// script\n# [tool.weft\n# ///\n", "9.0", false, false},
		{"incomplete", "# /// script\n# [tool.weft]\n", "9.0", false, false},
		{"unbounded", "print('ok')\n", "", false, false},
		{"any", "# /// script\n# [tool.weft]\n# gpu-arch-max = \"any\"\n# ///\n", "any", false, false},
		{"missing-redirected", "", "9.0", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := dbpkg.SetupTestDB(t)
			dir := t.TempDir()
			if tc.redirected {
				dataloc.WriteTestTorchPin(t, dir, "2.9.1", "cu128")
				if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte("[project]\nname = 'fixture'\ndependencies = ['torch==2.9.1']\n"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			path := filepath.Join(dir, "bounded.py")
			if err := os.WriteFile(path, []byte("# /// script\n# [tool.weft]\n# gpu-arch-max = \"9.0\"\n# ///\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			id, err := dbpkg.RecordQueued(database, "", dir, "python bounded.py", "test")
			if err != nil {
				t.Fatal(err)
			}
			if err := dbpkg.SetJobSetupPolicy(database, id, "none"); err != nil {
				t.Fatal(err)
			}
			if err := dbpkg.SetJobMaxComputeCap(database, id, "9.0"); err != nil {
				t.Fatal(err)
			}
			job, err := dbpkg.GetJobByID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if tc.redirected {
				job.EnvVars = []string{"PATH=/project/bin"}
			}
			if tc.remove {
				err = os.Remove(path)
			} else {
				err = os.WriteFile(path, []byte(tc.replacement), 0o644)
			}
			if err != nil {
				t.Fatal(err)
			}
			resolved := ResolveConstraintsFromJob(job)
			if resolved.MaxComputeCapForPersistence != tc.want {
				t.Fatalf("cap = %q, want %q", resolved.MaxComputeCapForPersistence, tc.want)
			}
			wantFilter := tc.want
			if wantFilter == "any" {
				wantFilter = ""
			}
			if resolved.Constraints.MaxComputeCap != wantFilter {
				t.Fatalf("filter = %q, want %q", resolved.Constraints.MaxComputeCap, wantFilter)
			}
		})
	}
}

func TestSetupNoneWorkerDoesNotInheritInspectedProjectTorchBounds(t *testing.T) {
	dir := writeInspectedTorchProject(t)
	resolved, err := ResolveConstraints(ConstraintSource{
		Command:     "review-worker --serve --plan plan.json",
		Project:     "inspected",
		Tags:        []string{"inventory"},
		CPUCores:    4,
		LocalDir:    dir,
		SetupPolicy: "none",
	})
	if err != nil {
		t.Fatalf("ResolveConstraints: %v", err)
	}
	c := resolved.Constraints
	if c.NeedsGPU() {
		t.Fatal("self-owned CPU worker resolved a GPU request")
	}
	assertNoLeakedProjectGPUBounds(t, c)
	if resolved.MaxComputeCapForPersistence != "" {
		t.Fatalf("persisted cap = %q, want empty", resolved.MaxComputeCapForPersistence)
	}
	if got := EvaluateEligibility(c, hostAlphaTarget()); !got.Eligible {
		t.Fatalf("self-owned worker rejected on host-alpha target: %s", strings.Join(got.Messages(), "; "))
	}
	if got := EvaluateEligibility(c, hostBetaTarget()); !got.Eligible {
		t.Fatalf("self-owned worker rejected on CPU-only target: %s", strings.Join(got.Messages(), "; "))
	}
}

// The identical submission without the ownership declaration keeps the
// conservative project gate, reproducing the retained rejection end to end.
func TestSetupAutoWorkerStillInheritsProjectTorchBounds(t *testing.T) {
	dir := writeInspectedTorchProject(t)
	resolved, err := ResolveConstraints(ConstraintSource{
		Command:  "review-worker --serve --plan plan.json",
		Project:  "inspected",
		Tags:     []string{"inventory"},
		CPUCores: 4,
		LocalDir: dir,
	})
	if err != nil {
		t.Fatalf("ResolveConstraints: %v", err)
	}
	c := resolved.Constraints
	if c.MaxComputeCap != "9.0" {
		t.Fatalf("MaxComputeCap = %q, want 9.0 from the project torch pin", c.MaxComputeCap)
	}
	if c.MinCUDAVersion != "12.0" || c.MinDriverVersion != 525 {
		t.Fatalf("floors = cuda=%q driver=%d, want the 12.0/525 family floor", c.MinCUDAVersion, c.MinDriverVersion)
	}
	verdict := EvaluateEligibility(c, hostAlphaTarget())
	if verdict.Eligible {
		t.Fatal("setup-auto worker admitted on host-alpha target, want the retained rejection")
	}
	if !hasReason(verdict, ReasonComputeCapMax) {
		t.Fatalf("reasons = %+v, want %s", verdict.Reasons, ReasonComputeCapMax)
	}
}

func TestSetupNoneExplicitScriptArchBoundAppliesWithoutTorchOrGPURequest(t *testing.T) {
	dir := writeInspectedTorchProject(t)
	writeScript(t, filepath.Join(dir, "worker.py"), `# /// script
# dependencies = []
# [tool.weft]
# gpu-arch-max = "9.0"
# ///
print("worker")
`)
	resolved, err := ResolveConstraints(ConstraintSource{
		Command:     "uv run worker.py",
		LocalDir:    dir,
		SetupPolicy: "none",
	})
	if err != nil {
		t.Fatalf("ResolveConstraints: %v", err)
	}
	if resolved.Constraints.NeedsGPU() {
		t.Fatal("script metadata unexpectedly requested a GPU")
	}
	if resolved.Constraints.MaxComputeCap != "9.0" {
		t.Fatalf("max cap = %q, want explicit script bound 9.0", resolved.Constraints.MaxComputeCap)
	}
	verdict := EvaluateEligibility(resolved.Constraints, hostAlphaTarget())
	if verdict.Eligible || !hasReason(verdict, ReasonComputeCapMax) {
		t.Fatalf("explicit bound eligibility = %+v, want compute-cap rejection", verdict)
	}

	unbounded, err := ResolveConstraints(ConstraintSource{
		Command:                "uv run worker.py",
		LocalDir:               dir,
		SetupPolicy:            "none",
		PersistedMaxComputeCap: MaxComputeCapAny,
	})
	if err != nil {
		t.Fatal(err)
	}
	if verdict := EvaluateEligibility(unbounded.Constraints, hostAlphaTarget()); !verdict.Eligible {
		t.Fatalf("explicit any failed to disable the architecture ceiling: %+v", verdict)
	}
}

// Persisted rows and launch-time backfill resolve through the same adapter, so
// a stale project-derived cap must not gate a job whose declaration postdates
// it (or whose retry cleared the script that produced it).
func TestSetupNonePersistedJobDropsProjectDerivedCap(t *testing.T) {
	dir := writeInspectedTorchProject(t)
	owned := &dbpkg.Job{
		WorkingDir:    dir,
		Command:       "review-worker --serve --plan plan.json",
		MaxComputeCap: "9.0",
		SetupPolicy:   "none",
	}
	c := ConstraintsFromJob(owned)
	assertNoLeakedProjectGPUBounds(t, c)
	if got := EvaluateEligibility(c, hostAlphaTarget()); !got.Eligible {
		t.Fatalf("persisted self-owned worker rejected on host-alpha target: %s", strings.Join(got.Messages(), "; "))
	}
	if got := ResolveConstraintsFromJob(owned).MaxComputeCapForPersistence; got != "" {
		t.Fatalf("persisted cap backfill = %q, want empty", got)
	}

	// Without the declaration the fresh derivation still agrees with the
	// persisted project cap, and the rejection stands.
	auto := &dbpkg.Job{
		WorkingDir:    dir,
		Command:       "review-worker --serve --plan plan.json",
		MaxComputeCap: "9.0",
	}
	c = ConstraintsFromJob(auto)
	if c.MaxComputeCap != "9.0" {
		t.Fatalf("setup-auto persisted cap = %q, want 9.0", c.MaxComputeCap)
	}
	if got := EvaluateEligibility(c, hostAlphaTarget()); got.Eligible {
		t.Fatal("setup-auto persisted worker admitted on host-alpha target, want rejection")
	}
}

// Declaring environment ownership is not a blanket exemption: commands that
// provably run project-environment Python still import the inspected
// project's torch and keep its bounds.
func TestSetupNonePythonCommandsKeepProjectTorchBounds(t *testing.T) {
	dir := writeInspectedTorchProject(t)
	cases := []struct {
		name    string
		command string
	}{
		{"uv run python", "uv run python train.py"},
		{"project venv interpreter", ".venv/bin/python train.py"},
		{"inline interpreter path override", "PATH=.venv/bin python train.py"},
		{"exported interpreter path override", "export PATH=.venv/bin; python train.py"},
		{"env interpreter path override", "env PATH=.venv/bin python train.py"},
		{"project Python import path", "PYTHONPATH=.venv/lib python train.py"},
		{"env option", "env -i python train.py"},
		{"dynamic wrapped interpreter", "env FOO=1 \"$PYTHON\" train.py"},
		{"source wrapper", ". ./train.sh"},
		{"unparseable stays conservative", "review-worker --serve && echo \"unterminated"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resolved, err := ResolveConstraints(ConstraintSource{
				Command:     tc.command,
				Project:     "inspected",
				LocalDir:    dir,
				SetupPolicy: "none",
			})
			if err != nil {
				t.Fatalf("ResolveConstraints: %v", err)
			}
			c := resolved.Constraints
			if c.MaxComputeCap != "9.0" {
				t.Fatalf("MaxComputeCap = %q, want 9.0 for a command that imports the project env", c.MaxComputeCap)
			}
			if c.MinCUDAVersion != "12.0" || c.MinDriverVersion != 525 {
				t.Fatalf("floors = cuda=%q driver=%d, want 12.0/525", c.MinCUDAVersion, c.MinDriverVersion)
			}
			if got := EvaluateEligibility(c, hostAlphaTarget()); got.Eligible {
				t.Fatal("project-Python command admitted past the project torch bounds")
			}
		})
	}
}

// A PEP 723 script environment is resolved by uv itself on the worker, so it
// binds a self-owned job too — with the script's own bounds, not the project
// pin's.
func TestSetupNoneScriptOwnedTorchStillBinds(t *testing.T) {
	dir := writeInspectedTorchProject(t)
	writeScript(t, filepath.Join(dir, "entry.py"), `# /// script
# dependencies = ["torch==2.9.1"]
# ///
import torch
`)
	resolved, err := ResolveConstraints(ConstraintSource{
		Command:     "uv run entry.py",
		Project:     "inspected",
		LocalDir:    dir,
		SetupPolicy: "none",
	})
	if err != nil {
		t.Fatalf("ResolveConstraints: %v", err)
	}
	c := resolved.Constraints
	if c.MaxComputeCap != "12.0" {
		t.Fatalf("MaxComputeCap = %q, want 12.0 from the script's own torch pin", c.MaxComputeCap)
	}
	if c.MinCUDAVersion != "12.8" || c.MinDriverVersion != 570 {
		t.Fatalf("floors = cuda=%q driver=%d, want the script's 12.8/570 operational floor", c.MinCUDAVersion, c.MinDriverVersion)
	}

	// Fail-closed unknown-device handling survives ownership. The target
	// reports CUDA 12.8 / driver 570 facts that satisfy the script's own
	// floor, so the unknown device capability is what refuses it.
	gpuJob := resolved
	gpuJob.Constraints.GPUMemGB = 8
	newerStudio := hostAlphaTarget()
	newerStudio.CUDAVersion = "12.8"
	newerStudio.NVIDIADriverMajor = 570
	verdict := EvaluateEligibility(gpuJob.Constraints, newerStudio)
	if verdict.Eligible {
		t.Fatal("unknown-cap device admitted under the script's max cap")
	}
	if !hasReason(verdict, ReasonComputeCapMax) {
		t.Fatalf("reasons = %+v, want %s", verdict.Reasons, ReasonComputeCapMax)
	}

	legacy := newerStudio
	legacy.Devices = append([]TargetDevice(nil), newerStudio.Devices...)
	legacy.Devices[0].ComputeCap = "3.5"
	verdict = EvaluateEligibility(gpuJob.Constraints, legacy)
	if verdict.Eligible || !hasReason(verdict, ReasonComputeCapMin) {
		t.Fatalf("legacy-device eligibility = %+v, want script architecture-floor rejection", verdict)
	}

	// An explicitly incompatible arch is still refused: the script pins
	// torch 2.6-era kernels, the target only offers a Blackwell-cap device.
	writeScript(t, filepath.Join(dir, "entry26.py"), `# /// script
# dependencies = ["torch==2.6.0"]
# ///
import torch
`)
	old, err := ResolveConstraints(ConstraintSource{
		Command:     "uv run entry26.py",
		Project:     "inspected",
		LocalDir:    dir,
		SetupPolicy: "none",
	})
	if err != nil {
		t.Fatalf("ResolveConstraints: %v", err)
	}
	if old.Constraints.MaxComputeCap != "9.0" {
		t.Fatalf("MaxComputeCap = %q, want 9.0 from the script pin", old.Constraints.MaxComputeCap)
	}
	blackwell := hostAlphaTarget()
	blackwell.Devices[0].ComputeCap = "12.0"
	blackwell.Devices[0].Name = "NVIDIA B200"
	blackwell.Devices[0].Class = "b200"
	verdict = EvaluateEligibility(old.Constraints, blackwell)
	if verdict.Eligible {
		t.Fatal("Blackwell device admitted under the script's 9.0 arch cap")
	}
	if !hasReason(verdict, ReasonComputeCapMax) {
		t.Fatalf("reasons = %+v, want %s", verdict.Reasons, ReasonComputeCapMax)
	}
}

func TestSetupNoneKnownScriptFloorSurvivesUnresolvedSibling(t *testing.T) {
	dir := writeInspectedTorchProject(t)
	writeScript(t, filepath.Join(dir, "known.py"), "# /// script\n# dependencies = [\"torch==2.9.1\"]\n# ///\n")
	writeScript(t, filepath.Join(dir, "floating.py"), "# /// script\n# dependencies = [\"torch\"]\n# ///\n")
	resolved, err := ResolveConstraints(ConstraintSource{
		Command:     "uv run known.py && uv run floating.py",
		LocalDir:    dir,
		SetupPolicy: "none",
	})
	if err != nil {
		t.Fatalf("ResolveConstraints: %v", err)
	}
	legacy := hostAlphaTarget()
	legacy.CUDAVersion = resolved.Constraints.MinCUDAVersion
	legacy.NVIDIADriverMajor = resolved.Constraints.MinDriverVersion
	legacy.Devices[0].ComputeCap = "3.5"
	verdict := EvaluateEligibility(resolved.Constraints, legacy)
	if verdict.Eligible || !hasReason(verdict, ReasonComputeCapMin) {
		t.Fatalf("mixed-script eligibility = %+v, want known script architecture-floor rejection", verdict)
	}
}

// Explicit GPU requirements keep binding a self-owned job, and the inspected
// project's inferred cap does not attach to it even then.
func TestExplicitGPURequestBindsSelfOwnedJobWithoutProjectCap(t *testing.T) {
	dir := writeInspectedTorchProject(t)
	resolved, err := ResolveConstraints(ConstraintSource{
		Command:     "review-worker --serve --plan plan.json",
		Project:     "inspected",
		Tags:        []string{"inventory"},
		GPUClass:    "nvidia",
		GPUMemGB:    8,
		CPUCores:    4,
		LocalDir:    dir,
		SetupPolicy: "none",
	})
	if err != nil {
		t.Fatalf("ResolveConstraints: %v", err)
	}
	c := resolved.Constraints
	if !c.NeedsGPU() {
		t.Fatal("precondition: explicit GPU request did not resolve")
	}
	if c.MaxComputeCap != "" {
		t.Fatalf("MaxComputeCap = %q, want empty: the inspected project's cap is not this job's environment", c.MaxComputeCap)
	}
	verdict := EvaluateEligibility(c, hostBetaTarget())
	if verdict.Eligible {
		t.Fatal("GPU-requesting job admitted on a CPU-only target")
	}
	if !hasReason(verdict, ReasonGPUClass) {
		t.Fatalf("reasons = %+v, want %s", verdict.Reasons, ReasonGPUClass)
	}
}

func TestSetupNoneExplicitCUDABoundsApplyWithoutTorchOrGPURequest(t *testing.T) {
	for _, tc := range []struct {
		override string
		wantCUDA string
		eligible bool
	}{
		{"12.8", "12.8", false},
		{"12.0", "12.0", true},
		{"none", "", true},
	} {
		t.Run(tc.override, func(t *testing.T) {
			resolved, err := ResolveConstraints(ConstraintSource{
				Command:      "review-worker --serve",
				LocalDir:     writeInspectedTorchProject(t),
				SetupPolicy:  "none",
				CLIOverrides: &dbpkg.CLIResourceOverrides{MinCUDAVersion: tc.override},
			})
			if err != nil {
				t.Fatal(err)
			}
			if resolved.Constraints.MinCUDAVersion != tc.wantCUDA || resolved.Constraints.MaxComputeCap != "" {
				t.Fatalf("explicit CUDA floor: %+v, want CUDA %q and no project ceiling", resolved.Constraints, tc.wantCUDA)
			}
			if verdict := EvaluateEligibility(resolved.Constraints, hostAlphaTarget()); verdict.Eligible != tc.eligible {
				t.Fatalf("explicit CUDA override eligibility = %+v, want %v", verdict, tc.eligible)
			}
		})
	}
}

func TestSetupNoneImagePythonDoesNotInheritProjectTorchBounds(t *testing.T) {
	dir := writeInspectedTorchProject(t)
	image := "lmsysorg/sglang@sha256:" + strings.Repeat("b", 64)
	writeScript(t, filepath.Join(dir, "image_worker.py"), "# /// script\n# dependencies = []\n# [tool.weft]\n# image = \""+image+"\"\n# min-cuda = \"13.0\"\n# ///\n")
	target := hostAlphaTarget()
	target.CUDAVersion = "13.0"
	target.NVIDIADriverMajor = 580
	target.Devices[0].Name = "NVIDIA B200"
	target.Devices[0].Class = "b200"
	target.Devices[0].ComputeCap = "10.0"
	target.Devices[0].MemoryGB = 180

	for _, command := range []string{
		"python image_worker.py",
		"python3 image_worker.py",
		"python3.12 image_worker.py",
		"env OMP_NUM_THREADS=1 python image_worker.py",
		"mkdir -p output && tar -xf pinned-sources -C output && python image_worker.py prepare && python image_worker.py canary",
	} {
		t.Run(command, func(t *testing.T) {
			job := &dbpkg.Job{
				ID: 42, WorkingDir: dir, Command: command, GPUClass: "b200",
				MaxComputeCap: "9.0", SetupPolicy: "none",
			}
			resolved := ResolveConstraintsFromJob(job)
			if verdict := EvaluateEligibility(resolved.Constraints, target); !verdict.Eligible {
				t.Fatalf("image-owned Python rejected by inspected project: %+v", verdict)
			}
			if resolved.MaxComputeCapForPersistence != "" || resolved.Constraints.MaxComputeCap != "" {
				t.Fatalf("cached project ceiling survives requalification: %+v", resolved)
			}
			if resolved.Constraints.MinCUDAVersion != "13.0" || resolved.Constraints.MinDriverVersion != 580 {
				t.Fatalf("explicit image runtime floor changed: %+v", resolved.Constraints)
			}
			if job.ID != 42 || job.MaxComputeCap != "9.0" || job.Command != command {
				t.Fatalf("read-only requalification mutated accepted intent: %+v", job)
			}
			runtime, err := ResolveEffectiveRuntime(dir, command, EffectiveRuntimeOptions{JobSetupPolicy: "none"})
			if err != nil {
				t.Fatal(err)
			}
			if runtime.Image != image || runtime.Floor.ProjectEnvOwnsTorch {
				t.Fatalf("image-owned command attributed Torch to project: %+v", runtime)
			}
		})
	}

	auto, err := ResolveConstraints(ConstraintSource{
		LocalDir: dir, Command: "python image_worker.py", GPUClass: "b200",
	})
	if err != nil {
		t.Fatal(err)
	}
	if verdict := EvaluateEligibility(auto.Constraints, target); verdict.Eligible || !hasReason(verdict, ReasonComputeCapMax) {
		t.Fatalf("automatic project environment lost its architecture gate: %+v", verdict)
	}
}

func TestSetupNoneExternalEnvironmentRetainsProjectBounds(t *testing.T) {
	dir := writeInspectedTorchProject(t)
	writeScript(t, filepath.Join(dir, "plain.py"), "print('ok')\n")
	writeScript(t, filepath.Join(dir, "redirected.py"), "# /// script\n# dependencies = []\n# [tool.weft.env]\n# PYTHONPATH = '/project'\n# ///\nprint('ok')\n")
	target := hostAlphaTarget()
	target.CUDAVersion = "13.0"
	target.NVIDIADriverMajor = 580
	target.Devices[0].Name = "NVIDIA B200"
	target.Devices[0].Class = "b200"
	target.Devices[0].ComputeCap = "10.0"
	target.Devices[0].MemoryGB = 180

	cases := []struct {
		name, command string
		env           []string
		blocked       bool
	}{
		{"image-owned", "python plain.py", nil, false},
		{"unrelated", "python plain.py", []string{"OTHER=PATH"}, false},
		{"path", "python plain.py", []string{"PATH=/project/bin"}, true},
		{"pythonpath", "python plain.py", []string{"PYTHONPATH="}, true},
		{"pythonhome", "python plain.py", []string{"PYTHONHOME=/project"}, true},
		{"venv", "python plain.py", []string{"VIRTUAL_ENV=/project"}, true},
		{"uv", "python plain.py", []string{"UV_PROJECT_ENVIRONMENT=/project"}, true},
		{"script-env", "python redirected.py", nil, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			job := &dbpkg.Job{WorkingDir: dir, Command: tc.command, GPUClass: "b200", SetupPolicy: "none", EnvVars: tc.env}
			resolved := ResolveConstraintsFromJob(job)
			verdict := EvaluateEligibility(resolved.Constraints, target)
			if tc.blocked {
				if verdict.Eligible || !hasReason(verdict, ReasonComputeCapMax) || resolved.Constraints.MaxComputeCap != "9.0" {
					t.Fatalf("redirected environment lost project gate: %+v, %+v", resolved, verdict)
				}
				if resolved.Constraints.MinCUDAVersion != "12.0" || RuntimeFloorForJob(job).Req.MinCUDAVersion != "12.0" {
					t.Fatal("redirected environment lost project CUDA floor")
				}
			} else if !verdict.Eligible || resolved.Constraints.MaxComputeCap != "" {
				t.Fatalf("image-owned Python rejected: %+v, %+v", resolved, verdict)
			}
		})
	}
}

func TestRedirectedDirectScriptBoundsAtPlacement(t *testing.T) {
	dir := writeInspectedTorchProject(t)
	writeScript(t, filepath.Join(dir, "direct.py"), "# /// script\n# dependencies = [\"torch==2.9.1\"]\n# ///\n")
	writeScript(t, filepath.Join(dir, "redirected.py"), "# /// script\n# dependencies = [\"torch==2.9.1\"]\n# [tool.weft.env]\n# PYTHONPATH = '/project'\n# ///\n")
	target := hostAlphaTarget()
	target.CUDAVersion = "13.0"
	target.NVIDIADriverMajor = 580
	target.Devices[0].Name = "NVIDIA B200"
	target.Devices[0].Class = "b200"
	target.Devices[0].ComputeCap = "10.0"
	target.Devices[0].MemoryGB = 180
	for _, tc := range []struct {
		name, command string
		env           []string
		blocked       bool
	}{
		{"isolated", "uv run direct.py", nil, false},
		{"external", "uv run direct.py", []string{"PYTHONPATH=/project"}, true},
		{"script", "uv run redirected.py", nil, true},
		{"inline", "PYTHONPATH=/project uv run direct.py", nil, true},
		{"wrapper", "env PATH=/project/bin uv run direct.py", nil, true},
		{"expanded wrapper", `env PYTHONPATH="$PROJECT_PYTHONPATH" uv run direct.py`, nil, true},
	} {
		for _, policy := range []string{"auto", "none"} {
			t.Run(tc.name+"/"+policy, func(t *testing.T) {
				job := &dbpkg.Job{WorkingDir: dir, Command: tc.command, GPUClass: "b200", EnvVars: tc.env, SetupPolicy: policy}
				resolved := ResolveConstraintsFromJob(job)
				want := "12.0"
				if tc.blocked {
					want = "9.0"
				}
				if resolved.MaxComputeCapForPersistence != want {
					t.Fatalf("cap = %q, want %q", resolved.MaxComputeCapForPersistence, want)
				}
				verdict := EvaluateEligibility(resolved.Constraints, target)
				if tc.blocked && (verdict.Eligible || !hasReason(verdict, ReasonComputeCapMax)) {
					t.Fatalf("redirected job not rejected by cap: %+v", verdict)
				}
				if !tc.blocked && !verdict.Eligible {
					t.Fatalf("isolated job rejected: %+v", verdict)
				}
			})
		}
	}
}

func TestRedirectedDirectScriptRuntimeFloor(t *testing.T) {
	dir := t.TempDir()
	dataloc.WriteTestTorchPin(t, dir, "2.9.1", "cu128")
	writePyproject(t, dir, "[project]\ndependencies = [\"torch==2.9.1\"]\n")
	writeScript(t, filepath.Join(dir, "direct.py"), "# /// script\n# dependencies = [\"torch==2.6.0\"]\n# ///\n")
	writeScript(t, filepath.Join(dir, "redirected.py"), "# /// script\n# dependencies = [\"torch==2.6.0\"]\n# [tool.weft.env]\n# PATH = '/project/bin'\n# ///\n")
	for _, tc := range []struct {
		command string
		env     []string
		want    string
	}{
		{"uv run direct.py", nil, "12.4"},
		{"uv run direct.py", []string{"PYTHONPATH=/project"}, "12.8"},
		{"uv run redirected.py", nil, "12.8"},
		{"env PYTHONPATH=/project uv run direct.py", nil, "12.8"},
	} {
		for _, policy := range []string{"auto", "none"} {
			runtime, err := ResolveEffectiveRuntime(dir, tc.command, EffectiveRuntimeOptions{FloorMode: RuntimeFloorExact, EnvVars: tc.env, JobSetupPolicy: policy})
			if err != nil {
				t.Fatal(err)
			}
			if runtime.Floor.Req.MinCUDAVersion != tc.want {
				t.Errorf("%s: CUDA floor = %q, want %q", tc.command, runtime.Floor.Req.MinCUDAVersion, tc.want)
			}
		}
	}
}

func TestSetupNoneImagePythonPreservesScriptArchitectureBounds(t *testing.T) {
	for _, declaration := range []string{
		"dependencies = []\n# [tool.weft]\n# gpu-arch-max = \"9.0\"",
		"dependencies = [\"torch==2.6.0\"]\n# [tool.weft]",
	} {
		t.Run(declaration, func(t *testing.T) {
			dir := writeInspectedTorchProject(t)
			writeScript(t, filepath.Join(dir, "bounded.py"), "# /// script\n# "+declaration+"\n# image = \"example.invalid/runtime:owned\"\n# min-cuda = \"13.0\"\n# ///\n")
			resolved, err := ResolveConstraints(ConstraintSource{
				LocalDir: dir, Command: "python bounded.py", GPUClass: "b200", SetupPolicy: "none",
			})
			if err != nil {
				t.Fatal(err)
			}
			target := hostAlphaTarget()
			target.CUDAVersion = "13.0"
			target.NVIDIADriverMajor = 580
			target.Devices[0].Name = "NVIDIA B200"
			target.Devices[0].Class = "b200"
			target.Devices[0].ComputeCap = "10.0"
			if verdict := EvaluateEligibility(resolved.Constraints, target); verdict.Eligible || !hasReason(verdict, ReasonComputeCapMax) {
				t.Fatalf("job-owned runtime bypassed its declared script architecture bound: %+v", verdict)
			}
		})
	}
}

func TestSetupNoneMissingOutputIsNotExecutedSource(t *testing.T) {
	dir := writeInspectedTorchProject(t)
	for _, output := range []string{"generated.json", "generated.py"} {
		resolved, err := ResolveConstraints(ConstraintSource{Command: "review-worker --serve --plan " + output, LocalDir: dir, SetupPolicy: "none", GPUClass: "nvidia", NumGPUs: 1, GPUMemGB: 8})
		if err != nil {
			t.Fatalf("%s: %v", output, err)
		}
		if !resolved.Constraints.NeedsGPU() || resolved.Constraints.MaxComputeCap != "" {
			t.Fatalf("%s: unexpected constraints %+v", output, resolved.Constraints)
		}
	}
	for _, command := range []string{"python missing.py", "./missing.py", "env -u UV_NO_SYNC ./missing.py", "uv run python missing.py", "env -u UV_NO_SYNC uv run --locked missing.py", "uv run --script missing.py"} {
		_, err := ResolveConstraints(ConstraintSource{Command: command, LocalDir: dir, SetupPolicy: "none", GPUClass: "nvidia", NumGPUs: 1, GPUMemGB: 8, PersistedMaxComputeCap: "9.0"})
		if err == nil {
			t.Errorf("%s: missing selected source accepted", command)
		}
	}
	writeScript(t, filepath.Join(dir, "broken.py"), "# /// script\n# [tool.weft\n# ///\n")
	for _, command := range []string{"python broken.py", "env -u UV_NO_SYNC uv run broken.py"} {
		_, err := ResolveConstraints(ConstraintSource{Command: command, LocalDir: dir, SetupPolicy: "none", GPUClass: "nvidia", NumGPUs: 1, GPUMemGB: 8, PersistedMaxComputeCap: "9.0"})
		if err == nil {
			t.Errorf("%s: malformed selected metadata accepted", command)
		}
	}
}
