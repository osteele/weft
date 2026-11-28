package runner

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/placement"
)

func TestTorchPreflightEnvironmentOwnership(t *testing.T) {
	disableInheritedSSHShellStartup(t)
	dir := t.TempDir()
	dataloc.WriteTestTorchPin(t, dir, "2.6.0", "cu128")
	writeFile(t, filepath.Join(dir, "pyproject.toml"), "[project]\nname = \"fixture\"\ndependencies = [\"torch==2.6.0\"]\n")
	writeFile(t, filepath.Join(dir, ".weft.toml"), "[cloud]\nimage = \"example.invalid/generic:latest\"\n")
	writeFile(t, filepath.Join(dir, "train.py"), "print('workload')\n")
	bin := t.TempDir()
	observed := filepath.Join(t.TempDir(), "observed")
	writeExecutable(t, filepath.Join(bin, "python"), "#!/bin/sh\nprintf 'ambient:%s' \"${PYTHONPATH-}\" > \"$OBSERVED\"\n")
	writeExecutable(t, filepath.Join(bin, "uv"), "#!/bin/sh\nprintf 'uv:%s' \"${PYTHONPATH-}\" > \"$OBSERVED\"\n")
	qualified := filepath.Join(dir, ".venv", "bin", "python")
	writeExecutable(t, qualified, "#!/bin/sh\nprintf 'qualified:%s' \"${PYTHONPATH-}\" > \"$OBSERVED\"\n")
	redirectedBin := t.TempDir()
	writeExecutable(t, filepath.Join(redirectedBin, "python"), "#!/bin/sh\nprintf 'redirected:%s' \"${PYTHONPATH-}\" > \"$OBSERVED\"\n")
	t.Setenv("PATH", bin+string(os.PathListSeparator)+"/usr/bin:/bin:/usr/sbin:/sbin")
	t.Setenv("PYTHONPATH", "/parent")
	t.Setenv("PROBE_BINDIR", redirectedBin)
	t.Setenv("OBSERVED", observed)

	if ShouldRunTorchPreflight(dir, "python train.py", nil, "none", nil) {
		t.Fatal("unimportable project torch triggered preflight")
	}
	for _, tc := range []struct {
		name, command, policy, want string
		env                         []string
	}{
		{"ambient probe", "python train.py", "none", "ambient:/parent", nil},
		{"redirected imports", "python train.py", "none", "ambient:/project", []string{"PYTHONPATH=/project"}},
		{"explicit uv", "uv run train.py", "none", "uv:/parent", nil},
		{"qualified", ".venv/bin/python train.py", "none", "qualified:/parent", nil},
		{"quoted interpreter", shellQuote(qualified) + " train.py", "none", "qualified:/parent", nil},
		{"inline path", "PATH=" + shellQuote(redirectedBin) + " python train.py", "none", "redirected:/parent", nil},
		{"expanded wrapper path", `env PATH="$PROBE_BINDIR" python train.py`, "none", "redirected:/parent", nil},
		{"inline imports", "PYTHONPATH=/inline python train.py", "none", "ambient:/inline", nil},
		{"external path", "python train.py", "none", "redirected:/parent", []string{"PATH=" + redirectedBin}},
		{"automatic", "python train.py", "auto", "ambient:/parent", nil},
		{"compound uv project command", "true && uv run python train.py && echo done", "none", "uv:/parent", nil},
		{"python stdout redirection", "python train.py > train.stdout", "auto", "ambient:/parent", nil},
		{"uv stderr redirection", "uv run python train.py 2> train.stderr", "none", "uv:/parent", nil},
		{"preparation not reproduced", "printf prepared > preparation.marker && uv run python train.py", "none", "uv:/parent", nil},
		{"leading redirection", "> leading.stdout python train.py", "auto", "ambient:/parent", nil},
		{"interspersed redirection", "python 2> interspersed.stderr -u train.py", "auto", "ambient:/parent", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name != "ambient probe" && !ShouldRunTorchPreflight(dir, tc.command, nil, tc.policy, tc.env) {
				t.Fatal("applicable torch preflight skipped")
			}
			workloadLog := filepath.Join(t.TempDir(), "workload.log")
			workload, err := StartProcess(tc.command, dir, tc.env, workloadLog)
			if err != nil {
				t.Fatal(err)
			}
			if err := workload.Wait(); err != nil {
				output, _ := os.ReadFile(workloadLog)
				t.Fatalf("workload: %v\n%s", err, output)
			}
			got, err := os.ReadFile(observed)
			if err != nil || string(got) != tc.want {
				t.Fatalf("workload interpreter = %q, %v; want %q", got, err, tc.want)
			}
			_ = os.Remove(observed)
			sideEffects := []string{"train.stdout", "train.stderr", "preparation.marker", "leading.stdout", "interspersed.stderr"}
			for _, name := range sideEffects {
				writeFile(t, filepath.Join(dir, name), "untouched by preflight")
			}
			_, stage, err := runTorchPreflight(1, dir, tc.command, tc.env, NewJobPaths(t.TempDir(), 1), 5*time.Second)
			if err != nil {
				t.Fatalf("preflight: %v (%s)", err, stage)
			}
			got, err = os.ReadFile(observed)
			if err != nil || string(got) != tc.want {
				t.Fatalf("interpreter = %q, %v; want %q", got, err, tc.want)
			}
			for _, name := range sideEffects {
				got, readErr := os.ReadFile(filepath.Join(dir, name))
				if readErr != nil || string(got) != "untouched by preflight" {
					t.Fatalf("probe changed preparation/redirection target %s: %q, %v", name, got, readErr)
				}
			}
		})
	}

	probe := &compat.GPUProbe{Status: "ok", DriverVersion: "570.133.07", GPUs: []compat.ProbedGPU{{Name: "new GPU", ComputeCapability: "12.0"}}}
	for _, tc := range []struct {
		command string
		env     []string
		want    string
	}{
		{"python train.py", nil, db.FailureReasonInfraTorchPreflightFailed},
		{"uv run train.py", nil, db.FailureReasonTorchPreflightPlacementDefect},
		{"python train.py", []string{"PYTHONPATH=/project"}, db.FailureReasonTorchPreflightPlacementDefect},
	} {
		runtime, _ := placement.ResolveEffectiveRuntime(dir, tc.command, placement.EffectiveRuntimeOptions{FloorMode: placement.RuntimeFloorExact, JobSetupPolicy: "none", EnvVars: tc.env})
		reason, detail := classifyTorchCUDAProbe(probe, runtime.Floor.Req.MinDriverVersion, dir, tc.command, "none", tc.env)
		if reason != tc.want {
			t.Fatalf("%s: %s: %s; want %s", tc.command, reason, detail, tc.want)
		}
	}
}

func TestTorchPreflightDoesNotExecuteEnvironmentPreparation(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, "preparation-ran")
	command := "PATH=$(touch " + shellQuote(marker) + "; printf /unavailable) python train.py"
	_, stage, err := runTorchPreflight(1, dir, command, nil, NewJobPaths(t.TempDir(), 1), 5*time.Second)
	if err == nil || stage != TorchPreflightFailureEnvironment {
		t.Fatalf("unsafe environment discovery: stage=%s, err=%v", stage, err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("job environment preparation ran during the probe: %v", err)
	}
}

func TestTorchPreflightRejectsUnattributableShellScope(t *testing.T) {
	disableInheritedSSHShellStartup(t)
	dir, bin := t.TempDir(), t.TempDir()
	writeExecutable(t, filepath.Join(bin, "python"), "#!/bin/sh\nprintf ran > \"$PROBE_MARKER\"\n")
	writeExecutable(t, filepath.Join(bin, "uv"), "#!/bin/sh\nprintf ran > \"$PROBE_MARKER\"\n")
	t.Setenv("PATH", bin+string(os.PathListSeparator)+"/usr/bin:/bin")
	for _, command := range []string{
		"cd /tmp && python train.py",
		"PATH=/unavailable; python train.py",
		"(python train.py)",
		"prepare() { python train.py; }; prepare",
		"python train.py | cat",
		"python prep.py && uv run python train.py",
	} {
		t.Run(command, func(t *testing.T) {
			marker := filepath.Join(t.TempDir(), "interpreter-ran")
			t.Setenv("PROBE_MARKER", marker)
			_, stage, err := runTorchPreflight(1, dir, command, nil, NewJobPaths(t.TempDir(), 1), 5*time.Second)
			if err == nil || stage != TorchPreflightFailureEnvironment {
				t.Fatalf("unattributable interpreter scope was executed: stage=%s, err=%v", stage, err)
			}
			if _, err := os.Stat(marker); !os.IsNotExist(err) {
				t.Fatalf("probe entered an unattributable interpreter: %v", err)
			}
		})
	}
}

func TestTorchPreflightClassificationIncludesRedirectedProjectWheel(t *testing.T) {
	for _, tc := range []struct {
		name, declaration, want string
		env                     []string
	}{
		{"isolated script", "", db.FailureReasonInfraTorchPreflightFailed, nil},
		{"external imports", "", db.FailureReasonTorchPreflightPlacementDefect, []string{"PYTHONPATH=/project"}},
		{"script imports", "# [tool.weft.env]\n# PATH = '/project/bin'\n", db.FailureReasonTorchPreflightPlacementDefect, nil},
		{"explicit unbounded", "# [tool.weft]\n# gpu-arch-max = 'any'\n", db.FailureReasonInfraTorchPreflightFailed, []string{"PATH=/project/bin"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			dataloc.WriteTestTorchPin(t, dir, "2.6.0", "cu124")
			writeFile(t, filepath.Join(dir, "pyproject.toml"), "[project]\ndependencies = ['torch==2.6.0']\n")
			writeFile(t, filepath.Join(dir, "worker.py"), "# /// script\n# dependencies = ['torch==2.9.1']\n"+tc.declaration+"# ///\n")
			runtime, err := placement.ResolveEffectiveRuntime(dir, "uv run worker.py", placement.EffectiveRuntimeOptions{
				FloorMode: placement.RuntimeFloorExact, JobSetupPolicy: "none", EnvVars: tc.env,
			})
			if err != nil {
				t.Fatal(err)
			}
			probe := &compat.GPUProbe{Status: "ok", DriverVersion: "580.1", GPUs: []compat.ProbedGPU{{Name: "new GPU", ComputeCapability: "10.0"}}}
			reason, detail := classifyTorchCUDAProbe(probe, runtime.Floor.Req.MinDriverVersion, dir, "uv run worker.py", "none", tc.env)
			if reason != tc.want {
				t.Fatalf("preflight diagnosis = %s (%s), want %s", reason, detail, tc.want)
			}
		})
	}
}
