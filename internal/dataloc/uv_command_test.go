package dataloc

import (
	"os"
	"path/filepath"
	"testing"
)

func TestUVCommandMayClearNoSync(t *testing.T) {
	tests := []struct {
		command string
		want    bool
	}{
		{"python train.py", false},
		{"python3 -I train.py", false},
		{"uv run python train.py", false},
		{"uv run --locked python train.py", false},
		{"uv run --python 3.13 python3 train.py", false},
		{"python first.py && uv run --locked python3 second.py", false},
		{"env -u UV_NO_SYNC uv run --locked python train.py", true},
		{"env -i uv run python train.py", true},
		{"env UV_NO_SYNC=0 uv run python train.py", true},
		{"UV_NO_SYNC=0 python train.py", true},
		{"unset UV_NO_SYNC; python train.py", true},
		{"uv sync", true},
		{"uv run train.py", true},
		{"uv run python train.py sync", true},
		{"uv tool run --from uv==0.12.6 uv run python train.py", true},
		{"uv run python -c 'import os; os.system(\"uv sync\")'", true},
		{"python -Sc 'import os; os.system(os.environ[\"COMMAND\"])'", true},
		{"python3 -Ic 'import os; os.system(os.environ[\"COMMAND\"])'", true},
		{"python -m train", true},
		{"$TRAIN_CMD python train.py", true},
		{"uv run \"$SCRIPT\"", true},
		{"python $ARGS train.py", true},
		{"$(helper) python train.py", true},
		{"`helper` python train.py", true},
		{"python *.py", true},
		{"uv run python train.py && echo done", true},
		{"echo start && python train.py", true},
		{"python train.py || python other.py", true},
		{"python train.py; python other.py", true},
		{"python train.py > output.log", true},
		{"bash setup.sh && python train.py", true},
		{"source ./setup.sh", true},
		{"eval \"uv sync\"", true},
		{"command uv sync", true},
		{"uv run 'unterminated", true},
	}
	for _, tt := range tests {
		t.Run(tt.command, func(t *testing.T) {
			if got := UVCommandMayClearNoSync(tt.command); got != tt.want {
				t.Fatalf("UVCommandMayClearNoSync(%q) = %v, want %v", tt.command, got, tt.want)
			}
		})
	}
}

func TestSystemTorchShortcutEligibleRequiresPositiveConformanceEvidence(t *testing.T) {
	evidence := TorchShortcutEvidence{
		PythonCompatible:            true,
		InterpreterSelectionMatches: true,
		LockCurrentAndCanonical:     true,
		ImagePackagesMatchLock:      true,
		EffectiveEnvironmentMatches: true,
	}
	if !SystemTorchShortcutEligible("python train.py", evidence) {
		t.Fatal("complete runtime evidence should allow the shortcut")
	}
	for _, tc := range []struct {
		name string
		edit func(*TorchShortcutEvidence)
	}{
		{"Python mismatch", func(e *TorchShortcutEvidence) { e.PythonCompatible = false }},
		{"explicit interpreter", func(e *TorchShortcutEvidence) { e.InterpreterSelectionMatches = false }},
		{"lock mismatch or unsupported registry", func(e *TorchShortcutEvidence) { e.LockCurrentAndCanonical = false }},
		{"image distribution mismatch", func(e *TorchShortcutEvidence) { e.ImagePackagesMatchLock = false }},
		{"effective environment mismatch", func(e *TorchShortcutEvidence) { e.EffectiveEnvironmentMatches = false }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := evidence
			tc.edit(&got)
			if SystemTorchShortcutEligible("python train.py", got) {
				t.Fatalf("shortcut eligible without %s evidence", tc.name)
			}
		})
	}
	if SystemTorchShortcutEligible("env -u UV_NO_SYNC uv run --locked train.py", evidence) {
		t.Fatal("allowlist-declined command was eligible with complete runtime evidence")
	}
}

func TestDirectUVRunPEP723Script(t *testing.T) {
	dir := t.TempDir()
	pepScript := filepath.Join(dir, "scripts", "train.py")
	if err := os.MkdirAll(filepath.Dir(pepScript), 0o755); err != nil {
		t.Fatalf("mkdir scripts: %v", err)
	}
	if err := os.WriteFile(pepScript, []byte("# /// script\n# dependencies = []\n# ///\n"), 0o644); err != nil {
		t.Fatalf("write PEP 723 script: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "plain.py"), []byte("print('plain')\n"), 0o644); err != nil {
		t.Fatalf("write plain script: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.py"), []byte("CONFIG = {}\n"), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	tests := []struct {
		name    string
		command string
		want    string
	}{
		{"direct", "uv run scripts/train.py --mode full", "scripts/train.py"},
		{"leading environment", "HF_HOME=/cache uv run scripts/train.py", "scripts/train.py"},
		{"uv path", "/usr/local/bin/uv run scripts/train.py", "scripts/train.py"},
		{"uv options", "uv run --python '>=3.11,<3.13' --with numpy scripts/train.py", "scripts/train.py"},
		{"pinned uv tool launcher", "uv tool run --from uv==0.12.6 uv run --frozen --python 3.13 --script scripts/train.py", "scripts/train.py"},
		{"script boolean before options", "uv run --script --frozen --python 3.13 scripts/train.py", "scripts/train.py"},
		{"unknown tool distribution", "uv tool run --from other==1.2 uv run scripts/train.py", ""},
		{"dynamic tool version", "uv tool run --from uv==$UV_VERSION uv run scripts/train.py", ""},
		{"unknown tool option", "uv tool run --from uv==0.12.6 --with numpy uv run scripts/train.py", ""},
		{"pinned launcher runs project Python", "uv tool run --from uv==0.12.6 uv run --python 3.13 python scripts/train.py", ""},
		{"pinned launcher plain script", "uv tool run --from uv==0.12.6 uv run --script plain.py", ""},
		{"compound pinned launcher", "uv tool run --from uv==0.12.6 uv run scripts/train.py && python check.py", ""},
		{"option with Python file value", "uv run --env-file config.py scripts/train.py", "scripts/train.py"},
		{"explicit separator", "uv run -- scripts/train.py", "scripts/train.py"},
		{"python bypasses script environment", "uv run python scripts/train.py", ""},
		{"plain Python", "python scripts/train.py", ""},
		{"missing metadata", "uv run plain.py", ""},
		{"compound command", "python prep.py && uv run scripts/train.py", ""},
		{"different executable", "uv run bash scripts/train.py", ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := DirectUVRunPEP723Script(dir, tt.command); got != tt.want {
				t.Fatalf("DirectUVRunPEP723Script() = %q, want %q", got, tt.want)
			}
		})
	}
}

// Unknown executable scope stays conservative even when the job owns its
// environment; a static installed worker can rely on that declaration.
func TestCommandImportsProjectEnv(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "entry.py"), []byte("# /// script\n# dependencies = []\n# ///\n"), 0o644); err != nil {
		t.Fatalf("write PEP 723 script: %v", err)
	}

	tests := []struct {
		name    string
		command string
		want    bool
	}{
		{"uv run python", "uv run python train.py", true},
		{"uv run tool", "uv run pytest -q", true},
		{"uv run plain script", "uv run train.py", true},
		{"venv interpreter path", ".venv/bin/python train.py", true},
		{"env option stays conservative", "env -i python train.py", true},
		{"dynamic wrapped executable", "env FOO=1 \"$PYTHON\" train.py", true},
		{"worker compound with uv run", "review-worker --serve && uv run verify.py", true},
		{"shell wrapper may run project Python", "bash -c 'python check_torch.py'", true},
		{"sourced wrapper may run project Python", "source ./check.sh", true},
		{"PEP 723 script owns the step", "uv run entry.py", false},
		{"pinned uv tool launcher owns script step", "uv tool run --from uv==0.12.6 uv run --frozen --python 3.13 --script entry.py", false},
		{"unknown tool launcher is conservative", "uv tool run --from other==1.2 uv run entry.py", true},
		{"dynamic tool version is conservative", "uv tool run --from \"uv==$UV_VERSION\" uv run entry.py", true},
		{"unknown launcher option is conservative", "uv tool run --from uv==0.12.6 --with numpy uv run entry.py", true},
		{"dynamic tool name is conservative", "uv tool run \"$TOOL\" run entry.py", true},
		{"dynamic inner uv mode is conservative", "uv tool run --from uv==0.12.6 uv \"$ACTION\" python train.py", true},
		{"inner uv global options retain project import", "uv tool run --from uv==0.12.6 uv --directory . run python train.py", true},
		{"pinned launcher wrapping project Python", "uv tool run --from uv==0.12.6 uv run --python 3.13 python train.py", true},
		{"pinned launcher wrapping plain script", "uv tool run --from uv==0.12.6 uv run --script train.py", true},
		{"pinned launcher wrapping uv sync", "uv tool run --from uv==0.12.6 uv sync", false},
		{"isolated tool environment", "uv tool run ruff check .", false},
		{"uvx project Python launcher", "uvx uv run python train.py", true},
		{"uvx pinned project Python launcher", "uvx --from uv==0.12.6 uv run python train.py", true},
		{"uvx script ownership remains unproven", "uvx --from uv==0.12.6 uv run --script entry.py", true},
		{"uvx dynamic tool", "uvx \"$TOOL\" run entry.py", true},
		{"uvx isolated tool environment", "uvx ruff check .", false},
		{"installed worker executable", "review-worker --serve --plan plan.json", false},
		{"dynamic scope stays conservative", "$WORKER_BIN --serve", true},
		{"neutral steps only", "mkdir -p out && cp a b", false},
		{"uv sync", "uv sync", false},
		{"heredoc body is data", "cat <<'EOF'\npython -c 'import torch'\nEOF", false},
		{"unparseable stays conservative", "review-worker --serve && echo \"unterminated", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := CommandImportsProjectEnv(dir, tt.command); got != tt.want {
				t.Fatalf("CommandImportsProjectEnv(%q) = %v, want %v", tt.command, got, tt.want)
			}
		})
	}
}
