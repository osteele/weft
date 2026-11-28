package dataloc

import "testing"

func TestPythonInterpreterPrefixSharedLockedProject(t *testing.T) {
	for _, tc := range []struct{ command, prefix string }{
		{"uv run --locked python -u -- smoke.py && uv run --locked python -u -- train.py", "uv run --locked python -u"},
		{"env -u UV_NO_SYNC HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 uv run --locked python -u -- stage.py --smoke && env -u UV_NO_SYNC HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 uv run --locked python -u -- stage.py --train", "env -u UV_NO_SYNC HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 uv run --locked python -u"},
		{"uv run --locked python smoke.py && printf ready && uv run --locked python train.py && uv run --locked python finish.py", "uv run --locked python"},
	} {
		t.Run(tc.command, func(t *testing.T) {
			got, err := PythonInterpreterCommandPrefix(tc.command)
			if err != nil || got != tc.prefix {
				t.Fatalf("shared project probe=%q err=%v, want %q", got, err, tc.prefix)
			}
		})
	}
}

func TestPythonInterpreterPrefixRejectsUnprovenSharedScope(t *testing.T) {
	for _, command := range []string{
		"python smoke.py && python train.py",
		"uv run python smoke.py && uv run python train.py",
		"uv run --locked smoke.py && uv run --locked train.py",
		"uv run --locked python smoke.py && uv run --locked --python 3.12 python train.py",
		"UV_PROJECT_ENVIRONMENT=one uv run --locked python smoke.py && UV_PROJECT_ENVIRONMENT=two uv run --locked python train.py",
		"uv run --locked --isolated python smoke.py && uv run --locked --isolated python train.py",
		"uv run --locked --no-project python smoke.py && uv run --locked --no-project python train.py",
		"uv run --locked python smoke.py && cd other && uv run --locked python train.py",
		"uv run --locked python smoke.py && export UV_PROJECT=other && uv run --locked python train.py",
		"uv run --locked python smoke.py && UV_PROJECT=other && uv run --locked python train.py",
		"uv run --locked python smoke.py && printf other > .python-version && uv run --locked python train.py",
		"uv run --locked python smoke.py && printf -v PATH %s /other/bin && uv run --locked python train.py",
		"printf -v UV_PROJECT %s other && uv run --locked python smoke.py && uv run --locked python train.py",
		"uv run --locked python smoke.py && echo ${UV_PROJECT:=other} && uv run --locked python train.py",
		"uv run --locked python smoke.py && true $((UV_PYTHON=312)) && uv run --locked python train.py",
		"echo ${UV_PROJECT:=other} && uv run --locked python smoke.py && uv run --locked python train.py",
		`false || UV_PROJECT_ENVIRONMENT="$?" uv run --locked python smoke.py && UV_PROJECT_ENVIRONMENT="$?" uv run --locked python train.py`,
		`UV_PROJECT_ENVIRONMENT=.venv-$RANDOM uv run --locked python smoke.py && UV_PROJECT_ENVIRONMENT=.venv-$RANDOM uv run --locked python train.py`,
		"env UV_PROJECT_ENVIRONMENT=`date +%s` uv run --locked python smoke.py && env UV_PROJECT_ENVIRONMENT=`date +%s` uv run --locked python train.py",
		"uv run --locked python smoke.py | uv run --locked python train.py",
		"uv run --locked python smoke.py && uv run --locked python train.py &",
		"uv run --locked python smoke.py && uv run --locked python train.py && python other.py",
	} {
		t.Run(command, func(t *testing.T) {
			if prefix, err := PythonInterpreterCommandPrefix(command); err == nil {
				t.Fatalf("unproven shared scope admitted as %q", prefix)
			}
		})
	}
}
