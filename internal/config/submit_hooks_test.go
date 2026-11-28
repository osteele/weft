package config

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSubmitHooksParseFromUserAndProjectConfig(t *testing.T) {
	dir := t.TempDir()
	global := filepath.Join(dir, "config.toml")
	if err := os.WriteFile(global, []byte(`[[submit.hooks]]
id = "user-check"
command = ["check"]
match = ["*.py"]
mode = "block"
timeout = 25
`), 0o644); err != nil {
		t.Fatal(err)
	}
	restore := SetConfigPathsForTesting(global, "")
	defer restore()
	user, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	projectDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(projectDir, ProjectConfigFile), []byte(`[[submit.hooks]]
id = "project-check"
command = ["test"]
mode = "warn"
`), 0o644); err != nil {
		t.Fatal(err)
	}
	project, err := LoadProjectConfig(projectDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(user.Submit.Hooks) != 1 || user.Submit.Hooks[0].Timeout != 25 || !reflect.DeepEqual(user.Submit.Hooks[0].Match, []string{"*.py"}) {
		t.Fatalf("user hooks = %#v", user.Submit.Hooks)
	}
	if len(project.Submit.Hooks) != 1 || project.Submit.Hooks[0].Mode != "warn" {
		t.Fatalf("project hooks = %#v", project.Submit.Hooks)
	}
	merged := append(append([]SubmitHookConfig(nil), user.Submit.Hooks...), project.Submit.Hooks...)
	if merged[0].ID != "user-check" || merged[1].ID != "project-check" {
		t.Fatalf("merge order = %#v", merged)
	}
}
