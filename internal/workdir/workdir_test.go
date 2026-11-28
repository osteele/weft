package workdir

import (
	"os"
	"path/filepath"
	"testing"
)

func TestProjectName(t *testing.T) {
	original := repoRootResolver
	repoRootResolver = func(string) string { return "" }
	t.Cleanup(func() { repoRootResolver = original })

	tests := []struct {
		dir  string
		want string
	}{
		{"~/code/research/llm-performance-models", "llm-performance-models"},
		{"/home/user/project", "project"},
		{"~/single", "single"},
	}
	for _, tt := range tests {
		t.Run(tt.dir, func(t *testing.T) {
			if got := ProjectName(tt.dir); got != tt.want {
				t.Errorf("ProjectName(%q) = %q, want %q", tt.dir, got, tt.want)
			}
		})
	}
}

func TestProjectNameEmpty(t *testing.T) {
	original := repoRootResolver
	repoRootResolver = func(string) string { return "" }
	t.Cleanup(func() { repoRootResolver = original })

	cwd, err := os.Getwd()
	if err != nil {
		t.Skip("cannot get cwd")
	}
	got := ProjectName("")
	want := filepath.Base(cwd)
	if got != want {
		t.Errorf("ProjectName(\"\") = %q, want %q", got, want)
	}
}

func TestProjectNameUsesRepoRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "repo-root")
	child := filepath.Join(root, "pkg", "subdir")
	if err := os.MkdirAll(child, 0o755); err != nil {
		t.Fatalf("mkdir child: %v", err)
	}

	original := repoRootResolver
	repoRootResolver = func(dir string) string {
		if dir == child {
			return root
		}
		return ""
	}
	t.Cleanup(func() { repoRootResolver = original })

	got := ProjectName(child)
	if got != "repo-root" {
		t.Errorf("ProjectName(%q) = %q, want %q", child, got, "repo-root")
	}
}

func TestDetectRepoRootMarkersNeverStartsSubprocesses(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(t.TempDir(), "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	called := filepath.Join(t.TempDir(), "called")
	fakeJJ := filepath.Join(bin, "jj")
	script := "#!/bin/sh\nprintf called > \"$CALL_LOG\"\nprintf '%s\\n' \"$REPO_ROOT\"\n"
	if err := os.WriteFile(fakeJJ, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	t.Setenv("CALL_LOG", called)
	t.Setenv("REPO_ROOT", dir)
	if got := DetectRepoRootMarkers(dir); got != "" {
		t.Fatalf("marker-only resolver = %q, want no root", got)
	}
	if _, err := os.Stat(called); !os.IsNotExist(err) {
		t.Fatalf("fake jj command was invoked (stat error %v)", err)
	}
}

func TestResolveProjectNameExplicitOverride(t *testing.T) {
	got, err := ResolveProjectName("exp-123", "")
	if err != nil {
		t.Fatalf("ResolveProjectName: %v", err)
	}
	if got != "exp-123" {
		t.Errorf("ResolveProjectName explicit = %q, want %q", got, "exp-123")
	}
}

func TestResolveProjectNameDotUsesDirectoryBase(t *testing.T) {
	original := repoRootResolver
	repoRootResolver = func(string) string { return "" }
	t.Cleanup(func() { repoRootResolver = original })

	got, err := ResolveProjectName(".", "/tmp/adaptive-escalation")
	if err != nil {
		t.Fatalf("ResolveProjectName: %v", err)
	}
	if got != "adaptive-escalation" {
		t.Errorf("ResolveProjectName('.', abs) = %q, want %q", got, "adaptive-escalation")
	}
}

func TestResolveProjectNameDotUsesRepoRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "repo-root")
	child := filepath.Join(root, "pkg", "subdir")
	if err := os.MkdirAll(child, 0o755); err != nil {
		t.Fatalf("mkdir child: %v", err)
	}

	original := repoRootResolver
	repoRootResolver = func(dir string) string {
		if dir == child {
			return root
		}
		return ""
	}
	t.Cleanup(func() { repoRootResolver = original })

	got, err := ResolveProjectName(".", child)
	if err != nil {
		t.Fatalf("ResolveProjectName: %v", err)
	}
	if got != "repo-root" {
		t.Errorf("ResolveProjectName('.', repo child) = %q, want %q", got, "repo-root")
	}
}

func TestResolveLocal(t *testing.T) {
	tests := []struct {
		name string
		dir  string
	}{
		{"empty returns empty", ""},
		{"absolute path returns itself", "/tmp/test"},
		{"tilde path expands", "~/code/research/llm-performance-models"},
		{"relative non-tilde returns empty", "relative/path"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ResolveLocal(tt.dir)
			switch tt.name {
			case "empty returns empty":
				if got != "" {
					t.Errorf("ResolveLocal(%q) = %q, want empty", tt.dir, got)
				}
			case "absolute path returns itself":
				if got != tt.dir {
					t.Errorf("ResolveLocal(%q) = %q, want %q", tt.dir, got, tt.dir)
				}
			case "tilde path expands":
				home, err := os.UserHomeDir()
				if err != nil {
					t.Fatalf("UserHomeDir: %v", err)
				}
				want := filepath.Join(home, "code", "research", "llm-performance-models")
				if got != want {
					t.Errorf("ResolveLocal(%q) = %q, want %q", tt.dir, got, want)
				}
			case "relative non-tilde returns empty":
				if got != "" {
					t.Errorf("ResolveLocal(%q) = %q, want empty", tt.dir, got)
				}
			}
		})
	}
}
