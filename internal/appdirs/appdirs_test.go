package appdirs

import (
	"os"
	"path/filepath"
	"testing"
)

func TestStateDir(t *testing.T) {
	root := t.TempDir()
	t.Setenv("XDG_STATE_HOME", root)

	got, err := StateDir()
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(root, "weft"); got != want {
		t.Fatalf("StateDir() = %q, want %q", got, want)
	}
}

func TestDataDir(t *testing.T) {
	root := t.TempDir()
	t.Setenv("XDG_DATA_HOME", root)

	got, err := DataDir()
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(root, "weft"); got != want {
		t.Fatalf("DataDir() = %q, want %q", got, want)
	}
}

func TestCacheDirPlatformDefaultsAndOverride(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	tests := []struct {
		name, goos, override, want string
	}{
		{"macOS default", "darwin", "", filepath.Join(home, "Library", "Caches", "weft")},
		{"other OS default", "linux", "", filepath.Join(home, ".cache", "weft")},
		{"absolute XDG override", "darwin", filepath.Join(home, "xdg-cache"), filepath.Join(home, "xdg-cache", "weft")},
		{"relative XDG override ignored on macOS", "darwin", "relative/cache", filepath.Join(home, "Library", "Caches", "weft")},
		{"relative XDG override ignored elsewhere", "linux", "relative/cache", filepath.Join(home, ".cache", "weft")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want := tt.want
			if tt.name == "absolute XDG override" {
				want = filepath.Join(tt.override, "weft")
			}
			got, err := resolveCacheDir(tt.goos, tt.override)
			if err != nil || got != want {
				t.Fatalf("resolveCacheDir(%q, %q) = %q, %v; want %q", tt.goos, tt.override, got, err, want)
			}
		})
	}
}

func TestRelativeOverrideIsIgnored(t *testing.T) {
	home, err := os.UserHomeDir()
	if err != nil {
		t.Skip("home directory unavailable")
	}
	t.Setenv("XDG_STATE_HOME", "relative/state")

	got, err := StateDir()
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(home, ".local", "state", "weft"); got != want {
		t.Fatalf("StateDir() = %q, want %q", got, want)
	}
}
