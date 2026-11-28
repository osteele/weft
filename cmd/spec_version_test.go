package cmd

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestAlliumVersionRangeGate(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("Allium diagnostic gate requires jq")
	}
	script, err := filepath.Abs(filepath.Join("..", "scripts", "check-allium-specs.sh"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		version  string
		accepted bool
	}{
		{"3.5.2", false}, {"3.5.3-rc.1", false}, {"3.5.3", true}, {"3.5.3+build.9", true},
		{"3.6.0-rc.1", true}, {"3.6.1", true}, {"4.0.0-rc.1", true}, {"4.0.0", false},
		{"4.0.0+build.9", false}, {"4.1.0-rc.1", false},
	} {
		t.Run(tc.version, func(t *testing.T) {
			dir := t.TempDir()
			marker := filepath.Join(dir, "checked")
			body := "#!/bin/sh\nif [ \"$1\" = --version ]; then printf 'allium %s\\n' \"$VERSION\"; exit; fi\ntouch \"$CHECKED\"\nprintf '%s\\n' '{\"diagnostics\":[]}'\n"
			if err := os.WriteFile(filepath.Join(dir, "allium"), []byte(body), 0700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("VERSION", tc.version)
			t.Setenv("CHECKED", marker)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			command := exec.CommandContext(ctx, "bash", script)
			command.Dir = dir
			output, err := command.CombinedOutput()
			if ctx.Err() != nil {
				t.Fatalf("gate exceeded bound: %v\n%s", ctx.Err(), output)
			}
			if tc.accepted {
				if err != nil {
					t.Fatalf("supported version rejected: %v\n%s", err, output)
				}
				if _, err := os.Stat(marker); err != nil {
					t.Fatalf("supported version was not checked: %v", err)
				}
			} else {
				var exit *exec.ExitError
				if !errors.As(err, &exit) || exit.ExitCode() != 2 {
					t.Fatalf("unsupported version exit=%v, want 2\n%s", err, output)
				}
				if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("unsupported version reached checker: %v", err)
				}
			}
		})
	}
}
