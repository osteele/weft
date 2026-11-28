package cmd

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/runner"
	"github.com/osteele/weft/internal/ssh"
)

// Remote time-window rediscovery (used when a completion record lists no
// outputs, including when runner discovery filtered everything) must drop
// unchanged staged inputs exactly as the runner does: modified staged files,
// declared outputs and new files are kept. Working directories may be
// absolute or home-relative ("~/..."), as recorded for remote hosts.
func TestRemoteOutputRediscoveryDropsUnchangedStagedInputs(t *testing.T) {
	for _, tc := range []struct {
		name  string
		tilde bool
	}{{"absolute", false}, {"home-relative", true}} {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			workDir := filepath.Join(home, "remote project")
			jobDir := workDir
			if tc.tilde {
				jobDir = "~/remote project"
			}
			write := func(rel, body string) {
				t.Helper()
				path := filepath.Join(workDir, filepath.FromSlash(rel))
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			write("output/need.bin", "staged bytes")
			write("output/changed.bin", "staged bytes")
			write("output/declared.bin", "staged bytes")
			if err := runner.RecordStagedInputPaths(workDir, []string{"output/need.bin", "output/changed.bin", "output/declared.bin"}); err != nil {
				t.Fatal(err)
			}
			write("output/changed.bin", "rewritten by the job")
			write("output/result.json", "new")

			// The "remote" host is this machine: commands run in a local shell
			// whose HOME is the test home.
			t.Cleanup(ssh.SetRunner(func(_ string, command string) (string, string, error) {
				out, err := exec.Command("bash", "-c", command).Output()
				return string(out), "", err
			}))
			job := &db.Job{ID: 7357, Host: "remote-test-host", WorkingDir: jobDir, Outputs: []string{"output/declared.bin"}}
			files, err := discoverRemoteJobOutputFiles(job, time.Time{}, time.Time{})
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, f := range files {
				got = append(got, f.RelPath)
			}
			// Discovery lists a declared path under both its output directory
			// and its own reference; the selection, not the multiplicity, is
			// under test.
			slices.Sort(got)
			got = slices.Compact(got)
			want := []string{"output/changed.bin", "output/declared.bin", "output/result.json"}
			if !slices.Equal(got, want) {
				t.Fatalf("rediscovered outputs = %v, want %v", got, want)
			}
		})
	}
}
