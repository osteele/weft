package dataloc

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestStripRedundantSourceRootCd(t *testing.T) {
	const recorded = "~/code/project-alpha"
	tests := []struct {
		name    string
		command string
		dir     string
		want    string
	}{
		{"unquoted tilde", "cd ~/code/project-alpha && make", recorded, "make"},
		{"absolute target", "cd /srv/jobs/proj && make", "/srv/jobs/proj", "make"},
		{"quoted absolute target", "cd '/srv/jobs/my proj' && make", "/srv/jobs/my proj", "make"},
		{"escaped space", `cd /srv/jobs/my\ proj && make`, "/srv/jobs/my proj", "make"},
		{"quoted operator in target", `cd '/srv/jobs/a && b' && make`, "/srv/jobs/a && b", "make"},
		{"trailing slash", "cd ~/code/project-alpha/ && make", recorded, "make"},
		{"semicolon", "cd ~/code/project-alpha; make", recorded, "make"},
		{"leading whitespace", "  cd ~/code/project-alpha && make", recorded, "make"},
		{"line continuation retained", "cd ~/code/project-alpha && \\\n\tmake", recorded, "\\\n\tmake"},
		{"quoted rhs data", `cd ~/code/project-alpha && echo "a && b" $(cmd) 'x  y'  # keep`, recorded, `echo "a && b" $(cmd) 'x  y'  # keep`},
		{"left-associated and list", "cd ~/code/project-alpha && a && b; c", recorded, "a && b; c"},
		{"rhs newlines", "cd ~/code/project-alpha && a\nb", recorded, "a\nb"},
		{"rhs leading comment", "cd ~/code/project-alpha && # keep\nmake", recorded, "# keep\nmake"},
		{"sequential leading comment", "cd ~/code/project-alpha; # keep\nmake", recorded, "# keep\nmake"},
		{"heredoc data", "cd ~/code/project-alpha && cat <<EOF\nhi\nEOF", recorded, "cat <<EOF\nhi\nEOF"},
		{"significant path whitespace", "cd '/srv/jobs/proj ' && make", "/srv/jobs/proj ", "make"},
		{"quoted tilde is not home", "cd '~/code/project-alpha' && make", recorded, "cd '~/code/project-alpha' && make"},
		{"double-quoted tilde is not home", `cd "~/code/project-alpha" && make`, recorded, `cd "~/code/project-alpha" && make`},
		{"escaped tilde is not home", `cd \~/code/project-alpha && make`, recorded, `cd \~/code/project-alpha && make`},
		{"different target", "cd /elsewhere && make", recorded, "cd /elsewhere && make"},
		{"relative target", "cd scripts && make", recorded, "cd scripts && make"},
		{"dot target", "cd . && make", "/srv/jobs/proj", "cd . && make"},
		{"relative recorded directory", "cd sub && make", "sub", "cd sub && make"},
		{"dot segments not inferred", "cd /srv/link/../proj && make", "/srv/proj", "cd /srv/link/../proj && make"},
		{"path whitespace not discarded", "cd /srv/jobs/proj && make", "/srv/jobs/proj ", "cd /srv/jobs/proj && make"},
		{"home expansion", "cd $HOME/code/project-alpha && make", recorded, "cd $HOME/code/project-alpha && make"},
		{"quoted expansion", `cd "$HOME/code/project-alpha" && make`, recorded, `cd "$HOME/code/project-alpha" && make`},
		{"substitution", "cd $(pwd) && make", recorded, "cd $(pwd) && make"},
		{"option", "cd -L ~/code/project-alpha && make", recorded, "cd -L ~/code/project-alpha && make"},
		{"assignment", "FOO=1 cd ~/code/project-alpha && make", recorded, "FOO=1 cd ~/code/project-alpha && make"},
		{"redirect", "cd ~/code/project-alpha 2>/dev/null && make", recorded, "cd ~/code/project-alpha 2>/dev/null && make"},
		{"negation", "! cd ~/code/project-alpha && make", recorded, "! cd ~/code/project-alpha && make"},
		{"or", "cd ~/code/project-alpha || make", recorded, "cd ~/code/project-alpha || make"},
		{"async", "cd ~/code/project-alpha & make", recorded, "cd ~/code/project-alpha & make"},
		{"subshell", "(cd ~/code/project-alpha && make)", recorded, "(cd ~/code/project-alpha && make)"},
		{"later cd", "make prep && cd ~/code/project-alpha && make", recorded, "make prep && cd ~/code/project-alpha && make"},
		{"no remainder", "cd ~/code/project-alpha", recorded, "cd ~/code/project-alpha"},
		{"invalid syntax", "cd ~/code/project-alpha &&", recorded, "cd ~/code/project-alpha &&"},
		{"empty recorded directory", "cd ~/code/project-alpha && make", "", "cd ~/code/project-alpha && make"},
		{"not cd", "echo /srv/jobs/proj && make", "/srv/jobs/proj", "echo /srv/jobs/proj && make"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := StripRedundantSourceRootCd(tt.command, tt.dir); got != tt.want {
				t.Fatalf("normalize(%q, %q) = %q, want %q", tt.command, tt.dir, got, tt.want)
			}
		})
	}
}

// writeCdProbeTree creates one tiny tree whose train.sh marks its own tree.
func writeCdProbeTree(t *testing.T, dir, marker string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	script := "#!/bin/bash\nprintf '" + marker + "' > whoami.txt\n"
	if err := os.WriteFile(filepath.Join(dir, "train.sh"), []byte(script), 0o755); err != nil {
		t.Fatalf("write train.sh in %s: %v", dir, err)
	}
}

func runCdProbeShell(t *testing.T, dir, command string) {
	t.Helper()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skipf("bash unavailable: %v", err)
	}
	cmd := exec.Command("bash", "-c", command)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("bash -c %q in %s: %v\n%s", command, dir, err, out)
	}
}

func readCdProbeMarker(t *testing.T, dir string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "whoami.txt"))
	if err != nil {
		t.Fatalf("read whoami.txt in %s: %v", dir, err)
	}
	return strings.TrimSpace(string(data))
}

func assertNoCdProbeMarker(t *testing.T, dir string) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(dir, "whoami.txt")); err == nil {
		t.Fatalf("%s ran: whoami.txt exists in %s", dir, dir)
	} else if !os.IsNotExist(err) {
		t.Fatalf("stat whoami.txt in %s: %v", dir, err)
	}
}

// A redundant prefix must execute the materialization's bytes, not the mutable
// original tree, even when the quoted directory contains a shell operator.
func TestStripRedundantSourceRootCdExecutesFromPinnedTree(t *testing.T) {
	base := t.TempDir()
	original := filepath.Join(base, "original && source")
	pinned := filepath.Join(base, "pinned")
	writeCdProbeTree(t, original, "original")
	writeCdProbeTree(t, pinned, "pinned")

	// The recorded prefix quotes the recorded root; normalization must see
	// through the quoting without touching the remainder.
	command := "cd '" + original + "' && bash train.sh"
	stripped := StripRedundantSourceRootCd(command, original)

	runCdProbeShell(t, pinned, stripped)
	if got := readCdProbeMarker(t, pinned); got != "pinned" {
		t.Fatalf("executed bytes came from %q tree, want the pinned materialization", got)
	}
	assertNoCdProbeMarker(t, original)
}

// Control: a cd that names a different tree is deliberate work, not
// redundancy, and must survive normalization with its semantics intact.
func TestStripRedundantSourceRootCdKeepsDeliberateCdTarget(t *testing.T) {
	base := t.TempDir()
	original := filepath.Join(base, "original")
	pinned := filepath.Join(base, "pinned")
	other := filepath.Join(base, "other")
	writeCdProbeTree(t, original, "original")
	writeCdProbeTree(t, pinned, "pinned")
	writeCdProbeTree(t, other, "other")

	command := "cd '" + other + "' && bash train.sh"
	if got := StripRedundantSourceRootCd(command, original); got != command {
		t.Fatalf("normalized command = %q, want %q unchanged", got, command)
	}

	runCdProbeShell(t, pinned, command)
	if got := readCdProbeMarker(t, other); got != "other" {
		t.Fatalf("executed bytes came from %q tree, want the deliberate target", got)
	}
	assertNoCdProbeMarker(t, pinned)
}
