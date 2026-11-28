package artifacts

import (
	"errors"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/ssh"
)

func recordSSH(t *testing.T, stdout string, err error) *[]string {
	t.Helper()
	var commands []string
	t.Cleanup(ssh.SetRunner(func(_ string, cmd string) (string, string, error) {
		commands = append(commands, cmd)
		return stdout, "", err
	}))
	return &commands
}

// wb394: a copy failure of an optional declaration is excused only when the
// host confirms the source is missing.
func TestOptionalCopyFailureExcusedOnlyOnConfirmedAbsence(t *testing.T) {
	optional := ArtifactSpec{Path: "logs/aux.log", Optional: true}

	recordSSH(t, "NOTEXISTS\n", nil)
	if !optionalCopyFailureExcused(optional, "host-alpha", "~/work/logs/aux.log") {
		t.Error("optional + confirmed missing: want excused")
	}

	recordSSH(t, "EXISTS\n", nil)
	if optionalCopyFailureExcused(optional, "host-alpha", "~/work/logs/aux.log") {
		t.Error("optional + source exists (copy failed for another reason): want not excused")
	}

	recordSSH(t, "", errors.New("connection timed out"))
	if optionalCopyFailureExcused(optional, "host-alpha", "~/work/logs/aux.log") {
		t.Error("optional + probe failed (unknown): want not excused")
	}

	recordSSH(t, "garbled output", nil)
	if optionalCopyFailureExcused(optional, "host-alpha", "~/work/logs/aux.log") {
		t.Error("optional + unrecognized probe output: want not excused")
	}
}

func TestRequiredCopyFailureIsNeverExcusedAndNeverProbed(t *testing.T) {
	commands := recordSSH(t, "NOTEXISTS\n", nil)

	if optionalCopyFailureExcused(ArtifactSpec{Path: "output/model.pt"}, "host-alpha", "~/work/output/model.pt") {
		t.Fatal("a required declaration was excused")
	}
	if len(*commands) != 0 {
		t.Fatalf("probed the host for a required declaration: %v", *commands)
	}
}

// The probe quotes the path so a name with spaces or quotes cannot change the
// command, while keeping tilde expansion.
func TestOptionalProbeQuotesPath(t *testing.T) {
	commands := recordSSH(t, "NOTEXISTS\n", nil)

	optionalCopyFailureExcused(ArtifactSpec{Path: "x", Optional: true}, "host-alpha", "~/work/it's a log; rm -rf x")

	if len(*commands) != 1 || !strings.HasPrefix((*commands)[0], `test -e "$HOME"/'work/it'\''s a log; rm -rf x'`) {
		t.Fatalf("probe command = %v", *commands)
	}
}
