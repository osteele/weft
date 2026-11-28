package cmd

import (
	"context"
	"os/exec"
)

func newLocalAuthenticationCompileCommand(ctx context.Context, compiler, sourcePath, executablePath, tmpDir string) *exec.Cmd {
	command := exec.CommandContext(ctx, compiler, "-o", executablePath, sourcePath)
	command.Env = localAuthenticationEnvironment(tmpDir)
	return command
}

func newLocalAuthenticationCommand(ctx context.Context, executable, reason, nonce, tmpDir string) *exec.Cmd {
	command := exec.CommandContext(ctx, executable, reason, nonce)
	command.Env = localAuthenticationEnvironment(tmpDir)
	return command
}

func localAuthenticationEnvironment(tmpDir string) []string {
	return []string{"PATH=/usr/bin:/bin", "HOME=" + tmpDir, "TMPDIR=" + tmpDir}
}

func localAuthenticationApprovalMatches(output, nonce string) bool {
	return nonce != "" && output == nonce+"\n"
}
