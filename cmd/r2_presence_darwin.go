//go:build darwin

package cmd

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

type presenceResult int

const (
	presenceApproved presenceResult = iota
	presenceDenied
	presenceUnavailable
)

type presenceChecker interface {
	Check(context.Context, string) (presenceResult, error)
}

type localAuthenticationPresence struct{}

func (localAuthenticationPresence) Check(ctx context.Context, reason string) (presenceResult, error) {
	return checkLocalAuthenticationWithCompiler(ctx, reason, "/usr/bin/swiftc")
}

func checkLocalAuthenticationWithCompiler(ctx context.Context, reason, compiler string) (presenceResult, error) {
	nonceBytes := make([]byte, 32)
	if _, err := rand.Read(nonceBytes); err != nil {
		return presenceUnavailable, fmt.Errorf("generate LocalAuthentication nonce: %w", err)
	}
	nonce := hex.EncodeToString(nonceBytes)
	tmpDir, err := os.MkdirTemp("/tmp", "weft-r2-presence-")
	if err != nil {
		return presenceUnavailable, fmt.Errorf("create LocalAuthentication temporary directory: %w", err)
	}
	defer os.RemoveAll(tmpDir)
	if err := os.Chmod(tmpDir, 0o700); err != nil {
		return presenceUnavailable, fmt.Errorf("secure LocalAuthentication temporary directory: %w", err)
	}
	const script = `import Foundation
import LocalAuthentication
import Dispatch
let context = LAContext()
var error: NSError?
guard context.canEvaluatePolicy(.deviceOwnerAuthenticationWithBiometrics, error: &error) else {
  fputs("LocalAuthentication unavailable: \(error?.localizedDescription ?? "policy unavailable")\n", stderr)
  exit(3)
}
let semaphore = DispatchSemaphore(value: 0)
var approved = false
var evaluationError: Error?
context.evaluatePolicy(.deviceOwnerAuthenticationWithBiometrics, localizedReason: CommandLine.arguments[1]) { success, error in
  approved = success
  evaluationError = error
  semaphore.signal()
}
semaphore.wait()
if approved {
  print(CommandLine.arguments[2])
  exit(0)
}
fputs("\(evaluationError?.localizedDescription ?? "authentication denied")\n", stderr)
exit(2)
`
	sourcePath := filepath.Join(tmpDir, "presence.swift")
	if err := os.WriteFile(sourcePath, []byte(script), 0o600); err != nil {
		return presenceUnavailable, fmt.Errorf("write LocalAuthentication script: %w", err)
	}
	executablePath := filepath.Join(tmpDir, "weft")
	compile := newLocalAuthenticationCompileCommand(ctx, compiler, sourcePath, executablePath, tmpDir)
	var compileStderr bytes.Buffer
	compile.Stderr = &compileStderr
	if _, err := compile.Output(); err != nil {
		return presenceUnavailable, fmt.Errorf("compile macOS LocalAuthentication helper: %w: %s", err, strings.TrimSpace(compileStderr.String()))
	}
	command := newLocalAuthenticationCommand(ctx, executablePath, reason, nonce, tmpDir)
	var stderr bytes.Buffer
	command.Stderr = &stderr
	output, err := command.Output()
	if err == nil {
		if localAuthenticationApprovalMatches(string(output), nonce) {
			return presenceApproved, nil
		}
		return presenceUnavailable, fmt.Errorf("LocalAuthentication exited successfully without the expected approval token")
	}
	if exit, ok := err.(*exec.ExitError); ok {
		switch exit.ExitCode() {
		case 2:
			return presenceDenied, nil
		case 3:
			return presenceUnavailable, fmt.Errorf("%s", strings.TrimSpace(stderr.String()))
		}
	}
	return presenceUnavailable, fmt.Errorf("invoke macOS LocalAuthentication: %w: %s", err, strings.TrimSpace(stderr.String()))
}
