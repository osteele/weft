package agentdeploy

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
)

// buildNativeSource prepares a target that can be built by this host. The
// caller holds the per-cache build lock, passes its private staging path as
// outputPath, and supplies the source-derived agent identity, which is
// embedded in the resulting executable.
func buildNativeSource(ctx context.Context, version, goos, goarch, outputPath string, output io.Writer, onProgress BuildProgressFunc) error {
	if goos != runtime.GOOS || goarch != runtime.GOARCH {
		return fmt.Errorf("%w for %s/%s: native source build only supports host target %s/%s", ErrAgentNotAvailable, goos, goarch, runtime.GOOS, runtime.GOARCH)
	}
	root, err := buildRepoRootFunc()
	if err != nil {
		return fmt.Errorf("%w: source tree unavailable: %w", ErrAgentNotAvailable, err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(outputPath), ".weft-agent-build-*")
	if err != nil {
		return fmt.Errorf("create native agent build output: %w", err)
	}
	tmpPath := tmp.Name()
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close native agent build output: %w", err)
	}
	defer os.Remove(tmpPath)

	onProgress("building native agent from source")
	cmd := exec.CommandContext(ctx, "go", "build", "-buildvcs=false", "-ldflags", "-X main.version="+version, "-o", tmpPath, "./cmd/agent")
	cmd.Dir = root
	baseEnv := os.Environ()
	cmd.Env = make([]string, 0, len(baseEnv)+2)
	for _, entry := range baseEnv {
		if strings.HasPrefix(entry, "GOOS=") || strings.HasPrefix(entry, "GOARCH=") {
			continue
		}
		cmd.Env = append(cmd.Env, entry)
	}
	cmd.Env = append(cmd.Env, "GOOS="+goos, "GOARCH="+goarch)
	cmd.Stdout, cmd.Stderr = output, output
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("native agent source build: %w", err)
	}
	if err := os.Chmod(tmpPath, 0o755); err != nil {
		return fmt.Errorf("set native agent permissions: %w", err)
	}
	if err := os.Rename(tmpPath, outputPath); err != nil {
		return fmt.Errorf("install native agent build: %w", err)
	}
	return nil
}
