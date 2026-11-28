package agentdeploy

import (
	"context"
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
	"unicode"

	"github.com/osteele/weft/internal/sysload"
)

type agentBundleManifest struct {
	SchemaVersion int    `json:"schema_version"`
	AgentVersion  string `json:"agent_version"`
	GOOS          string `json:"goos"`
	GOARCH        string `json:"goarch"`
	CLISHA256     string `json:"cli_sha256"`
	AgentSHA256   string `json:"agent_sha256"`
}

const (
	bundleManifestName = "manifest.json"
	bundleAgentName    = "weft-agent"
	agentMainPackage   = "github.com/osteele/weft/cmd/agent"
	bundleManifestMax  = 16 << 10
	bundleProofTimeout = 10 * time.Second
	bundleProofOutput  = 8 << 10
)

// ExportAgentBundle publishes a trusted metadata bundle from already-prepared
// agent bytes. It never builds or resolves an agent version.
func ExportAgentBundle(version, goos, goarch, cliPath, bundleDir string) error {
	if !safeBundleVersion(version) {
		return fmt.Errorf("invalid agent version %q", version)
	}
	if !validBundleTarget(goos) || !validBundleTarget(goarch) {
		return fmt.Errorf("invalid bundle target %q/%q", goos, goarch)
	}
	if cliPath == "" || bundleDir == "" {
		return errors.New("CLI path and bundle directory are required")
	}

	cliPath, err := filepath.EvalSymlinks(cliPath)
	if err != nil {
		return fmt.Errorf("resolve CLI: %w", err)
	}
	if _, err := inspectGoBinary(cliPath, "github.com/osteele/weft", goos, goarch); err != nil {
		return fmt.Errorf("inspect CLI: %w", err)
	}
	agentPath := CachePath(version, goos, goarch)
	cacheLock, err := tryCacheShared(agentPath)
	if err != nil {
		return fmt.Errorf("acquire cached agent reader ownership: %w", err)
	}
	defer unlockCache(cacheLock)
	if _, err := inspectGoBinary(agentPath, agentMainPackage, goos, goarch); err != nil {
		return fmt.Errorf("inspect cached agent: %w", err)
	}
	cliHash, err := hashRegularFile(cliPath)
	if err != nil {
		return fmt.Errorf("hash CLI: %w", err)
	}

	parent := filepath.Dir(filepath.Clean(bundleDir))
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return fmt.Errorf("create bundle parent: %w", err)
	}
	if _, err := os.Lstat(bundleDir); err == nil {
		return fmt.Errorf("bundle destination already exists: %s", bundleDir)
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("inspect bundle destination: %w", err)
	}
	tmpDir, err := os.MkdirTemp(parent, ".weft-agent-bundle-*")
	if err != nil {
		return fmt.Errorf("create temporary bundle: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	source, err := os.Open(agentPath)
	if err != nil {
		return fmt.Errorf("open cached agent: %w", err)
	}
	defer source.Close()
	destination, err := os.OpenFile(filepath.Join(tmpDir, bundleAgentName), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o755)
	if err != nil {
		return fmt.Errorf("create bundled agent: %w", err)
	}
	h := sha256.New()
	_, copyErr := io.Copy(io.MultiWriter(destination, h), source)
	if copyErr == nil {
		copyErr = destination.Sync()
	}
	closeErr := destination.Close()
	if copyErr != nil {
		return fmt.Errorf("copy cached agent: %w", copyErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close bundled agent: %w", closeErr)
	}
	if _, err := inspectGoBinary(filepath.Join(tmpDir, bundleAgentName), agentMainPackage, goos, goarch); err != nil {
		return fmt.Errorf("verify copied agent metadata: %w", err)
	}
	manifest := agentBundleManifest{
		SchemaVersion: 1,
		AgentVersion:  version,
		GOOS:          goos,
		GOARCH:        goarch,
		CLISHA256:     hex.EncodeToString(cliHash[:]),
		AgentSHA256:   hex.EncodeToString(h.Sum(nil)),
	}
	manifestFile, err := os.OpenFile(filepath.Join(tmpDir, bundleManifestName), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("create bundle manifest: %w", err)
	}
	encodeErr := json.NewEncoder(manifestFile).Encode(manifest)
	if encodeErr == nil {
		encodeErr = manifestFile.Sync()
	}
	closeErr = manifestFile.Close()
	if encodeErr != nil {
		return fmt.Errorf("write bundle manifest: %w", encodeErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close bundle manifest: %w", closeErr)
	}
	if err := os.Rename(tmpDir, bundleDir); err != nil {
		return fmt.Errorf("publish agent bundle: %w", err)
	}
	return nil
}

// ImportNativeAgentBundle verifies and installs the bundle's native agent into
// this user's versioned cache. The manifest is trusted producer metadata, not a
// signature; the CLI and bundle must arrive over an authenticated transport.
func ImportNativeAgentBundle(bundleDir string) (string, error) {
	manifest, err := readBundleManifest(bundleDir)
	if err != nil {
		return "", err
	}
	if manifest.SchemaVersion != 1 {
		return "", fmt.Errorf("unsupported agent bundle schema %d", manifest.SchemaVersion)
	}
	if !safeBundleVersion(manifest.AgentVersion) {
		return "", fmt.Errorf("invalid bundle agent version %q", manifest.AgentVersion)
	}
	if !validBundleTarget(manifest.GOOS) || !validBundleTarget(manifest.GOARCH) {
		return "", fmt.Errorf("invalid bundle target %q/%q", manifest.GOOS, manifest.GOARCH)
	}
	if manifest.GOOS != runtime.GOOS || manifest.GOARCH != runtime.GOARCH {
		return "", fmt.Errorf("bundle target %s/%s does not match this runtime %s/%s", manifest.GOOS, manifest.GOARCH, runtime.GOOS, runtime.GOARCH)
	}
	if !validSHA256(manifest.CLISHA256) || !validSHA256(manifest.AgentSHA256) {
		return "", errors.New("bundle contains an invalid SHA-256 digest")
	}
	executable, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("locate current CLI executable: %w", err)
	}
	executable, err = filepath.EvalSymlinks(executable)
	if err != nil {
		return "", fmt.Errorf("resolve current CLI executable: %w", err)
	}
	cliHash, err := hashRegularFile(executable)
	if err != nil {
		return "", fmt.Errorf("hash current CLI: %w", err)
	}
	if hex.EncodeToString(cliHash[:]) != manifest.CLISHA256 {
		return "", errors.New("bundle CLI digest does not match this executable")
	}

	agentPath := filepath.Join(bundleDir, bundleAgentName)
	if _, err := inspectGoBinary(agentPath, agentMainPackage, runtime.GOOS, runtime.GOARCH); err != nil {
		return "", fmt.Errorf("inspect bundled agent: %w", err)
	}
	cachePath := CachePath(manifest.AgentVersion, runtime.GOOS, runtime.GOARCH)
	if err := os.MkdirAll(filepath.Dir(cachePath), 0o755); err != nil {
		return "", fmt.Errorf("create agent cache directory: %w", err)
	}
	handoff, err := tryCacheShared(cachePath + ".use")
	if err != nil {
		return "", fmt.Errorf("acquire agent publication handoff: %w", err)
	}
	defer unlockCache(handoff)
	privateDir, err := os.MkdirTemp(filepath.Dir(cachePath), ".weft-agent-import-*")
	if err != nil {
		return "", fmt.Errorf("create private import directory: %w", err)
	}
	defer os.RemoveAll(privateDir)
	privatePath := filepath.Join(privateDir, bundleAgentName)
	gotHash, err := copyAndHashRegularFile(agentPath, privatePath, 0o700)
	if err != nil {
		return "", fmt.Errorf("stage bundled agent privately: %w", err)
	}
	if _, err := inspectGoBinary(privatePath, agentMainPackage, runtime.GOOS, runtime.GOARCH); err != nil {
		return "", fmt.Errorf("verify privately staged agent metadata: %w", err)
	}
	if hex.EncodeToString(gotHash[:]) != manifest.AgentSHA256 {
		return "", errors.New("bundle agent digest does not match manifest")
	}
	if err := proveAgentVersion(privatePath, manifest.AgentVersion); err != nil {
		return "", err
	}

	lock, err := acquireBuildLock(cachePath)
	if err != nil {
		return "", fmt.Errorf("acquire agent cache lock: %w", err)
	}
	// Released before the private directory cleanup registered above runs;
	// that directory is unique to this importer, so removing it after release
	// cannot touch a successor's staging, lock or published entry.
	defer lock.Close()
	if err := os.Chmod(privatePath, 0o755); err != nil {
		return "", fmt.Errorf("set cached agent permissions: %w", err)
	}
	if err := publishVerifiedAgent(lock, privatePath, cachePath, runtime.GOOS, runtime.GOARCH); err != nil {
		return "", fmt.Errorf("publish native agent cache: %w", err)
	}
	return manifest.AgentVersion, nil
}

func readBundleManifest(bundleDir string) (agentBundleManifest, error) {
	path := filepath.Join(bundleDir, bundleManifestName)
	info, err := os.Lstat(path)
	if err != nil {
		return agentBundleManifest{}, fmt.Errorf("inspect bundle manifest: %w", err)
	}
	if !info.Mode().IsRegular() || info.Size() > bundleManifestMax {
		return agentBundleManifest{}, errors.New("bundle manifest is not a bounded regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return agentBundleManifest{}, fmt.Errorf("open bundle manifest: %w", err)
	}
	defer file.Close()
	decoder := json.NewDecoder(io.LimitReader(file, bundleManifestMax+1))
	decoder.DisallowUnknownFields()
	var manifest agentBundleManifest
	if err := decoder.Decode(&manifest); err != nil {
		return agentBundleManifest{}, fmt.Errorf("decode bundle manifest: %w", err)
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return agentBundleManifest{}, errors.New("bundle manifest has trailing JSON data")
		}
		return agentBundleManifest{}, fmt.Errorf("read bundle manifest trailer: %w", err)
	}
	return manifest, nil
}

func inspectGoBinary(path, packagePath, goos, goarch string) (os.FileInfo, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, fmt.Errorf("inspect %s: %w", path, err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
		return nil, fmt.Errorf("%s is not a regular executable file", path)
	}
	buildInfo, err := buildinfo.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read Go build metadata from %s: %w", path, err)
	}
	if buildInfo.Path != packagePath {
		return nil, fmt.Errorf("%s has main package %q, expected %q", path, buildInfo.Path, packagePath)
	}
	var actualOS, actualArch string
	for _, setting := range buildInfo.Settings {
		switch setting.Key {
		case "GOOS":
			actualOS = setting.Value
		case "GOARCH":
			actualArch = setting.Value
		}
	}
	if actualOS != goos || actualArch != goarch {
		return nil, fmt.Errorf("%s target is %s/%s, expected %s/%s", path, actualOS, actualArch, goos, goarch)
	}
	return info, nil
}

func hashRegularFile(path string) ([sha256.Size]byte, error) {
	var digest [sha256.Size]byte
	info, err := os.Lstat(path)
	if err != nil {
		return digest, err
	}
	if !info.Mode().IsRegular() {
		return digest, fmt.Errorf("%s is not a regular file", path)
	}
	file, err := os.Open(path)
	if err != nil {
		return digest, err
	}
	defer file.Close()
	h := sha256.New()
	if _, err := io.Copy(h, file); err != nil {
		return digest, err
	}
	copy(digest[:], h.Sum(nil))
	return digest, nil
}

func copyAndHashRegularFile(sourcePath, destinationPath string, mode os.FileMode) ([sha256.Size]byte, error) {
	var digest [sha256.Size]byte
	sourceInfo, err := os.Lstat(sourcePath)
	if err != nil {
		return digest, err
	}
	if !sourceInfo.Mode().IsRegular() {
		return digest, fmt.Errorf("%s is not a regular file", sourcePath)
	}
	source, err := os.Open(sourcePath)
	if err != nil {
		return digest, err
	}
	defer source.Close()
	destination, err := os.OpenFile(destinationPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return digest, err
	}
	h := sha256.New()
	_, copyErr := io.Copy(io.MultiWriter(destination, h), source)
	if copyErr == nil {
		copyErr = destination.Sync()
	}
	closeErr := destination.Close()
	if copyErr != nil {
		_ = os.Remove(destinationPath)
		return digest, copyErr
	}
	if closeErr != nil {
		_ = os.Remove(destinationPath)
		return digest, closeErr
	}
	copy(digest[:], h.Sum(nil))
	return digest, nil
}

func proveAgentVersion(path, expected string) error {
	// An idle-machine budget stretches with load: a busy host can need longer
	// than 10s just to exec the agent, and a timeout here fails the deploy.
	ctx, cancel := context.WithTimeout(context.Background(), sysload.ScaleBudget(bundleProofTimeout))
	defer cancel()
	cmd := exec.CommandContext(ctx, path, "--version")
	var stdout, stderr boundedOutput
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if ctx.Err() != nil {
		return fmt.Errorf("run bundled agent version proof: %w", ctx.Err())
	}
	if stdout.overflow || stderr.overflow {
		return errors.New("bundled agent version output exceeded limit")
	}
	if err != nil {
		return fmt.Errorf("run bundled agent --version: %w: %s", err, strings.TrimSpace(stderr.String()+" "+stdout.String()))
	}
	output := strings.TrimRightFunc(stdout.String(), unicode.IsSpace)
	if output != "weft-agent "+expected || parseAgentVersionOutput(output) != expected {
		return fmt.Errorf("bundled agent reports unexpected version output %q, expected %q", output, "weft-agent "+expected)
	}
	return nil
}

type boundedOutput struct {
	data     []byte
	overflow bool
}

func (b *boundedOutput) Write(p []byte) (int, error) {
	remaining := bundleProofOutput - len(b.data)
	if remaining > len(p) {
		remaining = len(p)
	}
	if remaining > 0 {
		b.data = append(b.data, p[:remaining]...)
	}
	if remaining < len(p) {
		b.overflow = true
	}
	return len(p), nil
}

func (b *boundedOutput) String() string { return string(b.data) }

func validBundleTarget(value string) bool {
	return validAgentVersion(value) && !strings.ContainsAny(value, "/\\")
}

func safeBundleVersion(version string) bool {
	return validAgentVersion(version) && version != "." && version != ".."
}

func validSHA256(value string) bool {
	if len(value) != sha256.Size*2 || value != strings.ToLower(value) {
		return false
	}
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == sha256.Size
}
