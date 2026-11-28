package agentdeploy

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"

	"github.com/osteele/weft/internal/config"
)

// defaultCodeSignIdentifier is the code-signing identifier used when
// [agent_build.codesign] sets an identity but no identifier. A fixed identifier
// is what lets macOS keep a permission granted to the agent across reinstalls.
const defaultCodeSignIdentifier = "weft-agent"

// loadCodeSignConfig reads the signing configuration. Tests replace it.
var loadCodeSignConfig = func() (config.AgentCodeSignConfig, error) {
	cfg, err := config.Load()
	if err != nil {
		return config.AgentCodeSignConfig{}, err
	}
	return cfg.AgentBuild.CodeSign, nil
}

// runLocalCommand runs a signing tool on this machine. Tests replace it.
var runLocalCommand = func(name string, args ...string) ([]byte, error) {
	return exec.Command(name, args...).CombinedOutput()
}

// codeSignRequested reports the signing configuration that applies to a target.
// Only darwin agents are signed. An unreadable configuration is an error rather
// than "not configured": when the setting cannot be read, installing an unsigned
// binary could silently defeat a requirement the user set.
func codeSignRequested(goos string) (config.AgentCodeSignConfig, bool, error) {
	if goos != "darwin" {
		return config.AgentCodeSignConfig{}, false, nil
	}
	cfg, err := loadCodeSignConfig()
	if err != nil {
		return config.AgentCodeSignConfig{}, false, fmt.Errorf("read agent_build.codesign: %w", err)
	}
	if strings.TrimSpace(cfg.Identity) == "" {
		return config.AgentCodeSignConfig{}, false, nil
	}
	return cfg, true, nil
}

// errNativeBuildUnsigned is the refusal for a darwin target that has no cached
// binary to sign. The certificate is in this machine's keychain, so a binary
// compiled on the host cannot be signed with it.
func errNativeBuildUnsigned(goos, goarch string) error {
	_, requested, err := codeSignRequested(goos)
	if err != nil {
		return err
	}
	if !requested {
		return nil
	}
	return fmt.Errorf(
		"[agent_build.codesign] requires signing the %s/%s agent, but no cached binary is available "+
			"and a binary built on the host cannot be signed with a certificate that lives on this machine; "+
			"build it here first (weft build-agents --targets %s-%s) or remove the codesign setting",
		goos, goarch, goos, goarch)
}

// prepareForDeploy returns the file to copy to the host. When signing is not
// requested for the target it is src itself. Otherwise it is a signed copy, so
// the cached build stays byte-for-byte what was compiled, and the caller must
// call cleanup. A requested signature that cannot be produced is an error:
// signing is configured to be required, so the install does not fall back to the
// ad-hoc signature.
func prepareForDeploy(src, goos string) (path string, cleanup func(), err error) {
	noop := func() {}
	cfg, requested, err := codeSignRequested(goos)
	if err != nil {
		return "", noop, err
	}
	if !requested {
		return src, noop, nil
	}
	identity := strings.TrimSpace(cfg.Identity)
	identifier := strings.TrimSpace(cfg.Identifier)
	if identifier == "" {
		identifier = defaultCodeSignIdentifier
	}

	if err := requireSigningIdentity(identity); err != nil {
		return "", noop, err
	}

	signed, err := os.CreateTemp("", ".weft-agent-signed-*")
	if err != nil {
		return "", noop, fmt.Errorf("stage signed agent: %w", err)
	}
	signedPath := signed.Name()
	cleanup = func() { _ = os.Remove(signedPath) }
	fail := func(err error) (string, func(), error) {
		_ = signed.Close()
		cleanup()
		return "", noop, err
	}

	in, err := os.Open(src)
	if err != nil {
		return fail(fmt.Errorf("open agent binary: %w", err))
	}
	_, copyErr := io.Copy(signed, in)
	_ = in.Close()
	if copyErr != nil {
		return fail(fmt.Errorf("stage signed agent: %w", copyErr))
	}
	if err := signed.Chmod(0o755); err != nil {
		return fail(fmt.Errorf("stage signed agent: %w", err))
	}
	if err := signed.Close(); err != nil {
		return fail(fmt.Errorf("stage signed agent: %w", err))
	}

	// --timestamp=none keeps signing offline: the signature is for a binary this
	// user installs on their own hosts, not for distribution.
	if out, err := runLocalCommand("codesign", "--force", "--sign", identity,
		"--identifier", identifier, "--timestamp=none", signedPath); err != nil {
		return fail(fmt.Errorf("codesign with %q failed: %w: %s", identity, err, strings.TrimSpace(string(out))))
	}
	if out, err := runLocalCommand("codesign", "--verify", "--strict", signedPath); err != nil {
		return fail(fmt.Errorf("signed agent failed verification: %w: %s", err, strings.TrimSpace(string(out))))
	}
	return signedPath, cleanup, nil
}

// requireSigningIdentity fails unless the keychain lists a valid code-signing
// identity matching the configured name or hash, so a missing certificate is
// reported before any binary is staged.
func requireSigningIdentity(identity string) error {
	out, err := runLocalCommand("security", "find-identity", "-v", "-p", "codesigning")
	if err != nil {
		return fmt.Errorf(
			"[agent_build.codesign] identity %q is set but the keychain could not be searched "+
				"(security find-identity failed: %w): %s",
			identity, err, strings.TrimSpace(string(out)))
	}
	if !strings.Contains(string(out), identity) {
		return fmt.Errorf(
			"[agent_build.codesign] identity %q is set but no valid code-signing identity matches it "+
				"(see `security find-identity -v -p codesigning`); install the certificate or remove the setting",
			identity)
	}
	return nil
}
