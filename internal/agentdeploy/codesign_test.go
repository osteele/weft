package agentdeploy

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/config"
)

const testIdentity = "Developer ID Application: Example (TEAMID1234)"

// stubSigning replaces the configuration and the signing tools. It returns the
// recorded commands. identities is what `security find-identity` prints.
func stubSigning(t *testing.T, cfg config.AgentCodeSignConfig, identities string) *[]string {
	t.Helper()
	prevLoad, prevRun := loadCodeSignConfig, runLocalCommand
	t.Cleanup(func() { loadCodeSignConfig, runLocalCommand = prevLoad, prevRun })
	loadCodeSignConfig = func() (config.AgentCodeSignConfig, error) { return cfg, nil }
	var calls []string
	runLocalCommand = func(name string, args ...string) ([]byte, error) {
		calls = append(calls, name+" "+strings.Join(args, " "))
		if name == "security" {
			return []byte(identities), nil
		}
		return nil, nil
	}
	return &calls
}

func writeAgent(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "weft-agent")
	if err := os.WriteFile(path, []byte(content), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

// Without an identity nothing is signed and the cached file is deployed as is:
// users with no signing certificate are unaffected.
func TestPrepareForDeployLeavesTheBinaryAloneWithoutAnIdentity(t *testing.T) {
	calls := stubSigning(t, config.AgentCodeSignConfig{}, "")
	src := writeAgent(t, "agent")

	for _, goos := range []string{"darwin", "linux"} {
		got, cleanup, err := prepareForDeploy(src, goos)
		if err != nil || got != src {
			t.Fatalf("%s: prepareForDeploy = %q, %v; want the source path unchanged", goos, got, err)
		}
		cleanup()
	}
	if len(*calls) != 0 {
		t.Fatalf("signing tools ran without an identity: %v", *calls)
	}
}

// Only darwin agents are signed; a Linux target is untouched even when an
// identity is configured, and the keychain is not searched for it.
func TestPrepareForDeployDoesNotSignLinuxTargets(t *testing.T) {
	calls := stubSigning(t, config.AgentCodeSignConfig{Identity: testIdentity}, "")
	src := writeAgent(t, "agent")

	got, cleanup, err := prepareForDeploy(src, "linux")
	defer cleanup()
	if err != nil || got != src || len(*calls) != 0 {
		t.Fatalf("linux: got %q, %v, calls %v; want src unchanged and no tool calls", got, err, *calls)
	}
}

// A configured identity that the keychain does not hold is an error that names
// the setting, and the install does not fall back to an unsigned binary.
func TestPrepareForDeployFailsWhenTheConfiguredIdentityIsMissing(t *testing.T) {
	calls := stubSigning(t, config.AgentCodeSignConfig{Identity: testIdentity},
		"     0 valid identities found\n")
	src := writeAgent(t, "agent")

	got, _, err := prepareForDeploy(src, "darwin")
	if err == nil {
		t.Fatalf("prepareForDeploy = %q, nil; want an error for the missing identity", got)
	}
	if !strings.Contains(err.Error(), "agent_build.codesign") || !strings.Contains(err.Error(), testIdentity) {
		t.Fatalf("error %q does not name the setting and the identity", err)
	}
	for _, c := range *calls {
		if strings.HasPrefix(c, "codesign") {
			t.Fatalf("codesign ran although the identity is missing: %v", *calls)
		}
	}
}

// With the identity present the deployed file is a signed copy: the cached
// build is untouched, the identifier defaults and can be set, and the copy is
// removed by cleanup.
func TestPrepareForDeploySignsACopyWithTheConfiguredIdentifier(t *testing.T) {
	listing := `  1) 01A275C214FEA59CAA78F8365C0B67CB27CAC7A2 "` + testIdentity + `"` + "\n     1 valid identities found\n"
	for _, tc := range []struct {
		name       string
		identifier string
		wantID     string
	}{
		{name: "default identifier", identifier: "", wantID: "weft-agent"},
		{name: "configured identifier", identifier: "com.example.weft-agent", wantID: "com.example.weft-agent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := stubSigning(t, config.AgentCodeSignConfig{Identity: testIdentity, Identifier: tc.identifier}, listing)
			src := writeAgent(t, "compiled agent bytes")

			signed, cleanup, err := prepareForDeploy(src, "darwin")
			if err != nil {
				t.Fatalf("prepareForDeploy: %v", err)
			}
			if signed == src {
				t.Fatal("the cached binary itself was handed to signing; want a copy")
			}
			if b, _ := os.ReadFile(signed); string(b) != "compiled agent bytes" {
				t.Fatalf("signed copy holds %q, want the source bytes", b)
			}
			if info, _ := os.Stat(signed); info.Mode().Perm()&0o111 == 0 {
				t.Fatalf("signed copy mode %v is not executable", info.Mode())
			}
			var sign string
			for _, c := range *calls {
				if strings.HasPrefix(c, "codesign --force") {
					sign = c
				}
			}
			for _, want := range []string{"--sign " + testIdentity, "--identifier " + tc.wantID, signed} {
				if !strings.Contains(sign, want) {
					t.Fatalf("codesign call %q lacks %q (all calls: %v)", sign, want, *calls)
				}
			}
			cleanup()
			if _, err := os.Stat(signed); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("signed copy still exists after cleanup: %v", err)
			}
			if b, _ := os.ReadFile(src); string(b) != "compiled agent bytes" {
				t.Fatalf("the cached binary changed: %q", b)
			}
		})
	}
}

// A failing codesign is an error and leaves no staged copy behind.
func TestPrepareForDeployFailsWhenCodesignFails(t *testing.T) {
	listing := `  1) 01A275C214FEA59CAA78F8365C0B67CB27CAC7A2 "` + testIdentity + `"` + "\n"
	stubSigning(t, config.AgentCodeSignConfig{Identity: testIdentity}, listing)
	runLocalCommand = func(name string, args ...string) ([]byte, error) {
		if name == "security" {
			return []byte(listing), nil
		}
		return []byte("errSecInternalComponent"), errors.New("exit status 1")
	}
	src := writeAgent(t, "agent")

	if got, _, err := prepareForDeploy(src, "darwin"); err == nil {
		t.Fatalf("prepareForDeploy = %q, nil; want the codesign failure", got)
	}
}

// A configuration that cannot be read does not count as "no signing requested":
// the install could otherwise defeat a requirement the user set.
func TestCodeSignRequestedFailsClosedWhenTheConfigurationIsUnreadable(t *testing.T) {
	prev := loadCodeSignConfig
	t.Cleanup(func() { loadCodeSignConfig = prev })
	loadCodeSignConfig = func() (config.AgentCodeSignConfig, error) {
		return config.AgentCodeSignConfig{}, errors.New("parse error")
	}
	if _, _, err := prepareForDeploy(writeAgent(t, "agent"), "darwin"); err == nil {
		t.Fatal("prepareForDeploy succeeded with an unreadable configuration")
	}
}

// When signing is required, a host build (which cannot be signed with a
// certificate held on this machine) is refused, and otherwise allowed.
func TestNativeBuildIsRefusedOnlyWhenSigningIsRequired(t *testing.T) {
	stubSigning(t, config.AgentCodeSignConfig{Identity: testIdentity}, "")
	if err := errNativeBuildUnsigned("darwin", "arm64"); err == nil {
		t.Fatal("native darwin build allowed although signing is required")
	}
	if err := errNativeBuildUnsigned("linux", "amd64"); err != nil {
		t.Fatalf("linux native build refused: %v", err)
	}

	stubSigning(t, config.AgentCodeSignConfig{}, "")
	if err := errNativeBuildUnsigned("darwin", "arm64"); err != nil {
		t.Fatalf("native darwin build refused without a signing requirement: %v", err)
	}
}
