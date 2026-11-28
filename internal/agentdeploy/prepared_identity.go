package agentdeploy

import (
	"path/filepath"
	"time"
)

// PreparedAgentIdentity is the native producer's agent version and prepared
// targets, validated against the executable's current size and modification time.
type PreparedAgentIdentity struct {
	Version string
	Targets []string
}

func canonicalExecutablePath(executable string) (string, error) {
	absolute, err := filepath.Abs(executable)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(absolute)
}

func PreparedIdentityForExecutable(executable string) (PreparedAgentIdentity, error) {
	executable, err := canonicalExecutablePath(executable)
	if err != nil {
		return PreparedAgentIdentity{}, err
	}
	identity, err := readInstalledAgentIdentityRecord(installedAgentIdentityPathForExecutable(executable), executable)
	if err != nil {
		return PreparedAgentIdentity{}, err
	}
	return PreparedAgentIdentity{Version: identity.AgentVersion, Targets: identity.PreparedTargets}, nil
}

// RecordPreparedIdentityForExecutable rebinds verified preparation to a copied
// executable. The caller must establish that its bytes match the prepared input.
func RecordPreparedIdentityForExecutable(executable string, identity PreparedAgentIdentity) error {
	executable, err := canonicalExecutablePath(executable)
	if err != nil {
		return err
	}
	return recordInstalledAgentIdentityAt(installedAgentIdentityPathForExecutable(executable), executable, identity.Version, identity.Targets, time.Now())
}
