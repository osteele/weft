package secrets

import (
	"fmt"
	"strings"
)

// RefPrefix marks a value as a reference into the secret store. Job env vars
// (HF_TOKEN=secret:hf) and weft-owned config credential fields
// (access_key_id = "secret:r2-access-key-id") both use it. A value without the
// prefix is a literal and is never sent to the store.
const RefPrefix = "secret:"

// IsRef reports whether value is a secret reference rather than a literal.
func IsRef(value string) bool {
	return strings.HasPrefix(value, RefPrefix)
}

// RefName returns the store name behind a secret reference. The second return
// is false when value is not a reference.
func RefName(value string) (string, bool) {
	if !IsRef(value) {
		return "", false
	}
	return strings.TrimPrefix(value, RefPrefix), true
}

// ResolveRef resolves a secret:NAME reference through the secret store. Any
// other value is returned unchanged. The error names the reference but never
// carries the stored value.
func ResolveRef(value string) (string, error) {
	name, ok := RefName(value)
	if !ok {
		return value, nil
	}
	resolved, err := Get(name)
	if err != nil {
		return "", fmt.Errorf("secret %q: %w", name, err)
	}
	return resolved, nil
}

// Backend reports the effective secret backend: "keychain" or "file". The
// auto selection resolves to whichever backend the current platform would use.
func Backend() string {
	if selectedBackend() == backendKeychain {
		return backendKeychain
	}
	return backendFile
}

// StorePath returns the path of the file-backed secret store. The keychain
// backend keeps values in the macOS Keychain; the path then names only the
// index of stored names.
func StorePath() string {
	return storePath()
}
