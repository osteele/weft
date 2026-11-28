package artifacts

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// CaptureSystemBlob atomically stores immutable system-owned bytes in the
// artifact data root. The namespace is an internal, portable path component;
// callers retain the returned relative path in their typed database record.
// Raw telemetry no longer uses this store: its durable copy is in R2, and
// legacy local telemetry blobs are only read, banked and released.
func CaptureSystemBlob(namespace string, data []byte) (storedPath string, size int64, digest string, err error) {
	if err := ValidatePayloadName(namespace); err != nil {
		return "", 0, "", fmt.Errorf("invalid system-blob namespace: %w", err)
	}
	digest = fmt.Sprintf("%x", sha256.Sum256(data))
	size = int64(len(data))
	storedPath = filepath.Join("system", namespace, "sha256", digest)
	dest, err := LocalPathFromStored(storedPath)
	if err != nil {
		return "", 0, "", err
	}
	if ok, verifyErr := VerifyPayloadFile(dest, size, digest); verifyErr != nil {
		return "", 0, "", verifyErr
	} else if ok {
		return storedPath, size, digest, nil
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o700); err != nil {
		return "", 0, "", err
	}
	tmp, err := os.CreateTemp(filepath.Dir(dest), ".capture-*")
	if err != nil {
		return "", 0, "", err
	}
	tmpPath := tmp.Name()
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}()
	if err := tmp.Chmod(0o600); err != nil {
		return "", 0, "", err
	}
	if _, err := tmp.Write(data); err != nil {
		return "", 0, "", err
	}
	if err := tmp.Sync(); err != nil {
		return "", 0, "", err
	}
	if err := tmp.Close(); err != nil {
		return "", 0, "", err
	}
	if err := os.Rename(tmpPath, dest); err != nil {
		return "", 0, "", err
	}
	return storedPath, size, digest, nil
}

// ReadSystemBlob reads and verifies a relative path previously returned by
// CaptureSystemBlob. Database corruption must not turn a stored path into an
// arbitrary filesystem read.
func ReadSystemBlob(storedPath string, size int64, digest string) ([]byte, error) {
	clean, err := cleanStoredPath(storedPath)
	if err != nil {
		return nil, err
	}
	path, err := LocalPathFromStored(clean)
	if err != nil {
		return nil, err
	}
	ok, err := VerifyPayloadFile(path, size, digest)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("stored artifact %s failed size or digest verification", clean)
	}
	return os.ReadFile(path)
}

func cleanStoredPath(storedPath string) (string, error) {
	clean := filepath.Clean(strings.TrimSpace(storedPath))
	if clean == "." || filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("invalid stored artifact path %q", storedPath)
	}
	return clean, nil
}

// systemBlobPath resolves a content-addressed system blob path of the exact
// form system/<namespace>/sha256/<digest>. Any other shape is refused so a
// corrupted database row cannot address an arbitrary file.
func systemBlobPath(storedPath string) (string, error) {
	clean, err := cleanStoredPath(storedPath)
	if err != nil {
		return "", err
	}
	parts := strings.Split(filepath.ToSlash(clean), "/")
	if len(parts) != 4 || parts[0] != "system" || parts[2] != "sha256" || !isSHA256Hex(parts[3]) {
		return "", fmt.Errorf("stored path %q is not a content-addressed system blob", storedPath)
	}
	if err := ValidatePayloadName(parts[1]); err != nil {
		return "", fmt.Errorf("stored path %q has an invalid namespace: %w", storedPath, err)
	}
	return LocalPathFromStored(clean)
}

// OpenSystemBlob opens a content-addressed system blob for streaming. The
// caller verifies the content while reading it.
func OpenSystemBlob(storedPath string) (*os.File, error) {
	path, err := systemBlobPath(storedPath)
	if err != nil {
		return nil, err
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() {
		_ = file.Close()
		return nil, fmt.Errorf("system blob %s is not a regular file", storedPath)
	}
	return file, nil
}

// RemoveSystemBlob deletes exactly one content-addressed system blob after
// its custody moved elsewhere. It never removes directories or other paths;
// an already-absent blob is not an error.
func RemoveSystemBlob(storedPath string) error {
	path, err := systemBlobPath(storedPath)
	if err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("system blob %s is not a regular file", storedPath)
	}
	return os.Remove(path)
}

func isSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, r := range s {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

func VerifyBlobBytes(data []byte, size int64, digest string) error {
	if int64(len(data)) != size {
		return fmt.Errorf("object size %d does not match recorded size %d", len(data), size)
	}
	got := fmt.Sprintf("%x", sha256.Sum256(data))
	if got != digest {
		return fmt.Errorf("object SHA-256 %s does not match recorded digest %s", got, digest)
	}
	return nil
}
