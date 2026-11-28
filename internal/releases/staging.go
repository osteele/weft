package releases

import (
	"errors"
	"os"
	"path/filepath"
)

// Remove the executable before its ownership records. RemoveAll alone can
// erase the markers even when a filesystem error leaves the large body behind.
func removeExecutableDirectory(path string) error {
	if err := os.Remove(filepath.Join(path, "weft")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.RemoveAll(path)
}
