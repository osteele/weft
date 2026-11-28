package secretmigrate

import (
	"fmt"
	"os"
	"path/filepath"
)

// replaceOwnedFile creates no plaintext backups: the only intermediate file
// lives in the same private directory, is mode-restricted, and is removed on
// any failure before the atomic rename.
func replaceOwnedFile(path string, data []byte, mode os.FileMode) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".weft-credential-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err := f.Chmod(mode); err != nil {
		f.Close()
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return fmt.Errorf("replace %s: %w", displayPath(path), err)
	}
	return nil
}
