package sync

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
)

func CopyPath(src, dst string) error {
	info, err := os.Stat(src)
	if err != nil {
		return err
	}
	if info.IsDir() {
		return copyDir(src, dst)
	}
	return copyFile(src, dst)
}

func copyDir(src, dst string) error {
	return walkSourceRoot(src, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, info.Mode())
		}
		return copyFile(path, target)
	})
}

func copyFile(src, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0755); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return fmt.Errorf("copy %s to %s: %w", src, dst, err)
	}
	return out.Close()
}

// walkSourceRoot walks root like filepath.Walk, except that a root reached
// through a symlink is descended rather than reported as a single link entry.
// A project opened through an alias (a moved directory's old path) would
// otherwise snapshot as a dangling link. Callbacks still receive paths under
// root as given, so relative paths computed against it are unchanged.
func walkSourceRoot(root string, fn filepath.WalkFunc) error {
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil {
		return fmt.Errorf("resolve source root %s: %w", root, err)
	}
	if resolved == root {
		return filepath.Walk(root, fn)
	}
	return filepath.Walk(resolved, func(path string, info os.FileInfo, walkErr error) error {
		rel, err := filepath.Rel(resolved, path)
		if err != nil {
			return err
		}
		return fn(filepath.Join(root, rel), info, walkErr)
	})
}
