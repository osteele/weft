package vastai

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestMain(m *testing.M) {
	root, err := os.MkdirTemp("", "weft-vastai-tests-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	// Select the file backend before changing HOME; no provider fixture may
	// access the platform keychain or a developer's saved CLI credentials.
	for _, setting := range [][2]string{
		{"WEFT_SECRET_BACKEND", "file"},
		{"WEFT_SECRET_STORE", filepath.Join(root, "secrets.json")},
		{"XDG_CONFIG_HOME", filepath.Join(root, "config")},
		{"HOME", root},
	} {
		if err := os.Setenv(setting[0], setting[1]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			_ = os.RemoveAll(root)
			os.Exit(1)
		}
	}
	if err := os.Unsetenv("VAST_API_KEY"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		_ = os.RemoveAll(root)
		os.Exit(1)
	}
	code := m.Run()
	if err := os.RemoveAll(root); err != nil {
		fmt.Fprintln(os.Stderr, err)
		code = 1
	}
	os.Exit(code)
}
