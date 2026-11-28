package artifacts

import (
	"fmt"
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	cacheHome, err := os.MkdirTemp("", "weft-artifacts-test-cache-")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create test cache home: %v\n", err)
		os.Exit(1)
	}
	if err := os.Setenv("XDG_CACHE_HOME", cacheHome); err != nil {
		fmt.Fprintf(os.Stderr, "set test cache home: %v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	if err := os.RemoveAll(cacheHome); err != nil && code == 0 {
		fmt.Fprintf(os.Stderr, "remove test cache home: %v\n", err)
		code = 1
	}
	os.Exit(code)
}
