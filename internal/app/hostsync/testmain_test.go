package hostsync

import (
	"fmt"
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	stateHome, err := os.MkdirTemp("", "weft-hostsync-test-state-")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create test state home: %v\n", err)
		os.Exit(1)
	}
	if err := os.Setenv("XDG_STATE_HOME", stateHome); err != nil {
		_ = os.RemoveAll(stateHome)
		fmt.Fprintf(os.Stderr, "set test state home: %v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	if err := os.RemoveAll(stateHome); err != nil && code == 0 {
		fmt.Fprintf(os.Stderr, "remove test state home: %v\n", err)
		code = 1
	}
	os.Exit(code)
}
