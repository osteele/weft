package main

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/db"
)

func TestMain(m *testing.M) {
	root := os.Getenv("WEFT_AGENT_TEST_ROOT")
	ownsRoot := root == ""
	if ownsRoot {
		var err error
		root, err = os.MkdirTemp("", "weft-agent-tests-")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	canonical, err := filepath.EvalSymlinks(root)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		if ownsRoot {
			_ = os.RemoveAll(root)
		}
		os.Exit(1)
	}
	if err := os.Setenv("WEFT_AGENT_TEST_ROOT", canonical); err != nil {
		fmt.Fprintln(os.Stderr, err)
		if ownsRoot {
			_ = os.RemoveAll(root)
		}
		os.Exit(1)
	}
	for key, dir := range map[string]string{
		"HOME":            "home",
		"TMPDIR":          "tmp",
		"XDG_CACHE_HOME":  "cache",
		"XDG_CONFIG_HOME": "config",
		"XDG_DATA_HOME":   "data",
		"XDG_STATE_HOME":  "state",
	} {
		path := filepath.Join(canonical, dir)
		if err := os.MkdirAll(path, 0o700); err != nil {
			fmt.Fprintln(os.Stderr, err)
			if ownsRoot {
				_ = os.RemoveAll(root)
			}
			os.Exit(1)
		}
		if err := os.Setenv(key, path); err != nil {
			fmt.Fprintln(os.Stderr, err)
			if ownsRoot {
				_ = os.RemoveAll(root)
			}
			os.Exit(1)
		}
	}
	// Database paths are captured during package initialization, before HOME
	// changes. Keep accidental database access private as well as publication.
	db.SetDBPath(filepath.Join(canonical, "state", "jobs.db"))
	db.SetBugDBPath(filepath.Join(canonical, "state", "bugs.db"))
	code := m.Run()
	if ownsRoot {
		if err := os.RemoveAll(root); err != nil {
			fmt.Fprintln(os.Stderr, err)
			code = 1
		}
	}
	os.Exit(code)
}
