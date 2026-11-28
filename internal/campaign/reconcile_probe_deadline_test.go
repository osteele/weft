package campaign

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
)

func TestReconcileAgentProbeBoundsAcceptedSSHConnection(t *testing.T) {
	for _, tc := range []struct {
		name             string
		timeout          time.Duration
		cancelAfterStart bool
	}{
		{"caller-cancellation", 30 * time.Second, true},
		{"probe-timeout", 10 * time.Second, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			marker := filepath.Join(dir, "ssh-connected")
			stub := fmt.Sprintf("#!/bin/sh\nprintf connected > %q\nexec /bin/sleep 30\n", marker)
			if err := os.WriteFile(filepath.Join(dir, "ssh"), []byte(stub), 0o755); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("XDG_STATE_HOME", filepath.Join(dir, "state"))
			type result struct {
				alive bool
				err   error
			}
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan result, 1)
			finished := false
			defer func() {
				cancel()
				if !finished {
					select {
					case <-done:
					case <-time.After(35 * time.Second):
						t.Error("SSH fixture did not exit within its bounded child lifetime")
					}
				}
			}()
			go func() {
				alive, err := probeCampaignAgent(ctx, &cloud.Instance{ProviderID: "probe-deadline", SSHHost: "127.0.0.1", SSHPort: 22}, tc.timeout)
				done <- result{alive: alive, err: err}
			}()
			// Observe the accepted child before checking either bound; startup
			// alone cannot establish that a wedged command was interrupted.
			startup := time.NewTimer(10 * time.Second)
			defer startup.Stop()
			tick := time.NewTicker(10 * time.Millisecond)
			defer tick.Stop()
			for {
				if _, err := os.Stat(marker); err == nil {
					break
				} else if !os.IsNotExist(err) {
					t.Fatal(err)
				}
				select {
				case got := <-done:
					finished = true
					t.Fatalf("probe returned before SSH started: alive=%t, error=%v", got.alive, got.err)
				case <-startup.C:
					t.Fatal("SSH fixture did not start within its startup bound")
				case <-tick.C:
				}
			}
			responseBound := 5 * time.Second
			if tc.cancelAfterStart {
				cancel()
			} else {
				responseBound += tc.timeout
			}
			select {
			case got := <-done:
				finished = true
				if got.alive || got.err == nil {
					t.Fatalf("wedged SSH observation = %t, %v; want unknown error", got.alive, got.err)
				}
			case <-time.After(responseBound):
				if tc.cancelAfterStart {
					t.Error("accepted SSH connection escaped caller cancellation")
				} else {
					t.Error("accepted SSH connection escaped its probe timeout")
				}
			}
		})
	}
}
