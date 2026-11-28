package cmd

import (
	"fmt"
	"io"
	"os"
)

// hostConnectionTracker tracks connection states per host to avoid noisy logs.
type hostConnectionTracker struct {
	down map[string]bool
	out  io.Writer
}

// newHostConnectionTracker announces connection transitions on stdout, where
// interactive wait output is expected.
func newHostConnectionTracker() *hostConnectionTracker {
	return newHostConnectionTrackerTo(os.Stdout)
}

// newHostConnectionTrackerTo announces connection transitions on w, so a
// --wait --json observation can keep its stdout machine-readable while the
// connection notices stay visible on stderr.
func newHostConnectionTrackerTo(w io.Writer) *hostConnectionTracker {
	return &hostConnectionTracker{
		down: make(map[string]bool),
		out:  w,
	}
}

func (t *hostConnectionTracker) MarkDown(host string) {
	if t == nil || host == "" {
		return
	}
	if t.down[host] {
		return
	}
	t.down[host] = true
	fmt.Fprintf(t.out, "Connection to %s is unavailable. Polling will continue...\n", host)
}

func (t *hostConnectionTracker) MarkUp(host string, shouldAnnounce bool) {
	if t == nil || host == "" {
		return
	}
	if !t.down[host] {
		return
	}
	delete(t.down, host)
	if shouldAnnounce {
		fmt.Fprintf(t.out, "Connection to %s restored. Resuming monitoring.\n", host)
	}
}
