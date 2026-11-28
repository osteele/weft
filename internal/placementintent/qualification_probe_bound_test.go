package placementintent

import (
	"context"
	"strconv"
	"testing"
	"time"
)

const (
	// sdkMinimumTimeout is the smallest --timeout the SDK accepts.
	sdkMinimumTimeout = 18 * time.Second
	// sdkFixedOverhead is what the SDK spends outside its remote checks; the
	// rest of --timeout is divided among three of them.
	sdkFixedOverhead = 15 * time.Second
	// realCheckFloor is the least a real remote check needs: measured probes
	// take 10 to 25 s under load.
	realCheckFloor = 10 * time.Second
)

// The SDK divides its --timeout among its remote checks. The bound Weft passes
// must leave each check real time (or every probe returns unknown and no move
// ever qualifies), must respect the SDK minimum, and must expire inside the SDK
// before Weft's own context cancels the probe.
func TestSDKProbeBoundFitsRealChecksAndFiresBeforeTheContext(t *testing.T) {
	intent := originalIntent(t)
	now := time.Unix(1800000000, 0)
	inner := qualificationTransport(t, intent, now, nil)

	var sdkCalls int
	var timeout, contextBudget time.Duration
	recording := func(ctx context.Context, name string, args []string, stdin []byte) ([]byte, error) {
		if name == "agent-execution" {
			sdkCalls++
			for i, arg := range args {
				if arg != "--timeout" || i+1 >= len(args) {
					continue
				}
				seconds, err := strconv.Atoi(args[i+1])
				if err != nil {
					t.Fatalf("SDK --timeout %q is not whole seconds: %v", args[i+1], err)
				}
				timeout = time.Duration(seconds) * time.Second
			}
			deadline, ok := ctx.Deadline()
			if !ok {
				t.Fatal("SDK probe ran without a context deadline")
			}
			contextBudget = time.Until(deadline)
		}
		return inner(ctx, name, args, stdin)
	}

	if _, err := qualify(context.Background(), intent, "wj123", "worker --task original", "host-beta", func() time.Time { return now }, recording); err != nil {
		t.Fatal(err)
	}
	if sdkCalls != 1 {
		t.Fatalf("SDK probe ran %d times, want exactly once", sdkCalls)
	}
	if timeout < sdkMinimumTimeout {
		t.Fatalf("SDK --timeout %s is below the SDK minimum %s", timeout, sdkMinimumTimeout)
	}
	if perCheck := (timeout - sdkFixedOverhead) / 3; perCheck < realCheckFloor {
		t.Fatalf("SDK --timeout %s leaves each remote check %s, below the %s a real check needs", timeout, perCheck, realCheckFloor)
	}
	if contextBudget <= timeout {
		t.Fatalf("probe context budget %s does not outlast the SDK deadline %s, so a slow probe would be cancelled instead of returning a typed unknown", contextBudget, timeout)
	}
}
