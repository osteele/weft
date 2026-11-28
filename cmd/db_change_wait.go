package cmd

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/osteele/weft/internal/app/dbwatch"
)

func openDBChangeSource(label string) *dbwatch.Source {
	source, err := dbwatch.OpenChangeSource()
	if err != nil {
		fmt.Fprintf(os.Stderr, "weft %s: DB watch unavailable: %v\n", label, err)
		return nil
	}
	return source
}

func waitForDBChangeOrTimeout(ctx context.Context, source *dbwatch.Source, maxWait time.Duration, label string) (changed bool, done bool) {
	if source == nil {
		return false, waitForDurationOrDone(ctx, maxWait)
	}
	changed, err := source.Wait(ctx, maxWait)
	if ctx.Err() != nil {
		return false, true
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "weft %s: DB watch error: %v\n", label, err)
		return false, waitForDurationOrDone(ctx, maxWait)
	}
	return changed, false
}

// waitForDBChangeWakeOrTimeout is waitForDBChangeOrTimeout that also ends
// when wake receives — the owning loop's campaign.NeedsObserver reporting a
// completed observation — and reports that as a change. A nil wake behaves
// exactly like waitForDBChangeOrTimeout. The watching goroutine is joined
// before return.
func waitForDBChangeWakeOrTimeout(ctx context.Context, source *dbwatch.Source, wake <-chan struct{}, maxWait time.Duration, label string) (changed bool, done bool) {
	if wake == nil {
		return waitForDBChangeOrTimeout(ctx, source, maxWait, label)
	}
	select {
	case <-wake:
		return true, false
	default:
	}
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := make(chan struct{})
	watched := make(chan bool, 1)
	go func() {
		select {
		case <-wake:
			cancel()
			watched <- true
		case <-stop:
			watched <- false
		}
	}()
	changed, done = waitForDBChangeOrTimeout(waitCtx, source, maxWait, label)
	close(stop)
	if <-watched && ctx.Err() == nil {
		return true, false
	}
	return changed, done
}

func waitForDurationOrDone(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		<-ctx.Done()
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return true
	case <-t.C:
		return false
	}
}
