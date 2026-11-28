package runner

import (
	"testing"
	"time"
)

func TestProcessDeadlineAlreadyExpired(t *testing.T) {
	for _, remaining := range []time.Duration{0, -time.Second} {
		t.Run(remaining.String(), func(t *testing.T) {
			state := &processDeadlineState{}
			fired := make(chan struct{})
			state.start(remaining, func() { close(fired) })
			select {
			case <-fired:
			case <-time.After(time.Second):
				t.Fatal("launched process escaped an exhausted deadline")
			}
			if !state.finish() {
				t.Fatal("expired deadline was not recorded as a timeout")
			}
		})
	}
}
