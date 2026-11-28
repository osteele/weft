package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/osteele/weft/internal/daemonapi"
	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/secrets"
	"github.com/spf13/cobra"
)

var daemonHealthCmd = &cobra.Command{
	Use:   "health",
	Short: "Read cached daemon facts without opening the database or refreshing hosts",
	Args:  cobra.NoArgs,
	RunE:  runDaemonHealth,
}

func init() {
	daemonCmd.AddCommand(daemonHealthCmd)
	daemonHealthCmd.Flags().Bool("json", false, "Emit checked versioned health observations")
}

type daemonHealthIteration struct {
	number    int
	started   time.Time
	completed time.Time
}

type daemonHealthRecorder struct {
	mu         sync.Mutex
	info       daemonapi.DaemonInfo
	source     daemonapi.HealthSource
	generation uint64
	observedAt time.Time
	current    daemonHealthIteration
	last       daemonHealthIteration
	hasCurrent bool
	hasLast    bool
}

func newDaemonHealthRecorder(info daemonapi.DaemonInfo) *daemonHealthRecorder {
	r := &daemonHealthRecorder{info: info}
	r.source = daemonapi.HealthSource{Kind: daemonapi.HealthSourceKind, PID: info.PID}
	if info.Version != "" {
		r.source.Version = &r.info.Version
	}
	if info.Executable != "" {
		r.source.Executable = &r.info.Executable
	}
	if info.StartedAt > 0 {
		r.source.ReportedStartedAt = &r.info.StartedAt
	}
	return r
}

func (r *daemonHealthRecorder) startIteration(number int, now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.current = daemonHealthIteration{number: number, started: now}
	r.hasCurrent = true
	r.observedAt = now
	r.generation++
}

func (r *daemonHealthRecorder) finishIteration(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.current.completed = now
	r.last = r.current
	r.hasLast = true
	r.hasCurrent = false
	r.observedAt = now
	r.generation++
}

func healthDuration(start, end time.Time) (*int64, string) {
	elapsed := end.Sub(start).Nanoseconds()
	if elapsed < 0 {
		return nil, "clock_reversed"
	}
	return &elapsed, ""
}

func healthIterationView(p *daemonHealthIteration, now time.Time, completed bool) *daemonapi.HealthIteration {
	out := &daemonapi.HealthIteration{Number: p.number, StartedAt: p.started}
	end := now
	if completed {
		finished := p.completed
		out.CompletedAt = &finished
		end = finished
	}
	out.DurationNS, out.DurationUnknownReason = healthDuration(p.started, end)
	return out
}

func (r *daemonHealthRecorder) snapshot() daemonapi.HealthSnapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.snapshotLocked(time.Now())
}

func (r *daemonHealthRecorder) snapshotAt(now time.Time) daemonapi.HealthSnapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.snapshotLocked(now)
}

func (r *daemonHealthRecorder) snapshotLocked(now time.Time) daemonapi.HealthSnapshot {
	out := daemonapi.HealthSnapshot{
		Version: daemonapi.HealthVersion, CapturedAt: now, Generation: r.generation, Source: &r.source,
	}
	if r.observedAt.IsZero() {
		out.LoopUnknownReason = "no_loop_observation"
		return out
	}
	loop := &daemonapi.HealthLoop{State: "waiting", ObservedAt: r.observedAt}
	loop.AgeNS, loop.AgeUnknownReason = healthDuration(r.observedAt, now)
	if r.hasCurrent {
		loop.State = "working"
		loop.CurrentIteration = healthIterationView(&r.current, now, false)
	}
	if r.hasLast {
		loop.LastCompletedIteration = healthIterationView(&r.last, now, true)
	}
	out.Loop = loop
	return out
}

func runDaemonHealth(cmd *cobra.Command, _ []string) error {
	asJSON, err := cmd.Flags().GetBool("json")
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(cmd.Context(), 5*time.Second)
	defer cancel()
	snapshot, observationErr := daemonapi.DialHealth(ctx, daemoncontrol.DefaultPaths().SocketFile)
	if observationErr != nil {
		snapshot = daemonapi.HealthSnapshot{
			Version: daemonapi.HealthVersion, CapturedAt: time.Now(),
			UnknownReason: secrets.RedactText(observationErr.Error()), LoopUnknownReason: "daemon_health_unavailable",
		}
	}
	if err := snapshot.Validate(); err != nil {
		return err
	}
	if asJSON {
		encoder := json.NewEncoder(cmd.OutOrStdout())
		encoder.SetIndent("", "  ")
		err = encoder.Encode(snapshot)
	} else {
		err = printDaemonHealth(cmd.OutOrStdout(), snapshot)
	}
	if err != nil {
		return err
	}
	return observationErr
}

func printDaemonHealth(out io.Writer, snapshot daemonapi.HealthSnapshot) error {
	if snapshot.Source == nil {
		_, err := fmt.Fprintf(out, "daemon health: unknown (%s)\n", snapshot.UnknownReason)
		return err
	}
	if _, err := fmt.Fprintf(out, "daemon: responding (pid %d)\n", snapshot.Source.PID); err != nil {
		return err
	}
	if snapshot.Loop == nil {
		_, err := fmt.Fprintf(out, "loop: unknown (%s)\n", snapshot.LoopUnknownReason)
		return err
	}
	if _, err := fmt.Fprintf(out, "loop: %s\n", snapshot.Loop.State); err != nil {
		return err
	}
	if current := snapshot.Loop.CurrentIteration; current != nil {
		if _, err := fmt.Fprintf(out, "current iteration: %d\n", current.Number); err != nil {
			return err
		}
	}
	if last := snapshot.Loop.LastCompletedIteration; last != nil {
		_, err := fmt.Fprintf(out, "last completed iteration: %d at %s\n", last.Number, last.CompletedAt.Format(time.RFC3339Nano))
		return err
	}
	_, err := fmt.Fprintln(out, "last completed iteration: unknown (not observed)")
	return err
}
