package hosttelemetry

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Start appends independent 1 Hz host telemetry for pid/pgid. Sampling and
// persistence errors are reported diagnostically and never fail the job. The
// returned stop function is idempotent and waits for the writer to exit.
func Start(path string, pid, pgid int, runID int64, started time.Time, report func(error)) func() {
	stopCh := make(chan struct{})
	done := make(chan struct{})
	var once sync.Once
	go func() {
		defer close(done)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			diagnose(report, fmt.Errorf("create host telemetry directory: %w", err))
			return
		}
		f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			diagnose(report, fmt.Errorf("open host telemetry file: %w", err))
			return
		}
		defer func() {
			if err := f.Sync(); err != nil {
				diagnose(report, fmt.Errorf("sync host telemetry stream: %w", err))
			}
			if err := f.Close(); err != nil {
				diagnose(report, fmt.Errorf("close host telemetry file: %w", err))
			}
		}()
		root := "/proc"
		deadline := time.Now()
		timer := time.NewTimer(time.Hour)
		timer.Stop()
		defer timer.Stop()
		for {
			select {
			case <-stopCh:
				return
			default:
			}
			began := time.Now()
			sample := collect(root, pid, pgid, started, began)
			sample.AttemptID = runID
			sample.CollectionDurationS = time.Since(began).Seconds()
			encoded, marshalErr := json.Marshal(sample)
			if marshalErr != nil {
				diagnose(report, fmt.Errorf("marshal host telemetry sample: %w", marshalErr))
			} else {
				encoded = append(encoded, '\n')
				if _, err := f.Write(encoded); err != nil {
					diagnose(report, fmt.Errorf("write host telemetry sample: %w", err))
				}
			}
			deadline = deadline.Add(time.Second)
			now := time.Now()
			if !deadline.After(now) {
				missed := now.Sub(deadline)/time.Second + 1
				deadline = deadline.Add(missed * time.Second)
			}
			timer.Reset(time.Until(deadline))
			select {
			case <-stopCh:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				return
			case <-timer.C:
			}
		}
	}()
	return func() {
		once.Do(func() { close(stopCh) })
		<-done
	}
}

func diagnose(report func(error), err error) {
	if report != nil && err != nil {
		report(err)
	}
}
