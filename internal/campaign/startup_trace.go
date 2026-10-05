package campaign

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/edge"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

// startup_trace.go allocates the per-create-attempt startup trace target
// (weft-startup-trace/v1) and publishes the pointer that attributes a
// retained trace to the attempt that actually produced the instance.
//
// Attribution: every provider create attempt gets its own trace ID (a
// launch-scoped nonce in the edge submission-nonce pattern) and its own
// presigned PUT destination, so a failed or retried create attempt can never
// overwrite the current attempt's trace. The pointer object is written only
// after a create succeeds, last-write-wins, so it always names the winning
// attempt's trace.

// startupTracePresigner is the slice of *r2.Client the allocator needs.
type startupTracePresigner interface {
	PresignPutURL(ctx context.Context, key string, ttl time.Duration) (string, error)
}

// startupTraceTarget is one create attempt's trace destination.
type startupTraceTarget struct {
	key     string            // R2 key of this attempt's trace object
	traceID string            // nonce embedded in the key and the trace header
	env     map[string]string // WEFT_TRACE_* variables for the instance
}

// allocateStartupTrace builds the trace target for one provider create
// attempt. Presigning is best-effort: when it is unavailable the launch
// proceeds without a remote startup trace (logged as unavailable, never a
// launch failure), matching the existing OnStart probe/stage behavior.
func allocateStartupTrace(ctx context.Context, presigner startupTracePresigner, launchID int64, provider cloud.Provider) *startupTraceTarget {
	if presigner == nil || launchID <= 0 {
		return nil
	}
	traceID, err := edge.NewNonce(time.Now())
	if err != nil {
		slog.Warn("startup trace unavailable: cannot allocate trace ID; launch continues without remote startup trace",
			"launch_id", launchID, "provider", provider, "error", err)
		return nil
	}
	key := r2keys.InstanceStartupTrace(launchID, traceID)
	presignCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	url, err := presigner.PresignPutURL(presignCtx, key, 6*time.Hour)
	if err != nil {
		slog.Warn("startup trace unavailable: diagnostic presigning failed; launch continues without remote startup trace",
			"launch_id", launchID, "provider", provider, "error", err)
		return nil
	}
	return &startupTraceTarget{
		key:     key,
		traceID: traceID,
		env: map[string]string{
			cloud.StartupTraceURLEnvVar:      url,
			cloud.StartupTraceLaunchIDEnvVar: strconv.FormatInt(launchID, 10),
			cloud.StartupTraceProviderEnvVar: string(provider),
			cloud.StartupTraceIDEnvVar:       traceID,
		},
	}
}

// injectEnv replaces any previous attempt's trace configuration while
// preserving unrelated provider environment variables.
func (t *startupTraceTarget) injectEnv(opts *cloud.CreateOpts) {
	if opts == nil {
		return
	}
	for _, key := range [...]string{
		cloud.StartupTraceURLEnvVar, cloud.StartupTraceLaunchIDEnvVar,
		cloud.StartupTraceProviderEnvVar, cloud.StartupTraceIDEnvVar,
	} {
		delete(opts.EnvVars, key)
	}
	if t == nil {
		return
	}
	if opts.EnvVars == nil {
		opts.EnvVars = map[string]string{}
	}
	for k, v := range t.env {
		opts.EnvVars[k] = v
	}
}

// sshEnv returns the trace configuration for bootstrap paths where the
// laptop supplies the environment directly (RunPod SSH bootstrap), or nil.
func (t *startupTraceTarget) sshEnv() map[string]string {
	if t == nil {
		return nil
	}
	return t.env
}

// publishStartupTracePointer records which trace object belongs to the
// instance that was actually created. Best-effort: a failed write leaves the
// trace unreachable through the pointer but never fails the launch.
func publishStartupTracePointer(ctx context.Context, client *r2.Client, launchID int64, target *startupTraceTarget) {
	if target == nil || client == nil || !client.IsConfigured() {
		return
	}
	pointerCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := client.PutObject(pointerCtx, r2keys.InstanceStartupTracePointer(launchID), strings.NewReader(target.key), "text/plain"); err != nil {
		slog.Warn("failed to publish startup trace pointer; trace may be unreachable from diagnose",
			"launch_id", launchID, "trace_key", target.key, "error", err)
	}
}

// describeStartupTraceAbsence reports, once per launch, why no startup trace
// is expected for a bootstrap path that cannot carry one.
func describeStartupTraceAbsence(launchID int64, provider cloud.Provider, reason string) {
	slog.Info("startup trace not instrumented on this bootstrap path",
		"launch_id", launchID, "provider", provider, "reason", reason)
}
