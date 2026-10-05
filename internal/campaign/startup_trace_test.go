package campaign

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

// startup_trace_test.go pins the attempt-attribution contract: each create
// attempt gets its own trace destination, presigning failure degrades
// without failing the launch, and the pointer names the winning attempt's
// trace object.

type fakeTracePresigner struct {
	mu   sync.Mutex
	err  error
	keys []string
	ttls []time.Duration
}

func (f *fakeTracePresigner) PresignPutURL(_ context.Context, key string, ttl time.Duration) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return "", f.err
	}
	f.keys = append(f.keys, key)
	f.ttls = append(f.ttls, ttl)
	return "https://signed.example/" + key + "?sig=x", nil
}

func TestAllocateStartupTracePerAttemptIdentity(t *testing.T) {
	presigner := &fakeTracePresigner{}
	first := allocateStartupTrace(context.Background(), presigner, 7, cloud.ProviderVastai)
	second := allocateStartupTrace(context.Background(), presigner, 7, cloud.ProviderVastai)
	if first == nil || second == nil {
		t.Fatal("allocation failed")
	}
	if first.traceID == second.traceID || first.key == second.key {
		t.Fatalf("retried create attempts share a trace destination: %q vs %q", first.key, second.key)
	}
	if first.key != r2keys.InstanceStartupTrace(7, first.traceID) {
		t.Fatalf("key %q does not follow the launch/trace-id convention", first.key)
	}
	for _, env := range []map[string]string{first.env, second.env} {
		for _, name := range []string{
			cloud.StartupTraceURLEnvVar, cloud.StartupTraceLaunchIDEnvVar,
			cloud.StartupTraceProviderEnvVar, cloud.StartupTraceIDEnvVar,
		} {
			if env[name] == "" {
				t.Fatalf("env %s missing from %v", name, env)
			}
		}
		if env[cloud.StartupTraceLaunchIDEnvVar] != "7" || env[cloud.StartupTraceProviderEnvVar] != "vastai" {
			t.Fatalf("wrong identity env: %v", env)
		}
		if !strings.Contains(env[cloud.StartupTraceURLEnvVar], env[cloud.StartupTraceIDEnvVar]) {
			t.Fatalf("presigned URL is not for this attempt's key: %v", env)
		}
	}
	// Presigning follows the existing 6-hour diagnostic expiration.
	for _, ttl := range presigner.ttls {
		if ttl != 6*time.Hour {
			t.Fatalf("presign ttl = %v, want 6h", ttl)
		}
	}
	// The keys actually presigned are the per-attempt trace keys.
	if len(presigner.keys) != 2 || presigner.keys[0] != first.key || presigner.keys[1] != second.key {
		t.Fatalf("presigned keys = %v", presigner.keys)
	}
}

func TestAllocateStartupTracePresignFailureDegrades(t *testing.T) {
	if got := allocateStartupTrace(context.Background(), &fakeTracePresigner{err: errors.New("r2 down")}, 7, cloud.ProviderRunpod); got != nil {
		t.Fatalf("presign failure must not fail the launch, got %+v", got)
	}
	if got := allocateStartupTrace(context.Background(), nil, 7, cloud.ProviderRunpod); got != nil {
		t.Fatalf("nil presigner must degrade, got %+v", got)
	}
}

func TestStartupTraceUnavailableRetryCannotInheritPreviousAttempt(t *testing.T) {
	first := allocateStartupTrace(context.Background(), &fakeTracePresigner{}, 9, cloud.ProviderVastai)
	opts := &cloud.CreateOpts{EnvVars: map[string]string{"R2_BUCKET": "test"}}
	first.injectEnv(opts)
	unavailable := allocateStartupTrace(context.Background(), &fakeTracePresigner{err: errors.New("presign unavailable")}, 9, cloud.ProviderRunpod)
	unavailable.injectEnv(opts)
	if opts.EnvVars["R2_BUCKET"] != "test" {
		t.Fatal("trace replacement removed unrelated provider configuration")
	}
	for _, key := range []string{
		cloud.StartupTraceURLEnvVar, cloud.StartupTraceLaunchIDEnvVar,
		cloud.StartupTraceProviderEnvVar, cloud.StartupTraceIDEnvVar,
	} {
		if _, inherited := opts.EnvVars[key]; inherited {
			t.Fatalf("unavailable retry inherited previous attempt's %s", key)
		}
	}
}

func TestPublishStartupTracePointerBestEffort(t *testing.T) {
	// A dead endpoint must not panic or block the launch meaningfully.
	client, err := r2.New(r2.Config{Endpoint: "http://127.0.0.1:1", Bucket: "test", AccessKeyID: "test", SecretAccessKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	target := allocateStartupTrace(context.Background(), &fakeTracePresigner{}, 11, cloud.ProviderVastai)
	start := time.Now()
	publishStartupTracePointer(context.Background(), client, 11, target)
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("pointer publication blocked for %v", elapsed)
	}
}
