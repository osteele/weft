package placement

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
)

// pinnedSourceRentalProviders are the rental providers whose execution
// contract runs weft-agent with the job's pinned manifest staged from R2
// (campaign.planSourceStaging is provider-agnostic). They are the same
// providers rentalPlatform recognizes. Any other provider string is unknown
// support and fails closed.
var pinnedSourceRentalProviders = []string{"vastai", "runpod"}

// sourceClosureViolation rejects targets that cannot execute a job from its
// recorded immutable source closure. It binds only explicit source reuse
// (Constraints.RequiresPinnedSource); ordinary jobs, including freshly
// pinned ones, are unaffected. Support must be positively known:
//   - rentals admit the closure through the agent's manifest staging;
//   - inventory hosts admit it only through the native queue runner, which
//     receives the manifest and runs it in a per-job runtime root;
//   - Slurm submits from the shared live working tree, so it cannot;
//   - an unknown backend is refused rather than assumed native.
func sourceClosureViolation(c Constraints, t TargetSpec) (string, bool) {
	if !c.RequiresPinnedSource {
		return "", false
	}
	const prefix = "job reuses a recorded source closure; "
	if provider := strings.ToLower(strings.TrimSpace(t.Provider)); provider != "" {
		if slices.Contains(pinnedSourceRentalProviders, provider) {
			return "", false
		}
		return prefix + fmt.Sprintf("rental provider %s is not known to admit immutable source manifests", t.Provider), true
	}
	switch backend := strings.ToLower(strings.TrimSpace(t.ExecutionBackend)); backend {
	case db.BackendQueueRunner:
		return "", false
	case db.BackendSlurm:
		return prefix + "slurm executes from the shared live working tree and cannot admit an immutable source manifest", true
	case "":
		return prefix + "target execution backend is unknown (configure backend = \"queue-runner\" for the host, or let its queue runner publish state)", true
	default:
		return prefix + fmt.Sprintf("execution backend %s is not known to admit immutable source manifests", backend), true
	}
}

// withInventoryExecutionBackend normalizes the inventory execution-backend
// fact onto an inventory target when the constraint needs it. Ordinary
// constraints skip the lookup entirely, so they pay nothing and behave as
// before.
func withInventoryExecutionBackend(ctx context.Context, t TargetSpec, c Constraints, database *sql.DB, cfg *config.Config) TargetSpec {
	if c.RequiresPinnedSource && t.ExecutionBackend == "" && strings.TrimSpace(t.Provider) == "" {
		t.ExecutionBackend = inventoryExecutionBackend(ctx, database, cfg, t.Name)
	}
	return t
}

// inventoryExecutionBackend returns positively evidenced backend support
// for an inventory host, or "" when unknown. It follows the precedence of
// ops.ResolveBackend: an explicit config backend is authoritative. Without
// one, dispatch probes the host and selects the queue runner whenever
// weft-agent is installed, so a runner state snapshot weft has already
// recorded (host_agent_state.running_observed_at) is positive evidence of
// that selection. The dispatch-time admission guard re-resolves the
// destination backend, so a stale observation cannot reach Slurm.
//
// An unreadable config fails closed: it might name Slurm.
func inventoryExecutionBackend(ctx context.Context, database *sql.DB, cfg *config.Config, host string) string {
	if cfg == nil {
		loaded, err := config.Load()
		if err != nil {
			return ""
		}
		cfg = loaded
	}
	switch backend := cfg.HostBackend(host); backend {
	case db.BackendQueueRunner, db.BackendSlurm, db.BackendVastai:
		return backend
	}
	if database != nil {
		if state, err := db.GetHostAgentState(ctx, database, host); err == nil && state != nil && state.RunningObservedAt > 0 {
			return db.BackendQueueRunner
		}
	}
	return ""
}
