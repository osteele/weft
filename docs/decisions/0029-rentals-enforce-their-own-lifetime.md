---
status: accepted
date: 2026-10-02
---

# 0029. Rentals enforce their own lifetime

## Context and Problem Statement

A rental bills from create until a provider destroy. Every watchdog that can
end one runs in the reconciler, and the reconciler runs only inside a weft
process on the laptop: the daemon, a TUI, or a CLI command that syncs. When the
laptop sleeps or the daemon is down, nothing bounds a rental whose agent has
crashed, wedged before launching its command, or never became ready. The
instance already holds a credential that can destroy it — vast.ai injects an
instance-scoped key, RunPod a pod-scoped one — and it writes a termination
intent to R2 before destroying itself. Over the 60 days to 2026-10-02, 921 of
921 such intents reached `succeeded`. Destroying is reliable; what is missing
is something on the instance that decides to.

## Decision Outcome

Each rental carries its own supervisor. The OnStart and bootstrap shells
destroy the instance if the agent never becomes ready; the heartbeat sidecar,
a separate process from the agent, applies the no-progress rules to the
agent's reported phase and destroys the instance when one fires. The agent
restarts a sidecar that exits, so neither process is the other's single point
of failure. The supervisor uses the same evidence rules and thresholds as the
reconciler, delivered in the manifest at launch, and writes the same
termination intent the reconciler reads.

The reconciler remains, and still adjudicates everything that needs evidence
from outside the instance: provider status, a stale heartbeat, cross-launch
placement.

### Consequences

- A kill decided on the instance cannot be vetoed from the laptop. Its rules
  must act only on positive evidence from the instance's own state and must
  tolerate a paused container, whose wall clock jumps on resume.
- Thresholds exist in two places, the reconciler and the manifest; a change to
  one that is not carried to the other makes the two adjudicators disagree.
- An instance that cannot run any process at all (kernel hang, container
  frozen with the clock stopped) is still bounded only from outside.
- The self-destruct command, and with it a provider credential, is present in
  more scripts on the instance.

## Considered Options

### A last-resort executor polling R2 from another host

Studio or another always-on node would poll R2 for termination intents and
destroy instances whose self-destruct had not completed. Rejected: it would
act only where the instance can write to R2 but cannot reach the provider
API, and no such case is on record. It does nothing for an instance that has
stopped making decisions, which is the case that actually leaks money.

### Keep supervision in the reconciler and make it run more often

Rejected: availability of the laptop, not frequency, is the limit.

## More Information

- **Builds on**: [0002](0002-retire-the-coordinator-daemon.md) — durability
  across laptop disconnection belongs to the remote agents.
- **References**: `specs/campaign-lifecycle.allium` § RentalSelfSupervision;
  issues wb186, wb187.
