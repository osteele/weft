# Cloud Instance Lifecycle Architecture

How rental instances are launched, supervised, reused, and torn down.
Authoritative behavior lives in `specs/campaign-lifecycle.allium`. User-facing
behavior: `docs/guides/instances.md` and
`docs/guides/cloud-instance-debugging.md`.

## States and stickiness

Launch statuses: `planned → launching → running ⇄ paused / grace →
completed | failed | cancelled`. Terminal statuses are **sticky**:
non-terminal writes (`UpdateLaunchStatus` running/default branches,
`SetLaunchGraceStarted`) are guarded with `status NOT IN (terminal)` and
return `ErrLaunchTerminal` when skipped, so a late "running" write from a
launch that the user terminated mid-flight cannot resurrect the row (and
`LaunchInstance` aborts instead of re-failing it). DB triggers enforce that
terminal rows carry `ended_at` and a termination reason.

## Launch

`campaign.LaunchInstance` creates a placeholder DB row and publishes the
manifest and bootstrap script to R2 before calling the provider create API.
Each replacement attempt republishes these prerequisites with its provider
and price. Self-destruct commands resolve provider-injected instance IDs
inside the container, so publication does not require a live rental.
Publication failure marks the launch failed and releases its claimed jobs
without creating a rental.
Cancellation during publication stops before provider creation and preserves
the launch's termination outcome and the jobs' stopped state.

After creation, the launcher records the provider ID and completes readback,
machine, driver and distinct-machine admission checks. It then publishes
`instance/<id>/startup-accepted` containing the exact provider and runtime
instance ID. Bootstrap waits for this acceptance before downloading assets
or starting the agent. A missing or unreadable marker does not authorize
work, and a marker naming another rental is rejected.

This acceptance is a small, explicit post-create dependency on the launcher.
The wait is bounded by the launch's bootstrap timeout, with bounded
individual R2 fetches. Timeout or identity mismatch records a failed
bootstrap stage and attempts self-destruction. Prepublication therefore
removes the missing-script race without bypassing post-create admission.

Every post-create failure path runs the same ritual (`failLaunchInfra`):
destroy the leaked provider instance, mark the launch failed with an infra
reason, and release the claimed jobs. Backstops (`ResetJobsOnTerminalLaunches`,
orphan sweeps, `SweepStalePlannedLaunches`) repair anything that slips through.

OnStart's `onstart-deps-ready` marks completion of system-tool setup. The
next stages configure rclone, fetch bootstrap, and execute it. Fetches retry
up to ten times with five-second gaps; each transfer gets 25 seconds plus
five seconds to kill an unresponsive process. Configuration or exhausted
fetch failures write a terminal OnStart marker and attempt self-destruction
with provider-injected credentials. The reconciler also recognizes those
markers immediately. A historical `onstart-deps-ready` marker alone does
not identify the failed command or prove that local publication was delayed.

Launch gates: dependency readiness, provider credit, price authorization,
cloud-provisionable inputs, and the source-size validation shared with the
reuse path.

## Hedged rentals

When enabled, autopilot may reserve multiple distinct rentals for an explicitly
`hedge-safe` job group. A group is jobful on every rental; readiness and
bootstrap markers do not select a winner. Reconciliation uses successful
command execution evidence and fresh live-process observation, or recorded
successful completion, to adopt an attempt as that job's logical authority.
Each job has its own authority, so different rentals can keep productive
attempts for different jobs. Unknown or stale evidence cannot promote or cull
an attempt.

The controller reserves an absolute speculative deadline and aggregate quoted
cohort budget before provider creation. At expiry it durably stops open,
unadopted attempts, including empty rentals. Previously adopted work and
subsequent authorized reuse use normal command and publication bounds. This
expiry intent does not prove provider teardown; failed provider observations
remain unknown, and provider or OnStart unavailability prevents a hard billing
guarantee.

## Supervision: reconcile + instance check

Two periodic passes compare provider state, R2 phase markers, and the DB:

- **Reconcile** (`internal/campaign/reconcile.go`,
  `internal/cloudreconcile`): ingests phase/heartbeat markers, detects
  provider-dead instances (with hysteresis and "presume alive on API error"
  defaults), pauses/resumes interruptible instances, enters grace only when
  the agent's grace marker says `waiting` (a `running` marker carries a
  stale pre-extension deadline), and handles disk-full and idle timeouts.
- **Instance check** (`instance_check.go`): phase-stall and
  launching-phase timeouts, dud-Vast detection (multi-signal),
  hedge-attempt deadline enforcement, grace-deadline enforcement, and runaway
  breakers. When every job on a launch is terminal but the instance
  lingers, cleanup waits for positive exact-attempt publication evidence:
  the latest authoritative attempt per job on that launch must report its
  required-artifact publication and drain settled before linger cleanup.
  Pending, unknown, or unreadable reports defer the cleanup with a
  diagnostic (agent uploads can continue for many minutes after exit 0);
  a terminally failed report keeps the cleanup bounded and names the
  failure. Provider death, termination intent, spend/time caps, and stall
  watchdogs are independent and still fire.

A provider-destroying action requires both the exact provider instance ID and
its provider client before terminal R2 completion or manifest preparation.
Missing identity or client leaves the launch and its physical attempts open;
reconciliation resumes the normal preparation and teardown path when both are
available. This readiness check does not establish provider death or stop billing.

A provider-wide listing error leaves that provider unknown for the pass without
per-instance `ShowInstance` fan-out. Retained last-good listings are advisory
diagnostics with their observation time, age, and current error; stale entries
and omissions cannot enter authoritative provider-status history or authorize
provider-death actions. Cached entries follow the configured client lifetime.
Other providers and independent R2 signals continue. A successful batch omission
or an unsupported batch API still permits per-ID confirmation.

Provider-status history and the first-running timestamp commit atomically.
Storage contention retries share the observer's cancellation context and a
five-second write limit. An observation enters the in-memory deduplication cache
only after a successful commit; failed writes remain visible and retryable.

Provider death deliberately does **not** fail grace-period instances (a
transient API blip must not kill a recoverable session); grace instances
reach terminal state via expiry or release.

## Grace protocol

After a job failure the instance idles in **grace** (default 5m) while the
agent polls R2 control keys (`grace/<id>/{status,jobs.json,extend,release}`):

- `status` carries `state` (`waiting` / `running` / `completed` — constants
  in `internal/controlplane`) and the deadline.
- **Extension is absolute**: `extend` sets deadline = now + duration (not
  additive), and resubmitted-job runtime does not consume grace (the agent
  shifts the deadline forward by the job's runtime).
- `weft instance submit/extend/release` write these keys; the reuse pass
  uses the same channel to hand new jobs to a live agent.

## Reuse and relaunch

- **Reuse** (`internal/campaign/reuse.go`): running/grace instances accept
  compatible queued jobs. Sources are validated **before** any claim
  (deterministic rejections leave zero attempt rows); the autopilot backs
  off after consecutive submit failures (`reuse.submit_failed` lifecycle
  streak + `retrypolicy.BackoffDelayClamped`) and records per-instance
  rejection detail into the persisted blocked reason.
- **Relaunch** (`relaunch.go`): retryable terminations
  (`IsRetryableTermination`: provider/infra failures, bootstrap timeouts,
  stalls, preemption, provider timeout, upload stall, credit exhaustion)
  re-place orphaned jobs on fresh offers, with an attempt budget,
  attempt-row-derived backoff, runaway breakers, and probe launches.

## Termination

Paths to terminal state: job completion (agent exit report), user
terminate (`weft instance terminate` — direct provider destroy, stamps
`termination_requested_at`, resets jobs), grace expiry, reconcile/check
actions (each with a specific `termination_reason`), and agent-side
self-destruct (upload-stall breaker writes the failure marker first, then
destroys). Job completion alone never authorizes rental teardown: the
terminal-job cleanup action additionally requires each attempt that ran on
the launch to report its required-artifact publication and drain settled
(pending or missing reports defer it; a terminal failure keeps it bounded
and explicit). `weft instance diagnose` reconstructs the timeline; `weft cost
instances` attributes spend.

Native termination publication binds `provider` and `provider_instance_id`
from the bootstrap's `WEFT_ADMISSION_PROVIDER` declaration and the matching
provider-injected runtime namespace: `CONTAINER_ID` for Vast,
`RUNPOD_POD_ID` for RunPod. Bootstrap admission and launch command construction
use the same namespace mapping. The existing campaign manifest `provider`
must agree with the bootstrap declaration. The native process snapshots this
identity before applying manifest environment settings; reserved identity
variables cannot be replaced by that environment. Missing declarations,
unsupported providers, foreign/conflicting namespaces, or conflicting manifest
evidence leave both marker identity fields empty. Neither the Weft launch ID,
the destroy command text, nor a provider `not_found` supplies identity.

Normal self-destruct and failure/supervisor writers bind their initial `open`
(requested) intent before publication and retain it through `destroying`,
attempt errors/retries, and `succeeded` or `failed`. Sidecar restart/re-exec
carries the exact snapshot in `WEFT_TERMINATION_IDENTITY` JSON, including an
explicit unbound snapshot, and checks it against runtime evidence. The stale
self-destruct rescue still runs without publishing a replacement intent;
it must not rewrite a predecessor's decision or claim a new generation.
Destroy-command execution and retry behavior are unchanged; command text is
not logged. A successful command with unbound identity remains insufficient
for audit to call the resource gone. A matching bound success also requires
an appropriately dated provider observation under the unchanged audit rules.

This is forward publication repair, not a historical backfill. An updated
agent under an older bootstrap without the provider declaration stays unbound.
Existing controller custody, generation, and compare-and-swap fences still
apply to native markers; this runtime binding does not replace those fences.

The reconciler and instance watcher share `executeReconcileAction`. Before a
terminal action closes or resets job attempts, it ingests per-job R2 completion
records and, for completed instances, credits the completion manifest. This
preserves successful jobs when instance teardown arrives before routine status
sync. Result verification runs after the terminal transition.

## File map

| Package | Role |
|---|---|
| `internal/campaign` | Launch execution, reconcile, instance check, reuse, relaunch, grace guard, orphan sweep |
| `internal/db/cloud_instances.go` | Launch rows, sticky-terminal writes, grace fields, attempt associations |
| `internal/cloudreconcile` | Two-phase reconcile scheduling and leases |
| `internal/instanceintent` | Termination-intent markers |
| `internal/orchestration/instance_lifecycle.go` | User-initiated terminate |
| `internal/vastai`, `internal/runpod`, `internal/cloudproviders` | Provider clients |
| `cmd/agent` | Instance agent: job loop, grace wait, kill poller, self-destruct |
| `cmd/instance*.go`, `cmd/campaign*.go` | CLI surfaces (launch, watch, diagnose, extend, release) |
