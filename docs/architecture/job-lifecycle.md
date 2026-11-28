# Job Lifecycle Architecture

How job status is modeled, transitioned, and reconciled across the local
SQLite DB, remote queue runners, and cloud agents. Authoritative behavior
lives in `specs/job-lifecycle.allium` (states, transitions, user actions)
and `specs/status-sync.allium` (remote→local reconciliation).

## The transition graph is pinned

Stored statuses: `draft, queued, starting, running, paused, unresolved,
completed, failed, dead, killed, canceled`. The spec's transition graph and the Go
table (`internal/status/status.go`) are kept identical edge-for-edge by
`internal/status/spec_transitions_test.go` — change one and the test forces
you to change the other. `ValidateTransition` enforces the graph; edges
marked `Authoritative` require an authoritative source (R2 completion).
`orphaned` is a **derived display status** (the `job_status` view reports it
when an attempt closed terminally because its backing launch died), never
stored and not in the graph.

The DB is the source of truth: display and query layers must not
reinterpret stored status with heuristics. The one sanctioned derivation is
`EffectiveStatus()` (an unplaced attempt cannot truly be running) and the
R2 phase refining the *active* job's status only.

## Three-way merge for user actions

Cancel and kill record distinct `requested_status` values through
`internal/ops/kill.go` `StopJob`. The effective job status reflects that user
intent. A started attempt retains its observed start, physical status, exit
and end until execution evidence arrives; sending a signal or writing an R2
kill marker cannot supply those facts.

The shared stop path delivers the request through the recorded PID, tmux
session or rental kill marker. An unreachable host or missing launch identity
leaves delivery unconfirmed and the request available for another sync. A
positively undispatched local attempt can close without a remote receipt.

An exact-run completion fills the same attempt's physical facts and preserves
the user's canceled or killed job status. A completion can correct an
unknown exit and a request-time or teardown closure, but cannot overwrite a
known exit or another attempt. Teardown alone does not prove process exit.

## Setup follows runtime environment ownership

The runner prepares only an environment the job command can import. A direct
`uv run script.py` whose target has PEP 723 metadata executes in uv's script
environment, so the runner skips an otherwise detected project `uv sync`.
Inference is conservative: compound or ambiguous commands retain project setup
unless `[tool.weft] isolated = true` explicitly suppresses it. The recognition
rules live in `specs/job-lifecycle.allium`; decision 0023 fixes the ownership
boundary they implement.

## Queue-runner input preparation

The queue runner's scheduler tick never waits for a slow start. Command
consumption, supervision of running attempts, telemetry, admission and the
published runner state keep advancing while an accepted attempt prepares its
inputs or runs its environment setup.

- **Preparation.** An attempt that transfers inputs (a pinned source closure,
  an R2-isolated tarball, artifact needs or payloads), or whose workdir
  publication custody must be awaited, is prepared on a worker. It stays in
  the runner's `pending` list with a visible gate reason, and the runner
  state's `preparing` map records its exact job, run, token, phase
  (`custody`, `staging`, `ready`) and workdir. Preparation reserves no CPU,
  RAM, GPU or agent slot, so an unrelated eligible job can start meanwhile.
  At most two byte-transferring preparations run at once (counting staged
  attempts waiting for capacity and cancelled ones still draining), plus at
  most two custody-only waits. Two attempts never stage into the same
  directory concurrently, and no transfer starts while an exclusive or
  benchmark job runs. Staging time counts toward the job's wall-time budget;
  time queued for capacity with inputs already staged does not.
- **Admission.** A staged attempt is admitted in queue order with every
  existing gate re-evaluated (exclusive and benchmark isolation, CPU books,
  host load, RAM, GPU devices). If prior publication was handed off in the
  same workdir after its custody wait, the attempt waits for custody again.
  The reservation, the removal from `pending` and the removal of the
  preparation record happen in one state update. The start clock
  (`start_time`, `started_at`) is stamped at that reservation, after staging
  and before setup, as before.
- **Launch.** Environment setup (direnv, `uv sync` and other setup commands)
  and process start run on a launch goroutine after the reservation is
  published. Supervision skips a reservation still in launch; every setup
  failure closes the attempt with its real reason and releases the slot.
  One launch owns each expanded, lexically cleaned run directory through
  setup and process start. Another attempt for that directory stays pending;
  launches in unrelated directories remain independent.
- **Ownership and cancellation.** Preparation hooks receive a context that is
  cancelled when the attempt is cancelled or replaced by a new run, or when
  the runner stops or re-execs. A cancel or replacement command removes the
  preparation record, and the runner discards whatever the old worker later
  returns: it neither rejects nor starts that run, writes no artifact
  satisfied markers, and releases the per-job runtime tree under the
  generation fence. The job's successor cannot begin preparing until the old
  worker has returned. A queued update is refused while the attempt is
  preparing; a duplicate dispatch of the same run keeps the preparation.
- **Failures.** A failed preparation keeps its real reason: a preflight
  rejection (`pinned_source_fetch_failed`, `artifact_stage_failed`, …), a
  retryable requeue, or a custody refusal that stays the visible gate reason.
  No user command runs and no execution outcome is recorded.
- **Restart and shutdown.** A `restart` command interrupts preparations and
  re-execs only when no staging worker, launch or terminal handoff is in
  flight; supervision continues meanwhile. A signal stop cancels
  preparations, joins every worker that may be writing (a worker still in a
  custody wait has written nothing) and every launch, and persists the
  attempts as pending without preparation records. A record left by a
  crashed runner is cleared at startup and the attempt is prepared again; it
  is never rejected or treated as executed. After a crash the per-job runtime
  generation fence, not the runner, keeps a successor's preparation from
  interleaving with leftover source trees.

## Authoritative R2 completions

The agent's per-attempt `.complete` marker carries process exit, captured
semantic outcome, run identity, execution times, and kill reason in one object:
`{"schema_version":"weft.job-attempt-completion/v1","exit_code":0,"run_id":42,"start_time":1700000000,"end_time":1700000010,"kill_reason":"","worker_result":null}`.
`worker_result` is required and is null when no supported worker result was
declared. A declared result embeds the runner's validated semantic summary.
Full diagnostics remain in `<job>.completion.json` and upload independently.
Consumers reject a nonzero `run_id` that contradicts the selected attempt.
Upgrade controllers before agents: prior controllers accept only integer
completion markers; the current controller accepts both formats.
Marker times take precedence over diagnostics. Inventory sync can recover
missing times from an exact-run completion record without making terminal
classification depend on that download. Unknown times preserve existing values.
Cloud writers leave an unknown end NULL. Inventory retains the database's
terminal closure clock and clears `last_synced_status` until exact end timing
arrives; an explicit inventory resync retries that selected terminal attempt.
Ingestion (`internal/syncorch/cloud_results.go`,
`internal/campaign/job_completion.go` → `db.RecordCloudJobCompletion`):

- `exit 0` → `completed`, overriding any guessed terminal state
  (`* → completed` authoritative edges), unless a declared supported worker
  envelope says the worker result failed.
- `exit != 0` → `failed`, overriding orphan recovery's `dead`/`killed`
  guesses (`dead/killed → failed` authoritative edges) — but **never**
  overriding `completed` (a stale failed marker must not clobber a later
  authoritative success).
- Declared worker semantic failures (`harness_failed`, `preflight_failed`,
  `evidence_failed`, or invalid declared evidence) → `failed` while leaving
  `exit_code` unchanged. Weft recognizes only the supported
  `agent-execution-worker execute` and `agent-review-worker execute`
  result-envelope contracts. Agent-execution protocol 2 uses
  `.agent-execution/results/<model-call-id>.json`; protocol 1 and agent-review
  support their declared `--evidence-out` paths. Ordinary `result.json` files
  or lookalike artifacts are ignored.
- The runner validates the envelope in the attempt's runtime directory and
  captures its semantic summary before publishing the atomic marker.
  Marker-only ingestion preserves that outcome even if diagnostic downloads
  fail or outputs have not uploaded.
- Legacy bare-integer markers remain readable. They supply no semantic evidence
  and cannot erase a semantic failure already recorded for the same attempt.
- Success-only dependencies reject semantic failures even with process exit
  zero; `:any` and allow-failure dependencies accept either terminal outcome.
  Local runners fence semantic capture with an attempt token shared by `.meta`
  and `.completion.json`; a fresh `.status` alone cannot release a dependency.
  R2 readers classify the pinned attempt from its marker without fetching a
  second object. An unreadable marker leaves the dependency blocked.
  Legacy status-only records retain process-exit semantics.
- **User-kill carve-out**: a completion whose `kill_reason` is `user_kill`
  was produced by weft's own kill signal; it confirms the user's stop, so
  the attempt keeps its `killed`/`canceled` status and only backfills exit
  metadata.

A completion whose end precedes the attempt's recorded start is refused
without changing terminal facts or inferred host and rental attribution.
Chronology is checked again at each database write. An exact-run marker with
this conflict remains unprocessed so that a corrected receipt can be retried;
other markers in the same sync pass still make progress.

Permanently rejected completions (transition-validation errors) get their
`.processed` marker written so they are not re-downloaded and re-rejected
every sync pass; transient errors stay unprocessed for retry. Marker-only
ingestion (results JSON not yet uploaded) leaves the row backfill-eligible
(`NeedsCloudCompletionBackfill`) so a later sync can fill authoritative
times and diagnostics. Upload/publication failures are tracked separately from
worker semantic failure.

SSH `batch-status` carries the same captured outcome in its `COMPLETED` report
while retaining factual exit, including failed/0. Fields 15 and 16 carry the
`completion-v1` tag and base64-encoded compact completion record. The record
includes the worker summary, run ID, times, and capture token. A token-bearing
attempt reports `CAPTURE_PENDING` until its matching completion is available;
neither batch sync nor the SSH fallback records terminal success from the
process status alone. Stale run IDs and mismatched tokens are rejected.

## Per-job authority for hedged attempts

A hedged job's logical attempt is the one selected by its durable per-job
authority, not the attempt with the greatest physical number. Adoption
requires a successfully started command plus fresh live-process evidence, or
a recorded successful command completion. Readiness and setup markers do not
establish authority. Stale or unavailable observations remain unknown.

Several rentals may remain productive when each owns authority for a different
job. Each job's outputs, logs, manifests, and local artifact cache remain
scoped to its physical attempt. Logical reads resolve only the authority's
attempt and never substitute a sibling or legacy run; explicit attempt queries
remain available for forensics. A successful command may be adopted before
its asynchronous output publication is ready, so dependency consumers remain
blocked until the selected producer's publication gate is satisfied.

## Failure detection and recovery

- **Queue runner** (`internal/runner`): layered exit-code capture — bash
  exit-capture trap → Go process waiter → zombie/orphan recovery in
  `refreshRunningJobs`. A matching completion record is authoritative for its
  exact attempt. A recovered status file is terminal evidence only when it
  parses, is fresh for that attempt, and neither its PID nor process group is
  still live. Unreadable, malformed, stale, or mismatched evidence remains
  unknown; log footers are not terminal evidence. Watchdogs (stdout-silence,
  GPU-idle, max-time, fatal-log patterns) kill with grace and record a kill
  reason; a process-exit mutex prevents a late watchdog tick from mislabeling
  a clean exit. Setup failures close out fully (status, failure reason,
  completion record, PID/payload cleanup).
- **Kill reasons** (`<job>.kill_reason` file) discriminate user kills from
  watchdog and shutdown kills and flow into the completion record.
- **Recovered finalization** registers a workdir fence and releases execution
  capacity before stopping upload hooks, admitting publication, or invoking
  completion callbacks. These steps run outside the scheduler tick, so a
  blocked recovered publication cannot prevent unrelated queue admission.
  Graceful stop waits for all handoffs and drains accepted post-job
  publications before exiting.
- **Recovered outputs** use the attempt start and a trustworthy terminal
  cutoff: a fresh status-file mtime first, then the matching completion end
  time. The cutoff is persisted with the publication descriptor and applied
  at file precision. When recovery cannot establish a safe window (including
  synthetic orphan/stopped observations), convention outputs are skipped;
  logs and separately declared required artifacts still publish.
- **Orphan recovery** writes a completion record and releases runner occupancy
  on every recovery path. If reconciliation instead confirms that both the
  status file and worker process are absent but cannot determine the outcome,
  it starts a durable 15-minute observation window. Sustained absence moves
  the open attempt to `unresolved`: no exit code or end time is invented, the
  last positive remote status remains recorded, and placement capacity is
  released. Probe errors do not advance the window. Later process evidence
  restores the same attempt; a later completion record supplies its outcome.

## Requeue and retry

`weft restart` / requeue is legal from any terminal status including
`completed`; it closes the prior attempt and opens a fresh queued one
(attempt numbers are monotonic; `latest_run_id` tracks the active attempt).
An inventory `staging_timeout` before command start is automatically replanned
once: sync closes the failed attempt and opens a fresh unplaced attempt in one
transaction, provided the job still has queued intent and no pending status.
The host that timed out is excluded for that job, not cordoned. After two such
attempts, autopilot leaves a visible blocker instead of requeueing again.
When cancel or kill intent is reconciled against an attempt that already has a
terminal outcome, reconciliation clears the stale pending value and preserves
the attempt outcome; it does not introduce a `failed -> canceled` transition.
Cloud relaunch and reuse retries are bounded by `internal/retrypolicy`
(attempt budget + backoff) — see `docs/architecture/instance-lifecycle.md`.

## File map

| Package | Role |
|---|---|
| `internal/status` | Transition table, validation, spec-pinning test |
| `internal/db` | Jobs/attempts schema, status writes (`StampAttemptStatus`), completion recording, `EffectiveStatus`, `job_status` view |
| `internal/ops` | User actions (stop/cancel/requeue), three-way merge, reconciliation |
| `internal/orchestration` | `KillOrCancelJob` routing (cloud vs on-prem), autopilot |
| `internal/runner` | Queue-runner execution, input preparation (`preparation.go`), watchdogs, orphan/zombie recovery |
| `internal/syncorch`, `internal/campaign/job_completion.go` | R2 completion ingestion (full pass and watch fast-path) |
| `cmd/agent` | Cloud agent job loop, kill poller, exit reporting |
