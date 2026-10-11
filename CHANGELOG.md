# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- **Opaque client job attributes**: `weft run --attr KEY=VALUE` and
  `weft queue add --attr KEY=VALUE` (repeatable, at most 32; keys
  `^[a-z][a-z0-9_.-]{0,63}$`, values 1–256 bytes of UTF-8 without control
  characters) record structured facts about each job — submitting library,
  review procedure, subject, model — on the job itself, so programs that
  submit weft jobs on someone's behalf no longer smuggle them through
  `project`, `submitter_session`, tags, or free text. The daemon submission
  path accepts the same values. Attributes survive retry, restart, requeue,
  and move; they have no edit path. `weft job list --format json` and
  `weft job inspect --json` expose them, the daemon activity view and
  lifecycle hook events carry them, and `weft job list --attr KEY=VALUE`
  (also on `weft project jobs`) filters on exact matches. Weft stores,
  filters, and displays attributes and never attaches behaviour to any key:
  placement, admission, the runner, remediation, and every scheduler path
  ignore them.

- **`weft job fence --idempotency-key`**: Atomically returns the existing keyed
  job or permanently fences the key against future direct and edge submissions.
  `weft job lookup` reports whether an absent key is fenced. Both commands
  always print JSON and accept `--json`, which changes nothing.

- **`weft job lookup --idempotency-key`**: Finds the job a keyed `weft run`
  submission recorded and prints its run receipt as versioned JSON, so a
  caller whose submission timed out can settle it without resubmitting. A
  lookup that cannot read the ledger fails instead of reporting absence.

- **`submitter_session` in activity job objects**: Daemon `activity`
  snapshots, deltas, and unprocessed-inbox rows carry the opaque agent-session
  ID that submitted each job, omitted when none was recorded.

- **`scoped_jobs` daemon subscription**: A change signal for one agent
  session's jobs in one project root. It emits only when those jobs' rows
  change, from one database watcher shared by every subscriber, with a
  30-second re-check as a backstop. See
  `docs/design/daemon-subscription-api.md`.

- **Execution platform requirements**: `--platform OS/arch` and script
  `platform` metadata constrain CPU-only and GPU jobs across inventory hosts,
  new rentals, and rental reuse. Explicit host pins must satisfy the same
  requirement; retry and edit preserve it.

- **Published directory dependencies**: Rental and R2-pull consumers stage
  ready producer directories as exact child-file transfers, preserving nested
  paths and producer-attempt boundaries.

- **Structured admission rejections**: Online-only JSON receipts include stable
  refusal codes and UTF-8 diagnostics bounded to 1,024 bytes. The v1 receipt
  contract preserves its existing no-job fallback guarantee.

- **Session-scoped read-only TUI**: `weft tui --session <id> --project
  <absolute-path> --read-only` shows only jobs attributed to that exact agent
  session and verified project root while preserving logs and disabling
  reconciliation and interactive mutations.

### Changed

- **Two-axis failure classification**: A failed attempt's label now answers
  two independent questions per `docs/design/failure-classification.md`:
  attribution (whose fault — who pays: the job's retry budget, the runaway
  breaker, or the survival model) and disposition (retry, wait, or stop).
  `db.ClassifyTermination` is the single source of the
  termination-reason table; `IsInfrastructureTermination`,
  `IsRetryableTermination`, `InfrastructureTerminationReasons`, the
  breaker's tallies, and `bidding.ClassifySurvivalTrainingOutcome` derive
  from it. Set changes: `preempted`, `phase_stall`, and
  `account_credit_exhausted` leave the infrastructure set (attribution
  market/unknown/provider-account) and their orphaned attempts now count
  toward the breaker's orphan tallies. The survival model no longer trains
  on offers that sold out before create or on spend-cap stops.

- **Read-only TUI follows the daemon**: `weft tui --read-only` learns of
  changes from the daemon's `scoped_jobs` feed instead of waking on every
  write to the shared database. It starts a missing daemon but never restarts
  one, and shows `live updates unavailable since …` while the feed is down.

- **`host agent-status --json` evidence**: Schema version 2 reports the desired
  agent fingerprint per host target and removes the document-level
  `desired_version`; rows include `desired_error` when target resolution fails.

- **CLI timestamp display**: Human-readable timestamps default to explicitly
  marked UTC for agent readers. `cli_timezone` selects UTC, local time, or an
  IANA timezone; interactive TUI displays stay local. Structured timestamp
  strings in JSON use UTC. TSV timestamp columns use human display formatting;
  `killed_at` changes from RFC3339 to a zone-marked display string.

### Fixed

- **Queue runners no longer serialize jobs behind each other's warmup**: A
  runner refused every new start while any running job was in its two-minute
  warmup, so short jobs ran one at a time even when their reservations left
  most of the host free (studio ran one-core agent jobs singly on 12 cores).
  Warmup now blocks only measured-load admission, which relies on load the
  warming job has not yet produced, and benchmark jobs; a job whose declared
  reservation fits the CPU books starts during warmup.

- **Finished inventory jobs no longer read as "Artifacts: pending" after
  their upload completes**: The laptop re-read an R2-pull host's attempt
  publication report only while the job was still active, so a result that
  finished uploading after the job completed stayed `pending` in `weft info`
  and `weft job inspect` even though it was published and retrievable. Host
  sync now also re-reads the reports of finished jobs whose stored publication
  has not settled (for up to seven days after their last observation) or that
  never stored a report (for a day after they ended), and visits such hosts
  even when they have no active job.

- **The torch preflight finds uv on rentals whose login profile rebuilds
  PATH**: The preflight runs under `bash -lc`, and runpod/base's login profile
  drops `~/.local/bin`, where weft's bootstrap installs uv, so jobs on RunPod
  failed the preflight with `uv: command not found` (exit 127) although uv was
  installed. The preflight now restores the job's own PATH after the profiles
  run, so it finds the same uv and python the job command will.
  The failure was also diagnosed as a CUDA image/wheel mismatch, because that
  rule matched the preflight's own log narration; it now ignores weft's
  narration, and a new `command_not_found` diagnosis names the missing command.

- **Retained artifact retrieval (wb206)**: `artifact get`, `cat`, and `sync`
  retrieve declared results from validated per-attempt host custody after
  isolated source cleanup, including results awaiting R2 publication.
  Unknown custody fails explicitly without falling back to reused source
  directories. Retrieval leaves the queue runner and job execution untouched.

- **Inventory runners no longer stall on their own acknowledgements**: The
  runner's R2 reads used `rclone cat`, which lists the object's parent prefix,
  and inventory-queue acks were never deleted. Once a host's ack prefix grew
  past what rclone could list in 15 seconds, every ack check timed out, the
  checked requests were never removed from the inbox, and each pass re-checked
  them, so runner state was published only every couple of minutes and dispatch
  held jobs as stale. Reads now pass `--no-traverse`, and an ack is deleted
  once its request has been.

- **Legacy notification deliveries no longer pile up**: The
  `[notifications] command` runs only at its job's terminal transition, but a
  failed run, or a transition that never dispatched it, left its delivery
  pending forever; 906 had accumulated over a month. The daemon now closes
  them an hour after the event, as `rejected` with the command's error or as
  `ignored`. It still never runs the command itself.

- **Lifecycle hook deliveries no longer retry forever**: A delivery still
  unresolved 7 days after its event is marked `rejected`, whatever the hook
  answers, with the hook's last answer in the reason. A hook's
  `retry_after_seconds`, still capped at 5 minutes, is now a minimum: repeated
  retries back off to about 2 minutes apart. agent-review had answered `retry` every 2 seconds for
  events from jobs cancelled four weeks earlier.

- **Daemon agent redeploys are recorded**: When the daemon, the monitor, or a
  CLI command redeploys and verifies a host's agent, the verified version is
  recorded, so `weft host agent-status` no longer reports a host as `stale`
  ("deployed binary differs from the desired build") while it runs the
  desired build.

- **Lifecycle hook timeout stretches under load**: A hook command is still
  killed after 10 seconds on an idle machine, but when the 1-minute load
  average exceeds the CPU count the limit grows in proportion, up to 60
  seconds. At load 50–150 on an 8-CPU laptop, agent-review's hook was being
  killed after doing its work and before it could acknowledge, so weft kept
  retrying deliveries the hook had already processed. A claimed delivery's
  lease lasts 90 seconds, longer than any invocation, so another dispatcher
  cannot reclaim an event while its hook is still running.

- **Lifecycle hook dispatch no longer stalls the daemon or sync**: Recording
  a job's terminal transition delivers that job's events only, instead of
  draining every hook's whole backlog inside the sync that noticed the
  completion. The daemon drains the backlog for at most about 30 seconds per
  pass, and its pass log now includes that time in `dur=` and reports
  `hooks=`, `hookdur=`, and `hooks-deferred`. The delivery that has been due
  longest is claimed first, so deliveries a hook keeps asking to retry cannot
  crowd newer events out of that budget. A backlog of timing-out hook calls
  had held daemon passes for a median of six minutes outside their logged
  duration.

- **Stale-data notes report the age of the last full job-status sync**: When
  `weft status`, `weft list`, `weft log`, or a queue command cannot refresh a
  host in time, the note now says how long ago that host's job status was
  last fully synced (`studio: last full sync 3m ago`), and it appears however
  recent that sync was. It previously reported the age of the host's cached
  hardware and metrics data, which only placement probes and interactive
  views refresh, so a host whose job syncs were succeeding could read as many
  minutes stale; and a host refreshed within the last minute could fail with
  no note at all.

- **Lifecycle hook deliveries that never succeed are abandoned**: A delivery
  whose hook keeps failing (nonzero exit, timeout, or no valid
  acknowledgement) is marked `rejected` once it has failed 32 consecutive
  times and its event is more than 24 hours old, with the hook's last error in
  the reason. Failures back off to
  about 17 minutes between attempts instead of 2 minutes. Deliveries for
  long-dead jobs had been retried more than 100,000 times, each holding the
  daemon for up to the 10-second command timeout, which delayed every other
  hook event. A hook that answers `retry` is still retried indefinitely.

- **Daemon request lifetime**: Trailing JSON whitespace does not cancel a
  connected mutation or submission. A real client disconnect still cancels
  the request (wb191, wb192).
- **Explicit-job watch lifetime**: `weft watch JOB...`, including `--plain`,
  waits for terminal job states instead of returning a one-shot summary while
  jobs are queued or running (wb194).

- **Cursor-aware job sections**: Completed and other abbreviated sections
  reveal their jobs through the viewport allocator as selection moves.
  Section headers select their section and show its summary; they do not
  create persistent collapse overrides that hide jobs from navigation.

- **Gated or missing HF models no longer burn rentals**: An HF prewarm
  failure whose log shows an authorization, gated-repo, or not-found error
  from the Hugging Face client (401/403/404, `GatedRepoError`,
  `RepositoryNotFoundError`) is recorded as `input_unavailable` —
  job-attributed, stop. The job is not requeued, the rental is not
  terminated as infrastructure, and the failure no longer counts toward the
  runaway breaker or the survival model. Transport, 5xx, and timeout
  prewarm failures remain infrastructure-side.
- **Missing secret references fail as the job's fault**: A launch whose job
  env references a secret the store does not have ends
  `failed/invalid_request` (job/stop) instead of `infra_failure`, matching
  the needs-resolution path.
- **Idle dashboard CPU**: The loading spinner ticks only while a loading
  state is visible, and the status bar's daemon check runs on a 15-second
  timer instead of on every redraw (it spawned `ps` each frame). An idle
  read-only pane drops from about 5% to under 1% of a core.
- **Anchored ignore patterns in source snapshots**: `.gitignore` and
  `.weftignore` entries containing a slash are anchored to the project root
  instead of being skipped, so `/agent` excludes a top-level build product
  without excluding `cmd/agent/`.
- **Projects opened through a symlinked alias**: A source snapshot of a
  project reached through a symlink (a moved directory's old path) contains
  the project's files rather than the link alone, which left the host with a
  dangling working directory.
- **Queue-runner start failures finish the attempt**: When the job process
  cannot start, the queue runner writes a completion record and removes the
  queue entry, as it does for a setup failure, instead of leaving a queued job
  whose attempt never started. A missing working directory is reported as
  such rather than as a missing `bash`.
- **Agent identity under slow `go list`**: The source-hash agent identity
  budgets `go list -deps` for warm-cache cost, and the fallback to a revision
  identity logs why the hash was unavailable. A missed budget left every
  converge of a source-hash deployment indeterminate — the deployed binary
  correctly untouched, but the verified-deployment record never refreshed.
- **Terminal attempts are never reset in place**: A job that reaches a terminal
  status while a dispatch pass is in flight keeps its recorded outcome; the
  pass abandons its append and records `queue.dispatch.superseded` instead of
  writing `queued` over the finished attempt. Re-asserting an attempt's
  existing terminal status is now idempotent, so a job left in that state by
  an earlier release settles on the next sync instead of failing every
  completion write against the terminal-once index.
- **Stale queue intent on a finished attempt**: A dispatch pass that stamps a
  queue intent on a job which has since finished no longer issues an sbatch or
  queue append for the completed attempt, and no longer records the refusal as
  a dispatch failure feeding backoff and host cordoning. Reconciliation drops
  the stale intent and keeps the attempt's recorded outcome.
- **Attempt-fenced completion sync**: Runner completion snapshots identify the
  exact attempt. Legacy job-only completions cannot terminate a newer retry,
  and a failed row update does not block synchronization of sibling jobs (wb178).
- **Retry target preservation**: `edit --retry` and `edit --status queued`
  retain stored inventory pins or compatible live rentals. Normal restart
  restores a stored pin when the latest attempt is unplaced (wb177).
- **Dispatch diagnosis provenance**: Daemon sync warnings include timestamps;
  log replay is marked as historical. Queued-job diagnosis reports current
  dispatch history and treats missing or unreadable evidence as unknown (wb176).
- **Edge diagnosis command classification**: `diagnose shadow` is classified as
  a mirrored read command; an unavailable edge view gets the standard view
  diagnostic instead of an unclassified-command error (wb175).
- **Agent identity comparison**: An agent version that could not be hashed from
  source is marked as a revision fallback and no longer judges a source-hash
  deployment. A process that cannot compute the hash reports the host as
  `unknown` and leaves its binary in place, instead of redeploying and
  re-execing the runner on every dispatch pass.
- **Runner capability evidence**: A host whose runner state could not be read
  is reported as unknown rather than as a runner lacking the capability. The
  `weft queue update` remedy is reserved for a state that was read and does
  lack it, so an unreadable publication no longer prescribes a redeploy that
  cannot clear the block (wb182).
- **Queue position under an unobserved host**: While an inventory host's runner
  publication is stale, `weft status` reports the queue position and progress
  as unknown instead of naming a job ahead, whose row is equally stale (wb181).
- **Job cost completeness**: `weft cost jobs` computes cost from rental history
  on the same basis as `weft info`, states the selection it applied, names the
  jobs it did not examine, and reports an unattributable shared rental as
  unknown rather than as zero. `--all` and `--limit` select the window (wb179).
- **Pinned-source edits**: A command-only `weft edit` of a job with an
  immutable source pin no longer attempts a mutable source push, which failed
  against scoped task snapshots and blocked the edit. The queue update still
  applies and the recorded pin is untouched (wb180).
- **Re-dispatch held until the runner catches up**: A payload absence observed
  before the runner consumed weft's previous re-dispatch is treated as unknown
  rather than as a lost job, so a dispatch in flight is no longer reset and
  re-appended on every sync pass.
- **Unattributable completions**: A job-only completion is settled when the job
  has exactly one live attempt and the reported finish falls inside it.
  Genuinely ambiguous completions record a visible event that `weft status` and
  `weft diagnose` render, instead of a debug line and an indefinitely running
  row. Each attempt also records when weft first observed a host-reported
  terminal exit, so settlement latency is attributable.

- **Artifact dependency failure isolation**: Confirmed missing or failed
  producer artifacts fail the rental consumer with a dependency diagnosis.
  Pending publication and storage lookup errors defer admission. These
  rejections preserve healthy jobs and do not trip the infrastructure breaker.
- **Daemon identity probes**: Recovery uses the caller's probe timeout and reports
  uncertain daemon identity without suggesting that a start or restart failed.
  Uncertain probes leave the daemon process and its state files untouched.
- **Machine-readable job lists**: Explicit sync writes status summaries to stderr,
  keeping JSON and TSV stdout free of human-readable sync diagnostics.
- **CUDA failure attribution and retry history**: Hardware-fault detection
  requires diagnostic Xid, NVLink, peer-memory, or ECC evidence, so ordinary
  output such as "oxidized" cannot terminate a GPU job. Job info reports the
  cumulative cost of exclusive rental attempts, and `log --attempt` does not
  append progress or diagnosis from the latest attempt.
- **Live phase versus terminal attempt**: Reconciliation no longer destroys a
  healthy rental when a fresh running phase conflicts with a stale terminal
  attempt row. It signals the agent's per-job stop path and lets completion
  sync close the attempt and launch.
- **Writable extracted source trees**: Pinned-source extraction restores
  archived directory and file modes with the owner access bits forced on, and
  applies directory modes only after the subtree exists. A read-only mode in
  the archive no longer blocks nested extraction or the worker's own paths
  inside the project root, such as agent-execution's `.agent-execution/results`.
- **Torch 2.6 placement compatibility**: CUDA wheel variants now cap compatible
  devices at Hopper (`sm_90`), preventing unsupported Blackwell rentals while
  preserving the supported boundary.
- **Queue start ownership**: Start-now reconciliation recognizes an active,
  attempt-fenced Studio queue writer and preserves the open attempt when runner
  evidence is unavailable, preventing false terminal states and duplicate work.
- **Studio producer dependencies**: R2-pull dispatch stages `--needs` payloads
  only from the completed producer's authoritative attempt publication. Missing,
  pending, failed, or mismatched publication evidence blocks dispatch visibly.
- **Recovered review results**: Inventory recovery republishes declared
  `.agent-execution` result files through the attempt-scoped output boundary
  after waiter loss without re-executing the worker command.
- **Declared artifacts after runner restart**: Persist `--produces` declarations
  before execution and recover their manifests and completion-file listings.
  Artifact retrieval includes declared paths outside `output/` and `outputs/`
  when a manifest is missing, while retaining attempt-window checks.
  Fast-path direct cloud retrieval and local SQLite/filesystem artifact caching
  prevent automated retrieval timeouts (e.g. from detached review waiters).
  Scripts can append artifact paths to pre-registered JSON manifests.
- **Bounded cloud completion sync**: Routine sync retries incomplete terminal
  completion metadata for 24 hours after a launch ends. Older rows remain
  eligible for the explicit historical R2 repair sweep without consuming every
  daemon pass.
- **CLI completion with pending hooks**: Commands exit without draining the
  lifecycle-hook backlog. The daemon retains responsibility for durable retries,
  so slow hooks do not delay completed JSON queries.
- **Online-only admission cleanup**: Refused submissions remove attempt-bound
  telemetry before deleting provisional attempts, avoiding foreign-key failures
  while preserving execution evidence and transactional rollback.
- **Job-wait transport failures**: `status --wait` falls back to remote status
  polling when daemon recovery fails, preserving the original wait deadline.
- **Inventory queue admission failures**: R2-pull hosts publish attempt-fenced
  preflight rejections and diagnostics instead of repeatedly redispatching
  rejected source downloads or archives.
- **Terminal publication across runner updates**: Re-exec waits for completion
  handoff and marker callbacks. Startup and duplicate terminal deliveries recover
  missing publication through the durable post-job queue without executing the
  command again. Completion records preserve custom output directories; startup
  R2 recovery shares a 15-second budget and reports unprocessed retained records.
- **Automatic daemon recovery during job waits**: `status --wait` starts a
  confirmed-absent daemon and resumes observation within a bounded recovery
  window. Live processes and ambiguous socket failures remain untouched.
- **Job waits across daemon restarts**: `status --wait` reconnects after a
  subscription EOF while preserving pending jobs and the original wait timeout.
- **Rental preparation outside the Weft checkout**: Installed CLI builds use
  their recorded, prewarmed agent identity when invoked from another project,
  so cloud jobs no longer remain blocked while resolving the agent binary.
- **Queue-runner recovery**: A job with a confirmed-absent status file and
  worker process becomes `unresolved` after 15 minutes. This state releases
  placement capacity without inventing a terminal outcome, and accepts either
  late completion evidence or an explicit restart.
- **R2-pull queue reconciliation**: Runner state includes a complete,
  attempt-fenced payload inventory, allowing missing or stranded queued jobs
  to be safely re-dispatched instead of repeating an unresolvable
  publication-status warning.
- **`queue add` command**: Fixed database error when adding jobs to queue
  (`NOT NULL constraint failed: jobs.start_time`). Queued jobs now correctly
  have NULL start_time until they begin running.
- **Queued jobs in TUI and list**: Queued jobs now appear at the top of the
  job list and display "—" for start time instead of epoch date.

## [0.1.0] - 2024-12-24

### Added

- **Tabbed detail panel**: The job detail panel now has "Details" and "Logs" tabs
  - Press `Tab` to switch between Details and Logs views
  - Press `l` to jump directly to Logs tab
  - Active tab is shown in bold in the header
- **Environment variables display**: Job details now show environment variables
  extracted from `export VAR=value && ` command prefixes
- **Mouse support**: Click on jobs in the list to select them
- **`weft status` command**: Re-enabled as a top-level command (synonym for
  `job status`)

### Changed

- **Cleaner command display**: Commands are now displayed without `export VAR=... && `
  prefixes for cleaner output (environment variables shown separately in details)
- **Consistent truncation**: Job list now uses consistent `…` character for truncation
  instead of mixed `...` styles
- **.gitignore**: Added `.gocache/` to ignore Go build cache

### Fixed

- Job list truncation now only adds ellipsis at the end, not both ends
