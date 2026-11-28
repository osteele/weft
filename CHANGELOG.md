# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added
- **Optional artifacts**: a manifest declaration can be marked optional
  (`path<TAB>optional` appended to `$WEFT_ARTIFACT_MANIFEST`, `"optional": true`
  in a JSON entry, or `weft artifact add --optional`). When an optional
  source is confirmed missing the entry is recorded as `absent` instead of
  failed, so a job that did not write an auxiliary log reports `ready`
  publication and an `ok` upload instead of `partial`. `weft artifact list`
  shows it as "optional, not produced". Permission errors, late
  modification and failed transfers still fail the entry; a `--produces`
  path is always required, and `--needs` on an absent optional artifact
  fails terminally. Ship the CLI before the agents: an older CLI rejects a
  report carrying the new `absent` state. (wb394)
- **Host-pool authority and automatic relocation**: A job submitted with
  `weft run --host-placement-intent <file>` carries an immutable pool of hosts
  it may run on. Automatic re-placement of cordon-held work never widens the
  pool; manual `weft job move` stays inside it, and `weft job move … auto` is
  refused for a pool-bound job. Autopilot relocates queued pool-bound jobs off
  hosts whose cordon the runner has acknowledged, at most two per pass, and
  waits 30 minutes before retrying a refused job. Relocation never stops
  running work and needs queue protocol 7 on the source host.

- **Connectivity cordon**: A host whose runner has gone unobserved for 30
  minutes while another host is observed is cordoned automatically, and the
  cordon lifts after 15 minutes of continuous observation. A manual cordon
  replaces it and is never lifted automatically.

- **Duplicate-run-risk policy**: `[autopilot] duplicate_run_risk = "accept" |
  "avoid"` and `weft run --duplicate-run-risk` (or the `[tool.weft]` key
  `duplicate-run-risk`) choose whether automatic re-placement from a host Weft
  cannot observe may run a possibly dispatched job a second time (`accept`, the
  default) or leave it in place (`avoid`). A job's own value overrides the
  global one, and pool-bound jobs are never re-placed by either cordon.

- **Signed macOS agent**: `[agent_build.codesign]` with an `identity` and an
  optional `identifier` signs the darwin agent on the machine that holds the
  certificate before it is copied to a host, so a stable identity survives
  reinstalls. Unset, nothing changes and no certificate is needed. When set,
  a missing identity, a failed signature, an unreadable configuration, or a
  host-only build fails the deployment with an error naming the setting.

### Fixed
- **Source-of retry of administratively closed rental attempts**: A same-ID
  `--source-of` retry of a failed borrower job no longer rejects an ended
  queued attempt that a target-bound rental claim succeeded with its own
  rental attempt. The exception requires the adjacent successor, matching
  launch IDs and ordered times, and no host, target, session, start, exit or
  publication evidence on the queued record. Every physical attempt still
  needs decisive closure, and any open, host-assigned, started, published,
  pending or ambiguous attempt still refuses.
- **Per-job max-spend renewal (wb388)**: A per-job spend limit no longer
  terminates a shared rental using the instance total, which failed queued jobs.

- **Moved CPU jobs on an unobserved source (wb389)**: A manual move requires an
  observed source runner, so a job cannot restart on its source inventory host
  while a cloud attempt runs.

- **Queued-job diagnosis shows the host cordon (wb390)**: The reason for a
  queued job names a current scheduled host cordon.

- **Cheaper job-list polling (wb391)**: Pollers that filter `weft job list` no
  longer load every job before filtering; a full listing had cost about 2.3 MB of
  JSON and 289 MB of memory per call.

- **Runner exit-watch flake (wb392)**: The darwin queue runner retries the exit
  watch briefly when the system refuses it for a child that is still exiting,
  which had made cancellation tests fail about one run in sixty.

- **File-aware upload watchdog**: R2 uploads count completed object checks and
  transfers as progress. Pace and timeout budgets include per-file request
  overhead, allowing small-file copies and already-uploaded output checks to
  finish while retaining stall detection and the absolute drain limit.

- **Pooled SSH output without a trailing newline**: A remote command whose
  stdout or stderr ended without a newline returned its output with the
  session's internal marker appended and lost its exit status, or waited for
  the full timeout. Output is now returned exactly, with its exit status.

- **Demand-driven activity HTTP refresh (wb386)**: Share snapshot loads with
  Weft Status subscriptions, refresh only while HTTP readers are recent, and
  advance `snapshot_at` even when activity content is unchanged.

- **Admission-time env credential imports (wb240)**: Environment-sourced
  `--hf-token-from` and `--secret` values are imported into shared aliases only
  as part of successful admission; failed admissions restore prior alias values.
  Two env sources with different values for one alias are refused. Imports,
  `weft secret set/remove`, and `weft secret migrate --apply` serialize on one
  lock per secret store.

- **Operational documentation**: Describe macOS LaunchAgent supervision and the
  tmux fallback, runner-lock inheritance, offline inventory publication,
  disposable client-cache eviction, file-aware upload drain limits, and the
  host-wide scope of source-receipt recovery.
  README setup includes the R2 source-store prerequisite and distinguishes
  submission-token recovery from job IDs allocated after source pinning.
  Command examples distinguish draft activation from deletion and quote GPU
  selectors so shell redirection cannot remove memory constraints.
  Lifecycle documentation distinguishes process-group jobs from session-backed
  execution, terminal outcomes from pending intent, and queue-runner source
  pinning from the start-now session wrapper. Artifact dependencies use version
  labels, and provider setup distinguishes Vast.ai CLI requirements from RunPod
  API credentials.

- **R2 Touch ID prompt identity (wb385)**: `weft r2 rm --apply` presents
  Touch ID as `weft`, naming the bucket, object count, and readable size, and
  prints an operator-facing prompt notice before authentication.

- **One-shot project-root repair (wb381)**: Startup repair uses marker-only
  repository lookup for non-terminal jobs, and a filesystem-free path-component
  match for terminal jobs, preserving scoped dashboard attribution.
- **Cordon-safe pinned dispatch (wb384)**: Explicitly pinned jobs remain
  queued while their inventory host is cordoned or its cordon state is
  unknown, and are dispatched after uncordon. Submissions still succeed and
  warn on stderr when a pinned host is cordoned.

### Changed

- **Headroom-aware output caching**: Optional output bodies respect a configurable
  20 GiB free-space reserve. Unknown disk observations retain metadata without
  admitting bodies; explicit destination retrieval remains available. Bounded
  pressure eviction rechecks physical free space between removals.
- **Agent executable-cache collection**: `weft prune` previews or removes obsolete
  `builds-v3` bodies while preserving required targets, retained release
  identities, active readers and builders. Persistent handoff/read locks protect
  consumers; incompatible cache generations and unknown ownership stay intact.

- **Shared executable-release retention**: Removed Weft's release pruning. Run
  `agent-host-sync releases gc --tool weft` after remote installs; `just install`
  runs it automatically after activation.

- **Queue runner boot supervision (wb382)**: macOS queue runners use an account-owned
  per-user LaunchAgent installed and loaded by `weft queue update`, with crash
  restart. Handover and outdated refresh no longer wait for an idle queue:
  preparations are cancelled and kept pending, while active jobs survive in
  their process groups and the successor recovers wrapper status and completes
  publication. Boot-time startup requires a runner-account Aqua login; if no
  GUI domain is available, update records that state and retains tmux. Cached
  probe results appear in `weft host agent-status`; Linux retains its existing
  tmux startup path. An exec-preserved flock safely hands over legacy tmux
  runners without duplicates.

- **Keyed run intake recovery (wb375)**: `weft job lookup` and `weft job fence` add an optional `intake` object to their existing version-1 JSON surfaces, with keyed intake phases, rejected reason codes, and admitted job IDs.

- **User-presence-gated R2 scratch deletion (wb378)**: `weft r2 rm` now
  plans exact object-key deletion with size/ETag snapshots and short expiry,
  then requires macOS LocalAuthentication before applying the verified plan.
- **User-presence-gated R2 deletion (wb378)**: `weft r2 rm` plans only exact
  keys under configured `[r2].deletable_prefixes` (default `scratch/`), records
  the matched prefix with size/ETag snapshots, and requires macOS
  LocalAuthentication before applying the verified plan.

- **Queue-runner host admission (wb380)**: Local queue jobs use `with-limits`
  when available, allowing each host policy to control admission and background
  priority. Configure `[runner].with_limits` to select the binary or set
  `[runner].with_limits_enabled = false` to disable it; missing installations
  leave jobs unwrapped with a runner warning.

- **Artifact declarations on copies and edits (wb364)**: `weft run --from` no
  longer inherits `--produces`; each submission declares its own published
  artifact paths. `weft edit --produces` replaces that list and
  `--clear-produces` removes it before execution starts.

- **Image Torch shortcut integrity (wb370)**: Shortcut reuse is declined when
  workload effects cannot be proven, including nested shell commands; unknown
  or mismatched image/lock Torch versions decline, and system-site venvs are
  removed for all full-sync fallbacks, including explicit `UV_PYTHON`.
- **Image Torch shortcut integrity (wb370)**: Shortcut reuse is limited to a
  strict literal Python/`uv run` allowlist, optionally chained with `&&`;
  unknown or mismatched image/lock Torch versions decline, and system-site
  venvs are removed before full-sync fallbacks.
- **Wall-time semantics**: Wall time bounds environment setup and the user command, but excludes artifact, payload, and HF input staging.
- **Lease-fenced cloud reconciliation**: Provider listings, bids, destroys, and
  rental teardown observations stop starting when a reconciliation pass loses
  its lease. Lease renewal continues until in-flight calls drain, and
  same-process passes do not overlap.

### Fixed

- **Python pre-submit payload entrypoints (wb376)**: Python checks resolve `WEFT_PAYLOAD_DIR` entrypoints to matching captured `--payload` sources; missing explicit or inherited payload names are rejected. Inherited payloads without a declared local source are visibly skipped by local hooks rather than refusing `--from`. The default `ty` hook visibly skips standalone environments it cannot type-check, while `ruff` still checks the source.
- **Physical SQLite compaction**: Telemetry compaction checks checkpoint
  completion before repacking and truncates the WAL afterward. Busy
  checkpoints report an error, including pending physical reclamation when
  repacking has already completed.

- **Queue runner child reaping (wb379)**: After in-place restart, adopt
  persisted job wrappers that remain direct children and wait for them;
  detached helpers also retain waiters until they exit.
- **Artifact producer locality freshness (wb377)**: `weft run --needs` only prefers a producer host with recent host observations and fresh runner state where dispatch requires it; locality-selected jobs defer synchronization to the daemon. Replanning also resets the current dispatch-deferral diagnosis.

- **Deferred terminal preparation**: Reconciliation waits for the provider
  instance ID and client before fetching terminal completion records. Missing
  evidence preserves the active launch and attempts; available evidence resumes
  normal teardown preparation.

- **Queue runner child reaping (wb379)**: After in-place restart, adopt
  persisted job wrappers and wait for every other inherited direct child,
  including helpers already zombied at startup. Detached helpers retain
  waiters until they exit.
- **`weft run --from` payload inheritance**: Derived jobs now inherit payloads by verified reference to the same content-addressed R2 objects. An explicit `--payload` list replaces the inherited set, and missing or unverifiable donor objects refuse admission.
- **`--from` host intent (wb369)**: Auto-placed donors no longer pin copied
  jobs to their previous host. Explicit donor host pins are inherited, and an
  explicit host on the new submission takes precedence.
- **Cloud launch replanning (wb362)**: A confirmed pre-create sell-out excludes
  that offer for the remainder of the current launch pass, while unknown create
  outcomes remain eligible. RunPod catalog availability searches honor the
  minimum CUDA floor used at create time.

- **GPU pin environment edits (wb371)**: Editing environment variables now
  preserves existing GPU selectors, capacity floors and memory reservations
  unless the `CUDA_VISIBLE_DEVICES` pin changes; removing a pin clears only the
  pin.
- **Rental GPU preflight occupancy (wb365)**: A low-free-VRAM rejection with
  known foreign use above the driver allowance on an otherwise adequately sized
  rental GPU is classified as `infra_gpu_occupied`, excluding that machine on
  retry and retiring the rental.
  Capacity shortfalls, unknown telemetry and inventory-host contention remain
  ordinary GPU preflight failures.
- **Rental needs admission visibility and progress**: Waiting consumers now
  carry an in-memory unknown/readiness reason into pass results without a
  consumer-row write, and the observer retains individually verified needs
  across bounded rounds. Job diagnosis and queue explanations show a bounded
  needs-admission check.
- **Cordon-safe placement probes (wb373)**: Placement and overload decisions skip inventory hosts with active or unreadable cordon state before collecting SSH metrics. Job-status synchronization for active jobs on cordoned hosts is unchanged.
- **Install-time agent publication (wb368)**: `just install` asks the installed
  CLI to publish its exact `linux-amd64` agent to R2 before rentals need it.
  Existing versioned objects are skipped, absent R2 configuration is harmless,
  and upload failures warn that rentals will upload lazily without failing the
  install. The upload uses a progress-reporting, load-scaled deadline that also
  bounds cold builder subprocesses and cache-lock waits.

- **Bounded host restart discovery (wb363)**: Successful empty recent-file scans
  now filter all candidates, failed scans remain unknown, terminal attempts are
  not re-harvested, and bounded restart work cannot hold host status freshness
  hostage. Confirmed sealed-absent telemetry is persisted; legacy/unsealed
  absence is retried with persistent capped exponential backoff.
- **Attempt-specific job info (wb374)**: `weft info` machine and cost
  attribution now names the attempt it describes. An inventory execution cannot
  inherit a superseded rental machine; rental cost is listed per attempt, and
  unknown or ambiguous history is not presented as an attributable total. The
  selected shared-rental attempt retains its setup+run estimate; legacy
  job-level rental evidence is explicitly marked unattributed to an attempt,
  and failed attempt-history reads are labeled unknown.

- **Inventory staging-timeout recovery**: An unstarted staging timeout now
  returns a still-queued job to unplaced with a fresh attempt, excludes the
  failed host for that job, and stops after two attempts with a visible
  blocker. Terminal pending intents on already-finished attempts are cleared
  without rewriting their recorded outcome.
- **Inventory need staging estimates**: Placement now counts ready `--needs`
  publication bytes, learns successful R2-to-host staging throughput, and
  excludes hosts whose well-observed transfer time exceeds the staging limit
  with a 10% margin. Unknown size and speed remain unknown; timeout samples
  are stored as censored bounds rather than true bandwidth.

### Added

- **Read-only activity HTTP view**: Setting `[daemon] activity_http_listen`
  to a loopback address (e.g. `"127.0.0.1:7477"`) makes the daemon serve
  `GET /api/activity` (schema `weft.activity.v1`: the status-line counts and
  autopilot state with the snapshot time; `?jobs=1` adds the job list) and
  `GET /api/activity/stream` (SSE). It is off by default and refuses
  non-loopback addresses; publish it to a tailnet with `tailscale serve`.

- **Queue observability in the activity API**: Each job that has not started
  carries `queue_wait`, naming what it waits for: `unplaced`, `target_gated`,
  `awaiting_dispatch`, `awaiting_start` or `external`. `snapshot.hosts` gives each
  targeted inventory host's last full sync time, and
  `autopilot.consecutive_failed_passes` counts autopilot passes failing in a
  row. Status surfaces can show why queued work is not running and how fresh
  that view is. A migration adds the pass count to `autopilot_state`.

- **Pre-submit checks**: `weft run`, `weft queue add`, and `weft sky submit`
  run configured local hooks and refuse command arguments that refer to files
  excluded from the source snapshot. `--no-verify` skips both checks and
  records the bypass on the job.

- **Explicit recovery rotation**: `weft db snapshot --replace-recovery` replaces
  the retained recovery copy with a verified current snapshot without running
  a migration. Pending or unknown ownership blocks replacement; the new copy
  and its ownership are durable before the previous copy is retired.

- **Persistent machine separation (wb315)**: `weft run --distinct-group KEY`
  keeps active and completed peer attempts on different verified,
  provider-qualified machines. Planning, reuse, moves, hedges, retries and
  atomic claims preserve the group; a job's own membership does not exclude
  its machine. Unknown identity or holders never imply an available machine.

- **Script-tag opt-out (wb316)**: `weft run --no-script-tags` suppresses
  newly inferred script scheduling tags, preserving explicit and copied tags.
  Copies retain that inference policy; `--no-script-tags=false` restores
  script-tag merging. Explicit `--tag=` replaces a copied tag set with an
  empty list; combine it with `--no-script-tags` to avoid both tag sources.

- **Cached daemon observations**: `weft daemon health [--json]` reports
  versioned source identity, observation age, and separate current and
  last-completed loop iterations without SQL or remote refreshes.
  Unavailable observations remain explicitly unknown; loop completion is
  not a job, provider, or overall health verdict.

- **Explicit input inference suppression (wb348)**: `weft run --no-auto-inputs`
  skips source/command HF inference while preserving required declarations.
  Refreshes and retries retain the selection; new clones select their own
  inference policy.

- **Scheduled inventory cordons**: Host YAML `cordon_schedule` windows are
  evaluated by autopilot passes, with persisted occurrence state and
  restore-only-if-schedule-owned semantics.

- **Issuer scope on exact-job replies (`weft.issuer.v1`)**: These outputs can
  now include an optional `issuer` object:
  - `weft status --json` and `weft info --json` with job IDs, including
    `status --wait --json`
  - `weft run --json` receipts that name a `job_id`, including the receipts in
    `job lookup` and `job fence`
  - accepted edge job-submission acknowledgements

  The object has these fields:
  - `api_version`
  - `control_plane_host`: the issuing process's `os.Hostname`
  - `state_namespace`: `weft.jobs.path-sha256.v1:` followed by the SHA-256 of
    the canonical path of the SQLite file that is actually open, read through
    `PRAGMA database_list` with symlinks resolved
  - `observed_at`
  - `coverage`: `local_ledger`

  The namespace identifies a ledger path, not a database incarnation. Reading
  it does not write the ledger and needs no sidecar or migration. Hub views
  keep the hub's envelope and `observed_at` unchanged beside `source`. If a
  ledger is in-memory, a scope cannot be resolved, or a mirror or
  acknowledgement is legacy, the field is absent, which means unknown. The
  field is never filled from the reader, the job host, or `selected_host`.
  Existing document versions and acceptance semantics are unchanged.

- **Machine-readable version**: `weft version --json` emits a versioned
  document with the stamped source revision, database schema target and queue
  protocol version. VCS dirty state is reported only when the build recorded it.

### Added

- **Daemon error census**: `weft daemon errors [--json]` groups a bounded
  recent log window by warning site and observed subject without opening SQLite
  or changing daemon state. JSON includes physical byte boundaries, source age,
  observed time bounds, unclassified warnings, and incomplete-read diagnostics.

- **Queue hold history (wb354)**: The queue runner logs each change of a queued
  job's gate as `queue.held` with the full reason, and `queue.admitted` records
  the wait and latest hold reason, so why a job waited remains visible after it
  starts.
- **Bounded daemon warning summaries**: Selected warning sites emit the first
  observation immediately and summarize repeats at growing intervals with
  cumulative counts and latest diagnostic evidence. Site and subject identities,
  retained context, and idle lifetimes are bounded. Cleanup preserves inherited
  context and redaction. Ordinary CLI warnings and unsupported logger contexts
  remain immediate; the error census counts physical emitted lines and
  classifies first observations and their summaries under the same site,
  including host-sync budget warnings.

- **Owned daemon descriptor rotation**: The daemon rotates its existing regular
  stdout/stderr files with periodic 10 MiB size checks and three inode-attested
  archives per sink. Direct descriptor writes, formatted logging, and runtime
  panic output follow the current files. The newest archive generations survive
  daemon lifetimes. Retained observer descriptors are close-on-exec; stdout/stderr
  remain inheritable. A missing archive releases its obsolete regular ownership
  sidecar. Unknown ownership of existing archives preserves files and stops the
  observer after one diagnostic; size limits may be exceeded between checks.
### Fixed

- **Requested status order**: Structured job status preserves the caller's
  job-ID order, including ranges and comma-separated lists. Other commands
  retain their sorted job-ID parsing.

- **Edge runtime flags**: Mirrored reads apply `--allow-stale` and the offline
  view transport after flag parsing. Edge command classification and local
  ledger refusal precede command execution.

- **Edge inbox credential deferral**: The poller defers store credential and
  runtime-configuration failures until a configuration change or bounded retry.
  Recovery rebuilds the runtime. Independent pointers keep progressing, and
  `weft edge doctor` reports deferred reasons and stale pending observations.

- **Bounded host-telemetry retries**: Unknown SSH stream reads defer repeated
  work for the same database, attempt and source identity. Retry begins after
  the failed read returns; changed custody or expiry wakes it. Causes and
  retry age stay visible without inventing absence or blocking GPU telemetry.

- **Offer snapshot freshness (wb327)**: Failed quote refreshes preserve an
  unknown placement observation after the cached snapshot expires. Expired
  prices cannot produce current hourly-cap rejections or launch choices.

- **Failure diagnosis (wb353)**: Passing test names and counters containing
  preemption terms preserve the actual failure diagnosis. Preemption evidence
  matches whole words.

- **Provider outage isolation**: A failed provider-wide listing keeps its
  observation unknown without per-instance lookup fan-out. Last-good facts carry
  their age and current error as advisory diagnostics, while other providers
  continue and stale facts cannot authorize provider-death actions. Failed
  provider-history writes remain visible and retryable.

- **Migration snapshot headroom warning**: Automatic recovery-copy attempts warn
  on low or unknown destination disk headroom. Measurements are advisory and
  preserve recovery ownership, existing copies, and migration behavior.

- **Ownership-safe local agent build cache**: Agent extraction, on-demand
  builds and bundle imports hold a persistent kernel lock through
  publication. Waiters preserve a held lock regardless of PID liveness, age
  or unreadable contents, and leave its file in place on release. Each owner
  stages privately,
  verifies the executable's agent package and target, then renames it into
  place, so readers never see a partial agent. A failed or crashed owner
  cannot publish or remove a successor's lock or agent. The cache moves to
  `weft/builds-v2/` to keep it apart from older clients' PID-file lock in
  `weft/builds/`, which is left untouched. Each version and target therefore
  starts cold once. Bundled binaries usually fill it; otherwise it takes one
  on-demand build. See `docs/development/agent-deployment.md`.

- **Shared Python project scope (wb346)**: CUDA admission accepts repeated
  explicit Python stages with identical locked-project uv interpreter and
  environment prefixes. Scope-changing preparation and differing or isolated
  environments remain rejected; preflight does not execute workload stages.

- **Allocation checkpoints**: Successful benchmark instruments can freeze an
  artifact and hold their exact GPU allocation for an explicit main-phase
  decision. Main admission binds the artifact digest and freshly observed GPU
  UUIDs without renewing the rental lifetime or changing financial controls.
  Instruments launch alone. Checkpoint closure records rejections for undecided
  requests while preserving existing decisions and unknown custody.
  Rejected mains return to draft with their checkpoint binding intact, keeping
  unrelated jobs eligible for ordinary placement. Source-pinned claims retain
  producer checkpoint options and main bindings across attempts. Instance teardown
  and user requeue actions return bound mains to draft. Checkpoint admission guards
  preserve the submitted Python environment during setup and preflight.
  Status requests report the persisted state, including bound mains kept in draft.

- **CLI phase timing**: `--timings` writes versioned nanosecond diagnostics to
  stderr while preserving command output and exit codes.

### Fixed

- **Exact-attempt artifact inspection (wb360)**: `weft artifact list --attempt
  N [--json]` lists every R2 object under that recorded attempt by exact key,
  with size, SHA-256, and publication state. An object is ready only when a
  ready publication of that attempt names its exact key; missing prefixes or
  failed listings remain unknown, and no publication report is synthesized.

- **Never-dispatched rentals settle (wb359)**: A launch left `launching` with
  no provider instance ID is settled as failed, without a destroy call, when
  Weft has positive evidence its create was never sent: it was created after
  the create-attempt journal existed and over an hour ago, has no create
  attempt and no execution evidence, and its provider's complete inventory
  lists no instance labeled for it. Such launches previously could never end:
  every reconcile pass decided to terminate them, found no provider ID to
  destroy, and deferred, while their elapsed-time spend estimate kept rising.
  Any missing or unknown piece of evidence still defers.

- **Manual launches release the placement slot before watching**:
  `weft start instance` and `weft place` hold the placement slot only while
  they launch. The watch that follows, which is on by default in a terminal,
  runs after the slot is released. Before, a launch left watching blocked
  autopilot placement for as long as the watch lasted (48 minutes on one
  canceled job). The interactive launch screen's inline watch still runs
  inside the slot.

- **Disk history counts only rental runs**: A command's historical peak disk
  use is taken only from runs on rental instances. An inventory host's disk
  telemetry measures its whole shared volume, so one Studio run of a CPU spike
  recorded a 1.8 TB "peak" and the next submission of that command asked for
  a 2 TB rental disk.

- **Vast.ai CLI timeouts stretch with load**: The `vastai` CLI's
  per-command budgets (instance listing, offer search, create, SSH attach,
  and the default) are idle-machine budgets scaled by the 1-minute load per
  CPU, up to 6×, read when each command starts. On a saturated controller the
  90-second instance listing timed out every pass, so the reconciler could not
  settle rentals the provider had already removed. An explicit `CLITimeout`
  is used as given. The cloud reconciliation lease is renewed for the whole
  pass, so a long provider call cannot let a second process contact providers
  at the same time; a pass that loses the lease stops.

- **Manual placement waits through lock contention (wb358)**: `weft start
  instance` and other manual placement commands wait for the placement slot
  when claiming it times out on database lock contention from a running
  autopilot pass, as they already did for a busy slot, instead of failing with
  `database is locked`. `--no-wait` still returns at once.

- **Host sync under load**: Choosing which hosts to sync no longer spends the
  daemon's per-pass wait budget. On a loaded controller the host-discovery
  scans alone outlasted the budget, so the pass stopped before syncing any host
  and job statuses on inventory hosts went stale for as long as the load
  lasted. Discovery now has its own bound, and discovered hosts are synced even
  when the pass stops waiting.

- **Autopilot placement under load**: A slow autopilot offer snapshot no
  longer stops placement. Its two-minute preparation bound covers disk
  estimation and candidate grouping, not the queue read before it. A snapshot
  that still fails lets the pass plan with live offers, and inventory
  placement continues. Constraint resolution reuses a project's uv.lock torch
  pin while the file is unchanged, instead of re-scanning the lockfile for
  every job several times per pass.

- **Queue hosts reclaim settled job storage (wb357)**: The queue runner removes
  cached source tarballs (`~/.cache/weft-sources`) unused for a week, and
  hourly retires per-job runtime roots (`~/.cache/weft/jobs/<id>`) whose job
  has run and that the host no longer holds: no running, current, pending, or
  queued attempt names or works inside the root, no hedge retention, no
  unpublished outputs, and no finished attempt the runner still records (so
  publication recovery keeps its tree). The root and its generation must also
  be an hour old. A root with a generation record is removed as the generation
  observed before its holds were checked, so a newer preparation is kept;
  legacy roots without one are re-checked under the job's fence. Any hold or
  unknown state keeps the root.

- **wb356 — staged artifact inputs are not republished as outputs**: inventory
  output discovery and cloud-agent output upload file lists filter staged need
  files by their content identity; changed files and explicit outputs are retained.
  Unknown identities fail toward publication rather than being suppressed.

- **Nonblocking autopilot dependency observation (wb335)**: The
  daemon, `weft autopilot run`, `weft narrate` and the list TUI each own a
  bounded observer that checks a rental consumer's producer publication off
  the pass. The pass plans healthy jobs immediately; a consumer waits until a
  completed observation of its current dependency generation (consumer
  attempt, producer, authoritative attempt and publication sequence) is
  available, then the runner wakes and plans it. Timed-out, canceled or
  superseded observations never count as a confirmed missing artifact; only a
  current confirmed failure fails the consumer with `dependency_failed`.
  Actual launch and reuse verify the exact publication themselves. Readiness
  wakes survive TUI view changes. `--once` runs and manual relaunches check inline.

- **Prompt single-runner completion**: Command exit wakes telemetry sampling
  immediately. Terminal status, completion records and rental retirement do not
  wait for the next sampling interval.

- **Runner-owned torch environment deadline (wb351)**: Only a positively
  observed environment setup context deadline records
  `infra_torch_environment_timeout`; ordinary dependency/interpreter and torch
  import errors remain job-attributed. The native agent closes new-job admission
  before publishing terminal evidence and preserves acknowledged, unstarted jobs
  in its completion manifest. Retirement survives agent re-exec; controller reuse
  rejects the same rental while termination propagates. Bounded recovery,
  physical-machine eligibility, wall-time precedence, user exit 124, and original
  attempt/source identities are unchanged.

- **Snapshot disk headroom**: Snapshots check destination capacity against
  SQLite's WAL-visible logical size plus a reserve before checkpointing or
  allocating the copy. Insufficient or unknown capacity reports the estimate
  without deleting existing recovery copies.

- **Terminal draft intent (wb332)**: Pausing or drafting a decisively finished
  job preserves physical attempts, exit results, timing, and historical stop
  attribution. Unresolved execution or control custody refuses the request
  without writes. `weft retry` and `weft edit --retry` create a fresh attempt
  for held terminal jobs, including inventory jobs, preserving the ended
  attempt's source and outcome. Hub and edge controls share retry admission;
  retrying an edited hold follows queued-job dispatch and reporting.
  Undispatched drafts remain ineligible.

- **Accurate input-staging status**: Preparation phase and queued reason
  change under the same attempt-token lock. Queue status distinguishes input
  staging from a publication-custody wait, without stale workers changing a
  successor's reason.

- **Terminal inventory publication refresh**: Explicit status sync and terminal
  waits read exact-attempt R2 readiness independently of host-telemetry tags.
  Finished execution stays unchanged, and a failed observation preserves the
  recorded producer report. A missing, empty or unreadable report is still
  returned as an error but no longer suppresses the eligible benchmark or
  host-telemetry refresh for the same attempt.

- **Exact HF-file repository identity (wb333)**: Unqualified Hub IDs such as
  `gpt2` support pinned exact-file inputs. Metadata requests and cache lookup
  retain the supplied repository identity, distinct from namespaced aliases.

- **Early-failure artifact custody**: Completion records retain the exact runtime
  working directory when setup, command admission, or process startup fails.
  Attempt-scoped artifact retrieval does not depend on the first telemetry sample.

- **Edge inbox credential deferral**: The poller defers store credential and
  runtime-configuration failures until a configuration change or bounded retry.
  Recovery rebuilds the runtime. Independent pointers keep progressing, and
  `weft edge doctor` reports deferred reasons and stale pending observations.

- **Placement-preserving manual replan (wb349)**: Returning an inventory job
  to the unplaced pool retains its existing tags and constraints rather than
  adding a rental-only restriction. The command requests remote withdrawal;
  its local result is not proof that an earlier remote entry cannot execute.

- **Structured status waits (wb339)**: `status --wait --json` emits the
  existing versioned job document with progress on stderr. Missing jobs,
  failed jobs and timeouts preserve their nonzero exit status.

- **DB-only status waits (wb350)**: Explicit `--no-sync` prevents remote
  refresh and runner/daemon startup throughout a wait, including fallback
  after a socket failure. Local observation retains the original deadline.

- **GPU preflight rejection evidence**: Failed admission distinguishes unknown
  observations, insufficient physical capacity, aggregate reservations, and
  observed free VRAM. Per-device diagnostics include the requested floor and
  available measurements without changing admission thresholds.

- **Queued source correction behind failed dependencies**: Protocol-4 agents
  adopt a source-bound correction on the exact unstarted attempt while holding
  preparation and execution. Deferred readiness preserves producer edges and
  requires authoritative published needs. `source inspect --receiver` exposes
  stored descriptor provenance without claiming execution or remote absence.

- **Cancelable host-observer SQL**: Host discovery and queued dispatch scans
  use their owning sync context. Cancellation interrupts queries and
  connection-pool waits. Incomplete discovery preserves its error and
  confirmed hosts from independent successful scans, without labeling
  unobserved hosts unreachable. Confirmed-empty discovery completes normally.
  Per-host claims and work lifetimes are unchanged.

- **Lifecycle-hook retry floors**: Whole-second retry timestamps round up,
  preserving the requested delay. Acknowledged retries reset the consecutive
  failure budget independently of total delivery history.

- **Activity breaker reads honor subscriber cancellation**: Breaker lookups
  carry the subscriber's context through SQL and cache waits. Canceled or
  failed refreshes preserve the prior cache clock instead of caching an empty
  healthy result. Followers respect their own cancellation and freshness
  window, and recover from an abandoned owner. Trip, resume and event ordering
  semantics are unchanged.

  Agent suites isolate temporary publication snapshots, and replacement staging
  fixtures use distinct process-scoped remote identities so simultaneous test
  processes do not overwrite snapshots or mistake each other's fake SCPs for peers.
- **Isolated macOS test database watches**: SQLite fixtures, including
  command-specific databases and schema templates, use private temporary
  directories. Kqueue watchers avoid opening unrelated temporary files and
  exhausting per-process file descriptors. Submission fixtures also isolate
  daemon startup, preventing retries from detaching copies of the test executable.

- **Recoverable interrupted cache captures**: Optional downloads and fallback
  output synchronization keep partial files inside lease-owned staging
  containers. Explicit cache pruning reclaims abandoned captures while
  preserving live and unrecognized files. Replacement binds lineage before
  publication and verifies prior cached bytes before discarding them.

- **Warm-reuse GPU admission history**: Machine and provider selection uses
  the existing attempt launch index to bound historical reads. Failure
  classifications and historical job membership are preserved.

- **Historical placement-risk reads**: Host and global failure-history queries
  read attempt records without fetching each associated job body. Command and
  GPU scopes retain their required job metadata. Historical membership,
  classification, and probability calculations are preserved.

- **Draft-held rental completion refresh**: Explicit status synchronization
  follows an unobserved terminal rental attempt behind an owner draft hold,
  even when the display assignment is unplaced. Physical completion evidence
  is reconciled without changing the hold, command or attempt identity.

- **Copied environment ownership**: `weft run --from` inherits the source
  job's setup policy unless `--setup` explicitly overrides it. Draft jobs
  retain their declared policy. `weft job inspect` and `weft job diff` expose
  `setup_policy`, so job-owned environments can be verified before dispatch.

- **Active-instance reads avoid historical manifest scans**: Nonterminal
  launch selection reads IDs through the existing status index before loading
  full records. The terminal-state predicate and newest-first ordering are
  preserved. This avoids reading every historical launch body on the shared
  daemon pool while the workstation is paging.

- **Verified completion over synthetic orphan clocks**: Exact-attempt results
  can replace an unobserved latest rental orphan closure once execution,
  required artifacts and drain are positively complete. Worker timestamps are
  preserved even when ahead of the controller's clock. Observed exits/starts,
  newer attempts, hedge custody and cancellation remain fenced; owner draft
  holds remain intact and completion does not authorize replay.

- **Terminal handback after acknowledged create absence**:
  `weft instance reconcile-create wiN --finalize-absent --create-attempt ID --apply`
  fails a never-started launching record only after exact canonical ACK and fresh
  absence proof. Transactional custody and execution checks protect concurrent
  changes; original pending jobs return to normal placement with source, inputs,
  caps, missing start clocks and cumulative history intact. This operation
  neither destroys a provider allocation nor launches a replacement.

- **Explicit acknowledgment of an absent create allocation**:
  `weft instance reconcile-create wiN --ack-absent --create-attempt ID --apply`
  obtains a real idempotent destroy acknowledgment and fresh absence proof for
  one exact canonical allocation. Ambiguous custody and execution evidence
  refuse cleanup. The canonical receipt settles provisionally without changing
  launch/job identity, status, clocks, source or scientific caps.

- **Bounded placement and completion recovery (wb313)**: Pinned-source
  backend evidence, load history, cordon reads and completed-instance
  safety-net reads use their owning deadlines. Cordon observations are
  read-only; failed observations do not admit unverified hosts. Unknown
  completion observations preserve the exact active attempt; one failed
  probe leaves independent verified completions usable. Completed-launch
  recovery re-evaluates processed markers against local authority, recovering
  valid results and closing withdrawn orphan attempts without crediting
  rejected completions. Ordinary reconciliation retains its processed-marker
  transfer gate.

### Added

- **Scoped publication fences (`weft.fence/v2`)**: `weft fence
  stop/status/release` coordinate project/file publication through durable
  admission holds. Matching accepted work drains; unknown readers and origin
  custody keep the hold. Release requires the exact token and generation and
  files wholly at their declared base or target. Receipts preserve observation
  arrays, including empty arrays.

- **External read and capture ownership (`weft.publication-use/v1`)**:
  `weft fence use` registers original-file readers before access and retains
  sealed origin proofs for admission. EOF and uncertain completion retain
  ownership; there is no expiry or force override.

### Fixed

- **Managed data request custody (wb340)**: Fetch requests bind their exact
  remote run before spawning. Lost acknowledgements, observer loss and
  unconfirmed readiness preserve that binding. `weft data requests reconcile`
  observes the recorded run and settles only from terminal evidence and
  verified readiness; running and settled bindings cannot be reassigned.
  Confirmed failures before remote-run binding settle pending requests as
  failed without inventing run custody. Spawn errors retain remote stderr while
  uncertain submissions remain bound and unconfirmed.

- **Queued input edits (wb341, wb342)**: Claimed rental inputs and producer
  needs are immutable until placement is withdrawn. Inventory queue updates
  prepare the accepted HF selection before publication. Propagation errors
  distinguish saved local edits from unconfirmed remote updates, retain their
  pending intent, and invalidate superseded placement diagnostics.

- **Cancellable producer diagnostics**: Status, explanation, autopilot and
  activity-snapshot producer lookups honor their owning request or pass.
  Canceled or failed observations report unknown producer state rather than
  absence. A disconnected activity subscriber releases shared-cache ownership
  without discarding a newer healthy build or publishing canceled results.

- **Launching create-identity recovery**: `weft instance reconcile-create wiN`
  now enumerates a launch's exact create attempts before any status refusal and
  recovers the primary identity a crashed launcher lost between the provider
  accepting its create call and the launch recording it. For an actively
  launching record, apply binds only positively observed provider evidence — an
  exact attempt receipt, or an unambiguous exact-label inventory match — to the
  attempt and launch rows in one guarded compare-and-swap transaction. It never
  destroys, never treats an active or unknown creator as absence, never forces
  the launch terminal, and never writes a termination marker: the launch keeps
  its jobs and its ordinary readiness, liveness, and deadline custody. Empty or
  failed inventory listings, multiple live allocations, execution or
  termination custody, and already-bound identities stay refused and unknown.

- **Explicit RunPod create rejections settle as no-allocation**: the RunPod v2
  client now attaches the explicit no-allocation disposition to typed 4xx
  problem rejections of the pod-create POST (including offer-unavailable
  sell-outs), so rental custody records canonical no-allocation receipts
  instead of unknown while keeping the replacement-offer retry sentinel.
  Server errors, transport failures, and timeouts remain unknown, and
  post-create conflicts that wrap the same sentinel are untouched. Retained
  identity-less unknown attempts whose durable receipt carries the provider's
  typed, versioned rejection envelope settle through the existing guarded
  no-allocation surface under `--apply`; ambiguous receipts, provider
  prose without the envelope, wrong-provider envelopes, and 5xx envelopes
  stay unknown.

### Added

- **Dependency-bound run receipts (wb347)**: `weft run --json` supports
  hub-local `--after` / `--depends-on` and `--after-any` submissions using
  `weft.run.receipt.v1`. Receipts preserve dependent identity, idempotency,
  dependency semantics and recovery custody; progress stays on stderr.

- **Exact-attempt artifact retrieval (wb331)**: `weft artifact get`,
  `cat`, and `get --all` accept `--attempt N`, resolved through the same
  recorded-attempt listing as `weft log --attempt`/`weft source --attempt`.
  The selection is a strict fence: registry, cache, publication manifest, and
  R2 probes all see only that physical attempt, cache bodies must validate
  against their recorded size and SHA-256 before they are served, the
  on-demand host sync is skipped (it serves only the job's selected recorded
  run), `payload:` tokens refuse (payloads carry no attempt identity), and a
  miss refuses naming the attempt and the sources checked instead of falling
  back. `weft r2 cat <key>` on a publication row's public payload key and the
  runner's retained custody remain the documented exact recovery routes.

- **Local storage reclamation**: `weft prune` previews disposable payload staging,
  executable releases, job-output cache, receipt-backed telemetry copies, and
  managed recovery snapshots. `--apply` runs independent guarded collectors.
  Preview cannot migrate SQLite or rotate recovery copies.
  Payload operations release their staging and pay bounded backlog cleanup
  without a background timer. macOS executable installation retains active plus
  one immediate rollback, with live-consumer pins. Failed executable deletion
  preserves ownership for later cleanup. Snapshot pruning protects
  migration-record ownership and refuses concurrent recovery writers (wb325).
  Executable aliases resolve preparation at the immutable body, including
  agent-only upgrades.

- **Terminal teardown identity repair**: `weft instance reconcile-teardown wiN`
  previews a legacy terminal successful teardown whose marker omitted provider
  identity; `--apply` binds only the exact singular canonical settled allocation
  after fresh provider absence. The command is hub-only, read-only by default,
  idempotent, and does not destroy resources or change jobs/accounting. It permits
  historical execution and does not relax the separate failed-create execution
  fence.

- **Failed-create custody recovery**: partial provider allocations retain their
  canonical identity and cleanup receipts on failed instance records.
  `weft instance reconcile-create wi42` previews custody;
  `--apply` performs guarded reconciliation without restarting associated jobs.
  Cleanup audits include unresolved create attempts rather than trusting only
  the primary provider ID.

- **Rental instance environment name**: `WEFT_INSTANCE_ID` is the preferred
  name for the Weft instance ID injected into rental jobs.
  `WEFT_LAUNCH_ID` is an identical synonym. Neither names a provider instance
  or a physical job attempt.

- **Physical-attempt runtime facts**: job-list JSON includes nullable
  `attempt_id`, `execution_host`, `start_time`, and `end_time`, taken only
  from schema-1 producer runtime evidence recorded on the selected attempt.
  `execution_host` is the hostname the executing worker itself reported — it
  can differ from the inventory alias and is not a provider physical-machine
  identity — and the clocks are the producer's own Weft setup/execution Unix
  seconds, not model duration or the admission clock. Unobserved runtime
  stays `null`: source verification, placement targets, raw attempt columns,
  and earlier attempts never substitute for a worker report, retries clear
  inherited evidence, and unreadable or contradictory evidence is diagnosed
  instead of shown as absent. Existing host, timestamp, and duration fields
  retain their contracts.

- **Per-job disk estimates (wb311)**: `weft job disk-estimate JOB [--json]`
  reports disk components, evidence and fallbacks, historical peaks, and the
  bound that determines the requirement. It uses the placement calculator
  with unchanged sizing policy. Unavailable evidence and recorded grouped
  queries are distinguished from the current estimate. `job inspect`, `info`,
  and `diff` point to the command without running an estimate.

- **Native macOS idle-sleep prevention**: active native jobs hold one shared
  idle-sleep assertion through setup and command completion. Concurrent jobs
  release their own shares; re-exec replaces the owned helper and reacquires
  protection for recovered attempts. The final active attempt releases the
  assertion. Acquisition failures are reported without failing the job.
  Linux behavior and system power settings are unchanged. Forced and lid-triggered
  sleep remain outside this protection.

- **Physical-attempt isolation (wb281)**: every rental physical attempt
  (initial launch, reuse, move, retry, hedge, packed slot) runs in its own
  exact-attempt tree, `/workspace/.weft/attempts/job-<job>-run-<run>/`, built
  by one constructor (`internal/cloud/attempt_workspace.go`). Source
  extraction, the project environment, staged needs, payloads, the command,
  and publication stay inside that tree; equal source pins and retries of one
  logical job never share mutable files, venvs, caches, or `.env` overrides,
  while source keys stay the shared immutable cache identities. Agent
  admission positively requires this protocol-6 layout and refuses older
  shared-layout payloads before any download or extraction (never-started
  receipt). Every mutable environment an attempt can create is guarded inside
  its tree: a private uv cache for all commands however uv is reached,
  `UV_PROJECT_ENVIRONMENT`/`VIRTUAL_ENV` redirection, `UV_LINK_MODE=copy`, and
  attempt-private uv tool, conda, and rattler locations. A tree is removed as
  one unit after its command, setup prewarm, and publication readers release
  it; unknown publication ownership keeps every tree, cleanup intent is
  durable across agent restarts, and releasing one attempt never disturbs a
  running sibling.
  Commands without source archives use private scratch directories with the
  same execution and publication lifetime; they require no fabricated source pin.

- **Exact R2-only producer needs (wb281)**: rental `--needs` admission
  resolves every spec to the producer's authoritative physical attempt's
  verified R2 publication. Same-instance co-location, shared launches, equal
  source pins, local producer files, and host-level satisfied markers are not
  publication evidence. Consumers whose producer has not published are
  deferred without claims, attempts, or consumer-side writes; confirmed
  publication failure fails only that consumer. Staging downloads each need
  into a fresh path, verifies content-addressed digests, and publishes
  atomically — bytes already present at the destination never substitute for
  the exact R2 key, and no satisfied marker is written.
  Admission and manifest construction re-read the consumer's durable needs.
  Missing, terminal, draft, or tombstoned consumers leave the placement;
  unobservable state defers rather than admitting a stale snapshot. A newly
  added dependency is checked even when the planner's snapshot had no needs.
  Requested draft, cancel, and kill states withdraw consumers before manifest
  construction; canceled batches retain their cancellation classification.

- **R2-backed raw telemetry**: terminal timeseries, resource, and host samples
  are banked in verified R2 objects before relational cache rows or legacy
  local bodies are evicted. Content-addressed snapshots preserve known bytes
  without claiming producer completeness or blocking later full-stream backfill.
  Snapshots roll forward over new observations; provisional union reads do not
  borrow a prefix's receipt. Stale publishers cannot rewind newer custody.
  Cloud cleanup retains producer results until known raw streams are complete.
  Raw bodies use a refetchable OS cache, and complete producer receipts remain
  authoritative. `db archive-telemetry` reports independent failures, retains
  exact pending paths after failed physical release, resumes without needless
  re-upload, and creates no automatic database backup.
  Inventory sync observes publication readiness before optional historical
  backfill. Its shared deadline bounds raw reads and uploads; cancellation
  retains unpublished samples.

- **Disposable output cache**: output synchronization records physical-attempt
  locators and sizes before optional local capture. Terminal-job files of at
  most 100 MiB may be cached within a 10 GiB default target; explicit retrieval
  fetches other bodies on demand. Client bodies use the OS user-cache directory
  under `weft/client-artifacts` (`~/Library/Caches/weft/client-artifacts` on
  macOS), separate from producer snapshots. `artifact cache prune --max-bytes 0
  --apply` evicts safely attributable client files without R2 credentials,
  remote verification, or local rehashing. Eviction preserves output lineage and
  exact remote locators. Maintenance discards numbered legacy client directories
  from the data root, preserves payloads and telemetry, and treats missing
  cache bodies as misses. Producer storage and the previous OS-cache
  `weft/artifacts` namespace are not cleaned by client-cache maintenance.

- **Submit from a recorded source closure (wb270)**: `weft run --source-of JOB
  [--source-attempt N] COMMAND` creates a new job that reuses the complete
  immutable closure an earlier job submitted, without capturing or uploading
  the current tree. Script, project, runtime, and model metadata are read from a
  verified private copy of that closure; missing, legacy, incomplete, or
  mismatched closures refuse before any job exists. The new job records its
  origin as `reused_from`, shown by `weft source inspect`, and starts unverified.
  Default runs and `--from` still capture the current tree.

- **Same-ID donor-source retry**: `weft job restart JOB --source-of DONOR
  [--source-attempt N]` queues a fresh attempt of the SAME logical job with the
  donor attempt's complete immutable closure, verified against R2 before
  anything is written. The borrower keeps its command, project, environment,
  tags and full attempt history; constraints change only through explicit retry
  flags. A live rental is retained only when compatible with the requested
  retry platform. Prior attempts keep their recorded sources; the new attempt
  records the donor origin via `reused_from` and starts unverified for execution.
  Spend, time and attempt limits stay
  cumulative under the same ID: prior attempts are never superseded and no
  retry budget is reset. The route admits only physically certain borrowers —
  a failure whose every attempt closed with a decisive physical record, or a
  draft whose attempts are decisively closed or proven never dispatched.
  Bookkeeping end timestamps, supersession, and rental target IDs alone do not
  establish closure; retained historical IDs do not undo positive closure evidence.
  The borrower's whole custody — job row admission facts, every physical attempt,
  and the budget binding — is observed as one snapshot and compare-and-set in
  the commit, so any concurrent change during verification refuses the retry
  with zero writes. A draft retry retains only a genuine inventory-host pin,
  never a synthetic rental alias.

- **Versioned instance inspection**: `weft instance inspect --sync --json`
  exposes recorded identity and budget facts, provider-observed endpoint binding,
  and controller-clock lifetime assessments. Missing observations stay unknown;
  ambiguous project attribution is explicit.

- **Submitter routing attachment**: Jobs missing submitter routing can attach
  their current session identity through the supported job command.

- **Attempt-bound retry-time authorization**: `weft job authorize-retry-time`
  grants one current queued attempt a historical time-only exception, with a
  required attempt fence and operator reason. The launch claim rechecks the
  grant atomically; successors cannot reuse it. Spend, attempt count, source
  and execution limits stay unchanged. The command exposes JSON audit history.
  Launch groups using the exception run without speculative hedging.

- **Legacy runtime retirement**: `weft-agent runtime-retire` verifies an audited
  root against a hash-checked archive and refuses active or unpublished holds.
  Deletion requires `--apply`; ownership and publication state stay unchanged.
  Persisted queue payloads release their hold only when durable completion
  evidence matches that exact attempt; active and unconfirmed attempts stay held.

- **HF repository access (wb283)**: `weft secret hf-access MODEL... --json`
  checks per-model access using the stored staging credential before weights
  or rentals are requested. Versioned results distinguish allowed, explicitly
  denied, and unknown access without exposing or copying credentials.

- **Pinned Hugging Face file inputs**: `hf-file:ORG/REPO@<40-hex-commit>/path`
  sizes, stages and verifies individual files without downloading the enclosing
  repository. Known zero-byte files are valid. File-only snapshots do not certify
  whole-repository readiness or downgrade an existing ready repository.
  Staging can bootstrap its SDK in an isolated uv environment on externally
  managed Python installations. `weft data fetch --revision` cannot replace
  the revision embedded in an exact-file input.

- **Cumulative rental retry budgets**: `weft start instance --budget` reserves
  authorization before each provider create and retains unknown allocations
  across retries. Positive teardown evidence releases unused reservations through
  conservative provisional charges; provider billing replaces those charges
  with truthful observed totals. `--billing-slop` supplies one shared correction
  tolerance (default `$0.25`, explicit `0` is strict). `weft cost budgets`
  exposes a read-only, versioned ledger; explicit `--sync` reconciles abandoned
  owned creates and refreshes provider charges. Dashboard cloud launches and job
  moves preserve each job's budget scope. Hub teardown paths settle acknowledged
  absence promptly, and orphan cleanup journals discovered allocation IDs before
  deletion. Proven pre-dispatch failures and provider-confirmed no-allocation
  rejections release retry headroom; ambiguous responses retain it. Allocated
  contract IDs remain in custody even when the provider CLI fails. The declared
  instance cap remains enforced from known rate and elapsed time when exact
  attempt metering is unavailable.
  Later positive allocation evidence restores the original reservation before
  cleanup, including after headroom reuse. Automatic orphan recovery does not
  query provider billing. Budgeted interruptible bid changes commit a conservative
  hourly-rate ceiling before the provider mutation, bounded by the unchanged
  finite reservation. Provisional charging applies that ceiling to the full
  elapsed time, including earlier lower-price periods.

- **Artifact-only native agent bootstrap**: `weft build-agents` exports
  CLI-bound prebuilt agent bundles and imports them without Go or a source
  checkout. Native import checks full artifact digests, Go platform metadata,
  and actual agent version before cache publication; the consuming CLI can
  record its own fresh executable-bound prepared identity.

- **Host agent status contract**: `weft host agent-status` now reports
  host-local `STATUS` by comparing the running agent with the verified
  deployment, independently of the caller's checkout. `LOCAL SOURCE` reports
  whether deploying from that checkout would change the host; JSON schema is
  version 3.

- **Rental cleanup audit JSON**: `weft instance audit <job> --json` emits a
  versioned, read-only report with provider observation freshness, teardown
  evidence, and remaining/gone/unknown resource counts. It only reports gone
  when a fresh provider not-found observation is bound to a successful
  teardown marker for the same instance; ambiguous provider states remain
  unknown.

- **Exact GPU variants in device-name matching**: Variant-pinned selectors
  now require matching variant evidence from observed GPU names or their
  catalogued part. Contradictory and unknown variants fail closed, while bare
  model selectors and catalogued delivered-name aliases remain supported.

- **Rental placement and recovery (wb130)**: Launches re-check each job's GPU
  memory floor against the selected offer, including replacements. Only an
  authoritative per-instance provider absence releases queued jobs; unknown
  lookups leave them assigned. Orphan retry accounting is scoped to the exact
  attempt.

- **Worker semantic completion**: Supported `agent-execution-worker execute`
  and `agent-review-worker execute` commands can declare result envelopes
  that are validated from the attempt runtime directory. Harness/evidence
  failures remain failures even when the process exits zero, while the
  factual exit code is preserved. R2 completion markers capture the outcome
  atomically; legacy integer markers remain readable and cannot erase an
  already-recorded semantic failure. Success-only dependencies reject these
  outcomes; `:any` dependencies retain terminal-outcome behavior.
  Runtime workdir aliases are resolved before containment checks. Single-job
  execution and setup-failure captures preserve the exact run identity.

- **Clone-backed source capture**: Source packaging captures all selected roots,
  external targets, and declared local inputs before hashing or cache probes.
  macOS uses APFS copy-on-write clones when supported, with a same-descriptor
  streaming fallback on other filesystems. Uploads consume the captured bytes
  despite later working-tree edits. Canonical hashes and object keys retain
  their existing identities; capture is per file, not an atomic tree snapshot.

- **Credential migration and diagnostics**: `weft secret migrate` inventories
  supported plaintext credential sources, defaults to a redacted dry run, and
  verifies stored values before replacing source values with `secret:NAME`
  references. Conflicting inputs require resolution before any writes.
  `weft secret doctor --json` reports reference usage, missing credentials, and
  read-only provider observations, distinguishing unknown and unvalidated
  credentials from confirmed authentication failures.

- **Independent host telemetry**: Benchmark jobs collect one-Hz Linux CPU,
  load/PSI, cgroup quota/throttling, and process/thread context-switch records
  without changing the five-second GPU cadence. Other jobs opt in with
  `--tag host-telemetry`; `--tag no-host-telemetry` overrides collection.
  `weft telemetry --json --samples` exports attempt-scoped, durably archived
  host records with source coverage and diagnostics. Advanced GPU samples add
  optional NVML throttle masks, volatile ECC, PCIe replay, and windowed Xid
  observations; unsupported or failed readings are distinct from zero.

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

- **uv manifests describe the attempt's own environment (wb281)**: collection
  reads installed sizes from the job's effective project environment (dist-info
  METADATA/RECORD) instead of the agent's shared uv cache, propagates
  unknown/ELOOP stat errors instead of a partial footprint, parses METADATA
  headers with streaming MIME readers, and accounts for all RECORD-listed
  installed bytes. Wheel/download size stays unknown when no supported public
  boundary establishes it. Manifests without any known size are treated as
  missing everywhere (agent upload, estimator cache, disk estimation, reuse
  admission), so unknown sizes never become free disk. Fresh-launch and reuse
  disk accounting charges each physical attempt its own source tree, private
  uv cache, and copied environment; donors seed only the shared Hugging Face
  cache, since no attempt can consume a donor's uv cache.
  Environment selection honors the final assignment, including an explicitly
  empty override that masks an inherited environment.

- **Same-job publication gate (wb281)**: attempts no longer share a workdir,
  so a later physical attempt of one job waits (with bounded refusals) until
  every publication chain of that job has stopped reading job-scoped state
  (the artifact manifest and live logs) instead of using the inventory
  shared-workdir barrier. Protocol 6 is the agent/reuse floor and the submit
  path re-checks running and grace receivers before any claim.

- **Retry source selection**: Retries retain the submitted closure and
  project/script metadata by default, including when the checkout is absent.
  `--refresh-source` explicitly captures the current tree and refreshed defaults.
  Source refresh and successor admission preserve ended-attempt source history.

- **Causal dispatch backoff diagnostics**: Automatic retry skips use typed
  `queue.dispatch.backoff` bookkeeping instead of genuine deferrals, preserving
  the current failure/host-deferral cause. Shared explanation and diagnosis
  fence timer evidence to the current queue/attempt floor and lifecycle
  timestamp/ID ordering; later-imported old timers cannot supersede newer
  causes or success. Timer detail is quoted with its event ID, kind and UTC
  observation time, explicitly not a refreshed countdown. Unreadable causal
  history is unknown, not confirmed absence. Status DB values, retry eligibility
  and cadence are unchanged.

- **Queue dispatch uncertainty diagnostics**: A runner cursor is described as
  the last observed snapshot; a cursor that does not confirm consumption leaves
  current runner progress unknown. The existing durable dispatch is retained
  pending a confirming observation, without claiming the runner is stalled.

- **Execution-proven hedged rentals**: Autopilot can reserve bounded duplicate
  rentals for jobs explicitly tagged `hedge-safe`. Per-job authority follows
  successful command execution evidence, and attempt-scoped outputs, dependency
  pins, and source provenance prevent a losing duplicate from becoming the
  logical result. Automatic retries cannot refill a reserved cohort. Late
  publication reports remain eligible for bounded result sync. Watch summaries
  and diagnostic provenance identify the authoritative attempt. See
  [Hedged rentals](docs/guides/instances.md#hedged-rentals).

- **Edge bug reports use the configured tracker**: Bug reports and notes
  forwarded from edge hosts are applied by the hub through the same configured
  tracker as local `weft bug` commands, rather than bypassing it for the legacy
  local database. Acknowledgements include a record ID only when the tracker
  exposes one.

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

- **`host agent-status --json` evidence**: Schema version 3 reports the desired
  agent fingerprint per host target and removes the document-level
  `desired_version`; rows include `desired_error` when target resolution fails
  and persisted deployment failure and retry fields.

- **Agent deployment recovery** (wb135): Failed deployments persist their
  target, bounded error, attempt count, and retry time. Automatic retries use
  capped exponential backoff and include idle hosts; process-held per-host
  locks cover build/install through runner recovery. Manual updates remain
  immediate, and host status, host lists, doctor output, and the Hosts TUI
  expose cached failure diagnostics.

- **CLI timestamp display**: Human-readable timestamps default to explicitly
  marked UTC for agent readers. `cli_timezone` selects UTC, local time, or an
  IANA timezone; interactive TUI displays stay local. Structured timestamp
  strings in JSON use UTC. TSV timestamp columns use human display formatting;
  `killed_at` changes from RFC3339 to a zone-marked display string.

### Fixed

- **Autopilot wake-read cleanup**: Bounded job projections retain their prepared
  statements on one reserved connection until cleanup finishes. Unrelated
  database work cannot borrow that connection and stall statement cleanup.
  Cancellation returns an error without partial queue counts.

- **Inventory input admission** (wb337): Executable queue submissions verify
  declared HF inputs on the destination, including explicit host moves.
  Required-input failures prevent dispatch; best-effort inputs retain their
  warning-only behavior. Submitted source pins remain unchanged.

- **Inventory capacity query planning** (wb313): Canonical capacity reads start
  from each host's sparse attempt candidates, keeping unrelated job history out
  of placement's authority lookups.

- **Persistent SSH shell framing** (wb338): Commands retain separate shell-line
  boundaries, so terminal heredoc delimiters and comments cannot consume the
  wrapper. Exact-file HF cache checks finish instead of timing out.

- **Inventory-host moves** (wb336): Moving a queued job between inventory hosts
  preserves its scheduling tags instead of introducing a rental constraint.
  Moves to cloud instances retain their explicit cloud-promotion behavior.

- **Scoped rental reconciliation** (wb313): Active occupancy reads inspect
  only the requested instances and their physical candidate jobs, with canonical
  job state deciding eligibility. Bounded read errors prevent reuse rather than
  implying zero occupancy. Terminal normalization checks physical Torch failure
  caps before resolving canonical jobs and preserves later scientific outcomes.

- **Retained named-asset staging** (wb334): `weft edit --needs` and
  `--clear-needs` preserve the staging edges required by retained asset inputs
  while replacing or clearing explicit file dependencies.

- **Python scope admission** (wb328): GPU commands whose required CUDA probe
  cannot resolve one Python execution scope are refused before source
  publication or placement. CPU work and commands that do not require that
  probe retain their admission behavior.

- **Stale-cache artifact selection (wb331)**: Unqualified `artifact
  get`/`cat`/`get --all` prefer the current attempt's ready per-file
  publication over older or unattributed registered copies of the same path,
  including evicted bodies. Missing cloud transport refuses a superseded
  copy; a verified resident post-end current-run copy remains usable offline.
  Per-file readiness is independent of a later global drain failure, so
  failed-but-published outputs remain retrievable. Cache bodies validate
  against their recorded identity. Superseded-run fallback reports exact
  provenance on stderr while raw stdout stays exactly the artifact bytes.

- **Prefixed artifact need versions (wb320)**: `--needs PATH:wjN` accepts public
  job-ID notation alongside numeric version labels through submission,
  persisted metadata, and inventory/cloud staging. Both forms select the
  same version label, producer, and exact attempt.

- **Input preparation fairness** (wb329): Ready jobs waiting for CPU or RAM
  release their preparation-worker slots, allowing later eligible jobs to
  stage and run. Transfer concurrency, working-directory custody, and
  execution resource gates remain enforced.
  Ready staged input trees have no separate count cap; their retained disk
  usage grows with the accepted queue's input footprint.

- **Cloud startup failure detection**: Non-login OnStart shells discover uv in
  the installer's user-local directory. A stale install-failure marker cannot
  terminate an instance while bootstrap activity is observed or its heartbeat,
  phase, or bootstrap-stage observation is unknown.

- **Failure diagnosis evidence (wb330)**: Complete CUDA/CPU mixed-tensor
  errors route application corrections to the experiment owner. Typed
  infrastructure evidence takes precedence over residual error text.
  Recovery guidance requires positive infrastructure or rental evidence and
  remains bounded by existing retry, budget, and wall-time controls.
  Unclassified failures require inspection before an unchanged retry.

- **Submission lookup and AP cancellation** (wb313): Nonempty submission-token
  lookups use their existing sparse uniqueness index. The AP's unplaced-job
  read obeys its current pass context.

- **Queued retry handover**: Explicitly queued, unplaced retries can acquire
  a new execution target while preserving closed attempt history and the
  original job ID. Completed work and attempts with unresolved ownership
  remain fenced against accidental execution.

- **Active-job query scope** (wb313): Inventory capacity queries resolve host
  authority only for sparse active-attempt candidates. Plain `--active` lists
  exclude terminal history before decoding job metadata; effective-status
  display filtering remains unchanged.

- **Stale-rental reconciliation** (wb313): Discover stale placements without
  reserving SQLite's writer during the history scan. Revalidate each placement
  inside the atomic repair transaction before changing it.

- **Autopilot history probes (wb313)**: exact-command and closed-host failure
  prediction scopes have dedicated indexes. Pending notification deliveries
  drive their age checks without materializing unrelated event history.

- **Host inventory discovery (wb313)**: a sparse index of open and
  retry-eligible attempts feeds the canonical job-state view instead of
  reading historical routing rows. Active and unresolved jobs, legacy zero
  end times, queued preflight closures, and inventory ordering retain their
  existing authority and membership rules.

- **Runaway-breaker event lookup (wb313)**: autopilot reads matching events
  directly in indexed insertion order. Global trip and reset facts remain
  visible behind scoped events and independently of imported event times,
  without sorting matching event history on each auto-resume check.

- **Autopilot dispatch liveness**: sync-only refreshes preserve the planning
  deadline. Wake-state reads share scheduling deadlines, including while
  paused. Inventory sync bounds cadence-only observations so unreadable wake
  state cannot suppress subsequent dispatch attempts. Failed observations
  remain unknown; accepted job and attempt intent is unchanged.

- **Historical placement risk (wb313)**: command-scoped failure predictions
  use matching jobs' indexed attempt histories. Scope selection, observed
  failures, probability estimates, and cancellation behavior are preserved.

- **Execution-target occupancy (wb313)**: autopilot resolves canonical status
  for indexed live-target and legacy-routing candidates instead of all historical
  jobs. Running and queued counts retain canonical status and routing rules,
  including closed preflight attempts whose requested state is queued.

- **Large artifact input downloads**: agent input transfers can finish over
  slow links without an elapsed download deadline. Rclone's idle and connection
  timeouts, caller cancellation, exact-key verification, and atomic installation
  still apply. Rental staging supervision and output upload limits are unchanged.

- **Database startup contention (wb325)**: WAL negotiation runs outside lazy
  pooled-connection initialization and waits boundedly for concurrent writers
  instead of failing an open before migration ownership can be acquired.

- **Move-intent cleanup (wb313)**: outcome reconciliation checks open move
  intents before looking up their exact attempts, avoiding scans of historical
  canceled or terminal attempts during autopilot passes. Source-won precedence
  and bounded move-to-new retries are preserved.

- **Inventory reservation lookup (wb313)**: host capacity queries resolve
  canonical job state for indexed host candidates instead of every historical
  job, and reservation reads honor caller cancellation. `weft host jobs` reports
  lookup failures rather than displaying an empty host.

- **Static GPU placement rejection**: incompatible GPU classes, device counts,
  VRAM bounds, and architecture limits reject inventory hosts before load and
  active-job reservation queries. Compatible hosts retain their dynamic
  reservation and execution-eligibility checks.

- **Migration recovery copies (wb325)**: pending migrations hold a per-database
  lock through copy publication and retention. Interrupted staging is reclaimed
  under that lock, and successful migrations keep one verified recorded
  recovery copy. Schema version reads report errors separately from a valid
  version zero. A durable record beside `jobs.db` names the copy taken before a
  migration's first attempt. Failed, killed or partially applied attempts, for
  example ones that dropped views or changed rows without changing the schema
  version, are retried with that original copy instead of a copy of partial
  state, and retries add no copies. A newer binary extends the recorded target
  before applying additional migrations. Unreadable ownership or a copy that
  fails its recorded checks stops migration. Retirement requires a verified
  replacement; if it disappears, the prior copy and pending record are kept.
  Unrecorded, earlier, companion-bearing and manual copies are kept.

- **Subprocess regression checks**: stale-attempt cleanup checks release the
  child after installing its replacement, and custody-admission checks hold
  the healthy child through their ownership assertions. SSH deadline checks
  use a silent direct child without ambient shell startup. Accepted-command
  checks wait for the SSH child before checking both the probe timeout and
  caller cancellation. CUDA attribution failures include the admission error.
  Completion-drain checks measure the interval between completion publication
  and diagnostic shutdown.
  Initial-silence checks use a private workdir and scheduling slack within the
  grace window.

- **Responsive inventory queue during slow job preparation**: the queue
  runner prepares inputs (workdir publication custody, pinned source,
  R2-isolated tarballs, artifact needs, payloads) on bounded, cancellable
  workers and runs environment setup after reserving capacity, so commands,
  supervision, telemetry and admission keep advancing while one job copies
  inputs for an hour. A preparing job stays visibly pending with a
  `preparing` record in the runner state and holds no compute reservation;
  other eligible jobs start meanwhile, and every admission gate is
  re-evaluated when its inputs are ready. Cancelling or replacing the job
  cancels the transfer and discards its result; restart and shutdown wait
  for in-flight transfers and keep the job queued. Preparation hooks take
  a context as their first argument.
  Setup and process start are serialized per run directory; unrelated
  directories remain concurrent.

- **Slow agent input downloads**: `--needs` artifacts, payloads, source
  tarballs and source blobs use rclone's configured idle I/O and connection
  timeouts plus caller cancellation. Rental supervision limits still apply.
  Artifact needs keep three attempts with 5s and 15s delays. Caller cancellation
  terminates rclone and prevents further attempts. Interrupted artifact
  installation preserves the prior destination and reports the cancellation
  cause. Exact R2 keys, checksums, verification and atomic installation remain
  required.

- **Locked Torch environments (wb323)**: reusing an image's Torch environment
  requires a current, unambiguous lock and matching versions of every skipped
  package. Setup and workload checks reject shadowing environments and preserve
  explicit interpreter selections. A declined shortcut runs normal `uv sync`.
  Conformance checks read the lock without rewriting it. Reuse is limited to
  packages locked from PyPI or a PyTorch CUDA index, so a same-version custom
  wheel, local or editable project, private mirror, or git source is installed
  as locked. NVIDIA runtime libraries must load from the image's own
  distribution trees; a code-only `nvidia` tree on `PYTHONPATH`, in `.venv`, or
  in the working directory declines reuse at setup and workload validation.
  Disk sizing reserves a full CUDA install and each physical attempt's
  environment/cache floor; small cached image-reuse footprints cannot reduce
  that reserve, while larger observed footprints remain charged.

- **Inventory completion custody**: R2 completion imports retain an inventory
  attempt's canonical host target instead of searching unrelated rental
  history. Completion recording avoids invalid rental attribution while
  preserving recovery for genuinely unbound rental attempts.

- **Terminal rental evidence refresh**: forced status refreshes such as
  `weft info JOB --sync` read retained exact-attempt source and publication
  receipts when a failed instance leaves the job unplaced. The original
  execution outcome, source identity, and queued retry intent remain intact.

- **Bounded inventory telemetry discovery**: database pool waits and reads
  observe their owning host-sync lifetime. Interrupted observations remain
  pending for a subsequent synchronization pass.

- **Inventory-produced rental inputs**: `--needs` consumers can reuse rentals
  after a completed inventory producer publishes its exact-attempt outputs to
  R2. Pending or unobservable publication keeps the consumer unplaced.

- **Unbudgeted failed-create cleanup**: successful destroy and confirmed absence
  settle the exact canonical allocation even when no rental budget is attached.
  Unknown provider observations retain custody.

- **Autopilot live-instance lookup**: an index on launch status and creation
  time keeps active-instance selection from scanning historical launch rows.
  Placement constraints, spending controls, and launch ordering are unchanged.

- **Automatic-placement intent**: `weft job unplace` and `weft job move ... auto`
  preserve scheduling tags instead of promoting ordinary jobs to rental-only
  placement. Existing inventory-only and rental-only constraints remain intact.

- **Cold inventory readiness**: autopilot gives parallel host probes time to
  establish SSH readiness before falling back to rental planning. Probe work
  remains bounded by one minute and the remaining pass deadline; canceled
  passes do not start probes, and unknown hosts remain ineligible.

- **Job-owned Python environments (wb322, wb324)**: `--setup none` jobs using ambient
  Python do not inherit the inspected project's Torch architecture ceiling
  or CUDA floor. Queued jobs requalify cached inferred bounds through the
  shared resolver; explicit script bounds and project-environment commands
  remain enforced. CLI and script environment redirection retain project
  bounds. Missing, unreadable, or malformed executed-script metadata preserves
  a recorded architecture ceiling instead of clearing or widening it.
  Redirected script and project wheels jointly enforce architecture and CUDA
  floors. CUDA probes share the workload's prepared no-sync uv environment,
  preserve safely attributable compound-command interpreters, and omit
  workload redirections and preparation steps. UV tools and modules use their
  selected environments, including interpreter flags; PEP 723 probes honor
  script and job environment redirection. Agent-managed attempt paths preserve
  isolation without declaring user environment redirection or enabling a project
  Torch preflight. Job-owned locked synchronization runs within the setup timeout
  before CUDA is checked; preflight does not force `--no-sync` ahead of an
  unprepared environment. A worker's missing
  `.py` output argument is not treated as an executed script.

- **Shared SSH builder safety**: native Linux agent compilation runs
  single-worker at reduced CPU priority, with a bounded process-group
  timeout, so a stalled build cannot run indefinitely on a shared connector.

- **Rental setup ownership (wb321)**: jobs submitted with `--setup none`
  skip detected project setup in the rental execution path. Automatic
  setup remains enabled when the flag is omitted.

- **AP disk-preparation deadline (wb313)**: initial and derived merged/packed
  disk and payload estimates use preparation deadlines, including
  database-connection waits. An expired estimate aborts planning without
  placement decisions or fallback candidates. Provider quote timeouts are unchanged.
  Cancellation and deadline failures abort planning even after earlier estimation errors.
  Launch-TUI disk preparation inherits its caller's context.

- **Run time-limit reference (wb318)**: the command reference documents
  `--wall-time` in its run flags and examples, including setup time and unlimited
  attempts.

- **Autopilot wake responsiveness**: canonical status projections use bounded
  job-id ranges and release database connections between statements. Caller
  cancellation covers pool waits, dispatch history and rental-budget reads
  across daemon, headless and TUI wake paths. Unreadable state stays unknown.

- **Rental FlashInfer workspace isolation**: setup prewarm and commands use
  an attempt-private `FLASHINFER_WORKSPACE_BASE`. Generated-kernel manifests
  cannot retain include paths into a preceding attempt's released environment.
  New rental reuse requires a fresh protocol-7 receiver; protocol-6 rentals
  may finish accepted work but receive no new claims.

- **Partial rental availability**: unattended planning classifies each
  selected execution group by its own offer or concrete blocker. A failed
  sibling defers independently of a healthy launch, and reused jobs retain
  their separate classification.

- **Bounded producer lookups**: artifact declarations are scanned through a
  compact covering index, and the owning request or pass controls cancellation
  of both the declaration scan and selected-job read. Newest-declaration
  precedence, tombstone rejection, and verified R2 publication requirements
  remain intact; lookup errors do not establish absence.

- **Bounded rental benchmark admission (wb310)**: GPU-idle admission uses a
  separate five-minute budget per check, preserving earlier setup, wall-time,
  rental-lifetime and cancellation limits. Transient utilization can settle
  through consecutive fresh idle samples; ordinary environment setup and
  inventory queue waiting retain their existing allowances. Diagnosis names
  the last reported gate, cause and deadline from R2 only for the current
  physical attempt. Ordered phase publication prevents an older gate
  observation from overwriting its clear. Positive occupancy, unknown
  telemetry and budget expiry retain their distinct terminal reasons.

- **Current dependency diagnoses (wb309)**: job status and diagnosis refresh
  ordering gates from the producer's authoritative status. Resolved dependency
  waits remain historical evidence without blocking the current job or
  reviving older placement failures. Lookup errors retain an unknown, deferred
  gate; ordering edges and exact R2 artifact requirements remain intact.

- **Short private job scratch paths (wb308)**: Each execution gets fresh,
  owner-only default scratch under a short system temporary root, so deeply
  nested rental workdirs can bind UUID-named Unix-domain sockets. Scratch is
  released on success or failure and stays outside conventional outputs.
  Explicit `TMPDIR` values remain caller-owned; default creation failures
  stop the command through the setup-failure path.

- **Repository-discovery regression check**: Discovery and submission completion
  each have an independent bounded wait, preserving the check that discovery
  does not hold the database writer lock on a busy host.

- **Hugging Face prewarm tool resolution (wb307)**: Setup and bootstrap find
  `uv`-installed Hub executables in uv's tool-bin directory and verify a usable
  download route. Isolated tool installs work when the system Python cannot
  import the SDK. Failed installs and downloads retain their failure status.

- **Late R2 output registration (wb306)**: Artifact synchronization includes
  the selected physical attempt's outputs uploaded after its manifest snapshot.
  Unavailable output inventories report incomplete synchronization while
  preserving successful registrations. Body caching remains optional.

- **Physical source and GPU attribution**: Inventory observations update only
  the explicitly identified attempt. Matching hashes do not turn unbound
  observations into source verification. Execution and device updates preserve
  the current source pin and unrelated metadata, including unknown fields.
  Native active-status records and per-job metadata carry physical run IDs;
  a source sidecar must match its runner assignment before being reported.

- **Pending source inspection**: A pinned attempt awaiting its worker receipt
  remains pending after completion; the job's end does not classify its source
  as a legacy execution.

- **Autopilot cancellation**: Disk estimation and historical failure scoring
  inherit the owning pass or shutdown context. Interrupted classification
  returns an error without publishing partial placement or blocking verdicts.

- **Repeated job prerequisites (wb305)**: `weft run --after` and its
  `--depends-on` alias accumulate every specified predecessor. Repeated
  `--after-any` waits for every predecessor to finish, allowing failure.
  Submission validates every predecessor before admission; an invalid later
  dependency cannot leave a partially gated consumer.

- **Pinned-source command roots (wb304)**: Submission and pinned rental and
  inventory execution omit a redundant leading literal `cd` to the recorded
  working directory. Quoted paths, AND chains, and separate same-shell
  statements execute in the materialized source tree. Deliberate directory
  changes and unpinned execution retain their existing behavior.

- **Guarded queued inventory edits (wb366)**: Execution-field edits require fresh runner evidence that the exact attempt is pending; preparing, running, terminal, and unknown attempts refuse before mutation. Runner state exposes preparing attempts and exact applied/refused update acknowledgements, so publication remains pending until application is confirmed and refusals surface as not-applied blockers.
- **Queued inventory scheduling tags**: Tag edits publish protocol-3,
  exact-attempt updates through the normal command log, with an atomic local
  tag/outbox write and retained intent when publication is unconfirmed.
  Idempotent edits repair stale queued tags without source sync or a new
  attempt. Receivers reject stale, running, preparing, terminal, and rebound
  updates, preserve source pins, and order updates by their outbox ordinal.
  An unbound legacy queued edit remains pending with an explicit diagnostic;
  it does not prevent independent running-attempt observations from syncing.
- **Unknown running isolation**: Admission waits for readable running-job
  descriptors instead of interpreting missing isolation evidence as permission
  to start concurrent work.
- **SQLite writer acquisition**: Transactional writers include pool-connection
  initialization in their context-cancellable `SQLITE_BUSY` retry policy,
  preserving one-winner routing attachment under concurrent initialization.

- **Stop requests preserve physical execution evidence (wb303)**: `weft cancel`,
  `weft kill`, `weft queue remove`, edge controls and the TUIs record user intent
  while a started attempt keeps its observed facts. Missing or terminal rental
  identity cannot supply an end or exit. Only a positively undispatched local
  attempt closes on request. Exact-run completion repairs unknown exit and
  request-time or teardown closure metadata, including previously unread
  completions, while retaining the user's canceled or killed job status.
  An exit-only cancellation marker keeps authoritative timestamp backfill
  eligible. A matching exit can refine request-time bookkeeping; a conflicting
  exit cannot overwrite the recorded physical result.

- **Finished rental jobs**: Kill and cancel controls refuse completed and failed
  jobs before recording stop intent, preserving their observed job status.
  Repeated rental stop requests remain eligible while the physical attempt's
  completion is unresolved, without closing or relabeling that attempt.
- **Deferred rental queue edits**: Unreachable-host reconciliation retains
  exact-attempt edit intent for rental jobs and retries publication through the
  same eligibility rules as the original edit.

- **Instance reuse handoffs**: Changed source waits while a running command or
  output upload still needs its workdir. The agent drains accepted requests
  before cleanup and sweeps queued requests for explicit rejection at teardown.
  Admission and teardown preserve each request's recorded decision: failed
  request deletion cannot turn an accepted handoff into a rejection, and an
  unreadable acknowledgment keeps the request pending. Admitted work retains
  agent custody even when acknowledgment publication is uncertain. Post-cleanup
  handoff admission checks the known rental maximum-time deadline before
  fetching more work.
  Controller acknowledgment observations retain the R2 decision receipt so
  a receiver re-exec can distinguish a retained request from new work.
  The autopilot counts confirmed receiver acceptance as reuse success;
  matching rejections release only
  never-started claims without feeding the orphan breaker. Missing or
  unconfirmed acknowledgments retain their claims.
  New handoffs to running and grace rentals require a fresh heartbeat
  advertising native protocol 5 or later; missing or incompatible receiver
  evidence cannot bypass admission before the agent-ready timestamp is recorded.

- **Benchmark GPU discovery recovery**: Idle admission retries device discovery
  after a failed initial NVIDIA probe. Recovered devices still require fresh
  idle telemetry; missing telemetry cannot admit the command.

- **Large R2 object reads**: `weft r2 cat` streams object bytes to stdout.
  Its 15-second timeout bounds inactivity and the initial response wait;
  transfers that keep making progress can run longer.

- **Torch preflight timeout regression**: The runtime test checks failure
  attribution against recorded subprocess stages, including deadlines that
  expire before Python starts.

- **Rental teardown during uploads (wb301)**: Terminal-job linger cleanup
  requires exact-attempt required-artifact and drain evidence. Pending,
  unknown, or unreadable evidence defers this cleanup path. Terminally failed
  uploads retain their failure while allowing bounded cleanup. Independent
  termination and safety limits remain active.

- **Source snapshot cleanup**: Failed archive creation removes its temporary
  gzip file, including size-limit refusals, rather than accumulating upload
  staging files in the system temporary directory.

- **Artifact locality is a preference (wb300)**: `weft run --needs` without
  `--host` treats an inventory producer's host as a placement preference.
  The host is reused only when it passes the same hard eligibility checks
  as every placement candidate. Otherwise the submission keeps ordinary
  automatic placement instead of being refused by that host's GPU/driver gate.
  Needs from producers on several hosts allow automatic placement without a
  single preferred host. Explicit or positional hosts, tags, resource controls,
  artifact validation and publication-readiness gates are unchanged.

- **Job cost arguments (wb299)**: `weft job cost` and `weft cost jobs` reject
  positional IDs instead of reporting an unrelated recent-job selection.

- **Replacement artifact staging (wb298)**: Shared-directory consumers retain
  destination-scoped publisher, attempt, payload-key and byte-digest evidence.
  Unchanged publications reuse verified destinations without downloading again;
  replacement changes, missing files and same-size overwrites invalidate reuse.
  Ordinary satisfied markers retain their completion-independent staging behavior.

- **Native teardown identity**: Normal and supervisor termination markers retain
  positively declared provider/runtime identity through retries and sidecar
  re-exec. Missing or conflicting evidence stays unbound. Destroy-command text
  is not logged. Audit and controller custody fences remain unchanged; historical
  teardown markers are not backfilled.

- **Lifecycle event filters**: `weft log --events --job ID` scopes both listings
  and statistics to that job. `--lines` bounds the most recent matching events.

- **Recoverable unkeyed admission (wb247)**: Hub submissions expose their token
  before admission. Pre-admission validation failures and confirmed no-job
  refusals clear recovery records. Successful receipt delivery clears custody
  before process-exiting wait/follow handlers; ambiguous admission errors and
  failed receipt writes retain it, including dependency submissions.
  `weft job lookup --submit-token` reconciles the existing identity without replay.
  Lookup absence never establishes rejection.

- **Copied result state (wb293)**: `weft run --from` inherits scheduling and user
  tags without inheriting the source result's `processed` marker.

- **Instance-info cardinality (wb296)**: Every named inventory/cloud target is
  reported; invalid inventory arguments are rejected before partial output.

- **Progress provenance (wb249)**: Quoted JSON/transcript progress does not replace
  current-job progress on log, status, and agent surfaces. Bracketed timestamp,
  level, and rank prefixes remain live; complete JSON object/array prefixes are
  excluded without discarding current markers outside them. Escaped transcript
  line breaks bound live text, and explicit progress retains precedence.

- **Dependent admission receipts (wb297)**: Successful unplaced dependent
  submissions report their job ID independently of rental-hint configuration.

- **Cloud output receipts (wb250)**: Partial transfers report downloaded files and
  bytes separately from registered artifacts. Registration errors remain errors
  and cannot substitute mutable host outputs or another attempt's files.

- **Interpreter selection (wb287)**: System-torch shortcuts require compatible
  project/script interpreter evidence; explicit `UV_PYTHON` selections are
  preserved and full version constraints are resolved locally by uv.

- **Ready cloud completion (wb295)**: Orphan recovery preserves successful
  executions whose required artifacts and publication drain are already ready.

- **Retained retry validation**: Incomplete recorded closures refuse admission
  without mutation. Successful queued source refresh clears stale placement
  diagnostics, and standalone strict-memory edits recompute recorded intent.

- **Recovered inventory processes**: Zombie wrappers with current exit status
  drain verified orphan groups before resource reservations are released.
  Conflicting process identities and stale status evidence remain unconfirmed.

- **Rental lifetime and teardown custody (wb273, wb274)**: Reuse respects the
  rental's recorded remaining lifetime; lifetime kills retain infrastructure
  attribution. Destroy acknowledgements remain bound to provider and intent.

- **Completion chronology**: Stale reports cannot stamp a successor's completion
  or rental identity. Corrected launchless completions can settle on later sync
  passes, retaining custody until ingestion succeeds.

- **Native GPU admission**: Recognized NVIDIA branding satisfies broad vendor
  requests without inventing architecture facts. Count shortfalls are
  infrastructure failures; device/class rejection remains separately attributed.

- **Quoted GPU visibility (wb248)**: Empty shell GPU assignments remain device-free;
  quoted device IDs retain their values.

- **Inventory source receipts**: R2 sync ingests capture-token-matched source
  metadata into exact physical attempts, including recent terminal attempts.
  Missing or contradictory evidence does not become verified identity.

- **Startup publication capacity**: Admission waits honor startup deadlines while
  retaining publication custody and allowing unrelated commands to proceed.

- **Rental artifact consumers (wb288, wb290)**: Producer locality does not override
  declared rental/provider placement intent.

- **Autopilot discovery**: Indexed raw candidate bounds precede authoritative
  status projection for history, membership, publication, and telemetry queries.

- **Slurm canonical inputs**: Source writes precede input materialization and
  submission. Pending transfers keep jobs queued without false dispatch failures.

- **Retry source history**: Same-job retries that refresh the submitted closure
  (`weft edit --retry`, `weft job restart`) capture it outside write transactions
  and publish it atomically onto the queued successor. Ended attempts retain
  their submitted pin, execution verification, roots, and warnings. Rejected or
  canceled admission leaves source history unchanged; edit retries retain
  cancellation-aware handling of concurrent database writers.

- **Autopilot historical cost estimates**: launch-duration statistics read attempt
  facts without aggregating unrelated GPU inventory. Cache freshness starts when
  estimation completes, and groups without selected offers skip estimation work.
  Historical eligibility, placement constraints and rental limits are preserved.

- **Inherited GPU reservations (wb292)**: `weft run --from` preserves effective
  reservations without adding headroom again or inventing a device-memory ceiling.
  Explicit ceilings, strict-matching intent and explicit ceiling clears survive
  successive copies and retain precedence over script defaults.

- **Vast.ai account admission**: Provider discovery uses the launcher account's
  native HTTP query when a stored key is available. A stalled CLI account query
  cannot hide that provider's offers, and an API authentication rejection still
  blocks admission. The CLI remains required for its execution operations.

- **Cached offer association**: Planning binds prepared offers to current groups
  by normalized search key. Reordered or deduplicated snapshots cannot lend an
  offer to a different GPU query. Unprepared queries remain unknown without a
  provider call, and keyed readback retains partial-provider errors.

- **Pinned-closure input delivery**: Inventory queue entries carry declared
  producer `--needs` as exact published objects for staging into the verified
  per-job runtime before setup and execution. This applies to pinned closures
  on SSH hosts and to legacy R2-isolated dispatch. Pinned closures and R2-pull
  jobs skip canonical shared-directory pre-staging. Rebuilt pinned queue entries
  retain structured needs, including inventory-produced inputs. Pending, unknown,
  and failed publications still block dispatch; runner capability gates apply.

- **Cloud source receipts (wb266)**: Positively admitted rental source mounts
  publish their exact manifest identity through the native token-bound
  `.meta`/completion receipt. Targeted `weft sync JOB` and background completion
  sync ingest that evidence into the physical attempt, including settled
  terminal attempts with retained results. Exit status and artifacts supply no
  source verification; missing legacy receipts remain pending and contradictory
  pins remain unverified. Pending source evidence creates no extra cleanup hold.

- **Pinned source admission (wb277)**: Setup prewarm and execution verify each
  source pin while acquiring its active-use hold under the same gate used for
  destructive source updates and restoration. Active roots remain protected;
  an admission failure releases every earlier mount hold.

- **Recent terminal-job history**: Placement history limits candidate jobs with
  an indexed ended-attempt lookup before resolving authoritative attempts.
  Newer running attempts, tombstones, status filters, and ordering still use
  the current job view rather than stale historical attempt rows.

- **Guarded script environments (wb265)**: GPU-admission and staged-input
  guards remain active during execution while environment analysis uses the
  submitted command. Guarded PEP 723 scripts retain their interpreter, lock
  policy, and local dependency sources during preflight, without requiring
  an unrelated project environment.

- **Offer-planning preparation**: Repeated offer evaluations reuse immutable GPU
  catalogue aliases instead of expanding the catalogue for every eligibility
  check. The cache is bounded and keyed by exact provider labels; each target
  retains its own mutable aliases, and GPU eligibility rules are unchanged.

- **Inventory job secrets**: Initial queue dispatch resolves stored secret
  references before publishing the execution request, matching rental and queued
  update behavior. Missing or unreadable secrets refuse dispatch; persisted job
  definitions retain references rather than credential values.

- **Runtime cleanup (wb257)**: Isolated runtime trees with read-only directories
  are removed under an attempt-generation fence. Failed removals retain durable
  cleanup-only retry debt; restart preserves committed ready or failed reports
  without repeating transfers or completion markers.

- **Inventory dispatch during placement**: The daemon synchronizes inventory
  hosts independently of provider discovery and placement. Assigned queue jobs
  retain their refresh cadence while a placement pass is in flight; shutdown
  cancels and joins the host-sync worker before closing its database.

- **Database snapshot retention**: `weft db gc` and automatic rotation count
  only standard-named standalone snapshots. Databases with SQLite sidecars
  are reported and retained outside the keep count; unrelated files are untouched.

- **HF credential probe edge policy**: `secret hf-access` follows the local-secret
  command boundary and reports that restriction explicitly on edge clients.

- **CPU-only rental preflight (wb282)**: An automatically assigned GPU does not
  require a CUDA probe for a job without GPU intent. Declared GPU requirements
  and explicit device selections retain CUDA preflight.

- **Multiline command exit capture (wb245, wb286)**: Inventory jobs preserve
  shell statement boundaries when commands end in a newline, semicolon,
  comment, or here-document delimiter, and record the command's exit status.

- **Headless inventory-first placement**: The always-on autopilot considers
  eligible inventory hosts for ordinary queued jobs before rental planning,
  preserving dependency barriers, rental-only tags, provider pins and placement
  constraints. This autopilot pass leaves dependency-blocked jobs unassigned.

- **Inventory retry placement**: Queued retry intent on a closed attempt remains
  discoverable despite its historical host. Inventory assignment opens one fresh
  attempt transactionally, preserving history, source pins and submission limits.
  Zero-valued end timestamps remain unknown without reopening terminal attempts.
  Legacy rental host names retain their classification; stop intent also works
  for terminated rental targets.

- **Source inspection stream deadlines**: Source listing, reading, and diffing
  bound metadata requests and stalled I/O instead of aborting a progressing
  archive after two minutes. Command cancellation reaches in-flight reads.

- **Partial queue dispatch diagnostics (wb285)**: A per-job staging or
  publication failure is reported without claiming the host's entire queue
  failed to dispatch. Independent eligible jobs continue through the same pass.

- **Artifact retrieval timeout coverage**: Direct cloud metadata and initial
  response-header waits honor `artifact get --timeout`. Byte progress keeps
  resetting the transfer's idle clock; stalled transfers retain atomic output
  publication and cancellation, without imposing a total-duration cap.

- **Dependency submission identity**: `weft run --idempotency-key` retains
  one job through repeated `--after` and `--after-any` submissions and honors
  permanent admission fences. Lookup observes job bindings and fences from one
  ledger snapshot; concurrent job removal reports unknown submission status.

- **Pinned source inspection**: `weft source cat`, `ls`, and `diff` inspect
  recorded cloud and inventory source pins, including drafts without an
  attempt. Root mounts and diverted blobs resolve from immutable provenance,
  independently of launch bootstrap files or the current checkout.

- **Managed daemon upgrade liveness**: Daemon freshness follows its active
  executable rather than timestamps of unrelated CLI copies. `just install`
  activates the Go-installed CLI even when `PATH` prefers another release.

- **Explicit input clearing (wb280)**: `weft edit --clear-inputs` persists an
  empty selection for draft and queued jobs. Project declarations, script
  declarations, and inferred Hugging Face inputs stay suppressed through
  metadata refresh and retries; producer-artifact dependencies remain intact.

- **Artifact dependency readiness**: Repeated ready publication entries for
  the same attempt-scoped object resolve to one binding. Conflicting object
  keys, mixed readiness states and repeated entries without a bound key remain
  ambiguous and block admission.

- **CLI input overrides (wb263)**: Explicit `--input` declarations replace
  script-inferred inputs while retaining project-level declarations. Requeues
  and retries preserve that replacement and refresh placement metadata.

- **Command-scoped observed-input history**: Malformed historical input
  metadata blocks estimates for its matching command, while unrelated command
  histories remain usable. Interrupted database reads still invalidate the
  complete pass snapshot.

- **Confirmed rental death and stale phases**: Reconciliation gives positive
  provider-death evidence precedence over a retained running phase. Terminal
  job outcomes remain intact, and queued members follow the normal recovery
  policy. Unknown provider observations do not establish death.

- **Tool-launcher project bounds**: `uvx` commands that may launch uv retain
  conservative project-environment resource bounds. Third-party tools with
  known isolated execution remain independent of the project environment.

- **Script-owned torch preflight (wb264, wb265, wb267)**: Direct uv scripts
  retain their submitted interpreter flags, exact inline dependency metadata,
  relative sources, and frozen script lock during the CUDA probe. The probe
  executes trusted code without running the experiment or modifying its files.

- **Benchmark idle admission (wb276)**: GPU benchmarks wait for consecutive
  idle observations before assignment and again after setup. Telemetry arriving
  after cancellation or a deadline cannot admit the command. Wall-time expiry
  retains its user-job classification and lets the next eligible job proceed.

- **Logical job status and attempt history**: Active listings, status and detail
  presentations use the current logical job status from the database. Failed
  historical cloud attempts remain diagnostic evidence and do not turn a fresh
  queued retry into a terminal row.

- **Source updates preserve admitted job inputs (wb277)**: Agent workdir
  replacement and job admission are serialized after source downloads finish.
  An update refuses a root acquired during preparation, preserving its staged
  named assets without blocking unrelated admission on remote transfers.

- **Autopilot liveness under read-pool pressure**: Passes reserve heartbeat and
  release capacity before claiming ownership. Shutdown cancels outstanding
  heartbeat work and reports release failures to the caller.
- **Pass-scoped placement disk reads**: Initial, per-job and candidate estimates
  share historical disk readings, observed inputs and payload sizes without
  sharing group-specific floors or ceilings. Failed or incomplete reads abort
  preparation; each new pass refreshes its facts.

- **Evidence-bound CUDA mismatch diagnosis (wb242, wb262)**: Image/wheel
  incompatibility requires an explicit conflict in one diagnostic line.
  Package-install output followed by an unrelated application failure does not
  establish a CUDA version conflict. Concrete NVIDIA driver failures retain
  their driver-specific diagnosis.

- **Instance billing JSON, job-list `started`, and payload stdout (wb244,
  wb246, wb252)**: `weft info wi... --json` and `weft instance info --json`
  expose lifetime and billing evidence (`launched_at`, `ended_at`,
  `uptime_seconds`, `rate_usd_per_hour`, `cost_usd`, with
  `rate_basis`/`cost_basis` provenance). These additive nullable fields in
  `weft.instance.gpu-probe/v1` report unknown evidence as `null`, not zero.
  Job-list JSON `started` is the recorded execution start, or `null` when no
  start was recorded. `weft artifact get wj... payload:NAME -o -` streams
  verified payload bytes to stdout without creating a file named `-`.

- **Standalone uv script setup ownership (wb260)**: A PEP 723 script launched
  through the pinned `uv tool run --from uv==VERSION uv run ...` form skips
  irrelevant project `uv sync`. Unproven tool launchers (other distributions,
  extra tool options, dynamic values) are treated as possibly importing the
  project environment, so they keep project setup and project CUDA/driver
  bounds. Compound commands and commands that run project Python also keep
  project setup.

- **Explicit CPU submissions (wb255)**: `--gpu cpu`, `--gpu-class cpu`, and
  PEP 723 `gpu = "cpu"` are recorded the same way as a job that requests no
  GPU. That holds for `weft run` (including `--from` and `--after`), `weft queue
  add`, drafts, and retries. Persisted requests have no `cpu` GPU class or
  default GPU memory reservation. Torch CUDA/driver submission gates treat the
  request as GPU-agnostic, so CPU-only and Apple hosts stay eligible. CLI CPU
  intent overrides script GPU settings. Weft rejects a CPU
  selection combined with an explicit GPU count, GPU memory, `cpu>=NGB`, a GPU
  class, or a nonempty `CUDA_VISIBLE_DEVICES`. Job edit commands refuse the
  `cpu` selector. Torch-project bounds still apply on NVIDIA hosts. Real NVIDIA
  requests and the `cpu-intensive` tag are unchanged.

- **Placement preparation and scoped status isolation**: Scoped job fingerprints
  use a separate, single-connection read-only pool and bounded, coalesced checks.
  Historical disk lookups use a composite project/command index to avoid
  repeated full jobs-table scans.
  Queue, input-size, payload and disk-history reads honor the placement
  preparation context. Cancellation discards partial estimates and releases the
  autopilot slot without changing job resource requirements.

- **Bounded cloud supervision**: Stale-heartbeat SSH probes honor the
  reconciliation deadline even after connecting. Vast instance lookups consume
  the owner-scoped per-instance API directly, preserving explicit absence when
  the provider CLI cannot format a missing instance, including environment-only
  launcher credentials. Observed terminal instances avoid redundant destruction;
  bootstrap expiry still requests idempotent destruction when a per-ID miss
  could be transient. Unknown observations retain their existing safety checks.

- **Offer-filter stage attribution (wb268)**: Placement diagnoses distinguish
  authenticated execution-target exclusions (`filter_stage: authorized_target`)
  and platform rejections from GPU memory rejections. Unreported provider GPU
  memory is identified as unknown capacity and fails closed under a memory
  floor. GPU eligibility rules and authenticated target grants are preserved.

- **Terminal instance reset contention**: Terminal resets and capped
  Torch-preflight annotations derive job status only for instance-associated
  candidates, reducing SQLite writer hold time as job history grows. Current
  attempt authority, cancellation and infrastructure retry limits remain enforced.

- **Processed-tag and edit-retry write contention (wb254, wb256)**:
  `weft job mark-processed`/`mark-unprocessed` (daemon and direct) and the
  refreshed source-closure write of `weft edit --retry` wait for a concurrent
  SQLite writer until the caller's context ends, retrying only that write.
  Tag changes apply to the tags current at commit, preserving concurrent tag
  changes. A canceled or expired caller returns promptly, makes no later write,
  and leaves the job's original command and source unadmitted.

- **Stale placement-reason write contention (wb236)**: Candidate discovery runs
  outside write transactions. Cleanup rechecks each job's current placement and
  reasons before a per-job commit, allowing other metadata writers to commit
  between updates and preserving live placement blockers.

- **Lifecycle-hook write contention (wb236)**: Hook dispatch applies its deadline
  to database connection waits, lock acquisition, and event materialization.
  Durable cursors scan bounded event windows and release the SQLite writer
  between chunks. A claim that expires leaves work pending; a committed claim
  completes its hook invocation, which can overrun the dispatch budget.
  Focused transition notifications claim only their job's deliveries.

- **SQLite write contention during rental admission and job holds**: Wait for
  concurrent writers when creating rental batches or changing hostless job
  intent, including draft and cancel requests. Retry only the atomic database
  write, preserving the original cancellation timestamp.

- **Rental-only launch preflight**: Skip inventory loading and host probes when
  every selected job has `rental` (including its `cloud` alias), while retaining
  inventory placement for mixed batches.

- **Rental completion and diagnostic cleanup (wb236)**: Publish captured
  execution completion before optional diagnostic transfers. Per-job diagnostic
  shutdown shares a 30-second cancellation budget, including telemetry,
  progress cleanup, and opslog slot acquisition. Required outputs retain their
  publication and custody barriers; completion alone does not assert readiness.

- **Concurrent named-asset publication (wb241)**: `weft data publish` retries
  SQLite lock contention during metadata registration, without repeating blob
  checks or uploads. Cancellation stops the retry; a success receipt requires
  durable registration.

- **Host discovery enrollment (wb239)**: `weft host discover` and `weft host setup`
  retain capabilities, agent concurrency limits, and operator settings when
  refreshing hardware. Discovery refuses unreadable or malformed inventory files
  without overwriting them.

- **CPU-only execution on GPU rentals (wb237)**: An explicit empty
  `CUDA_VISIBLE_DEVICES` remains empty through setup and the user command.
  The runner skips automatic GPU assignment and Torch CUDA preflight for
  that CPU execution mode, while preserving fail-closed CUDA checks for
  GPU-visible jobs.

- **Consistent rental cleanup evidence**: Text and JSON instance audits require
  a fresh provider absence observation and a successful teardown bound to the
  same provider instance before reporting `gone`. Missing or mismatched
  teardown identity remains `unknown` in both formats.

- **Cached job-list projections**: One-shot listings and hub-published job views
  read cached ledger state without probing remote queues. `--sync` includes
  live queue-blocking diagnostics; `--no-sync` overrides it.

- **Queue writer availability**: Queued, draft, and mirrored submissions resolve
  repository ownership before acquiring the SQLite writer lock. Slow VCS
  discovery leaves unrelated job updates available, while initial lifecycle
  events retain canonical ownership and submitter metadata.

- **Scoped Go formatting**: `just format` passes its file and package arguments
  to the formatter, keeping unselected files untouched. Calling it without
  arguments formats the project.

- **Job list visibility** (wb132): Default listings include all matching jobs
  within the recency window, so newer history cannot hide active work behind
  a 50-row cap. Explicit limits remain newest-first, and edge readers enforce
  published row bounds.

- **Unknown queue admission diagnosis**: Queue status no longer infers that a
  queued job is blocked by a running peer solely from peer job rows. The
  reported blocker remains the job's own runner admission reason; stale
  publication continues to report queue progress as unknown.

- **Recovered worker finalization** (wb134): Recovered attempts release
  scheduler capacity before publication handoff and completion callbacks, while
  graceful stop drains outstanding finalization and publication. Terminal
  recovery rejects malformed, stale, or live-process status evidence; recovered
  output publication preserves a durable, precise attempt cutoff and skips
  convention outputs when no safe attribution window exists.

- **Independent GPU capacity and workload memory**: Combining a selector such
  as `--gpu 'nvidia>=24GB'` with a separate `--gpu-mem` preserves both requests
  through placement, reuse, retry, restart, and queue admission. Physical
  capacity uses total VRAM; the effective workload reservation still requires
  live free VRAM. A lone `>=` selector retains its conservative admission gate.
  Queue control commands remain readable by older agents during upgrades.

- **Rental host filtering**: `weft job list --host wi...` matches the displayed
  rental instance target, including typed and legacy job assignments. Search
  and ordinary list queries apply the same match before the final result limit.

- **Vast launcher credential authority**: Vast CLI operations and balance probes
  resolve the same launcher credential: the stored `vast` secret when present,
  an error when the credential store is unreadable, and the CLI's config-file
  fallback when nothing is stored. CLI operations receive the credential through
  the public `VAST_API_KEY` environment option, never argv. Credentials are
  resolved per invocation, and diagnostics redact key text.

- **R2 credential failure visibility**: Broken `secret:` references and unreadable
  credential stores produce structured warnings in nonverbose background sync,
  and cloud sync results carry the failures in their warnings. Unrelated
  providers still sync; missing R2 evidence cannot establish job completion or
  artifact absence.

- **Scoped R2 doctor probes**: `weft secret doctor` probes `[r2.rental]`,
  `[r2.inventory]`, `[vastai.r2.rental]`, and `[vastai.r2.inventory]` key pairs
  against their parent table's account and bucket. Pairs remain isolated by
  table family, and `edge.inbound`/`edge.view` retain their own endpoints.

- **Vast key-file migration safety**: Migration removes the Weft-owned key file
  only when its contents match both the planning snapshot and the inventoried
  value verified in the store. Files rotated during planning remain in place.

- **TOML migrated lines keep trailing comments**: `weft secret migrate`
  preserves the spacing and inline comment after the closing string token on
  migrated `config.toml` credential lines. A `#` inside a quoted value is
  value text, not a comment delimiter; multi-line and non-string values are
  still refused, and the edited file is still re-parsed and verified before
  anything is written.

- **Publication JSON receipts**: `weft data publish --json` emits a
  `weft.data.publish.v1` receipt after the asset is uploaded or confirmed present
  and registered, including its content hash, size, and upload/reuse outcome.

- **Failed-job declared artifacts**: Reconcile `--produces` and `--output`
  declarations after unsuccessful commands as well as successful ones, retaining
  declared results when a script replaces its artifact manifest during execution.

- **Cloud artifact stdout delivery**: `artifact cat` and `artifact get -o -` now
  emit cloud artifact bytes while the download is in progress. Eligible small,
  terminal-job downloads are teed to a temporary cache file and published only
  after a successful complete transfer; failed transfers leave no partial cache.

- **Sealed artifact destinations**: Default `artifact get` and output sync fall
  back to the durable, attempt-scoped local artifact cache when the working
  directory is not writable. Explicit output paths and stdout streaming retain
  their existing behavior; nested paths and attempt attribution are preserved.

- **Failed attempt completion markers**: Post-job publication drain preserves
  the command or prewarm exit code in attempt-scoped completion markers.

- **Wall-time enforcement**: Queue runners enforce expired deadlines before starting a command and record `wall_timeout` with exit code 124.

- **Cancellation and rental reuse**: Database upgrades preserve canceled,
  killed, and draft requests when destroying rentals orphan queued attempts.
  Explicit draft launches activate the job; reuse receipts and counts include
  only jobs whose launch claims succeeded. Local queued cancellation records
  its request timestamp.

- **GPU memory constraints**: Hardware predicates such as `nvidia>=24GB`
  specify a minimum without imposing a 24GB maximum. Explicit ceiling clears
  survive script-metadata reloads; ceiling edits invalidate placement blockers
  and cannot change running jobs.

- **Isolated Torch preflight**: PEP 723 script environments determine their own
  minimum GPU compute capability. An unresolved script release does not borrow
  the project's Torch minimum.

- **Queue observation metadata**: CPU sampling preserves the age of unknown
  writer observations. Unobservable writers preserve terminal and pause
  requests; unresolved reasons distinguish unknown ownership from confirmed
  absence.

- **Artifact authority and transfer failures**: Direct publication lookup follows
  the selected attempt. Directory dependencies match path descendants rather
  than manifest-name aliases. Cloud sync rejects ambiguous suffix mappings,
  prefers exact paths, and retains declared-payload failures even when other
  outputs can be downloaded.

- **Read-only dashboard refresh**: Unscoped views and disconnected scoped views
  retain periodic database refresh; connected scoped views follow feed events.

- **Bootstrap failure reporting**: Source download, extraction, and helper
  failures stop startup and publish the failed stage.

- **Allium version bounds**: Prereleases use release precedence and build
  metadata does not affect the supported-version range.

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

