# Sync Architecture

Source trees, data inputs, and results move between the laptop, on-prem hosts,
and cloud instances. Authoritative behavior lives in
`specs/source-data-sync.allium` (source snapshots, provenance, prestaging)
and `specs/upload-drain.allium` (agent-side result uploads).

## Inventory queue transport

Inventory hosts normally receive queue commands by direct SSH append. A host
configured with `queue_transport = "r2_pull"` instead uses a host-addressed R2
mailbox under `inventory/v1/hosts/<host>/`. The controller writes versioned
command envelopes to `inbox/`; the host daemon, using outbound access only,
appends each command to the same local JSONL queue used by SSH dispatch, writes
an acknowledgement, and removes the inbox object. Delivery is at least once;
queue operations and attempt IDs provide idempotence across a crash between
the local append and acknowledgement.

The daemon also replaces `state.json` with a timestamped runner-state envelope
every two seconds. The controller accepts it only while fresh and treats a
missing, malformed, wrong-host, wrong-version, or older-than-30-seconds snapshot
as unknown. It never infers an empty queue from stale R2 data. Completed jobs
continue through the existing inventory result markers and completion records.

This transport does not perform placement and does not introduce a relay: the
controller still owns the job database and writes directly to the selected
host's mailbox. It reuses the submit-time R2 source closure described below, so
dispatch requires neither SSH nor rsync. Published producer `--needs` are sent as
structured `ArtifactNeeds` and materialized in the isolated runtime. Dispatch
requires the runner's artifact-need capability and producer-artifact version;
unavailable producer publication blocks dispatch. Only legacy shared-tree
execution uses canonical direct-host staging.

### Agent identity and queue compatibility

The queue runner writes three identity fields to `default.state.json`: its
source fingerprint, the highest queue-command protocol it understands, and the
state timestamp. Direct SSH status probes and R2 runner-state envelopes cache
these fields in the local database. Successful agent deployment verification
separately records the fingerprint that ran after installation. The deployed
and running observations have independent timestamps; a missing observation
means the controller has not confirmed that fact.

Host sync records an R2-pull runner's published state before any reconciliation
stage (deferred queue operations, job observation, publication settling,
dispatch), so a slow or stalled later stage cannot keep the cached running
observation from advancing. SSH host sync similarly records status freshness
after active-job observation, before restart discovery and later maintenance;
maintenance completion updates contact time only. Restart discovery treats
successful empty recent-file results as no candidates and lookup errors as
unknown, and processes at most ten jobs per pass with stop checks. A completed
runner entry for the same terminal attempt is not harvested again.

A missing telemetry stream is settled only when the exact attempt's completion
seal is observed before and after the remote existence probe. The persisted
reason records that it was "absent on host at <time>"; it does not claim the
stream was never produced. Missing streams without a seal remain unknown and
use persistent capped exponential retry backoff. When a host misses the caller's
host budget (30
seconds for the daemon) it is reported as unknown for that pass, never as
unreachable. The sync itself may continue so dispatch work already under way
can finish, but only within the normal ten-minute host-sync bound, which
starts when that host's sync begins; at that bound, or on daemon shutdown, its
context is canceled and it stops at its next stage boundary or cancelable
statement. A later pass does not start a second sync of the same host until
that sync has actually returned, so abandoned syncs cannot accumulate and
compete with placement for the database pool. A stale runner
observation means the controller has not recently confirmed the runner; it is
never treated as evidence that the host or runner is down.

The independent inventory worker starts the same ten-minute context before
checking deployment retry state or acquiring its host lease. Its cached-agent
queries, lease acquisition and `SyncHost` share that context. Lease cleanup
uses a separate five-second budget so an expired work context can still release
the owned lease without waiting indefinitely for a database connection.

Every new queue command carries `protocol_version`. Version 0 is the legacy
unversioned schema. Writers select the minimum version required by the operation:
base commands use 1, GPU-capacity constraints 2, queued updates 3, queued-source
adoption 4, and fenced handover-stop commands 5. These command versions are
distinct from the mailbox envelope's v1 schema.
The controller requires observed compatible runner state before dispatch.
An older observed protocol requires `weft queue update HOST`. Missing state
leaves compatibility unknown: inspect `weft queue status HOST`, start a stopped
runner with `weft queue start HOST`, or diagnose state publication/transport.
A newer unsupported command leaves the runner cursor in place and exits with a
compatibility error rather than discarding the command.

`weft host agent-status` projects the cached observations for every inventory
host without contacting any host. `STATUS` describes the host independently of
the caller's checkout: `current` means the recent running identity matches the
verified deployed identity and the runner protocol is compatible; a mismatch
is `stale`, while missing deployment evidence or an old runner observation is
`unknown` or `stale-observation`, respectively. Observations remain fresh for
ten minutes, allowing one skipped five-minute quiet sync pass.

`LOCAL SOURCE` separately compares the checkout's desired fingerprint with the
verified deployed fingerprint (falling back to the observed running identity
when deployment has not been verified). It reports `matches`, `differs`, or
`unknown`, so changing worktrees cannot change the host verdict. JSON schema
version 3 includes both verdicts, source timestamps, and deployment diagnostics.

Failed build, deploy, verification, runner start, and runner restart attempts
are stored in the host-agent row with an attempt count and next retry time.
They do not overwrite positive deployment or runtime observations or change
the host verdict. The host-sync worker retries when the backoff expires or the
desired source fingerprint changes. The daemon selects recovery hosts from
persisted failures at startup and every 30 seconds, including idle R2-pull
hosts without queued payloads.

Source discovery runs in worker goroutines outside the scheduler lock and
event loop. Eligibility is checked again under the process-held per-host
deployment lock; concurrent ticks cannot bypass backoff. Automatic startup
and manual deployment share that lock through runner recovery. Explicit
full-sync requests remain pending for the next pass. An outstanding failure
requires a runner start or restart even when the installed binary matches
the target.

## Source sync: the working tree, not commits

Weft ships the working directory's **filesystem state**. Uncommitted edits are
included; files that exist only in another git/jj revision are not. This
is the single most common source of "works here, fails there" confusion; see
`docs/guides/workflow-guide.md` § "Source sync".

The submit-time source closure is the execution identity on every queue-runner
target:

- **Inventory queue runners** (`internal/ops/host_sync.go`): jobs with a
  submit-time pin receive the complete source manifest in their queue payload.
  The agent verifies the manifest hash and each canonical-tar hash, downloads
  every root and diverted blob, and runs from a per-job directory. Changes to
  the submitter's working tree after `weft run` therefore cannot change the
  executed source. Queue runners that predate manifest support fail closed on
  the closure-receipt compatibility key rather than running a partial root.
  Rows created before submit-time pinning retain the legacy rsync path with
  `DefaultExcludes`, `.gitignore`, and `.weftignore`.
- **Cloud** (`internal/sync/r2upload.go`): submission captures and uploads an
  immutable source manifest before the job row becomes visible. After `local:` overlays are applied,
  eligible regular files of at least 8 MiB are diverted into raw content-addressed
  `assets/<sha256>` objects. The residual tree becomes a deterministic gzip
  tarball (`tarball.go`, with zeroed mtimes/uids so identical trees have the
  same canonical tar stream), stored as
  `sources/v2/sha256/<canonical-tar-sha256>.tar.gz`. The gzip representation is
  produced in parallel but is not the identity. Large-file hashing and gzip
  use at most half of `GOMAXPROCS`, reduced further by the host's one-minute
  load average so source staging leaves capacity for other processes. Both
  object kinds are deduped by existence probes. Bootstrap and agent refresh
  extract the tarball, materialize each blob at its root-relative path, and
  verify each raw blob's SHA-256.
  Symlinks whose targets resolve within the root remain in the tarball.
  Out-of-root links (absolute targets, or relative ones leaving the tree)
  are dereferenced at creation: the target's content is snapshotted as
  plain entries under the same source excludes as in-tree entries, so
  trees that vendor out-of-tree content as absolute
  symlinks (e.g. `~/.claude/skills`) produce self-contained archives
  instead of failing extraction on the remote host. Extraction still
  rejects tar-slip entries (absolute paths, `..` escapes, and out-of-root
  symlink targets; see `archive.go`).
  Fresh launches and instance reuse consume the stored per-job manifest. Rows
  created before submit-time pinning have no pin and retain dispatch-time
  snapshot derivation.

  Attempts submitted by older clients retain their exact
  `sources/<gzip-sha256>.tar.gz` v1 key in bootstrap and manifest metadata.
  Retrieval consumes that recorded key verbatim; v1 objects are not rekeyed or
  deleted as part of the v2 transition.

Slurm dispatch uses the canonical shared working directory. Explicit host backend
configuration takes precedence over a queued row's queue-runner default. All
source writes, including sibling roots and extra paths, finish before declared
inputs are materialized and before any `sbatch` submission. A source write
invalidates readiness for every input destination it may modify, even if a
satisfied marker remains or replacement bytes have the same size.
Foreground queue admission and background reconciliation both enforce this
ordering. Source-sync or canonical-input inspection failures leave the job
queued without calling `sbatch`.

Canonical-input readiness is scoped to both marker and destination. A transfer
owned by another process leaves the consumer queued without feeding dispatch
failure backoff. Incomplete or malformed destination probes block staging rather
than treating missing observations as confirmed file state.

Replacement-publisher canonical staging validates the selected publisher's
current authoritative publication before probing. Its existing satisfied marker
keeps `0` on the first line and adds a destination-scoped identity/bytes SHA-256
row below it. Updating one destination preserves other trees' rows under the
existing host/marker lease, avoiding alternating transfers between consumers.
The identity binds the publisher, immutable need, destination, and exact
physical-attempt payload key. An unchanged publication with positively observed,
matching destination bytes needs no further download or SCP. A publisher,
attempt, or payload-key change, missing destination, or source overwrite forces
re-staging; same-size overwrites with preserved timestamps are detected by the
destination digest, including after a failed earlier sync. This costs a local
read of the destination on reuse, not a large network transfer. Hosts need
`sha256sum` or `shasum -a 256`; checksum failures never certify readiness.
Ordinary non-replacement needs retain their marker-first path and do not acquire
a completion or R2 requirement when already staged. Source-isolated admission
and producer version-selection ordering are unchanged.

Before hashing or object-cache probes, the client captures every selected
source root and external symlink target into private staging directories.
Declared local inputs are overlaid into the primary root. Hashing, packaging,
and blob uploads then read only that captured closure, so subsequent edits to
the working tree cannot change the bytes being uploaded. A changing tree is
observed as its files are captured, without whole-tree atomicity. Streaming
fallback can observe concurrent in-place writes while a file is being copied.

Staging prefers the source filesystem. On macOS, regular files use descriptor-
based APFS copy-on-write clones with distinct inodes. Unsupported cloning and
cross-device copies stream from the same opened source descriptor instead.
Permission, disk-full, and unexpected I/O failures abort capture. If the source
filesystem cannot host a private staging directory, the client uses its normal
temporary directory. Private holders use the reserved `.weft-source.*.sha256`
metadata namespace; source walks and local overlays omit concurrent holders.
Cleanup runs after upload, receipt reuse, or failure, with failures logged.

Cloning reduces the initial local data copy. Hashing reads all selected file
contents; compression reads the residual tree. Missing objects are uploaded in
full. On filesystems without clone support, staging requires space for copied
contents. APFS retains shared blocks
until the capture is removed, and edits during capture can allocate new blocks.
Canonical tar modes, content hashes, object keys, exclusions, and blob-diversion
eligibility are independent of the staging mechanism.

**Size cap**: `MaxSourceTarballBytes` (500 MiB) bounds the uncompressed
residual tarball, after large-file diversion. Overflow errors
(`ErrSourceTooLarge`) are overlay-aware and explain that the remaining small
files must be reduced; overlays deliberately bypass excludes.
`EstimateCloudSourceTarballBytesWithInputs` provides the same residual answer
without staging copies, used by pre-claim validation in the reuse path.

**`local:` input overlays** (`extras.go`, `r2upload.go`): declared
`local:path` inputs are staged into the snapshot even when gitignored, with
path-escape rejection. Overlay contents are counted once.

## Provenance

`ComputeSourceSHA256` hashes the canonical uncompressed tar stream, so anything
that changes snapshot content (including symlink targets) changes the hash
without tying provenance to a particular gzip encoder. Two markers record what
was synced (`provenance.go`):

- the **rolling** per-working-dir marker (`.weft-source.sha256`),
  overwritten by any sync to that directory; and
- the **per-job** marker (`.weft-source.<job>.sha256`), written at dispatch
  so a peer job re-syncing the same directory cannot invalidate this job's
  preflight.

For pinned inventory jobs, the queue runner's preflight
(`internal/runner/runner.go`) verifies and materializes the immutable manifest.
For legacy rsync jobs, it verifies the per-job marker against the queued SHA;
persistent mismatch escalates the job to the older single-tarball
**R2-isolated dispatch** fallback.

Rental jobs never run in a shared project tree. Every physical attempt
(initial launch, reuse, move, retry, hedge, packed slot) gets an exact-attempt
tree, `/workspace/.weft/attempts/job-<job>-run-<run>/`, built by one
constructor (`internal/cloud/attempt_workspace.go`). The project root is
extracted to `<tree>/<project basename>` and sibling roots sit next to it, so
`../<sibling>` paths resolve the same way they do on the laptop. Setup
(`.venv`), staged needs, `WEFT_PAYLOAD_DIR` (`<tree>/.weft-payloads`), the
command, and publication all stay inside that tree. Source keys and hashes
remain the immutable, content-addressed cache identities. Only extraction
roots are per attempt, so equal pins for different jobs are extracted twice.
The agent removes a tree as one unit after its command, setup prewarm, and
publication readers have released it, and never while publication ownership is
unknown. A payload without a positive physical run ID is rejected rather than
given a shared or job-only directory. The exact-attempt layout was introduced
in control-plane protocol 6; current agents advertise protocol 7, which adds
FlashInfer workspace isolation. Reuse admission requires the current
`controlplane.AgentProtocolVersion` floor.

Pinned rental jobs use the same native completion/source receipt protocol. The
campaign manifest carries the submitted manifest hash and root count. Only
after exact mount admission succeeds does the native runner write the admitted
identity to `<job>.meta`; `<job>.completion.json` binds that sidecar to the
physical attempt with its run ID and completion-capture token. Cloud completion
sync records the sidecar through `db.RecordAttemptSourceExecution` rather than
inferring verification from exit zero, uploaded artifacts, or an instance
completion manifest. `weft sync JOB` also recovers retained receipts for
terminal attempts whose execution metadata is already settled. Source receipt
recovery uses the normal results-retention policy; pending source evidence
does not create an additional cleanup hold. Historical executions without a
structured sidecar remain pending or legacy-unverifiable. `weft sync JOB` can
recover a published receipt while it remains available; no sync lane invents
positive evidence for legacy captures.

Inventory source and GPU observations require an explicit physical run ID.
Native SSH active-status records carry the runner assignment's ID in a
versioned `run-v1` suffix. The structured source block is emitted only when
the sidecar's `run_id` matches that assignment; new job metadata includes this
ID, which also binds single-job GPU observations. Unbound legacy metadata
supplies neither fact. A matching source hash alone cannot identify the
current attempt. Source ingestion compares against that attempt's current
submitted pin and patches only execution fields; GPU ingestion patches only
its device assignment. Both preserve unrelated and unknown metadata fields.

A submitted pin without a worker receipt remains pending even after the job
ends. Completion does not establish a legacy execution or verified source;
the matching physical receipt supplies that evidence when it is ingested.

## Data inputs

Declared inputs (`--input`, `[tool.weft] inputs`) drive prestaging before
dispatch: HF models rsync from a donor host or download directly
(`internal/prestage`, `internal/dataloc`); artifacts and checkpoints resolve
through R2 (`internal/r2resolve`, `internal/cloudneeds`). On-prem staging of
cloud-produced artifacts is implemented; the reverse (host→R2 staging for a
cloud consumer of an on-prem artifact) is specified but not yet implemented
(`CloudDataStagingViaR2` in the spec).

## Results and the upload drain

Inventory hosts retain attempt-scoped outputs and can publish them through R2
when configured. Rental agents upload results to R2 under
`jobs/<id>/runs/<run>/`, including artifacts, convention outputs, logs, and
completion/publication records.

The agent-side **upload drain** (`internal/r2upload/drain.go`,
`cmd/agent/upload_drain.go`) supervises each rclone upload with five gates:
never-started, mid-transfer stall, heartbeat, slow-pace, and an absolute
ceiling. A failed drain writes an `upload-failure.json` marker carrying the
`StallKind` discriminator (`never_started` / `mid_transfer` / `heartbeat` /
`slow_pace`) that `weft log` and `weft instance diagnose` render. The marker
is written **before** any self-destruct decision; consecutive stalls trip an
instance self-destruct so a network-dead rental doesn't burn money.

The default ceiling starts with a one-minute baseline and source bytes at
256 KiB/s, then adds 100 ms for each object check or transfer in rclone's
discovered workload. The combined budget is capped at 15 minutes. Increasing
completed checks or transfers resets the progress watchdog; discovery alone
does not. Pace uses completed byte and file work, so checking already-uploaded
objects can progress with zero transferred bytes. Without completed file work,
the default slow-pace threshold is 64 KiB/s after a two-minute warmup.

The steady-state progress timeout is 30 seconds, the initial no-progress
allowance is five minutes, and the stderr heartbeat timeout is one minute.
Repeated unchanged stats keep the heartbeat alive but do not count as work.
The absolute ceiling applies even while counters continue advancing.

Benchmark-tagged jobs get a global upload barrier so background uploads
finish before the next job starts. Inventory runners that reuse a directory
also keep the per-workdir barrier (`SharedWorkdirUploadBarrierBeforeNextJob`).
On rentals each attempt has its own tree. A later attempt of the same job
instead waits at the same-job publication gate
(`SameJobPublicationGateBeforeNextAttempt`), because the runner's artifact
manifest is job-scoped.

## File map

| Package | Role |
|---|---|
| `internal/sync` | Snapshot/tarball/extraction, rsync source sync, `local:` overlays, provenance markers, size estimation |
| `internal/syncorch` | Orchestrated sync passes: cloud result ingestion, completion markers |
| `internal/cloudsync` | Cloud-side sync helpers |
| `internal/r2upload` | Upload drain, stall detection, failure markers |
| `internal/r2`, `internal/r2keys`, `internal/dataplane` | R2 client and key conventions |
| `internal/inventoryqueue` | Versioned host-addressed inventory mailbox and runner-state protocol |
| `internal/prestage`, `internal/dataloc` | HF asset prestaging and locality |
| `internal/ops/host_sync.go` | Dispatch-time source/data staging for on-prem queues |
| `cmd/agent/upload_drain.go`, `cmd/agent/bgwork.go` | Agent-side drain wiring and background uploads |
