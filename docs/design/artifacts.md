# Artifact Store

This document describes how weft captures, stores, lists, retrieves, and
stages job outputs. It documents the system as implemented today, names the
invariants the design intends to hold, identifies where the implementation
falls short of them, and records the design decision about whether R2 access
may remain optional for on-prem hosts.

Related material:

- `specs/job-lifecycle.allium` — normative rules for the cloud upload side
  (pre-registration, size caps, timeouts, the shared-workdir upload barrier)
  and the `artifact get --all` destination contract.
- `docs/guides/workflow-guide.md` — user-facing behavior of `--produces`,
  `--needs`, and output declaration.
- `docs/design/architecture.md` — overall system shape (CLI/TUI on the
  control machine, durable agents on hosts).

## Concepts

**Output** — a file a job writes that weft tracks. Outputs are discovered two
ways:

- **Convention**: anything written under `output/` or `outputs/` in the
  working directory (configurable via `output_dirs` in `.weft.toml`).
- **Declaration**: paths named via `--output local:<path>` /
  `--produces <path>`, or `outputs` in the script's `[tool.weft]` block.
  Declared paths may live outside the convention directories.

**Artifact** — an output that has been registered in a per-job manifest, on
the host at `~/.cache/weft/artifacts/<jobID>.json` (`$WEFT_ARTIFACT_MANIFEST`,
which job scripts may also append to directly). Declared outputs are
registered automatically at job start and again post-exit
(`ProducesPreRegisteredAtJobStart` in the spec).
The manifest accepts JSON, one path per line, or a JSON object followed by
paths on separate lines. Scripts may append paths to a pre-registered JSON
manifest; the post-exit merge preserves both declared and appended entries.

**Optional artifacts** — a manifest declaration may be marked optional, for
an auxiliary file (a server log, a profiler trace) that a job writes only
on some runs. A script appends `path<TAB>optional` to `$WEFT_ARTIFACT_MANIFEST`;
a JSON entry sets `"optional": true`; `weft artifact add --optional <job> <path>`
writes the same flag. If the source is confirmed missing when the job ends,
the entry's upload status is `absent` and its publication state is `absent`:
the job's artifacts and publication stay `ready`, `weft artifact list` shows
the path as "optional, not produced", and `weft artifact get` finds nothing to
retrieve. Only confirmed absence is excused. A permission error, a source
modified after the attempt ended, or a failed transfer of a file that exists
still fails the entry. A path named by `--produces` is always required, even
if a script also declares it optional, and a `--needs` on an absent optional
artifact fails instead of waiting. An agent older than this feature reads the
marked line as a literal path, finds nothing, and records a failed entry, as
before.

Relative manifest roots, including `.`, resolve from the recorded job working
directory, not the agent's or retrieval client's current directory. Absolute
and tilde-prefixed roots retain their meaning. Relative artifact entries
resolve beneath that root, including fixed declarations merged into a custom-root
manifest; this resolution changes source locations, not logical artifact paths.
Command failure does not change these path rules or discard its declared outputs.

**Producer / consumer** — a consumer job declares `--needs <path>:<version>`;
the positive immutable version may be numeric or use the public `wj`-prefixed
job-ID notation (for example `output/model.pt:100` and
`output/model.pt:wj100` denote the same label). The prefix is input notation,
not a request to select a different attempt; a label may be republished by a
different job. Weft must materialize the selected producer artifact on the
consumer's host before the consumer starts ("staging").

## The four places bytes (or claims about bytes) live

The subsystem combines durable remote copies, an evictable local body cache,
and metadata that identifies each output's physical attempt.

| Store | Where | Contents | Durability |
|---|---|---|---|
| **Registered artifacts and local cache** | `artifacts` and `artifact_remote_copies` DB tables; optional bodies under the OS user-cache directory at `weft/client-artifacts/<jobID>/...` | Logical path, physical attempt, remote locator, observed size, known SHA-256, and optional cached bytes | Client bodies are disposable. Metadata and exact remote locators survive eviction; R2 publication supplies durable output recovery. |
| **R2 per-run objects** | `jobs/<id>/runs/<run>/outputs/...` and `jobs/<id>/runs/<run>/artifacts/files/...` (+ `artifacts/manifest.json`) | Bytes uploaded by an agent during/after the run | Durable; keyed per run, immune to overwrite by later jobs |
| **Pointer records** | `host_data` rows of kind `job-output`, asset id `<jobID>/<relPath>` (`internal/ops/artifacts.go RecordJobOutputs`) | Host + path only — no bytes, no size, no hash | Declared-output pointers (including `--produces` entries) dereference into the immutable completion-time snapshot under `~/.cache/weft/artifacts/<jobID>/<run>/outputs/` on the host; pointers for **undeclared** convention outputs still dereference into the live working directory, which the next job may overwrite |
| **Host-live files** | The job's working directory on the host | Whatever is currently on disk | None — shared mutable state across jobs in the same directory |

Pointer records exist primarily for **placement** (data-locality scoring and
pre-staging cost estimation), but `artifact list` also surfaces them as
retrievable artifacts. That dual use was the source of the list/get
mismatch class of bugs; it is now mediated by the shared resolver (see
"Retrieval" below), which gives each pointer row an explicit retrieval
handle (the on-demand host sync).

## Capture: how bytes become durable

Capture behavior differs by target kind. This is the asymmetry at the heart
of the current design:

```
                         job completes (exit 0)
                                 │
        ┌────────────────────────┼─────────────────────────┐
        ▼                        ▼                         ▼
  cloud rental            on-prem host,             on-prem host,
  (agent + R2)            runner has R2             no R2
        │                        │                         │
  upload output/ +         same as cloud            snapshot declared
  manifest entries to      (uploadOutputDirs,       outputs + --produces
  per-run R2 keys;         manifest entries,        entries to the host's
  same-workdir barrier     workdir barrier)         per-run artifact dir;
  before next job                │                  pointer records point
        │                        │                  at the snapshot
   durable per run          durable per run                │
                                                    staged per run
                                                    (host-local); not an
                                                    R2 publication;
                                                    convention outputs stay
                                                    lazy-sync only
```

- **Cloud rentals and R2-enabled on-prem runners** snapshot at completion:
  `uploadArtifactManifestEntries` publishes declared paths first, then
  `uploadOutputDirs` walks the convention directories with `--update`, both
  under per-run R2 keys (`cmd/agent/runinstance.go`, wired for on-prem via
  `cmd/agent/inventory_r2.go` when `run-queue` is started with
  `--r2-bucket`). A declared workdir-relative path beneath an effective
  convention output directory uses its `outputs/` key as its sole payload
  object. Its manifest name and path remain logical references to that object.
  Absolute paths, paths outside convention directories, and declarations with
  a custom artifact root retain `artifacts/files/` backing. Lexical duplicates
  and paths covered by a declared ancestor directory share one upload. On
  rentals each physical attempt runs in its own exact-attempt tree
  (`RentalAttemptOwnsExactTree`), so no other job writes into the tree an
  upload walk reads. A later attempt of the same job waits at the same-job
  publication gate (`SameJobPublicationGateBeforeNextAttempt`) while the
  earlier attempt's publication still reads the job-scoped artifact manifest.
  The tree is released after publication. On inventory runners that reuse a
  directory, a per-workdir barrier
  (`SharedWorkdirUploadBarrierBeforeNextJob`) prevents the next job in the
  same directory from starting while the prior job's upload walk is still
  running. Upload progress accounting prefers rclone's structured
  `stats.bytes` telemetry, with the legacy `Transferred:` display text still
  supported.
- **Incomplete publication on R2-enabled on-prem runners** is retained, not
  discarded. Retention is an explicit manager policy, never inferred from the
  descriptor scope: only the persistent inventory manager keeps incomplete
  publication. Cloud rentals keep per-instance descriptors (`instance-<id>`)
  for recovery across an agent restart, but their local data does not survive
  instance teardown. They finalize failed publication without parking or
  rewriting failed artifacts as pending. Terminal failure reports mark the
  drain `failed` and preserve each facet's own outcome: a logs-only failure
  leaves successful required artifacts `ready`. Finalization releases the
  sources and same-workdir fence. It then removes the attempt's
  exact-attempt tree, unless another reader still holds it. On the inventory runner, if a
  transfer, the maintenance report, the completion marker,
  or the ready publication report fails, the runner keeps the attempt's log
  snapshot and publication descriptor
  (`~/.cache/weft/publication/<scope>/<job>-<run>.json`) and takes custody of
  the payload under `~/.cache/weft/publication/<scope>/retained/<job>-<run>/`.
  Payload sources needed for replay are copied there with their modification
  times: declared, attributed, and in-window convention outputs, absolute
  declarations inside or outside the working directory, and relative
  declarations under a custom artifact root. An isolated job's source root is
  deleted only after custody and its descriptor are durable. The deletion
  itself goes through the job's runtime-generation fence
  (`~/.cache/weft/jobs/.<jobID>.runtime-generation`, never unlinked). The
  fence is a cross-process lock and the durable record of the attempt and the
  exact root directory (device, inode) that source preparation admitted.
  Preparation holds it while replacing the previous generation, recording the
  new one, and materializing sources. Cleanup holds it from validation
  through the final unlink, so a successor's preparation cannot interleave and
  is requeued after a bounded wait. The root is removed only while the record
  names the attempt being released and the admitted root. A newer attempt
  that re-prepared the same root (same inode) is preserved, as are a replaced
  root and a root whose record is missing, unreadable, or malformed. The
  record lives outside the tree and is cleared only after the root is
  confirmed gone, so a removal that fails partway still retries the same
  generation. Removal walks pinned descriptors (`O_NOFOLLOW`,
  identity-checked) and widens restrictive `0500`/`0555` directories with
  `fchmod` on their own descriptors. A symlink, even one substituted
  mid-walk, is unlinked and never followed, and nothing outside the owned
  tree changes. If the custody-time release fails, the descriptor keeps naming
  the generation for the release after publication. A refused or failed
  release after publication becomes a cleanup-only retry debt in the durable
  descriptor (`cleanup_pending`, `cleanup_attempts`, reason). The committed
  terminal publication state remains unchanged, whether ready or failed; recovery
  never repeats transfers or publication reports. Each restart or same-attempt
  recovery retries only the removal, once. A legacy
  root prepared before generation fencing is never removed automatically; an
  operator retires it with `weft-agent runtime-retire`. That command checks
  the audited root identity, execution, queue, hedge, and publication holds,
  and a hash-verified archive covering every non-excluded byte, all under the
  same fence.
  A persisted queue payload is not itself proof of pending execution: matching
  durable completion evidence releases that exact attempt's payload hold only
  when it is neither current, running, nor pending. Missing, unreadable, legacy,
  or mismatched completion evidence keeps the hold.
  A successful full traversal may establish an empty tree; unreadable entries
  still refuse retirement.
  Replay publishes the
  retained bytes under the same per-attempt keys, so changing or deleting an
  original source after the failed pass cannot change what a retry publishes.
  The per-workdir barrier is released once custody is settled. When the copy
  or the descriptor write fails, nothing is released: the chain keeps the
  same-workdir fence held, because the directory must not be reused while the
  chain still reads it, while publication for unrelated working directories
  and agent shutdown still proceed. Settled custody includes the attempt's
  logs and completion record, so they survive temp-directory cleanup and
  stale-log pruning. A retry uses that owned snapshot instead of re-snapshotting
  a shared log directory that may already hold a successor's files.
  Completion records retain the exact runtime working directory for setup,
  command-admission, and process-start failures, even before the first telemetry
  sample.
  Restarting the runner, or recovering the
  same attempt, retries the failed stages from custody under the same
  per-attempt keys. The command does not run again, and nothing retries
  automatically in a loop. Retryable transfer failures leave `drain_state`
  and the affected artifacts `pending`, with the failure and custody location
  in the detail. Publication retries do not change the command's recorded
  execution result. A missing, unreadable, or mismatched custody record leaves
  ownership unknown: the runner records an error, preserves the descriptor
  and bytes, and holds the source-workdir fence rather than publishing from
  mutable originals. Retained bytes are released after publication commits.
  A declaration confirmed absent or modified after the attempt ended remains
  `failed`; a pass with only these unrecoverable failures can finalize. The
  same-workdir barrier also refuses admission instead of blocking forever
  when a workdir cannot make progress: a durable descriptor that cannot be
  recovered fences the working directory it names — or every workdir when no
  directory can be recovered from the damaged bytes — and a parked chain
  whose custody copy or
  descriptor write failed holds its fence with no active worker. Waiting
  returns an actionable error naming the repair/reconcile and
  restart/recover action while every
  fence, descriptor, and byte stays preserved — no directory is guessed from
  job or run identifiers, no evidence is deleted or quarantined, and no
  fence expires. Workdirs with known ownership and finished uploads are
  still admitted. The inventory runner keeps a refused job pending with the
  refusal as its visible gate reason and stays responsive; a rental agent
  records the refused job as an early infrastructure failure (the command
  never runs) and stops its sequence.
  Inventory startup bounds publication recovery by its startup context.
  Waiting for a publication-worker slot honors that deadline. Cancellation
  before admission preserves existing descriptors and captured bytes for
  recovery while unrelated queue admission proceeds.
- **On-prem runners without R2** get a host-local completion-time snapshot
  for declared outputs: when the terminal transition is observed,
  `RecordJobOutputs` (`internal/ops/artifacts.go`) copies each `--output
  local:` path and each `--produces` manifest entry to
  `~/.cache/weft/artifacts/<jobID>/<run>/outputs/<relPath>` on the host over
  SSH, then records the `host_data` pointer against the snapshot path. The
  snapshot needs no R2 credentials; if the copy fails, no pointer into the
  mutable working directory is recorded (that would just re-open the race).
  Synchronization registers the exact snapshot locator without downloading its
  body. `artifact get` and `cat` fetch that physical attempt's snapshot on
  demand.

**Undeclared** convention-directory outputs on no-R2 hosts remain lazily
captured, and lazy capture is a race: the window between completion and the
first sync is unbounded, and any later job using the same working directory
and the same relative output path closes it destructively (the original
wb10 defect, now closed for declared outputs and `--produces` entries).

## Retrieval: list, get, cat, sync

### The shared resolver

Listing and retrieval consume one resolution authority:
`cmd/artifact.go resolveJobArtifacts` materializes the union of three sources:
registered artifact metadata in the `artifacts` table, `host_data` job-output
pointer records, and live listings of per-run R2 prefixes. Inventory runners
with `--r2-bucket` use the same prefixes as rentals. A registered row can have
an optional local body and an exact remote locator. Cloud rows carry the listed
R2 key; host rows retain their physical-attempt source path. One matcher
(`resolvedArtifact.matchesToken`: name, exact
path, basename, path suffix, with the `artifacts/` display prefix
canonicalized) serves both sides. `weft artifact list` prints exactly these
rows; `get`/`cat` (`deliverArtifactToken`) retrieve through the same rows,
so a listed row cannot resolve against a different store than the one that
produced it. Before this unification, list and get/cat re-listed R2
independently with different matchers, which produced four separate
list/get mismatch reports (wb11, wb16, wb20, wb40). The contract is
`ArtifactResolution` in `specs/job-lifecycle.allium`.

`weft artifact get` / `cat` resolve in this order:

1. a registered artifact row (`db.FindArtifactByNameOrPath`, scoped to the
   latest run first, then job-wide). A present local body is served without
   requiring R2 reachability, but only after the body itself validates
   against the row's recorded size and SHA-256 (unknown stays distinct from
   zero; nothing is invented to force a verdict) — a resident body that
   contradicts its own row is refused, not served. For unqualified reads,
   a ready current-attempt publication takes precedence over an older or
   unattributed registered row, including an evicted body (wb331). A missing
   cloud transport refuses that read rather than serving the superseded
   copy. A verified resident post-end copy for the exact current run remains
   usable without cloud transport. Without a current publication, metadata-only
   and evicted rows recover through their exact recorded physical-attempt
   locator; they cannot switch to a newer attempt. For terminal jobs, a cache
   row written at or before job end yields to a same-path final R2 object,
   so final overwrites beat incremental snapshots. Per-file
   readiness is independent of a later global drain failure, so
   failed-but-published outputs remain retrievable. An artifact read never
   demands a successful producer the way successful-producer `--needs`
   admission does;
2. the shared resolver's rows, matched with the shared matcher. Cloud rows
   download the named R2 object with a per-transfer idle timeout (`--timeout`,
   default 2m without progress). Retained host rows fetch their frozen source;
3. for tokens no listing source has recorded, an on-demand sync
   (`syncArtifactOnDemand`) that runs the same manifest-fetch/rsync path as
   `weft artifact sync` and then serves from the cache. On no-R2 hosts this
   reads the completion-time host snapshot for declared outputs (pointer
   records dereference into it); only undeclared convention outputs still
   read the live working directory and inherit the overwrite race.

When unqualified retrieval serves bytes whose physical attempt is not the
job's current canonical attempt — an older registered row, an evicted row's
recorded-locator recovery, or an older run's R2 object that the current
attempt's sources could not provide — it announces the exact provenance on
stderr (`superseded attempt run N`, or unknown attribution when the row
predates attempt attribution) and never touches the raw stdout byte stream or
implies the older bytes belong to the latest attempt. Pointer-record (host)
rows are exempt from the note: the client-side row names no physical attempt,
so claiming staleness would be speculation.

### Explicit attempt selection (`--attempt`)

`weft artifact list`, `get`, and `cat` accept `--attempt N`, resolved through
the same recorded-attempt listing (`db.ListAttempts`, attempt numbers 1..K,
`weft info <job> --all-attempts`) as `weft log --attempt` and
`weft source --attempt`. The selection names one physical attempt
(`job_attempts.id`) and is a strict fence across every retrieval source:

`artifact list --attempt N` is the read-only forensic view of that attempt's
R2 outputs and artifact files. It returns the exact R2 key, listed byte size,
and SHA-256 computed by reading that object, along with readiness from the
attempt's existing publication report. No publication report is created and
no output is marked ready. An absent prefix or failed R2 operation leaves the
listing `unknown`; it is not evidence of an empty output set. `--json` emits
`weft.artifact.attempt-list.v1`.

- the registry and local cache see only rows attributed to that attempt;
  unknown-attribution (NULL) rows are excluded because they cannot prove they
  belong to the selection;
- the publication manifest is queried for that attempt only, and only a ready
  row whose payload key lies under the attempt's own prefixes can deliver;
- R2 listings probe only that attempt's `runs/<run>/` prefixes — no
  latest-run/run-zero/discovered-run candidates;
- cache bodies are identity-checked before serving, and a body miss recovers
  only through the row's own recorded locator;
- the on-demand host sync is skipped: it dereferences the job's selected
  recorded run, so it cannot prove the selected attempt's identity;
- a miss refuses. It names the attempt and every source checked and never
  falls back to another run, never fabricates success. Payload tokens
  (`payload:NAME`) refuse under `--attempt` outright: payloads are
  logical-job-scoped inputs with no attempt identity, so the join would be
  ambiguous. `get --all --attempt N` delivers exactly the fenced row set.

Hedged jobs keep their authority restriction for publication rows; the
fence's cache and R2 rungs remain the documented forensic route for a
specific physical attempt (`ArtifactRetrievalCoversAllRuns`).

### Exact recovery routes outside the artifact ladder

Two exact routes exist for when a specific attempt's bytes must be fetched by
identity, independent of any precedence logic:

- **Public payload key**: `weft r2 cat <key>` prints the object at one exact
  key — e.g. `jobs/<job>/runs/<run>/outputs/<path>` as printed by
  `weft r2 ls jobs/<job>/runs/` or named by a publication row's `payload_key`.
  This is the supported way to read one attempt's published bytes directly.
- **Immutable retained source files**: a failed publication keeps custody on
  the runner under `~/.cache/weft/publication/<scope>/retained/<job>-<run>/`,
  listed by `weft-agent artifact-custody JOB_ID RUN_ID`;
  `weft artifact sync` records those locators, and pointer/host rows fetch
  the frozen source files on demand.

For default destinations, `artifact get` writes beside the current directory
when it is writable. If it is sealed or otherwise unwritable, the file goes to
the durable attempt-scoped cache under
`$XDG_DATA_HOME/weft/artifacts/<jobID>/attempts/<runID>/` (or the default data
directory when `XDG_DATA_HOME` is unset). `get --all` retains artifact-relative
nested paths there. A writable current directory remains preferred, and an
explicit `--output` destination is never redirected. `artifact cat` and
`artifact get -o -` continue to stream bytes to stdout.

Output sync uses the same attempt-scoped cache as its destination when a job's
working directory cannot be written. It applies the attempt time window and
records the cached files against that physical run, so a sealed review tree
does not lose outputs or attribute bytes to a sibling run.


When every rung misses, the error names each source checked.

`weft artifact sync` (per job or sweep) asks the host agent for the selected
recorded run's retained custody before reading the job-level host manifest.
The read-only `weft-agent artifact-custody JOB_ID RUN_ID` command returns a
version-1 JSON response with the attempt identity, retained manifest, and
logical-path-to-source-path mapping. Synchronization preserves declaration
names and records durable locators independently of local body capture.

Custody lookup validates the exact attempt, ownership record, descriptor,
and captured source coverage. Missing or damaged named custody, ambiguous
ownership, and transfer failures are errors; they cannot trigger a fallback
to mutable working-directory outputs. Confirmed absence of retained custody
permits the ordinary host manifest and convention-output paths. Hosts need
an agent supporting `artifact-custody`; an unsupported command reports an
agent-update requirement.

Retrieval neither retries publication nor restarts the runner. Retained
results remain accessible after isolated source cleanup and while R2
publication is pending. Launch jobs retrieve their R2 manifest and files.

Cloud manifest sync resolves every declaration, even after one fails. The
manifest selects the run and each declaration selects its exact payload.
Confirmed-missing declarations contribute to the skipped count and per-path
warnings; other available declarations are still registered. If every
declaration is missing, sync fails.

Failed discovery or registration leaves availability unknown. Explicit
`weft artifact sync <job>` reports these errors and partial progress without
switching to a mutable host tree or a different attempt. Optional small-body
capture failure warns while preserving successfully registered metadata.
The outstanding-artifact sweep warns and continues to other jobs.

### Local cache admission and retention

Client bodies live in the OS user-cache directory under `weft/client-artifacts`:
`~/Library/Caches/weft/client-artifacts` by default on macOS and
`~/.cache/weft/client-artifacts` on Linux, honoring an absolute `XDG_CACHE_HOME`
override. They are disposable optimization bytes, including when remote
publication is unavailable. Clients rely on R2-published outputs for durability.
Producer snapshots under `~/.cache/weft/artifacts` have separate custody and
are outside client-cache eviction.

The numbered job-output cache defaults to a 10 GiB target. New regular files
from terminal jobs may be captured when their observed size is at most 100 MiB,
the budget permits, and the filesystem has more than the configured free-space
reserve. Large files, unknown sizes, directories, and active outputs stay
metadata-first. Unknown free-space observations also refuse optional captures,
without blocking metadata registration or explicit retrieval. Repeated sync
does not rehydrate registered rows. Explicit `get`, `cat`, and `get --all`
retrieve bodies on demand; destination delivery does not require a duplicate
central copy.

`data.artifact_cache_max_bytes` sets the retention target; zero disables
automatic budget eviction. `data.artifact_cache_max_entry_bytes` sets the
opportunistic entry limit; zero disables new body admission.
`data.artifact_cache_min_free_bytes` defaults to 20 GiB; zero disables the
free-space reserve. Negative reserves are rejected. Automatic maintenance is
bounded and can evict verified cache bodies below the normal target when free
space is below the reserve. It remeasures available space between removals and
stops pressure-only eviction when removal does not free physical space.
Ordinary budget enforcement remains independent. An unknown observation never
authorizes pressure eviction. These controls cover numbered job-output
directories, not payloads, telemetry, or backups.

`artifact cache status` reports usage, the configured reserve, and observed
available space or its measurement error. `artifact cache prune` previews
evictions and requires `--apply` to remove bytes; explicit `--max-bytes` uses
the requested byte target independently of the automatic free-space reserve.
`--max-bytes 0 --apply` targets every safely evictable client file. Eviction
needs neither R2 credentials, remote existence checks, nor full-body hashing.
Local residency changes; output lineage, physical-attempt identity, and remote
locators do not. Missing bodies become cache misses rather than evidence of
missing outputs. Reported body bytes are logical sizes, not a promise of an
equal physical free-space increase.

Maintenance discards positively identified numbered client-cache directories
from the legacy data root without copying them into the new cache. Named
payloads and telemetry are preserved. The previous OS-cache `weft/artifacts`
namespace is not cleaned because it can be producer snapshot storage.
Data-root and client-cache locks are acquired in a fixed order; ambiguous root
aliases fail closed.

Client-cache captures keep every body, partial download and atomic-writer
temporary inside `staging/c-<id>/`. The adjacent `c-<id>.lease` is created first
and held under an exclusive flock throughout the capture. Lineage is bound
before the completed body is published at its final cache path. An existing
body must match its recorded digest and size before replacement; conflicting
bindings or unrecognized bytes preserve it. Removing a verified previous body
clears every binding to that path before the replacement row is written, so an
interruption produces a cache miss rather than old bytes under a new digest.

Explicit `artifact cache prune` previews these stages and `--apply` reclaims
them after their lease locks freely and the creation grace has passed. Live
captures, damaged leases and unleased entries remain protected. Directory byte
totals measure regular-file contents; incomplete measurements are marked rather
than reported as complete. Automatic cache passes do not enumerate the staging
registry. Anonymous unregistered files outside owned containers remain unknown
and are not reclaimed.

The target is soft because unsafe or ambiguous filesystem layouts remain local
and are reported. These include directory bodies and members, unregistered
files, external hardlinks, and concurrently replaced files. Automatic passes
bound selected paths, removals and residency checks while scanning metadata.
Partial coverage is explicit, including when the whole cache root is missing;
unknown filesystem observations preserve their bindings.


### Run-ID resolution

Artifacts in R2 are keyed by run (attempt). The authoritative resolution
policy lives in `internal/r2resolve.NeedR2Key`: try the latest run, then
run zero (legacy), then **list the actual `runs/` subdirectories in R2 and
probe each** — the last step is what finds artifacts uploaded by an attempt
that was later superseded or canceled, where `latest_run_id` has moved past
the run that actually produced the bytes.

The `cmd/artifact.go` retrieval paths delegate to this policy:
`artifactRunIDCandidates` wraps the recorded `[latest_run_id, 0]` pair and
appends runs discovered via `r2resolve.ListRunIDsFunc` (used by the shared
resolver's R2 listing and by manifest sync), and `resolveCloudOutputKey`
delegates key resolution to `r2resolve.NeedR2Key`. Superseded-run artifacts
are therefore visible to `artifact list`/`get` exactly as they are to
staging (`ArtifactRetrievalCoversAllRuns` in the spec).

Once a registered row selects an attempt, cache-miss recovery stays within
that attempt's recorded locator or deterministic prefixes. Unknown attempt
identity stays in the run-zero namespace; it is never rewritten as latest.

This unqualified multi-run recovery is the documented fallback for when the
current attempt genuinely has no bytes for a path — the registry/cache row,
publication manifest, and R2 candidate order are all consulted before an
older run's copy is served, and serving one discloses the older attempt on
stderr. When the current canonical attempt has a ready publication for the
requested path, a superseded cache row yields regardless of capture time
(wb331). A verified resident post-end current-run copy remains usable offline.
An explicit
`artifact get/cat --attempt N` (see above) is the inverse contract: it pins
one physical attempt and refuses anything else.


## Staging: materializing `--needs` on the consumer's host

For a consumer queued on an on-prem host whose producer ran on a rental,
the per-host sync sweep stages bytes before dispatch
(`internal/ops/host_sync.go stageArtifactNeedsForHost`):

1. One SSH probe collects marker/file/staging-file state for all pending
   needs on the host.
2. Per need, a DB lease (`needs-stage:<host>:<marker>`, owner `host:pid`,
   TTL 15m) guards against duplicate concurrent transfers.
3. Ordinary non-replacement needs retain marker/size reuse. A present marker
   and destination do not require producer completion or an R2 probe.
   Replacements instead validate authoritative publication before the SSH probe
   and reuse only a matching exact-publisher/attempt/payload-key stamp plus a
   positively observed destination with matching SHA-256. Old generic markers
   and byte-count equality are insufficient.
4. Otherwise: download from R2 **to a temp dir on the control machine**
   (5m idle timeout), scp to `<dest>.weft-staging` on the host, `mv` into
   place, write the satisfied marker. Replacement markers are atomically
   installed with `0` on line one and a row per destination:
   `weft-publisher-v1:<destination-id>:<identity-sha256>:<bytes-sha256>`.
   The destination ID hashes its remote path; updating that row preserves other
   trees' stamps under the existing host/marker lease. The identity includes
   the destination as well as the need and publication;
   the payload key carries the exact physical attempt. Finalization compares
   the installed destination SHA-256 with the downloaded payload before writing
   the stamp. Native readers retain
   their leading-exit-code contract; Slurm shares the canonical staging probe.
   Subsequent passes hash the remote destination, but do not download or SCP
   unchanged publications again. Source overwrites invalidate reuse even when
   size and mtime are preserved. `sha256sum` or `shasum -a 256` is required on
   the destination host for this replacement-only check.

Non-replacement on-prem→on-prem needs skip this path; the producer's queue
runner writes the satisfied marker directly at completion. Replacements use
publication-validated staging even when their publisher is an inventory job.

Rentals and source-isolated inventory jobs instead stage on the agent, from the
exact R2 key recorded in the queue entry (`cmd/agent/cloud_needs.go`). Each
object is downloaded with `rclone copyto --checksum` into a fresh private
directory beside its destination, verified, and installed by rename; local
copies and satisfied markers never substitute for it. Agent input downloads
have no elapsed-time limit, so a large object on a slow but progressing link
completes. rclone's own idle I/O and connection timeouts (`--timeout`, default
5m; `--contimeout`, default 1m; configurable through rclone's standard
`RCLONE_TIMEOUT` / `RCLONE_CONTIMEOUT` environment) end a stalled transfer, and
a need keeps three attempts 5s then 15s apart. The preparing caller's context
owns cancellation: ending it terminates and reaps the rclone child, starts no
further attempt, leaves the destination's prior bytes in place, and returns an
error that wraps the context error and its cause rather than a bare
`signal: killed`.

The control-machine relay exists because hosts are not assumed to have R2
credentials (see the decision section). Its weaknesses are structural:
every attempt restarts the R2 download from byte zero (no resume, although
the R2 client supports range requests); the bytes traverse the control
machine's downlink *and* uplink; an interrupted process (laptop sleep, TUI
exit) abandons a lease that blocks other processes for up to 15 minutes;
and a transfer slower than ~1.1 MB/s outlives its own lease, re-enabling
the duplicate-transfer race the lease exists to prevent. Progress is
visible only as low-level `queue.dispatch.deferred` lifecycle events.

## Intended invariants

These are the properties the design is meant to guarantee. They are stated
here so spec rules and tests can be derived from them.

1. **Retrievability**: every row `weft artifact list` prints is retrievable
   by `weft artifact get` (possibly via an automatic sync step), or is
   visibly labeled as lost.
2. **Per-job durability**: once a job completes successfully, its declared
   outputs survive subsequent jobs reusing the same working directory.
3. **Attribution**: bytes stored or uploaded under job J's keys were
   written by job J (no cross-attribution from workdir sharing).
4. **Error fidelity**: a retrieval or staging failure surfaces its real
   cause ("download stalled after 412 MB", not "artifact not found").
5. **Run completeness**: retrieval can find artifacts from any run that
   uploaded them, not only the latest recorded attempt.

## Known divergences (as of 2026-07-02)

| Invariant | Divergence | Tracker |
|---|---|---|
| Per-job durability | Undeclared convention-directory outputs on no-R2 hosts have no completion-time capture (declared outputs and `--produces` entries are snapshotted); the snapshot size cap / GC from the revised baseline is not implemented | wb10 (residual) |
| Attribution | The shared-workdir barrier serializes only sequential jobs within one agent process; concurrent same-workdir jobs (multi-GPU hosts) can still cross-attribute uploads (recorded as an open question in `specs/job-lifecycle.allium`) | (spec `invariant Attribution`, wj2226 incident) |

Resolved (see the corresponding rules in `specs/job-lifecycle.allium`):
retrievability (list and get/cat consume the shared resolver — contract
`ArtifactResolution`, rule `ArtifactListGetConsistency`; `get`/`cat`/`--all`
fall back to R2 for any job kind and to an on-demand host sync, and name
every source checked on a miss); per-job durability for declared outputs
(completion-time host-local snapshot —
`CompletedOutputsSurviveWorkdirReuse`); single-backing publication for
declared convention outputs (`DeclaredConventionOutputHasSingleBacking`);
error fidelity (transfer failures
propagate their real cause instead of "not found", and large single-file
downloads show progress — `ArtifactRetrievalErrorFidelity`); run
completeness (retrieval delegates to `r2resolve`, finding superseded-run
uploads — `ArtifactRetrievalCoversAllRuns`); exact-attempt retrieval and
current-attempt precedence (explicit `--attempt` fencing on get/cat/--all;
a superseded or unattributed cache row yields to the current attempt's ready
publication, while a verified resident post-end current-run copy serves
unqualified reads offline. Cache bodies validate against their recorded
identity, and unqualified superseded-run fallback discloses its provenance on
stderr — `ArtifactAttemptSelectionIsExactFence`,
`ArtifactCurrentAttemptPublicationPrecedesStaleCache`, wb331).

## Decision: must R2 remain optional for on-prem hosts?

> Recorded as [ADR 0004: Keep R2 optional for on-prem hosts](../decisions/0004-keep-r2-optional-for-on-prem-hosts.md).
> This section remains the detailed record; the ADR is the citable summary.

**Constraint under review.** The current design allows on-prem hosts with no
R2 access. The question is whether that constraint is compatible with fixing
the durability and staging defects, or whether requiring R2 everywhere would
buy enough simplicity to justify dropping it.

**What requiring R2 on every host would buy:**

- One capture path: every job, everywhere, uploads per-run keys at
  completion. The pointer-record retrieval surface disappears.
- One retrieval ladder: cache → R2. `get`, `list`, and `sync` unify.
- Staging becomes host-side pull everywhere; the control-machine relay and
  its lease machinery are deleted.

**What it would cost:**

- **Credential distribution**: R2 write credentials on every on-prem host,
  including shared or institutionally managed machines where weft runs as
  an unprivileged user. A leaked host is a leaked bucket.
- **Restricted egress**: some on-prem hosts have limited or no direct
  outbound internet access (the same constraint that motivates the HF
  mirror/offline workflows). For those hosts "require R2" means "weft
  cannot run", not "weft is simpler".
- **Cost and waste**: multi-GB outputs (representation tensors,
  checkpoints) would round-trip through R2 even when the producer and all
  consumers are on the same host or LAN.
- **Failure coupling**: completion would depend on R2 availability.

**Analysis.** The open bugs are not caused by R2 being optional. They are
caused by the no-R2 path having *no completion-time capture at all* (wb10),
by retrieval refusing to use the paths the no-R2 design provides (wb16),
and by transfer-layer defects that are independent of who holds credentials
(wb20). Durability requires a completion-time snapshot; it does not require
that the snapshot be in R2. A host-local snapshot — copying declared and
discovered outputs into a per-job directory under `~/.cache/weft/artifacts/`
on the host's own disk at completion — provides the same overwrite immunity
using nothing but the filesystem the job already wrote to.

**Decision: keep R2 optional, drop pointer-only capture.** R2-optionality
stays, but it no longer means "no capture". The revised baseline:

- **Capture (all hosts, no credentials needed)** — implemented for declared
  outputs: at successful completion, `RecordJobOutputs` snapshots declared
  outputs and `--produces` manifest entries to
  `~/.cache/weft/artifacts/<jobID>/<run>/outputs/...` on the host (copied
  over SSH when the control machine observes the terminal transition),
  before the working directory is reused, and records the pointer against
  the snapshot path. Still planned: a size cap and retention policy
  (configurable; oldest-first GC), since host cache disk is finite, with
  outputs above the cap recorded as pointer rows carrying an explicit
  `uncaptured` marker rather than silently; and capture of undeclared
  convention-directory outputs.
- **Replication (R2-enabled hosts and rentals)**: the existing per-run R2
  upload continues unchanged, as a second, off-host copy. Rentals must
  still have R2 — their disks vanish at termination, so for them R2 *is*
  the snapshot.
- **Retrieval ladder (control machine)** — implemented: local cache → R2
  per-run objects (any job kind, not just launch jobs) → on-demand host
  sync via SSH, which serves declared outputs from the host snapshot
  (pointer records dereference into it) and undeclared convention outputs
  from the host-live path. Every rung either succeeds, falls through, or
  reports its real error, and a full miss names each source checked. Still
  planned: an explicit bytes-may-have-been-overwritten warning when the
  host-live rung is the one that answers.
- **Staging ladder** (not yet implemented): host-side R2 pull when the host
  has credentials; host-to-host scp when producer and consumer are both
  on-prem and the producer snapshot exists; control-machine relay (with
  lease renewal during transfer and ranged resume) as the universal
  fallback.

This keeps the property that a host needs only SSH access and a Go binary
to participate, while making every capture path for declared outputs
produce a durable per-run snapshot somewhere.

## Component map

| Concern | Code |
|---|---|
| Manifest format, env vars, local store paths | `internal/artifacts/artifacts.go` |
| SSH manifest fetch + scp sync into cache | `internal/artifacts/sync.go` |
| Artifact DB rows, name/path/suffix lookup | `internal/db/artifacts.go` |
| CLI: sync/list/get/cat/add/prune-local | `cmd/artifact.go` |
| Shared list/get/cat resolver | `cmd/artifact.go` (`resolveJobArtifacts`, `deliverArtifactToken`) |
| Completion-time snapshot + pointer records | `internal/ops/artifacts.go` (`RecordJobOutputs`, `snapshotRemoteJobOutput`) |
| Cloud/inventory upload (outputs, manifest, barrier) | `cmd/agent/runinstance.go`, `cmd/agent/bgwork.go`, `cmd/agent/inventory_r2.go` |
| Run-ID → R2 key resolution policy | `internal/r2resolve/resolve.go` |
| R2 key layout | `internal/r2keys/` |
| Consumer `--needs` staging | `internal/ops/host_sync.go` |
| R2 client (idle-timeout downloads, range reads) | `internal/r2/client.go` |
