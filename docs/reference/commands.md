# Command Reference

This is the canonical CLI reference for `weft` commands. For end-to-end workflows, see [Workflow Guide](../guides/workflow-guide.md) and [Cloud GPU Instances](../guides/instances.md).

## Timestamp display

Human-readable CLI timestamps default to UTC and include a `UTC` marker.
The CLI's expected users are agents, so its default does not depend on the
observer's workstation timezone.

Set the top-level `cli_timezone` option in `~/.config/weft/config.toml`:

```toml
cli_timezone = "UTC" # Default; also accepts "local" or an IANA timezone name.
```

- `"UTC"` or an omitted setting uses UTC.
- `"local"` uses the workstation's local timezone.
- A name such as `"America/New_York"` uses that zone's offset at each
  timestamp, including daylight-saving changes.

Non-UTC selections include the abbreviation and numeric offset, for example
`2026-09-09 19:15:03 EDT -04:00`. Invalid timezone names produce an error.
The interactive TUI and its exit summaries stay local, regardless of this
option.

TSV timestamp columns, including `killed_at`, use the human-readable
`cli_timezone` rendering. Structured timestamp fields in CLI JSON output use
RFC3339 UTC strings ending in `Z`; use `--json` when consuming timestamps programmatically.
Numeric Unix fields remain numeric. Human-readable text embedded in JSON
follows `cli_timezone`. The option does not change input parsing, relative
ages or durations, stored timestamps, or raw job-log contents.

## CLI phase timing

Use the global `--timings` flag to emit one JSON diagnostic record on stderr:

```bash
weft --timings autopilot status --json
weft --timings list --no-sync --format json
```

Command stdout, existing warnings, and exit codes retain their normal contracts.
Stderr can contain warnings alongside the timing record; select the JSON object
whose `kind` is `weft.cli-timing` and `version` is `1`.

The record contains the resolved command path, `duration_unit: "ns"`, total wall
time in `total_duration_ns`, and named `spans`. A measured span reports
`duration_ns` and `count`; repeated scopes accumulate. `inclusive: true` marks
nested scopes, so span durations must not be summed as disjoint work.
`not_executed`, `not_reached`, and `not_measured` states have no measured
duration. Missing or unmeasured spans are not evidence of zero cost.

Database open, migration checks/application, schema-version verification, and
post-migration view compilation have separate spans. The database open path
does not perform a runtime schema-fingerprint hash. Timings add no verification
queries or changes to migration, locking, repair, or read-only fallback policy.
Autopilot status, job status, job list, and job info separate instrumented data
preparation from rendering. Streaming status waits report their render timing
as unmeasured.

Timing is disabled by default. `--timings=false` disables it, the last explicit
boolean occurrence wins, and tokens after `--` are command arguments rather
than timing options. Records contain no raw argument vector or environment
values. Configuration, usage, and database-open errors can still emit a record
when measurement starts before the failure.

## Commands

### weft edge doctor

```bash
weft edge doctor [--transport DIRECTORY]
```

Checks the configured edge channel, including a write/read/list/delete marker
round trip. `--transport` selects a filesystem transport for private diagnostics.
On a hub, the inbox report preserves the last successful pending count and
marks it stale after a failed poll. `Inbox deferred` includes the current
reason and retry deadline; a missing successful observation remains unknown.
Credential/configuration wake rules are defined in
[Edge Submission Protocol](../design/edge-submission-protocol.md#publish-order).

### weft daemon health

```bash
weft daemon health [--json]
```

Reads cached observations from the local daemon socket with a five-second
request deadline. It does not open SQLite, refresh hosts or providers, or
start a daemon.

JSON version 1 includes `captured_at`, a cache `generation`, source identity,
and loop observations with `observed_at` and nullable `age_ns`. Source
metadata includes PID, executable, version, and an owner-reported start time;
that start time is not a kernel process-identity reference.

Loop `working` means an iteration is in progress, including wake-state reads.
`waiting` means it reached its wait boundary, not that every operation
succeeded. Current and last-completed iterations remain separate. These
facts do not certify job, host, provider, or overall daemon health.

Before the first loop observation, `loop` is null with
`loop_unknown_reason`. Unavailable identity metadata is null. Clock reversal
makes a duration or age null with its unknown reason rather than zero.
An unavailable or incompatible daemon produces checked unknown JSON and a
nonzero exit status; the command does not substitute database observations.
### weft provider

Inspect and edit which cloud GPU providers are eligible for rental placement.

```bash
weft provider list [--json]
weft provider offers [GPU...] [--provider vastai|runpod] [--min-gpu-mem GB] [--min-survival FRACTION] [--need N]
weft provider enable vastai|runpod
weft provider disable vastai|runpod
weft provider reset vastai|runpod
```

`enable`, `disable`, and `reset` update `~/.config/weft/config.toml`.
`reset` removes that provider's `enabled` key so it returns to the default
policy.

Provider enablement is tri-state:

- `enabled = true`: search this provider
- `enabled = false`: do not search this provider
- unset: automatic/default policy

For compatibility, when no provider has an explicit `enabled` setting, Weft
searches Vast.ai and leaves RunPod inactive. Once any provider is explicitly
enabled or disabled, Weft searches only providers with `enabled = true`.

RunPod launches use community cloud by default. Set
`[runpod] cloud_type = "secure"` in `~/.config/weft/config.toml`, or pass
`weft start instance --runpod-cloud-type secure` for one launch.

`weft provider offers` is a read-only capacity report. It searches live rental
offers, joins them with Weft's survival model, and reports how many candidates
clear a survival floor. Use `--need N` for host-distribution or anti-affinity
runs that need N distinct machines. Vast.ai offers expose machine IDs, so Weft
can count distinct machines directly. RunPod exposes GPU-type stock labels
instead of physical machine counts, so RunPod rows may report `unknown` for
multi-machine needs even when stock is present.

Examples:

```bash
# See current provider policy
weft provider list

# See which RunPod community GPU types can plausibly satisfy five 20GB jobs
weft provider offers --provider runpod --runpod-cloud-type community --min-gpu-mem 20 --min-survival 0.4 --need 5 rtx_3090 rtx_4090 l40 l40s rtx_a6000

# Use only RunPod, even if Vast.ai was previously enabled
weft provider enable runpod
weft provider disable vastai

# Use both providers
weft provider enable vastai
weft provider enable runpod

# Disable rental placement across all providers
weft provider disable vastai
weft provider disable runpod

# Return Vast.ai to the legacy default policy
weft provider reset vastai
weft provider reset runpod
```

### weft run

Queue a job on a remote host for managed execution.

```bash
weft run [flags] [host] <command...>
```

The host is optional; the local placement engine automatically selects the best
host based on GPU constraints, data locality, current utilization, and queue
depth.

By default, jobs are added to a queue and scheduled by the queue runner. It can
run multiple jobs on a host while keeping declared CPU allotments and RAM
reservations under host-wide targets.

Use `start <job-id>` to start a queued job immediately.

`weft run --if-online --json` (alias `--no-queue`) submits to an online inventory
host and prints a `weft.run.receipt.v1` receipt. Fallback callers may proceed only
on `placement_decision: "not_accepted"` with no `job_id`,
`accepted_immediately: false`, and `deduplicated` absent or false. This means
admission was refused before recording a job, or the provisional job was
successfully removed. `accepted_immediately` and `deduplicated` retain durable
work and do not authorize fallback. A nonzero exit, missing receipt, or cleanup
error alone does not authorize fallback.

Refusal receipts include an optional `rejection` object with required string
fields `code` and `detail`. The code is stable; detail is a human diagnostic,
limited to 1024 UTF-8 bytes at a Unicode character boundary. Full diagnostics
remain on stderr. Accepted and deduplicated receipts omit `rejection`.

| Rejection code | Cause |
| --- | --- |
| `inventory_target_required` | The requested target requires a rental rather than inventory admission. |
| `placement_evaluation_failed` | Live placement evaluation failed. |
| `no_eligible_online_host` | Placement found no eligible online inventory host. |
| `source_pin_failed` | Source snapshot pinning failed before admission; no job was recorded. |
| `host_constraints_unsatisfied` | The selected host cannot satisfy admission constraints. |
| `host_offline` | The selected host failed the reachability probe. |
| `admission_race_lost` | A post-record admission check lost capacity; the provisional job was removed. |
| `immediate_dispatch_failed` | Immediate dispatch returned an error; the provisional job was removed. |
| `dispatch_not_acknowledged` | Dispatch returned without queue acknowledgment; the provisional job was removed. |

Older v1 publishers may omit `rejection`. Consumers accept unknown nonempty
codes for forward compatibility, but reject malformed objects (including
`null`), invalid field types, oversized detail, or rejection combined with any
decision other than `not_accepted`. Neither a code nor its detail grants
fallback authority independently of the receipt's admission state.

`weft run --json --after wj42` (or `--depends-on`, `--after-any`) submits the
dependent job through the same hub-local admission and prints the same
`weft.run.receipt.v1` receipt. Accepted dependents report
`placement_decision: "queued"` with the recorded job's `job_id`, host, source
pin, and payloads; a retry under the same `--idempotency-key` reports
`placement_decision: "deduplicated"` for the recorded job, and a fenced key
reports `idempotency_key_fenced`. `--after` keeps wait-for-success and
`--after-any` keeps wait-for-completion semantics; the receipt never changes
what was admitted. `--json` still refuses draft, dry-run, wait/follow, and
kill combinations, and dependencies stay refused on the edge submission path.

Receipts that name a durable `job_id` (`accepted_immediately`, `queued`,
`deduplicated`, and the receipts inside `weft job lookup` / `weft job fence`)
may carry an optional `issuer` object. It is the [issuer
scope](#issuer-scope-weftissuerv1) of the control plane that holds `job_id`.
`selected_host` remains the execution target. The issuer is a different fact,
and it grants no execution, fallback, or deduplication authority. Receipts
without a `job_id` never carry `issuer`. The receipt's `api_version` stays
`weft.run.receipt.v1`; the field is additive.

**Flags:**
- `-C, --directory DIR`: Working directory (default: current directory path)
- `-m, --message TEXT`: Description of the job (for logging and queries)
- `--submitter-session ID`: Record an opaque routing identity instead of
  detecting one from the configured submitter-session environment variables.
  Integration processes use this to distinguish their child jobs from jobs
  submitted by the interactive session they inherited.
- `--attr KEY=VALUE`: Record an opaque client attribute on the job (repeatable,
  at most 32 per job). Keys match `^[a-z][a-z0-9_.-]{0,63}$`; values are 1–256
  bytes of UTF-8 with no control characters. A duplicate key, a missing `=`,
  or any limit violation is a usage error naming the offending `--attr`
  argument, and no job is created. Attributes are stored on the job, shown by
  `weft job list --format json` and `weft job inspect --json`, filterable with
  `weft job list --attr KEY=VALUE`, and carried on lifecycle hook events. They
  survive retry, restart, requeue, and move. **Weft attaches no behaviour to
  any attribute key**: attributes never influence placement, admission, the
  runner, remediation, or any scheduler decision. A `--from` copy inherits the
  source job's attributes unless the new submission passes its own `--attr`.
- `-e, --env VAR=value`: Set environment variable (can be repeated)
- `--tag TAG`: Tag to attach to the job (can be repeated). Most tags are user-defined; reserved scheduler tags such as `rental`, `inventory`, `benchmark-isolation`, `exclusive`, `interruptible`, and `cpu-intensive` are described in the [Placement guide](../guides/placement.md#reserved-tags).
- `--no-script-tags`: Do not infer new tags from the command script, including its interruptible default. Explicit tags and other tag sources are preserved. `--from` copies the stored tag set independently; use `--tag= --no-script-tags` to copy no stored tags and infer no new script tags. The inference policy survives copies and retries; `--no-script-tags=false` restores script-tag merging. Other script metadata continues to apply.
- `--draft`: Record the job locally in draft status (never contacts the host until you later promote it)
- `-f, --follow`: Follow log output when the queued job starts
- `--from ID`: Copy settings from an existing job, allowing overrides. Stored tags are copied except `processed`; an explicit `--tag` replaces the copied set, including an empty `--tag=`. Script tags are then merged unless `--no-script-tags` applies. Payloads are inherited by reference to their verified content-addressed R2 objects unless any `--payload` flags are supplied, in which case the explicit list replaces the inherited set. When inheriting, missing or unverifiable donor payloads refuse admission.
- `--source-of ID`: Reuse the immutable source closure submitted for an existing job instead of capturing and uploading the current tree. See "Reuse a recorded source closure" under [Advanced run options](#advanced-run-options)
- `--source-attempt N`: With `--source-of`, reuse exactly attempt `N`'s recorded closure (default `0`: latest attempt)
- `--after ID`, `--depends-on ID`: Start job after every specified predecessor succeeds. Repeat either flag for multiple prerequisites; the two spellings accumulate together. For inventory jobs this is enforced by the per-host queue; for rental jobs it is a placement gate — the downstream is held back from `weft start instance` selection until every predecessor succeeds, but co-location is not forced.
- `--after-any ID`: Start job after every specified predecessor reaches a terminal state, whether it succeeds or fails. Repeat for multiple prerequisites; this means **all predecessors finish**, not any one of them. Rental placement uses the same gating behavior as `--after`. Do not combine `--after-any` with `--after` or `--depends-on`.
- `--kill ID`: Kill a job by ID (synonym for `weft kill`)
- `--input ASSET`: Declare a data input. Accepts HF refs (`hf:model-id`), project-relative directories (`local:data/conllu/`), or absolute/tilde paths. HF assets influence placement scoring and trigger downloads; `local:` paths are synced via rsync before the job runs
- `--no-auto-inputs`: Skip HF inference from Python source and the command line. CLI, project, applicable PEP 723 and inherited input declarations retain their precedence and remain required. Refreshes and same-job retries retain this policy; new `--from` / `--source-of` submissions need the flag to suppress inference.
- `--payload NAME=PATH`: Capture one regular file as an immutable, job-scoped input artifact (repeatable). `NAME` must be one safe path component. Weft copies and hashes the bytes before accepting the job, stores them under the existing content-addressed artifact/R2 namespace, and stages them at `$WEFT_PAYLOAD_DIR/NAME` for every attempt on inventory and rental hosts. The staging directory is owner-private and files have mode `0600`; the job owner can still rewrite its staged copy. Staging survives `weft job describe` edits, deferred updates, and requeues: rebuilt queue entries re-stage the same accepted payloads. With `--from`, this flag replaces the donor's payload set; without it, donor payloads are inherited by verified R2 reference.
- `--output ASSET`: Declare a data output (e.g., `checkpoint:llama-ft-v1`, `local:cache/representations/`, or project output directories). Recorded on successful completion for downstream jobs; repeat it for extra files or directories outside the conventional `output/` and `outputs/` directories
- `--gpu CLASS`: GPU constraint with optional memory (e.g., `a100`, `ampere+`, `nvidia>=24GB`, `h100-pcie`, `h100-hbm3`)
- `--gpu cpu` (or `--gpu-class cpu`): Explicitly request no GPU. The job is recorded exactly like one submitted without GPU flags: no GPU class, no GPU memory reservation, no GPU count. It overrides GPU settings from script metadata or `--from`, and retries keep it. Combining it with `--gpus N`, a nonzero `--gpu-mem`/`--gpu-mem-max`, `cpu>=NGB`, or a nonempty `CUDA_VISIBLE_DEVICES` is rejected. Torch-project CUDA bounds still apply on NVIDIA hosts; to run on CPU on a GPU rental, also set `CUDA_VISIBLE_DEVICES=` ([details](../guides/workflow-guide.md#running-cpu-only-scripts-on-cloud-rentals)). `weft job describe`, `weft queue edit`, and `weft restart` reject the `cpu` selector; resubmit the job instead
- `--gpu-class CLASS`: Require a specific GPU class, variant, or generation (e.g., `a100`, `gh200`, `h100-sxm`, `ampere+`)
- `--gpus N`: Require exactly N GPUs on one host or rental instance
- `--gpu 'nvidia>=24GB' --gpu-mem 8`: Independent physical capacity selector and workload VRAM reservation (8 is illustrative, not a recommended budget). The capacity floor uses total VRAM; reservation plus headroom uses free VRAM. A lone `>=` selector still gates live free memory.
- `--gpu-mem GB`: Requested GPU memory in GB (weft adds `+2GB` headroom by default, except when the value matches a known hardware ceiling — see below)
- `--gpu-mem-strict`: Use exact `--gpu-mem` matching (disable default `+2GB` headroom)
- `--interconnect any|pcie|nvlink|nvlink-uniform`: Multi-GPU topology requirement
  (`any` is the default for `--gpus N`). `nvlink` requires NVLink to be present;
  `nvlink-uniform` additionally requires every participating GPU pair to be NVLink
  connected, which above two GPUs means SXM/NVSwitch parts only. See
  [placement](../guides/placement.md) for why a bridged host satisfies the first
  and not the second.
- `--nvlink-required`: Alias for `--interconnect nvlink`
- `--same-host`: Require all requested GPUs on one host; this is currently the only supported multi-GPU launch semantic
- `--cpu-cores N`: Require at least N effective CPU cores/vCPUs on rental offers
- `--cpu-reserve N`: Reserve N CPU cores for this job on whichever host runs it. Cores are absolute; the runner normalizes them to a percent of the destination host's cores (rounded up), so the same reservation is portable across hosts. A percent allotment set later with `weft job describe --cpu` wins over the reservation.
- `--setup none`: Declare that the job owns its environment; detected project setup is skipped and its torch pin does not constrain placement unless the command can import that project environment. PEP 723 and explicit GPU runtime bounds still apply. Survives requeue and `weft job describe` rebuilds; omit the flag (or use `--setup auto`) for normal auto-detection.
- `--provider vastai|runpod`: Restrict rental placement to one cloud provider. Use this for provider-specific testing; omit it for normal automatic provider selection.
- `--runpod-cloud-type community|secure`: For RunPod-bound jobs, choose the RunPod cloud type for this job. A non-empty value records the job as RunPod-bound without changing global defaults.
- `--max-hourly-rate USD`: Reject rental offers whose total recurring rate, including storage for the requested disk size, exceeds this amount. A group in which every job has an explicit rate cap may launch beyond the autopilot's global hourly soft target, provided the selected offer satisfies every cap.
- `--max-spend USD`: Bound this logical job’s attributed rental setup + run cost cumulatively across physical attempts. Another job’s spend does not consume this cap. This is separate from `start instance --max-spend` and aggregate `--budget` ceilings.
- `--max-time DURATION`: Set a hard lifetime for that rental instance (for example, `2h30m`).
- `--wall-time DURATION`: Limit setup and command execution for each attempt, excluding input staging; staging has a separate one-hour bound. `0` means unlimited. Retries retain the accepted limit independently of the rental's `--max-time`.
- `--min-survival FRACTION`: Set the minimum accepted Weft learned end-to-end survival probability, from `0` to `1`; `0` disables the floor. This is distinct from the provider reliability score filtered by `[campaign] reliability` (default `0.95`).
- `--grace-period DURATION`: Override how long the instance remains available after a job failure; `0` disables the grace period.
- `--duplicate-run-risk accept|avoid`: Set this job's own duplicate-run-risk policy, overriding the global `[autopilot] duplicate_run_risk` for this job only. It decides whether an automatic cordon of a host Weft cannot observe (source sync wedged, host unreachable) returns the queued job to the pool when it may already have been dispatched there: `accept` re-places it and risks a second run; `avoid` keeps it on the host. Any other value is refused at submit time. Without the flag the script's `[tool.weft] duplicate-run-risk` applies, then a `--from` job's policy, then the global setting. The policy survives retry, restart, requeue, and re-placement, and `weft info` shows it. A pool-bound job is never re-placed by these cordons, whatever the policy. See [Duplicate-run risk](../guides/placement.md#duplicate-run-risk).

Use `0` to clear `--max-hourly-rate`, `--max-spend`, or `--max-time` when
overriding values copied with `--from`. Use `default`, `clear`, or `auto` to
remove a `--grace-period` override. If the hourly-rate or survival filters
remove every offer, the job remains queued and `weft diagnose` reports the
constraint. `weft diagnose job JOB_ID` also performs a read-only live-market
counterfactual analysis: it holds the requested GPU class fixed and reports
which one-factor relaxations expose additional or viable offers.

**Hardware-ceiling auto-strict.** When `--gpu-class` (or `--gpu`) names a
specific model and `--gpu-mem` matches that model's actual capacity (A100
40GB/80GB, H100 80GB, H200 141GB, RTX 4090 24GB, RTX 3090 24GB, and other
catalogued sizes), weft treats the value as the hardware ceiling and skips
the `+2GB` headroom — adding it would over-constrain the search filter
past what the hardware reports. So `--gpu-class a100 --gpu-mem 80` and
`--gpu 'a100>=80GB'` produce the same `gpu_ram>=80` filter. Non-ceiling
values like `--gpu-mem 60` still get the headroom (effective 62GB). The
catalogued models live in `internal/gpucatalog/memory.go`. Jobs
persisted under the older behavior (where the headroom was applied at
submit time, baking 82 into the DB for an A100 80GB request) are
recognized at filter time and rolled back automatically. No manual
`weft restart` is required.
- `--produces PATH`: Artifact path this job produces (repeatable, e.g., `output/model.pt`)
- `--needs PATH:VERSION`: Artifact path:version this job needs (repeatable, e.g., `output/model.pt:100`; if the producer is on a live reusable rental, autopilot co-locates the consumer on that rental queue so it starts after the producer completes; otherwise rental/ephemeral producer artifacts are staged from cloud artifact storage, including producers that completed hours or days earlier — no need to pre-fetch with `weft artifact get` and pass `--input local:`)
- `--dry-run`: Show placement scores without submitting the job. For rental offer cost, survival, and memory-headroom previews, use `weft start instance --dry-run` or `weft instance new --dry-run` after the job is queued.
- `--no-sync`: Skip immediate on-prem dispatch sync. Submit-time cloud source
  pinning still runs.
- `--wait`: Wait for the job to complete before returning

**Script metadata:** Python scripts can declare resource requirements inline
using a [PEP 723](https://peps.python.org/pep-0723/) `[tool.weft]` table.
These are applied as defaults — CLI flags take precedence. See
[Workflow Guide § Script metadata](../guides/workflow-guide.md#script-metadata).
Installed worker commands that publish their own result envelope, such as
`agent-execution-worker execute` and `agent-review-worker execute`, are handled
through that worker contract. Agent-execution protocol 2 uses the canonical
`.agent-execution/results/<model-call-id>.json` path; protocol 1 and agent-review
support `--evidence-out`. Ordinary artifacts named `result.json` are not
treated as worker results. A declared supported envelope controls semantic
completion without changing the factual process exit code.
For Vast.ai instance launches, metadata also supports `vast-cap-add` to request
extra container capabilities (for example, `["SYS_ADMIN"]`).
Set `interruptible = true` in `[tool.weft]` to opt a script into interruptible
cloud placement (equivalent to tagging the job with `--tag interruptible`). The
key `preemptible` and tag `preemptible` are accepted as synonyms.
Scripts with long CPU-bound phases can also declare hang-watchdog overrides in
`[tool.weft]`: `gpu-idle-timeout` and `stdout-silence-timeout` take Go
durations (for example `"45m"`); `"off"` or `"0"` (quoted strings) disables
that watchdog. The
matching flags are `--gpu-idle-timeout` and `--stdout-silence-timeout`.
A script can also set its own duplicate-run-risk policy with
`duplicate-run-risk = "accept"` or `"avoid"` in `[tool.weft]` (the matching
flag is `--duplicate-run-risk`, which wins). Any other value makes the
submission fail.

**OOM history:** When a job fails with a GPU out-of-memory error, weft records
the GPU capacity. On subsequent submissions of the same command, the minimum
effective GPU memory requirement is automatically raised above the capacity that
caused the OOM, preventing the same failure from repeating. An explicit
`--gpu-mem` flag overrides this floor.

If an explicit-host run can't reach the host, the CLI records the job locally
with that host target and defers it to the remote queue. Any full host sync can
append the saved entry later: `weft sync`, the daemon sync loop, and TUI
background sync all dispatch queued jobs whose destination is already known.
This still happens while autopilot is paused, because autopilot pause stops new
placement decisions and instance creation, not sync dispatch to a known host.

Draft job records (`--draft`) stay local and are not dispatched. Submission
still uploads and records their source pin so later activation cannot pick up a
different working tree. To activate a never-run draft and make it eligible to
execute, run `weft job draft <id>` to toggle its status. This does not discard it.

**Examples:**
```bash
# Queue a job (default behavior)
weft run deepthought 'python train.py'

# Let autopilot rent 8 H200s within explicit price and lifetime limits
weft run --tag rental --gpu h200 --gpus 8 \
  --max-hourly-rate 33.20 --max-spend 83 --max-time 2h30m \
  --min-survival 0.6 --grace-period 0 'python train.py'

# Start a queued job immediately
weft start wj123

# Submit only to an online inventory host
weft run --if-online --host deepthought 'python train.py'

# With description (recommended)
weft run -m "Training GPT-2 with lr=0.001" deepthought 'with-gpu python train.py --lr 0.001'

# Explicit working directory
weft run -C /mnt/code/LM2 deepthought 'with-gpu python train.py'

# Submit and follow log output when the job starts
weft run -f -m "Training run" --host deepthought 'python train.py'

# Set environment variables
weft run -e CUDA_VISIBLE_DEVICES=0 -e BATCH_SIZE=32 deepthought 'python train.py'

# Tag jobs for later filtering
weft run --tag exp-012 --tag notebook-sync deepthought 'python train.py'

# Run a job exclusively (waits until no other jobs are running, blocks others while running)
weft run --tag exclusive deepthought 'python large_model.py'

# Run a benchmark (exclusive + waits for system-wide idle: low CPU, RAM, GPU, VRAM;
# auto-placement skips hosts marked shared = true)
weft run --tag benchmark-isolation deepthought 'python bench_encode.py'

# Force rental placement (legacy alias: --tag cloud)
weft run --tag rental --gpu a100 'python train.py'

# Keep a job on inventory hosts only (legacy alias: --tag on-prem)
# Inventory-tagged benchmark jobs may still use shared inventory hosts
weft run --tag inventory --gpu a100 'python train.py'

# Run job after another succeeds
weft run --after wj42 deepthought 'python eval.py'

# Run cleanup job after another completes (success or failure)
weft run --after-any wj42 deepthought 'python cleanup.py'

# Artifact-based dependencies (file-path deps instead of job-ID deps)
# Job 100: training — declares it will produce a checkpoint
weft run --produces output/model.pt -m "Fine-tune Llama-3 8B" 'python train.py'

# Job 101: eval — depends on job 100's checkpoint
weft run --needs output/model.pt:100 -m "Eval on MMLU" 'python eval.py'

# Job 100 fails. Retry as job 102, replacing version 100:
weft run --produces output/model.pt:100 -m "Fine-tune (retry)" 'python train.py --resume'
# Job 101 automatically picks up job 102's output — no re-editing needed

# Rental producer + downstream dependency (cross-host)
weft run --tag rental --gpu nvidia \
  --produces output/model.pt \
  -m "Train on rental GPU" 'python train.py'
# Job 1046 queued on a rental instance

weft run --gpu nvidia \
  --needs output/model.pt:1046 \
  --after wj1046 \
  -m "Eval" 'python eval.py'
# Downstream job waits until 1046 completes and artifact upload is available,
# then stages output/model.pt from cloud artifact storage before execution.

# Kill a job
weft run deepthought --kill 42
```

The `--produces`/`--needs` flags let you build multi-step pipelines without
hard-coding job IDs into downstream commands. When a producer fails and you
retry it with a version suffix (`:100`), all consumers keyed to that version
pick up the replacement automatically.

The suffix is an immutable **version label**, not necessarily the publishing
job ID. Publisher selection reads the persisted `jobs.produces` declarations
(JSON strings); the artifact-download cache is not a version registry. For a
path and version, the matching declaration on the highest job ID wins. Job IDs
are allocated in submission order by SQLite, so this preserves recorded retry
order without relying on completion time, object-list order, or a new alias
journal. Editing an older job does not move it ahead of a newer retry. An
unversioned declaration uses its own job ID; conventional outputs without a
matching declaration retain the original job-ID lookup.

Selection happens **before** readiness checks. A later failed, pending, unknown,
or tombstoned publisher blocks admission rather than falling back to the
original or an earlier successful retry. A still later replacement can supersede
that failed retry. Only the selected publisher's authoritative physical attempt
can supply publication evidence and storage keys; an object left by an older
attempt (including run-zero objects) is not sufficient. Consumer `--needs`
strings and version-marker names stay unchanged. Explicit `--after` dependencies
remain job-ID dependencies and are not redirected by `--produces`.

Long-running autopilot runners (the daemon, `weft autopilot run`, `weft
narrate`, the list TUI) check a rental consumer's publication readiness in the
background, so a slow or unreachable R2 never holds up planning for other jobs.
A consumer is planned once that check completes for its current producer
attempt; the actual launch or reuse re-verifies the publication. TUI readiness
notifications survive navigation between views. `--once` runs and manual
relaunches check inline.

A directory declaration also covers member paths at a `/` boundary (not sibling
paths sharing a prefix). Materialized directory needs without a trailing slash
can expand into exact-attempt member keys on source-isolated inventory and rental
runtimes; explicit trailing-slash `--needs` remains invalid. Conflicting
publication bindings are refused. Legacy SSH canonical staging supports single
files/members, not expanded directories. For replacements it re-stages bytes
rather than treating an old version marker or equal file size as publisher
provenance. Existing shared-tree co-location behavior for non-replacements is
unchanged; source pins, placement controls, and science inputs are not rewritten.

Dependency behavior differs by artifact location:
- Inventory-host artifacts are staged from the producing host when needed.
  Without `--host`, the producer's host is only a preference: it is reused when
  it passes the same hard eligibility checks (GPU, driver/CUDA, platform, CPU,
  memory) as any other placement candidate. Otherwise the job keeps ordinary
  automatic placement — another eligible inventory host, or unplaced for rental
  selection unless tagged `inventory` — and needs the producer's published
  artifacts. Needs from producers on several hosts never select one of them.
  An explicit or positional host stays a hard target and is refused when it
  is ineligible or differs from the producer's host.
- Rental/ephemeral producer artifacts are staged from cloud artifact storage.
- If a dependency target is not ready yet (producer still running or artifact
  not uploaded), the downstream queued job stays deferred until it is available.

### weft estimation

Inspect or rebuild the command-level predictor models.

```bash
weft estimation status
weft estimation train [--if-schema-changed]
weft retrain [--if-schema-changed]
```

`status` reports whether the predictor is ready, rebuilding in the background,
or blocked by a schema mismatch. `train` and the top-level `retrain` alias
force an immediate rebuild from the configured job databases.

### weft data

Query data locality and request HF asset downloads onto specific hosts.

```bash
weft data where <asset-ref>
weft data fetch <asset-ref> --host <host> [--revision <rev>]
weft data requests [--host <host>]
weft data requests reconcile <id> [--json]
```

Asset reference forms accepted by `weft data` include:
- `hf:<repo-id>` for Hugging Face model repositories
- `hf-dataset:<repo-id>` for Hugging Face dataset repositories
- `hf-file:ORG/REPO@<40-hex-commit>/path` for a commit-pinned Hugging Face file
- `checkpoint:<name>` for a named checkpoint
- `job-output:<name>` for a named job output

`where` looks up the local inventory database and shows which hosts are known
to have the asset, including the last seen time and discovered cache path.

`fetch` creates a persistent download request record, runs the download on the
target host, rescans the HF cache, and updates the local inventory on success.
Repository downloads prefer `hf download`, fall back to legacy
`huggingface-cli download`, then use Python's `snapshot_download` when neither
CLI is installed. Fetch checks free space on the target HF cache volume before
transfer. `localhost` runs locally instead of over SSH.

`requests` shows past and current download requests recorded by the CLI. Use it
to audit which host was asked to download what, and whether the request
completed or failed.

`requests reconcile ID` observes only the exact remote run bound durably before
that request's worker starts. A recorded nonzero exit settles failure; exit zero
settles completion only after the asset passes the downloader's readiness
probe. Lost spawn replies, observer loss, unreachable hosts, missing or malformed
status, and unverified readiness preserve custody as unknown. Settled requests
are not overwritten. Reconciliation never starts, restarts, or kills a worker.
It runs on the hub; edges explicitly refuse local-ledger reconciliation.

Requests without a recorded run binding cannot be reconciled from timestamps,
process IDs, or similarly named directories. JSON receipts use
`api_version: "weft.data.requests.reconcile.v1"` and distinguish `completed`,
`failed`, `running`, `unknown`, and `settled` outcomes. An unknown outcome is
not evidence that a download failed or that its cache is ready.

**Flags:**
- `--json`: Emit JSON instead of a table
- `weft data fetch --host HOST`: Host that should cache the asset; may be an inventory host or `localhost`
- `weft data fetch --revision REV`: HF revision to download (default: `main`)
- `weft data requests --host HOST`: Filter recorded requests by host

**Examples:**
```bash
# Find where a model is currently cached
weft data where hf:EleutherAI/pythia-160m

# Download a model to a specific host
weft data fetch hf:EleutherAI/pythia-160m --host cool100

# Download a model onto the local machine
weft data fetch hf:EleutherAI/pythia-160m --host localhost

# Download a dataset revision to a host
weft data fetch hf-dataset:HuggingFaceFW/fineweb --host cool30 --revision main

# Show request history
weft data requests
weft data requests --host cool100
```

#### weft data publish

Publish a single local or remote file as a portable named asset. Consumers use
`--input asset:<name>` and Weft stages the file into the consumer workdir at
the recorded target path.

```bash
weft data publish <local-path> --name <name> [--target-path <path>]
weft data publish --host <host> <remote-path> --name <name> --target-path <path>
weft data publish <host>:<remote-path> --name <name> --target-path <path>
```

Remote publish requires `--target-path` because an absolute path on another
host does not define where the file should appear in the consumer workspace.
Directories are not supported.

**Flags:**
- `--name NAME`: Stable name to publish under (required)
- `--target-path PATH`: Workspace-relative path to stage into at consumer
  launch time (default: derived from the local path's repo-relative location)
- `--host HOST`: Remote host where the source file lives
- `--json`: Emit a machine-readable publication receipt instead of the human
  summary

On success `--json` prints exactly one `weft.data.publish.v1` receipt object
and nothing else on stdout. The receipt carries the stable asset identity
(`name`, and `asset_ref` as the `asset:<name>` consumer reference), the
content the name now resolves to (`sha256` hex of the published bytes,
`size_bytes`, `content_type`), where consumers find the bytes (`r2_key` and
the workspace-relative `target_path` staged at consumer launch), and
`uploaded`: `true` when this invocation uploaded the bytes, `false` when an
object with the same content hash was already in R2 and only the name → hash
mapping was (re)registered. A nonzero exit prints no receipt; failures keep
their human diagnostics on stderr.

```json
{
  "api_version": "weft.data.publish.v1",
  "name": "exp540-planning-shapes",
  "asset_ref": "asset:exp540-planning-shapes",
  "r2_key": "assets/<sha256-hex>",
  "sha256": "<sha256-hex>",
  "size_bytes": 209,
  "content_type": "file",
  "target_path": "output/exp540-planning-source/shapes.jsonl",
  "uploaded": true
}
```

Unknown fields may be added within `weft.data.publish.v1`; consumers should
ignore them. A future breaking schema changes `api_version`.

### weft prune

Preview reclamation of disposable local Weft storage, or apply the same guarded
collectors to the eligible backlog:

```bash
weft prune
weft prune --apply
```

Cleanup covers payload staging, the client job-output cache, superseded local
telemetry with durable publication receipts, and managed recovery copies. Each
collector reports its own failures and retained data; a blocked store does not
prevent the other collectors from running. Counts and logical byte totals do
not establish physical space reclaimed on APFS. Measure filesystem availability
before and after cleanup.
Preview opens the jobs database read-only. A schema mismatch blocks
database-backed collectors without migrating it or rotating recovery copies.

Payload capture and download files are temporary. Proven abandoned
pre-acceptance staging can be deleted without first uploading it. Accepted draft,
unplaced, and queued jobs retain their submission packets, including any sole
local input copy. Active operations and uncertain acceptance or publication
remain protected. New accumulation triggers a bounded cleanup step; there is no
periodic background sweeper. An explicit prune drains the eligible backlog.

Weft preserves the durability promised by successful explicit artifact uploads,
the inputs and identities required to replicate uploaded jobs, and their
outputs. Workload submission does not create an archive of failed or abandoned
submission attempts. Local cache residency is separate from those obligations.

This command leaves the active database, producer snapshots, research working
trees, and recovery evidence intact. It does not upload unbanked telemetry,
compact SQLite, launch jobs, or terminate processes. To preview removal of
restorable copies in a project tree, use
`weft artifact prune --local --dir PATH`; add `--apply` after inspecting its plan.

### weft release

On macOS, `just install` prepares the CLI's agent identity before publishing an
immutable executable release. Publication advances the active release and keeps
its immediate predecessor. Reinstalling the same CLI/agent pair does not rotate
rollback. Executable aliases resolve the prepared agent identity beside the
immutable body, including after an agent-only upgrade.

After installing Weft remotely, run shared release retention on that host:

```bash
agent-host-sync releases gc --tool weft
```

`just install` runs this command automatically after activation. The collector
keeps the active release, its immediate rollback, and any release still in use.
`agent-host-sync` must be installed and available on `PATH`.

Import an existing versioned installation only with verified deployment order:

```bash
weft release adopt --active ACTIVE_DIRECTORY --rollback PREVIOUS_DIRECTORY
```

Adoption changes canonical executable aliases and the `current` directory link;
it does not infer rollback from timestamps or delete releases.

### weft db

Manage the local jobs database (`~/.local/state/weft/jobs.db`, or
`$XDG_STATE_HOME/weft/jobs.db`): take consistent snapshots, archive terminal
raw telemetry, and prune old snapshots.

Configuration remains under `~/.config/weft` (or `$XDG_CONFIG_HOME/weft`).
Producer staging and legacy migration inputs live under
`~/.local/share/weft/artifacts` (or `$XDG_DATA_HOME/weft/artifacts`).
Disposable output and raw-telemetry bodies use OS user-cache storage; their
R2 receipts, not local bodies, establish output custody. When changing any
XDG base-directory
override, stop all Weft processes first and reinstall the launchd daemon so
the service records the same absolute overrides as the CLI.

#### Automatic pre-migration backups

Whenever `weft` opens a database that needs a schema migration, it first
writes a recovery copy to `~/.local/state/weft/backups/jobs.db.pre-migration-v<N>-<timestamp>.db`
using SQLite's `VACUUM INTO`. The previous on-disk schema version is encoded
in the filename. No copy is written on first init (empty DB) or on read-only
opens.

Before writing the recovery copy, Weft checks available space on the destination
filesystem against twice the combined database and SQLite companion file sizes.
This is a conservative estimate, not a prediction of the compacted copy's size.
A warning reports low headroom or an unknown measurement, the destination and
measurement paths, and the available and estimated bytes when known. The check
does not skip the recovery attempt, remove existing copies, or change migration
locking and recovery ownership.

Only one process at a time migrates a database. It holds an exclusive lock on
`.jobs.db.migration.lock` beside `jobs.db` from its check for pending
migrations through the copy and the migration. A process that waited
re-checks and does nothing if the schema is already current. A process that
cannot take the lock does not migrate, and the command fails. If the copy
cannot be written (for example, the backup directory is full or read-only),
the migration still runs under the lock and earlier copies are left as they
were.

The copy is written under a hidden staging name. It is renamed to the name
above only after it reads back as a complete database at version `N` with no
SQLite `-journal`, `-wal`, or `-shm` file beside it. A staging copy left by a
killed migrator is removed by the next migrator. Only names in the exact
format weft writes are removed this way; lookalike names and symlinks are kept.

Before the migration changes anything, the migrator records which copy covers
it in `.jobs.db.migration-recovery.json` beside `jobs.db` (or that it has no
copy, because the copy failed or the database was new). A migration that
fails, is killed, or stops partway is retried with that same copy. Partial
state, such as dropped views or changed rows at an unchanged schema version,
is never copied. Retries write no further copy. If the copy failed before the
first attempt, retries proceed without a copy rather than copying partial
state.

A newer binary extends the recorded target before applying its additional
migrations, while retaining the original pre-image. A binary whose target
cannot cover the unfinished sequence refuses to migrate it.

Before migrating, an unreadable record, an unknown format, or a copy that fails
its recorded name, size or schema-version checks stops the schema update.
Restore the named copy, or remove the record to accept that the next attempt
copies the database as it is now.

After a successful migration, its copy is verified again before becoming the
recorded copy and retiring the previous one. If the replacement disappeared or
fails verification, the previous copy and pending record are kept and a warning
is logged. The previous copy is removed only if it is still a standalone file
with its recorded name and size, whose content reads as a weft database at the
version in that name. Copies the record does not name are kept. This includes
copies written before records existed, manual snapshots, copies with SQLite companion
files, copies whose applied version cannot be read, and unrelated files. Remove
those with `weft db gc` once they are no longer needed.

If a migration corrupts state, recover by stopping all `weft` processes and
copying the recorded pre-migration backup over `~/.local/state/weft/jobs.db`.

#### `weft db snapshot`

```bash
weft db snapshot [--out PATH | --replace-recovery]
```

Take a consistent point-in-time snapshot of the database. The destination is a
self-contained `.db` file (no `-wal`/`-shm` companions) that can be opened
directly by `sqlite3` or by analysis tools.

**Flags:**
- `--out PATH` — destination file (default:
  `~/.local/state/weft/backups/jobs.db.snapshot-<timestamp>.db`)
- `--replace-recovery` — replace recorded recovery ownership with a verified
  snapshot of the current database, then retire the previous recorded copy;
  mutually exclusive with `--out`

Replacement holds the migration/recovery fence without running migrations.
It requires the current schema, refuses pending migrations or unreadable,
unknown or changed recovery ownership, and checks destination headroom before
allocating a copy. The replacement must pass standalone-file, schema-version
and SQLite integrity checks. Its bytes and ownership record are synced before
the previous copy is removed. An uncertain publication keeps both copies.

This deliberately replaces an older historical recovery point with the current
state. Archive and verify the older point first if it must remain recoverable.
R2 is optional; the replacement operation itself uses local storage.

**Examples:**
```bash
# Default path under ~/.local/state/weft/backups/
weft db snapshot

# Custom destination, e.g. for offline analysis
weft db snapshot --out ~/Analysis/jobs-2026-04-30.db

# Replace an oversized historical recovery copy after preserving it as needed
weft db snapshot --replace-recovery
```

For periodic backups, drive this from `launchd` or `cron` — weft does not
ship a backup daemon. A daily snapshot via launchd is one plist.

#### `weft db archive-telemetry`

```bash
weft db archive-telemetry [--apply] [--compact] [--limit N] [--run ATTEMPT]
```

Move terminal raw timeseries, rich resource telemetry, and host samples from
SQLite into verified, attempt-scoped R2 objects. Compact per-attempt summaries
remain in SQLite, so ordinary status and estimation reads do not fetch raw
bodies. Active-attempt rows are never selected.

R2 is the durable raw copy. Known samples without complete producer-source
proof are published at content-addressed snapshot keys. A verified snapshot
permits eviction of the rows it covers but does not close producer backfill;
terminal execution status alone does not prove that every sample was received.
A later complete producer stream can supersede its snapshot.
Cloud completion cleanup retains producer results while raw rows or an
incomplete receipt remain for any of the three kinds. A publication-drain
report does not substitute for complete-stream telemetry custody.

Inventory synchronization observes publication readiness before optional raw
backfill, prioritizing recent physical attempts within the remaining sync
budget. Cancellation stops subsequent remote reads and unfinished uploads retain
their samples. Historical streams remain pending when collector policy is unknown;
current job tags do not establish that an earlier attempt produced no stream.

New observations extend a snapshot on the next archival pass. The pass verifies
overlapping values and publishes a fresh content-addressed object before
atomically moving the receipt and evicting covered rows. A publisher prepared
from stale custody cannot replace a concurrently advanced receipt or summary.

The command is resumable and defaults to a dry run. Each kind's coverage proof,
summary, receipt, and row eviction commit atomically. A failed or unverifiable
publication retains its source and reports an error without stopping other
kinds. Legacy local-only archives are released only after verified R2 custody.
Archival creates no additional durable raw copy or automatic database backup.

A failed physical release keeps the exact local path listed as pending.
Rerunning finishes the removal and acknowledges it without re-uploading bytes
already covered by the receipt. A positively absent body can be acknowledged;
a replacement pending path is preserved.

`--compact` runs `VACUUM` between two truncating WAL checkpoints. A busy
initial checkpoint stops compaction. A failed final checkpoint reports that
the database was repacked but physical space reclamation is pending. Let
active database transactions finish before retrying; compaction does not
terminate readers or writers.

Explicit raw reads verify the registered size and SHA-256 before exposing
bytes through an OS-evictable cache. Eviction refetches from R2; a failed
registered-object read reports an error rather than substituting empty data.
Raw JSON provenance distinguishes snapshot custody from complete-stream proof
with `complete_stream`.
Snapshot reads that include newer SQLite observations are provisional unions
(`source: r2+db`), with no R2 receipt assigned to the merged whole. A complete
producer object's R2 bytes remain authoritative over late local observations.

```bash
# Count eligible attempts and rows
weft db archive-telemetry

# Process a bounded batch
weft db archive-telemetry --apply --limit 100

# Complete archival and reclaim the database pages
weft db archive-telemetry --apply --compact
```

#### `weft db gc`

```bash
weft db gc [--keep N] [--apply]
```

Prune eligible standalone snapshots in `~/.local/state/weft/backups/`, keeping
the N newest plus the copies owned by retained or pending migration records.
Defaults to dry-run; pass `--apply` to delete. Eligible names are
`jobs.db.pre-migration-*.db` and `jobs.db.snapshot-*.db`. Snapshots with SQLite
`-journal`, `-wal`, or `-shm` companions remain outside rotation. Unrelated files
are untouched. A malformed recovery record blocks pruning. Application refuses
an active migration or snapshot writer and rechecks the plan under that fence.
Before deletion, application syncs the ownership-record directory so a previous
interrupted directory sync cannot leave retirement ahead of durable ownership.
`--keep 0` still protects the retained copy; use `db snapshot --replace-recovery`
to advance that ownership explicitly.

**Flags:**
- `--keep N` — number of newest snapshots to keep in addition to recorded recovery ownership (default: 1)
- `--apply` — actually delete (without it, only previews)

**Examples:**
```bash
# Preview excess snapshots (keep the newest and recorded recovery copies)
weft db gc

# Keep the 5 newest plus recorded recovery copies
weft db gc --keep 5 --apply

# Remove unowned snapshots; preserve recorded recovery copies
weft db gc --keep 0 --apply
```

### weft sky

Submit or mirror SkyPilot managed jobs while keeping Weft as the local job
ledger.

```bash
weft sky submit [flags] <command>
weft sky import --project NAME [--cwd DIR] [--job wjID] [--task ID-OR-NAME] [--command COMMAND] <sky-job-id>
weft sky sync [--project NAME]
```

SkyPilot jobs get normal Weft job IDs (`wj...`) and appear in
`weft job list`, project views, `--unprocessed` queries, `weft log`, and
`weft cancel`. SkyPilot remains the external executor: it owns cloud resource
selection, cluster lifecycle, retries, and raw task execution. Weft does not
create rental instance rows, run its cloud agent, collect R2 outputs, or report
direct rental costs for these jobs.

`weft restart` / `weft retry` and `weft edit` refuse SkyPilot-backed jobs:
creating or editing a local attempt would not change the managed execution.
Move, unplace, launch-new, draft, pause, and resume controls are likewise not
available. Submit a new SkyPilot job instead. Local bookkeeping remains
available through the dedicated tag, project, and processed commands.

`weft log wj...` requests the bound SkyPilot task's retained output and exits;
add `--follow` to keep following it. Normal tail/follow views send the line
limit to SkyPilot; grep filters that bounded view incrementally while
following. `--full` and ranges fetch the complete retained stream. SkyPilot
uses zero to mean the entire retained log, so its follow view requires a
positive line limit. When a managed job has multiple tasks, Weft keeps the task ID in the
binding so logs and status refresh address the same task.

`weft kill` / `weft cancel` first refreshes the SkyPilot queue. Because
SkyPilot cancellation is managed-job-wide, Weft refuses a task-qualified
cancel when sibling tasks are visible or task membership cannot be confirmed.
After a successful request, the job remains in its last confirmed nonterminal
status with a secondary “cancel requested” marker until SkyPilot positively
reports a terminal outcome. The CLI and both job-list TUIs use this same path.

Weft does not collect artifacts from SkyPilot-backed jobs. `weft artifact sync`
refuses an explicitly selected SkyPilot job and excludes it from bulk
outstanding sync; use executor-managed storage for those outputs.

For Weft-owned rentals, queue jobs with `weft run --tag rental ...` and launch
them with `weft start instance`, `weft instance new`, or the autopilot. Weft
records the rental lifecycle in `wi...` instance rows and reports it through
`weft info` and `weft instance audit`; it does not currently expose a
`weft run --managed` flag that guarantees a dedicated one-rental lifecycle per
single job.

**Common flags:**
- `--project NAME`: associate the mirrored job with a Weft project
- `--cwd DIR`: working directory/source mount recorded for the job
- `--job wjID`: rebind an earlier unconfirmed submission to its original Weft job
- `--task ID-OR-NAME`: select one task within a multi-task managed job; the
  managed-job ID and task are matched together
- `--command COMMAND`: record the task command for a new import when the
  installed SkyPilot queue output does not expose it. Current SkyPilot releases
  require this for new imports; recovery with `--job` keeps the original Weft
  command.
- `-m, --message TEXT`: local Weft description
- `--gpu` / `--gpu-class`: SkyPilot accelerator class
- `--gpu-count N`: accelerator count
- `--gpu-mem GB`: currently rejected for SkyPilot submissions because
  SkyPilot task YAML has no standalone GPU-memory constraint; select a GPU
  class with `--gpu` instead
- `-e, --env KEY=VALUE`: environment variable in the generated task
- `-t, --tag TAG`: local Weft tag for filtering and processed bookkeeping

Examples:

```bash
weft sky submit --gpu a100 -m "SkyPilot training" 'python train.py'
weft sky sync
weft job list --unprocessed
weft log wj123
weft cancel wj123

weft sky import --project calibration --command "python train.py" 42

# Recover a submit whose outcome was unknown, without creating a second wj row.
# Repeating this exact command is safe.
weft sky import --job wj123 42
```

### weft r2 ls

List all objects under an R2 key prefix:

```bash
weft r2 ls job/2073/
weft r2 ls job/2073/ --json
```

`--json` returns a single document with `schema_version: "weft.r2-ls/v1"`,
the requested `prefix`, and an `objects` array. Each object has `key` and
`size_bytes`; `last_modified` (RFC 3339) and `etag` are included when known.
An empty listing has `objects: []`. Keys are exact storage keys, including
whitespace. Listing failures return a nonzero exit status without a partial
document. Without `--json`, output is a human-readable size/key table.
### weft r2 rm

Plan deletion of exact scratch-object keys, then apply the plan only after
macOS LocalAuthentication confirms device-owner presence:

```bash
weft r2 rm --plan history-speedtest/run-a/payload.bin history-speedtest/run-b/payload.bin
weft r2 rm --apply <plan-id>
```

Planning HEADs every key and records its size, ETag, and matched allowed prefix
in a content-hashed plan under the Weft state directory. Plans expire after 15
minutes. By default `[r2].deletable_prefixes` is `["scratch/"]`; a key can be
planned only when it matches one of these explicit prefixes. Set the list to
`[]` to disable deletion. Each prefix must end in `/` and cannot overlap a
Weft-managed namespace.

For a one-off cleanup of `history-speedtest/`, temporarily add this value to
the existing `[r2]` table in `~/.config/weft/config.toml`, then plan and apply:

```toml
deletable_prefixes = ["scratch/", "history-speedtest/"]
```

```bash
weft r2 rm --plan history-speedtest/run-a/payload.bin history-speedtest/run-b/payload.bin
weft r2 rm --apply <plan-id>
```

The default caps are 100 objects and 1 GiB; `--allow-large` explicitly
overrides them. Apply rechecks the plan hash, bucket, expiry, consumption state,
and every object's size and ETag before deleting exactly the listed keys. Apply
requires Touch ID/device-owner authentication on macOS; typed confirmation,
terminal presence, and environment flags do not authorize deletion. Other
platforms refuse apply. Plans and the append-only audit log are stored under
`~/.local/state/weft/r2-rm/` (or the configured XDG state directory). Remove
the temporary `history-speedtest/` entry after cleanup.


### weft r2 cat

Stream an exact R2 object to stdout:

```bash
weft r2 cat jobs/2073/runs/4001/outputs/output/result.bin
```

The 15-second timeout bounds the initial response wait and stalls while
reading the object. It cannot interrupt a blocked stdout write. A transfer
that keeps making progress can run longer. Retrieval and write failures
return a nonzero exit status.

### weft artifact

Track job outputs by physical attempt and retrieve them from the recorded
remote copy or the local output cache.

Artifacts can be declared in a remote manifest or discovered in output
directories. Synchronization records their logical paths, attempt identity,
remote locators, and observed sizes. Client cache bodies are disposable;
R2-published outputs provide the durable recovery path. The default cache root
is `~/Library/Caches/weft/client-artifacts/` on macOS and
`~/.cache/weft/client-artifacts/` on Linux. An absolute `XDG_CACHE_HOME` override
places it under `$XDG_CACHE_HOME/weft/client-artifacts/`.

R2 synchronization registers the union of the selected physical attempt's
manifest entries and listed outputs, including files uploaded after the
manifest snapshot. An unavailable inventory reports incomplete synchronization
while preserving successful registrations. Optional cache failures are reported
separately and leave the registered R2 locators usable.

**Manifest format:**
```json
{
  "job_id": 2073,
  "artifact_root": ".",
  "artifacts": [
    {"name": "selectivity_results", "path": "output/selectivity_results.json"},
    {"name": "probe_ckpt", "path": "runs/roberta-base/probe.pt"}
  ]
}
```

**Environment variables available to job scripts:**
- `WEFT_JOB_ID` — the job ID
- `WEFT_ARTIFACT_MANIFEST` — path to the artifact manifest (default: `~/.cache/weft/artifacts/<job-id>.json`)
- `WEFT_ARTIFACT_ROOT` — artifact root directory (default: `.`)
- `WEFT_PAYLOAD_DIR` — owner-private directory containing admission-time payloads, one file per `--payload NAME=PATH`
- `RJ_JOB_ID`, `RJ_ARTIFACT_MANIFEST`, `RJ_ARTIFACT_ROOT` — legacy aliases (same values)

**Examples:**
```bash
# Register remote artifacts and optionally cache small new files
weft artifact sync wj2073

# Register outstanding artifacts across jobs
weft artifact sync

# List registered artifacts and cloud outputs
weft artifact list wj2073

# List one exact recorded attempt, including its R2 content identity
weft artifact list wj2073 --attempt 3 --json

# Fetch a path from that same attempt (attempt numbers are shown by info)
weft artifact get wj2073 output/result.jsonl --attempt 3 -o ./result.jsonl

# Retrieve by name or path
weft artifact get wj2073 selectivity_results -o ./results.json
weft artifact get wj2073 output/selectivity_results.json -o ./results.json

# Write artifact or output file to stdout; cloud bytes stream as received
weft artifact get wj2073 selectivity_results -o -
weft artifact cat wj2073 selectivity_results | jq '.metric'

# Retrieve an admission-time input artifact by its typed namespace
weft artifact get wj2073 payload:config -o ./config
weft artifact cat wj2073 payload:config

# Resolve latest job by tag
weft artifact get --tag exp-012 --latest selectivity_results -o ./results.json

# Retrieve exactly one recorded attempt's bytes (strict fence)
weft artifact get wj2073 output/selectivity_results.json --attempt 3 -o ./results.json
weft artifact cat wj2073 output/selectivity_results.json --attempt 2
weft artifact get --all wj2073 --attempt 3
```

`-o -` writes only artifact bytes to stdout, including payload contents; it
never creates a file named `-` or prints a progress/status line on stdout.
Cloud stdout downloads stream bytes as received. Eligible small terminal-job
files may also be cached; a cache write failure does not interrupt stdout.
Large retrievals write only the requested destination. `--timeout` limits idle
time, including time blocked by a slow downstream stdout reader, not total
transfer duration.
Direct cloud object-size and output-key lookups, and the initial download
response-header wait, each use the configured interval. Progressing downloads
may take longer than that interval; `--timeout 0` disables these bounds.
A failed metadata probe leaves object presence or size unknown, not confirmed
absent or zero bytes.

`--attempt N` (list, get, cat, and `get --all`) selects exactly one recorded
attempt number — the same numbering as `weft log --attempt` and
`weft source --attempt` (see `weft info <job-id> --all-attempts`). The
selection is a strict fence: list queries only that attempt's
`runs/<run>/outputs/` and `runs/<run>/artifacts/files/` R2 prefixes; retrieval
consults only that attempt's registry, local cache, publication manifest, and
R2 objects and never falls back to another attempt. `artifact list --attempt N`
reports each R2 key, size, and SHA-256, plus per-object publication state.
Add `--json` for the versioned `weft.artifact.attempt-list.v1` record.
For multiple job IDs, JSON mode emits one complete JSON object per line
(JSON Lines) and no human-readable headers.
Missing prefixes and failed listings are reported as `state: "unknown"`, not
as an empty result. Objects without a ready publication are marked
`unpublished`; listing does not write publication or readiness state.
`payload:NAME` tokens refuse under `--attempt` because payloads are
logical-job-scoped inputs with no attempt identity.

Without `--attempt`, retrieval prefers the current canonical attempt's ready
publication for the requested path — per-file readiness is independent of a
later global drain failure, so a failed-but-published output stays
retrievable — and never lets a stale or freshly fetched older cache row win
merely because it was found first. When unqualified retrieval does fall back
to a superseded attempt's bytes (because the current attempt genuinely has no
copy), it announces the exact provenance on stderr while stdout stays exactly
the artifact bytes.

#### Local output cache

The cache budget covers numbered client job-output directories. Submission
payloads, system telemetry, source snapshots, and database backups are outside
this policy. Producer snapshots under `~/.cache/weft/artifacts/` are separate
from the client cache and are not removed by these commands.

Configure byte limits in the user configuration:

```toml
[data]
artifact_cache_max_bytes = 10737418240       # 10 GiB retention target
artifact_cache_max_entry_bytes = 104857600  # 100 MiB opportunistic entry limit
```

Zero `artifact_cache_max_bytes` disables automatic budget eviction. Zero
`artifact_cache_max_entry_bytes` disables new opportunistic body capture.
Explicit retrieval remains available under either setting.

```bash
weft artifact cache status --json
weft artifact cache prune --json                          # Preview
weft artifact cache prune --apply --json                  # Apply to the configured target
weft artifact cache prune --max-bytes 0 --apply --json    # Empty safely evictable client files
```

Pruning needs neither R2 credentials nor remote existence checks or content
rehashing. Client cache bytes are an optimization, not publication custody.
Removing a body preserves its output lineage, physical-attempt identity, size,
SHA-256, and recorded remote locator. A missing body is a cache miss; retrieval
must use that recorded identity rather than silently adopting a newer attempt.
An output that was never published to R2 has no client-cache durability promise.

Maintenance also discards numbered client-cache directories under the legacy
data root and clears stale residency bindings. It preserves named payload and
telemetry stores. The previous OS-cache `weft/artifacts/` namespace is not
cleaned, because it can contain producer snapshots. Ambiguous root aliases,
unobservable files, directory bodies, unregistered files, external hardlinks,
and concurrently replaced files are kept and reported.

Automatic passes limit selected directories, residency checks, and eviction
groups and defer on a busy cache lock. Discovery still scans metadata to report
coverage; a partial pass is labeled as partial. It does not hash or download
bodies for eviction. Repeated synchronization leaves registered bodies on demand.

#### Automatic output collection

Jobs automatically track files written to `output/` or `outputs/` in the
working directory. The runner records discovered files and their physical
attempt in the completion record.

- **Inventory jobs**: Synchronization registers exact host or R2 locators.
  Explicit retrieval fetches bodies on demand. Host-local snapshots can support
  best-effort retrieval, but clients rely on R2 publication for durability, not
  on retention of a local cache copy.
- **Cloud jobs**: All outputs are uploaded to R2 regardless of size. Both
  convention-based output directories (`output/`, `outputs/`) and explicit
  `--produces` paths are uploaded with no size gate. Each rclone invocation has
  a byte- and file-count-derived budget, capped at 15 minutes by default.
  Completed object checks and transfers count as progress even when few or
  no bytes need uploading. Stalled or incomplete publication is reported;
  size alone does not guarantee completion within the drain budget.

Use `--produces PATH` for a result outside the configured output directories,
including hidden paths such as `.agent-execution/results/call-id.json`.
The runner persists declarations before execution and includes their files in
successful completion records, including completion recovered after a restart.
If a manifest is missing, `weft artifact sync` discovers declared paths in the
recorded runtime directory within the attempt's time window. A result can then
be retrieved by job ID after the submitting process exits.

Customize output directories, cloud image, and project-specific source
excludes in `.weft.toml`:

```toml
[outputs]
dirs = ["results/"]          # Default: ["output/", "outputs/"]

[sync]
exclude_dirs = ["data"]      # Additional project-specific source excludes

[cloud]
image = "nvidia/cuda:12.4.1-devel-ubuntu22.04"  # Override default Docker image
min_driver = "535"                              # Optional NVIDIA driver floor
min_cuda = "12.9"                               # Optional CUDA compatibility floor
image_pull_secret = "ghcr.io"                   # Optional [registry] key

[cloud.image-overrides]
"train*.py" = "ghcr.io/example/train:cuda129"   # Script-specific image default
```

Use `weft artifact list <job-id>` to see discovered outputs,
`weft artifact sync <job-id>` to register remote copies, and `get` or `cat` to
retrieve their bodies.

#### Reclaiming local disk with `prune --local`

`weft artifact prune --local` (synonym: `weft artifact prune-local`) deletes
local files only when a matching, independent copy is verified in R2 or the
local artifact store. Defaults to dry-run; pass `--apply` to delete.

**Flags:**
- `--local` — target local restorable files (required; the only supported mode today)
- `--apply` — delete files (without it, only previews)
- `--dir PATH` — directory scope (default: current directory)
- `--older-than DURATION` — restrict to files older than e.g. `7d`, `48h`, `7`
- `--since WHEN` — restrict to files modified since `YYYY-MM-DD`, RFC3339, or `"24h ago"`
- `--include-outputs` / `--include-artifacts` — inspect configured output
  directories and indexed artifact paths, respectively (both on by default)
- `--remove-empty-dirs` — clean up empty configured output directories after deletion
- `--recursive auto|on|off` — recurse into project subdirectories. Default
  `auto`: when `--dir` is itself a project (its path appears as a job's
  working_dir), prune that project; otherwise prune each child directory that
  has jobs. `on` always recurses; `off` always treats `--dir` as a single scope.

**Examples:**
```bash
# Preview what would be deleted in the current project
weft artifact prune --local --older-than 7d

# Apply the deletions
weft artifact prune --local --older-than 7d --apply

# Sweep every project under ~/code in one command (auto-recursion)
cd ~/code && weft artifact prune --local --apply
```

When run without `--apply` in an interactive terminal outside of a coding-agent
context, the command previews the deletions and then asks:

```
Apply these deletions? [y/N]
```

Answering `y` or `yes` applies only the previewed files, without repeating
discovery. The command rechecks each file's identity, size, modification time,
and content, and verifies its backing copy before deletion. Changed or
unverifiable files are retained with a diagnostic; an apply-time failure
returns a nonzero exit status. Any other answer (or running in a non-TTY /
agent context) prints the `weft artifact prune --local --apply …` command
needed to apply a fresh plan later.

When the command spans more than one project (auto-recursion or `--recursive
on`), each project prints its own `== <project> ==` section and per-project
summary, followed by a final cross-project rollup:

```
== Total (3 projects) ==
Deleted: 42 file(s), reclaimed 4.2 GiB (4,512,233,984 bytes) across 3 projects
```

In dry-run mode the rollup reads `Would free: …` instead.

Local scanning and recovery discovery run concurrently, with up to two future
projects prepared ahead of the current project's output. All projects share
a limit of four concurrent R2 operations, including content verification.
Project sections and deletions remain ordered.

A complete recovery catalog narrows the disk scan to known paths. A complete
disk scan filters later catalog entries to eligible local files; an empty
output-only scan cancels unnecessary cloud discovery. With
`--include-artifacts`, discovery still checks paths outside the configured
output directories. R2 discovery enumerates each relevant job prefix once,
including historical attempts; pagination can require multiple requests.
Failed or partial discovery produces warnings and never proves absence.

Pathnames, sizes, and cached database rows alone do not establish
recoverability. Local cache copies are checked against actual file content.
Single-part R2 ETags can verify content without a download; multipart objects
require a streamed content check, after which an unchanged multipart ETag
can revalidate the copy at apply time. Opaque or missing ETags require fresh
streaming verification. These checks can read large files or download object
bodies. Keep producers and backup-cleanup tools idle while pruning: validation
is not an atomic lock across the filesystem and R2.

A single-line progress indicator on stderr reports job loading and scanning.
It is cleared before project output and suppressed on non-TTY output.


### weft plan submit

Submit a YAML job execution plan that can mix one-off jobs, parallel groups,
and queue-backed series.

```bash
weft plan submit plan.yaml
weft plan submit --host studio plan.yaml   # provide default host via CLI
weft plan submit - < generated-plan.yaml   # read from stdin / heredoc
```

Plan files must start with `version: 1` to opt into the current schema and
remain compatible with future releases.

Plan files support an optional `kill` list, single `job` entries, `parallel`
groups, and `series` groups. Every block and job may declare `id`, `alias`,
`depends_on`, and `continue_on_failure`. The CLI resolves these references into
a DAG, auto-generating IDs (`block0`, `block0.job0`, etc.) when missing, so you
can declare multi-phase pipelines in a single YAML file. Provide `--host <name>`
to supply a default host for jobs that omit it, and add `--wait <duration>` to
keep the CLI around and report which jobs finished. See
[Job Plans](job-plans.md) for the full schema plus dependency
examples.

Inspect or lint a plan without running it:

```bash
weft plan validate plan.yaml
weft plan show --ids plan.yaml   # generated IDs and aliases only
weft plan show plan.yaml         # full details, including hosts and dependencies
```

> **Agents welcome:** Weft (and the plan syntax in particular) was
> designed for coding agents as well as humans. The YAML shape is easy for an
> agent to emit directly from a prompt, so consider giving your agent runtime a
> skill/instruction that invokes `weft plan submit` with generated plans.
> This lets automated assistants spin up, chain, and monitor jobs using the same
> dependency and queueing logic described below.

### weft job status

Check the status of one or more jobs by ID.

```bash
weft job status <job-id>...
weft job status --wait wj42         # block until the job finishes
weft job status --wait --wait-timeout 30m wj42
weft job status --wait wj42 wj43 wj44   # wait for all (exits 0 only if all succeed)
```

**Job ID syntax:**
- Single IDs: `wj42` (also accepts `42`)
- Ranges: `wj42:wj45`, `wj42:45`, `42:wj45` (inclusive)
- Mixed: `wj42 wj50:53 60` (expands to 42, 50, 51, 52, 53, 60)

Duplicate IDs are automatically removed with a warning.

**Exit codes:**
- `0`: Status query completed successfully, regardless of job state
- `1`: Command failed, or `--wait` observed an unsuccessful job
- `3`: Requested single job was not found

Without `--wait`, inspect `--json` output to determine the job state. A running,
failed, killed, or canceled job does not make a successful status query fail.

**Examples:**
```bash
weft job status wj42               # Check status of job wj42
weft job status wj42 wj43 wj44     # Check multiple jobs
weft job status wj100:wj105        # Check jobs wj100 through wj105
weft job status wj100...wj105      # Alternative range syntax
weft job status wj42,wj43,wj44     # Comma-separated IDs
```

Status output uses recorded local facts by default. With job IDs, `--sync`
refreshes remote observations for those jobs before displaying them.
Finished R2-pull inventory attempts read their exact attempt's publication
report without queue reconciliation or execution changes. This applies to
terminal jobs observed with `--wait` as well, independently of host-telemetry
tags. Failed report reads preserve recorded readiness and show a stale-data note.

With no job IDs, `--sync` refreshes active on-prem hosts before printing the
overview. Use `--wait` (with optional `--wait-timeout`) to block until jobs
finish; the command exits with `0` only if every waited-on job succeeds.

- `--json` job objects carry an optional `issuer` object, the [issuer
  scope](#issuer-scope-weftissuerv1) of the ledger they were read from,
  observed once per command. The job's `host` is its execution target, not
  the issuer.
- `--wait --json` prints exactly one final document: the same version-1 job
  objects as a plain `--json` query, in requested ID order (a single object
  for one returned job, an array otherwise). Progress, warnings, and reminders go to
  stderr, so stdout stays machine-readable. A `--wait-timeout` expiry still
  prints the last observed states but exits nonzero; unobserved jobs are
  never reported complete.
- `--no-sync --wait` observes local state only: no initial remote sync, no
  queue-runner startup, no remote refresh on later ticks, and no remote-sync
  fallback when the daemon socket breaks. It subscribes to an
  already-resident daemon without starting one; when no daemon answers, it
  falls back to local database polling within the original deadline. Without
  `--no-sync`, `--wait` keeps its active-refresh behavior.

### weft info / weft job info

Show detailed job metadata by ID.

```bash
weft info <job-id>...
weft job info <job-id>...
```

`weft info` includes the selected target and a `Lifecycle:` line. For
rental-backed jobs, that line reports the lifecycle evidence Weft has recorded:
`target_kind=rental`, provider, `wi...` instance ID, provider instance ID,
physical machine (`machine_id=`, provider-qualified as `vastai/32831`, or
`not_recorded` when the provider exposed none), teardown policy, and teardown
start/completion timestamps. The lifecycle evidence and machine identify the
attempt that executed, or the latest attempt when none executed; a rental
machine remains available after teardown and can be passed to `--avoid` or
`--affinity`. For a legacy job-level rental association with no attempt record,
the text lifecycle line still reports the recorded launch fields with
`attempt_attribution=unknown` and a reason; those fields describe the job-level
association, not a confirmed execution. If attempt history cannot be read, the
reason says `attempt history unknown`. The JSON `machine` remains omitted in
this case because no attempt identifies its execution provenance.
`weft info --json` carries that attempt's identity in a `machine` object. It includes `attempt_id`, `attempt_number`, `target_kind`, and `host`;
when no attempt record can identify a legacy rental association, `machine` is
omitted and `machine_reason` explains the missing provenance. Rental attempts
additionally carry the launch's `instance_id`, `provider`,
`provider_instance_id`, `machine_id`, `ref`, and `recorded`. Inventory attempts
identify their host and include a `reason` that no rental machine identity
applies. When no attempt has executed, the latest attempt is selected. The
object never substitutes a superseded rental for a later inventory execution.
Use `weft instance audit <job-id>` when you also need a live provider cleanup
check.

For a running rental job, `Started` and `Elapsed` are marked provisional because
the completion record can reconcile the command start time. Cost is marked
provisional until rental teardown; a live instance-total or shared-job estimate
is not the final job cost to record in an experiment.

With job IDs, `weft info <id> --json` and `weft job info <id> --json` return a
version-1 job object (an array for multiple IDs). The top-level `weft info` also
accepts `wi...` instance IDs: with `--json` it returns one
`weft.instance.gpu-probe/v1` object per instance as JSONL, including
`schema_version`, `instance_id`, `provider`, `status`, `gpu_probe` (null when
no probe is recorded), `launched_at` and `ended_at` (RFC3339 UTC),
`uptime_seconds`, `rate_usd_per_hour` with `rate_basis` (`provider_live` or
`recorded_rate`), and `cost_usd` with `cost_basis` (`rate_x_uptime` or
`recorded_spend`). Billing and lifetime values use the same recorded evidence
and calculation as text instance info. Each value is `null` when its evidence
is unavailable; null is not zero. Older Weft versions emit the same schema
without the lifetime and billing fields, so treat an absent field as unknown.
For example, `weft info wi8370 wi8371 --json --no-sync`
prints two JSON objects, one per line. Instance JSON is also available through
`weft instance info <id> --json`; the job-specific fields below apply only to
job IDs.

Structured accounting fields in job JSON include:

- `target_kind`: current placement, one of `inventory_host` (on-prem),
  `rental_instance`, `unplaced`, or `external_executor`.
- `timing.duration_seconds`: recorded end minus start, or `null` when either
  timestamp is unavailable. `timing.elapsed_seconds` includes elapsed time for
  an active job and is `null` without a start time. `timing.provisional` marks
  active rental timing that may be reconciled.
- `cost.rental_instance_count`: distinct rental instances recorded on the job's
  attempts. `cost.attempts` lists each rental attempt with `attempt_id`,
  `attempt_number`, `instance_id`, and either a cost object or a `reason` for
  unknown/ambiguous attribution.
- `cost.latest_attempt_id`, `latest_attempt_number`, and `latest_instance_id`
  identify the selected attempt and its rental, if any. `latest` is that
  attempt's cost; `latest_reason` explains a null result.
- `cost.total` sums known per-attempt rental costs only when every rental
  attempt is attributable. `total_reason` explains a null result. Cost objects
  contain `usd`, `basis`, `provisional`, and `estimated`; unknown costs are null,
  never zero. The selected shared-rental attempt retains the existing setup+run
  allocation; older shared rentals without attempt-scoped allocation evidence
  remain unknown.

These fields also travel in hub-published job info views. Edge clients retain
the view's source provenance; elapsed time and cost reflect its publication
time. Consumers should tolerate absent fields from older publishers.

Job `info --json` objects also carry the optional `issuer` object described
below.

#### Issuer scope (`weft.issuer.v1`)

Exact-job `status --json` and `info --json` objects, run receipts that name a
`job_id`, and accepted edge job-submission acknowledgements can include an
`issuer` object. It names the control plane whose ledger issued the reply:

| Field | Meaning |
| --- | --- |
| `api_version` | Always `weft.issuer.v1`. This version is independent of the carrying document's version. |
| `control_plane_host` | The issuing process's own host name (`os.Hostname`). The hub uses the same value as `hub_host` in mirror provenance and edge acknowledgements. It is not an inventory alias. |
| `state_namespace` | `weft.jobs.path-sha256.v1:<64 lowercase hex>`: the SHA-256 of the canonical absolute path of the SQLite file the issuing handle actually has open (from `PRAGMA database_list`, symlinks resolved). |
| `observed_at` | RFC3339 UTC time at which the issuing process observed this scope from its open ledger for this reply. |
| `coverage` | `local_ledger`: the issuing process read its own local ledger. |

A job ID is meaningful only within one `(control_plane_host,
state_namespace)` pair. Two state roots on one host have different namespaces,
even when both contain `wj42`. Symlinked paths to one ledger, repeated reads,
and restarts at the same root report the same namespace.

The namespace identifies a ledger path. It is not a database-incarnation
identity: a ledger deleted and recreated at the same path keeps its namespace,
and a moved ledger gets a new one. Hard links, bind mounts, and case-only
spellings on case-insensitive filesystems are not unified. Reading the scope
uses only `PRAGMA database_list` and the filesystem. It does not write the
ledger, create a sidecar file, or need a migration.

`observed_at` is a local wall-clock observation by the issuer. It is not an
execution start, heartbeat, or confirmation from the job's host. The job's
`host` and a receipt's `selected_host` are execution targets, never the
issuer. Source pins and `source_identity_kind` describe workload source, not
issuer scope. The envelope grants no authority. Status, acceptance,
deduplication, freshness, and `source` provenance mean what they meant before.

An absent `issuer` means the scope is unknown, never zero, empty, or ended.
Producers omit it when the ledger is in-memory or temporary, or when its path
or host name cannot be resolved; in the last two cases they print a warning on
stderr. Output from older Weft versions, legacy mirrors, and legacy edge
acknowledgements also lacks it. Consumers must not fill a missing issuer from
their own host, the job's host, `selected_host`, or the mirror's `hub_host`.
They must treat a malformed envelope as unknown.

### weft bug

Record and inspect Weft issues. Weft's issue history lives in the shared
issue-ledger, under the component `weft` and with its original `wb<id>`
numbers, so `weft bug` forwards to the `issues` CLI. The commands below keep
working; new work can use `issues ... --component weft` directly.

```toml
[bug]
tracker = "issues"   # default; "github" files GitHub issues, "local" reads the
                     # pre-migration ledger at ~/.local/state/weft/bugs.db
component = "weft"   # the issue-ledger component to file against
```

Bug reports and notes submitted from an edge are applied by the hub through
this same configured tracker; they do not write the legacy local database
unless `tracker = "local"` is selected.

You can also set it from the CLI:

```bash
weft bug tracker issues
weft bug tracker local
weft bug tracker github
```

The `issues` CLI must be on PATH; install it from
`~/code/developer-tools/issue-ledger`. Weft's `--job` and `--host` flags are folded
into the ledger's single `ref` field, as `wj6066 on studio`.

Bug reports are for Weft runtime defects and invariant violations, not for
normal job failures or feature requests.

Records from the pre-migration ledger were imported into issue-ledger with
`issues import-weft`, keeping their numbers, detail, notes and close verdicts.

```bash
weft bug report --title "runner pending job is missing queue payload" \
  --scope infrastructure \
  --kind invariant \
  --fingerprint "queue.missing_payload:studio" \
  --job wj2454 \
  --host studio \
  --detail "raw maintainer details"

weft bug note wb123 "additional context from a later observation"
printf '%s\n' "context with 'quotes'" | weft bug note --stdin wb123
weft bug list
weft bug list --all
weft bug show wb123
weft bug close wb123 --reason "fixed in e95f1f4e"
weft bug reopen wb123
```

`report` returns a bug number. If another open bug has the same fingerprint,
Weft updates that bug instead of creating a duplicate. If the fingerprint
belongs to a closed bug, `report` fails and tells you to reopen that bug or
choose a different fingerprint. The local tracker also increments an occurrence
count and refreshes the stored context.

Important fields:

- `--scope`: broad user-facing category such as `job-specific`, `network`,
  `infrastructure`, or `other`
- `--kind`: defect category such as `bug` or `invariant`
- `--fingerprint`: stable dedupe key; choose one that groups repeated sightings
  of the same defect
- `--summary`: short user-facing explanation
- `--detail`: raw maintainer evidence, including internal paths or invariant
  failures that should not be shown as normal user remediation advice

When Weft detects an internal invariant failure that might otherwise mislead
users, status output may show a concise `Weft bug #123` or `Weft bug wb123`
message instead of raw implementation details. Use `issues show <id>` for the
maintainer record.

### weft diagnose shadow

List the diagnosis shadow's recorded judgments. The diagnosis shadow is a
measurement pilot: a daemon worker asks TypeSafe's Jev model to classify each
recently failed job and records its answer next to weft's regex diagnoses, so
the two can be compared over real traffic. Nothing acts on Jev's answers — no
kill, retry, cordon, diagnosis rewrite, or display change.

```bash
weft diagnose shadow                  # judgments from the last 7 days
weft diagnose shadow --since 30d --json
```

Each row shows the job, weft's display, remediation, and runtime-fatal regex
patterns, Jev's category and confidence, and `REGEX_OK` / `FATAL_OK`: Jev's
probability that the log shows the job failed for the reason the display (else
remediation) diagnosis or the fatal diagnosis gives. `-` means there was no
such pattern, so the question was not asked.

The worker is off by default. Enable it in `~/.config/weft/config.toml`:

```toml
[diagnosis_shadow]
enabled = false         # default; true starts the worker in `weft daemon run`
model = "jev-1.13.0"    # default; a pinned release, not an alias
interval = "5m"         # time between passes
lookback = "14d"        # judge jobs that ended within this window
max_per_pass = 20       # TypeSafe calls per pass
```

The worker needs a TypeSafe API key from `TYPESAFE_API_KEY` in the daemon's
environment or a `TYPESAFE_API_KEY=` line in `~/.config/weft/config` (the
launchd daemon does not inherit your shell's environment). Without a key, or
with an invalid setting, the daemon logs one warning at start and the worker
stays off.

**Data sent to TypeSafe:** for each judged job, its command (first 600
characters), its exit code, and the last 4000 characters of its cached log.

A failed job is judged once, newest first, when it has a non-empty local log
cache entry; a job without one is skipped and considered again on later
passes. A failed TypeSafe call stores nothing and is logged as a warning; the
job is retried on a later pass, and a rate-limit response ends the pass early.
Each stored judgment also writes a `diagnosis.shadow` entry to the operations
log.

### weft job inspect / diff

Normalize job metadata for postmortem inspection, or compare two jobs.

```bash
weft job inspect <job-id> [--json]
weft job diff <job-a> <job-b> [--json]
```

`inspect` prints the behaviorally relevant submission and execution fields:
command, working directory, host / launch target, setup policy, inputs, outputs,
resource constraints, tags, redacted environment variables, placement metadata,
and attempts. `setup_policy` is `none` for a job-owned environment or `auto`
for automatic target-project setup.

An exact rental completion can correct a synthetic latest-orphan closure when
publication positively confirms execution complete, required artifacts ready
and drain ready. The worker's own start, end and exit remain factual even
when its clock is ahead of the controller. Observed execution, newer attempts,
hedge custody and cancellation prevent this correction. An owner draft hold
remains in place; recovering physical results does not authorize another run.
Explicit `weft status JOB --sync` also follows an unobserved terminal rental
attempt behind a draft hold when the display assignment is unplaced.

`diff` compares the same normalized fields between two jobs. This is useful for
mining high-churn retry sequences where the command stayed similar but metadata
changed, such as `HF_HOME`, `HF_HUB_OFFLINE`, input declarations, GPU
constraints, or placement target.

For jobs with declared `hf:` / `hf-dataset:` inputs, Weft's managed staging
download may contact Hugging Face before the job command starts. Runtime offline
flags such as `HF_HUB_OFFLINE=1`, `TRANSFORMERS_OFFLINE=1`, and
`HF_DATASETS_OFFLINE=1` are preserved for the job process, but Weft overrides
them only for that staging subprocess so declared inputs can be provisioned on
rentals with Hub access.

**Examples:**
```bash
weft job inspect wj1877 --json
weft job diff wj1876 wj1877
weft job diff wj1876 wj1877 --json
```

### weft job disk-estimate

Compute the current disk requirement for one job and report its components.
The command uses the placement calculator for a singleton group.
`inspect`, `info`, and `diff` read recorded metadata without running it.

```bash
weft job disk-estimate <job-id> [--json]
```

The computation reads the local database, HF metadata for the job's declared
and signature-matched observed inputs, and R2 publication and uv-manifest
metadata. It has a two-minute deadline and propagates caller cancellation
to network requests. Expiry returns an error without a partial estimate.
Job and placement records remain unchanged; existing metadata caches may
be populated.

The report includes:

- **Components:** HF raw bytes, unresolved-ref fallbacks and cache expansion;
  uv sizing with its manifest, lockfile-count or fixed-overhead provenance;
  source trees, admission payloads, declared needs, base/image/CUDA overhead,
  heavy command dependencies, and runtime scratch.
- **Precedence:** the input sum, historical peak estimate, default minimum,
  explicit disk floor and ceiling, and the binding term. The ceiling is
  applied last and can lower the request below other floors.
- **Provenance:** job and recorded rental IDs, image, timestamp, evidence
  sources, and rejected telemetry anomalies. GB are decimal (1e9 bytes).
- **Recorded evidence:** earlier placement reasons mentioning disk, copied
  verbatim. They can describe grouped/provider queries with different jobs
  or filters. Their components cannot be reconstructed from those reasons.

Components with unavailable evidence carry an omission reason or a named
fallback. A published zero-byte object is distinguished from a failed R2
lookup. A grouped placement can merge input unions and upgrade the image
for its target GPU, producing a different total from the singleton view.

`--json` emits `weft.job-disk-estimate/v1`, containing the calculator's
`weft.disk-estimate/v1` breakdown.

```bash
weft job disk-estimate wj123
weft job disk-estimate wj123 --json
```

### weft job anomalies / churn / recommend

Mine recent job history for review targets and improvement suggestions.

```bash
weft job anomalies [--recent N] [--json]
weft job churn [--recent N] [--json]
weft job recommend [--recent N] [--json]
```

`anomalies` lists jobs that look worth reviewing: failed/dead/canceled jobs,
non-zero exits, retries, multiple attempts, suspicious cloud outcomes, and
common metadata gaps such as Hugging Face jobs without explicit cache or
offline-mode overrides.

The output also includes a **Disk telemetry anomalies** section that scans
the entire job-time-series history (not just the recent-N window the
per-job mining uses) for `disk_used_bytes` / peak-disk-used samples above a
2 TB plausibility bound. The estimator excludes above-bound samples from
future disk estimates and reports them for investigation. An agent-side
`statfs` probe on an overlay or FUSE container root can produce such a sample;
see [cloud-instance-debugging.md](../guides/cloud-instance-debugging.md#disk-request-implausibly-large-infra_failure-no-instances-available-with-enough-disk-space)
for the historical failure pattern this rejection prevents.

`churn` groups recent jobs that look like iterations of the same script or
command. Use the suggested `weft job diff` and `weft source diff` commands to
compare adjacent jobs in a group.

`recommend` turns the anomaly and churn signals into triage suggestions for
Weft or workflow improvements. See
[Iterative Weft Improvement](../guides/iterative-improvement.md) for the review
loop.

**Examples:**
```bash
weft job anomalies --recent 100
weft job churn --recent 200
weft job recommend --recent 100
```

### weft job cost

Show what each job was billed, with instance context.

This summary accepts no positional job IDs. Use `weft info <job-id>` for an
individual job's recorded cost; `--all` and `--limit` select summary scope.

```bash
weft job cost
weft cost jobs            # Alias
weft cost jobs --all      # Examine every job, not just the most recent ones
weft cost jobs --limit 50 # Examine 50 jobs, active first then newest
```

| Flag | Description |
| --- | --- |
| `--all`, `-a` | Examine every known job instead of the most recent ones |
| `--limit N` | How many jobs to examine, active first then newest (default 200; ignored with `--all`) |

Output is one block per job (matching `weft job status` style) showing the job
cost, the instance it ran on, how many jobs shared that instance, the instance's
total cost, and per-job overhead. Useful for attributing cloud spend to
individual jobs, especially when a job was the sole occupant of an instance.

Cost is computed from rental uptime × rate over the job's attempts — the same
basis as `weft info <id>` — so spend that lives in a job's rental history is
reported even though nothing writes a per-job cost scalar.

The report always states its own selection: how many jobs were examined out of
how many are known, and how many were left outside it and may carry cost. The
examined set is ordered active jobs first, then newest, so a long-running job
is examined even when newer jobs exist. A job that ran on rental instances
whose cost cannot be attributed to it alone (a shared instance with no
recorded allocation) is listed with an
`unknown` cost rather than being omitted or shown as `$0.00`.

### weft job list

Query and search job history from the local database. On an interactive
terminal, table output opens the live job-list TUI. When stdout/stdin are not
interactive (for example `weft job list | grep failed`) it renders one plain
table frame and exits.

```bash
weft job list [flags]
weft list jobs [flags]      # Alias
weft jobs list [flags]      # Alias
```

**Flags:**
- `--running`: Show only running jobs
- `--completed`: Show only completed jobs
- `--queued`: Show only queued jobs
- `--dead`: Show only dead jobs
- `--failed`: Show only failed jobs (`failed`, `dead`, or completed with non-zero exit code)
- `--processed`: Show only jobs with the reserved `processed` tag
- `--unprocessed`: Show only jobs without the reserved `processed` tag
- `--rental`: Show jobs tagged for rental placement or assigned to rental instances
- `--inventory`: Show inventory-only jobs and jobs assigned to inventory hosts
- `--status STATUS`: Filter by status (`running`, `completed`, `queued`, `dead`, `processed`, `unprocessed`)
- `--host HOST`: Filter by the displayed execution target: a rental instance ID
  (`wi...`) or an exact inventory host name.
- `--search QUERY`: Search by description or command
- `--tag TAG`: Filter by tag (can be repeated)
- `--attr KEY=VALUE`: Filter by client attribute (exact string equality;
  repeatable, all pairs must match). The key/value limits are the
  `weft run --attr` limits. Attributes are opaque client metadata recorded at
  submission (`weft run --attr`, `weft queue add --attr`, or the daemon
  submission path); weft stores, filters, and displays them and attaches no
  behaviour to any key. `weft project jobs` accepts the same flag.
- `--limit N`: Apply an explicit row cap (`0`, the default, means no row cap).
  The default includes all jobs matching the recency window and other filters,
  so newer history cannot displace live jobs. Results remain newest first.
  An explicit cap keeps the newest matching jobs; available omitted counts are
  reported on stderr and in JSON selection metadata. The TUI and
  `weft project jobs` instead order active jobs first.
- `--show ID`: Show detailed info for a specific job
- `--cleanup DAYS`: Delete jobs older than N days
- `--sync`: Refresh remote job state and read live queue-blocking reasons
- `--no-sync`: Use cached database state; this is the default for one-shot
  plain output and overrides `--sync`
- `--tui`: Force the live interactive list
- `--plain`: Force one-shot plain output
- `--watch`: Deprecated compatibility alias for `--tui`
- `--group-by status`: Group table output by status sections (`Running`, `Queued`, `Completions`, `Failures`, `Killed/Canceled`)

`--group-by status` only supports table/plain output; combining it with
`--format json` or `--format tsv` returns an error.
When combined with `--unprocessed`, grouped views omit `canceled` jobs (which
were already handled by the agent) but still include `killed` jobs.
One-shot list output reads cached database state by default. Use `--sync` when
you want the command itself to probe remote hosts and cloud state before
returning; this also reads live queue-blocking diagnostics. Cached output and
the hub-published job-list view do not probe remote queues. The interactive TUI
refreshes live state in the background.

#### Project display short names

Long project names can be given a short display name used in the job list's
project column, grouped-status rows, and group-by-project headers — for
example `llm-performance-models` rendering as `augur`. Set it per project in
`.weft.toml`:

```toml
[project]
short_name = "augur"
```

or personally for any project name in `~/.config/weft/config.toml`:

```toml
[project_short_names]
llm-performance-models = "augur"
```

The user config wins over the project config, and either beats the real name.
The `--project` filter (and the TUI `/` filter) matches either form. Display
only: JSON/TSV output, the database, and job submission always use the real
name.

Machine consumers can request `--format json --columns
id,status_code,submitter_session,project_root`. The version-1 `job_list`
envelope includes `selection.complete` and selection constraints; consumers
must reject an incomplete result when reporting counts. `project_root` is the
stored canonical owning-project path, or JSON `null` when the root has not
been established. It does not infer a path from `project` or `dir` labels.
For a complete cached running-job projection use `--running --all --all-hosts
--limit 0 --no-sync` with those format and column flags.

The default JSON columns also include `attributes`: a JSON object holding the
job's opaque client attributes, `{}` when it has none. It is an additive
column — the envelope version and every other column are unchanged — and is
not part of the default text table. In JSON, `started` is the recorded
start timestamp in RFC3339 UTC; it is never substituted with a finished job's
end/update time and is `null` when no start was recorded. Active jobs retain
their recorded start timestamp. The text table and TSV `started` column keep
the human `TIME` presentation, which shows a finished job's end time.

Default JSON rows also expose nullable physical-attempt fields:

- `attempt_id`: the selected authoritative physical attempt's integer ID.
- `execution_host`: the hostname the executing worker itself reported, as
  observed by the producer on that attempt. It can be a container or short
  hostname that differs from the inventory alias, and it is not a provider
  physical-machine identity, requested target, rental label, or submitter
  host. It stays `null` until a worker reported one.
- `start_time` and `end_time`: integer UTC Unix seconds from the producer's
  own Weft setup/execution clocks on that same attempt — not model-call
  duration and not the admission/placement clock. An end is exposed only when
  the producer recorded one, and it never precedes the producer's start.

Runtime facts come only from schema-1 producer runtime evidence recorded on
the selected attempt itself. Source verification, placement targets, raw
attempt status columns, and earlier attempts are not runtime evidence. An
unobserved attempt retains its ID but has `null` runtime facts; it never
inherits a previous attempt's clock or host, and retries clear inherited
evidence. A runtime evidence object that cannot be read, a contradictory
producer end, or a failed or missing lookup is reported as an error rather
than shown as absent. These additive fields preserve the version-1 envelope
and the existing `host`, `started`, and `duration` fields. They can also be
selected explicitly with `--columns`.

**Examples:**
```bash
weft job list                          # Recent jobs
weft job list --running                # Running jobs
weft job list --running --sync         # Running jobs (sync first)
weft job list --host deepthought       # Jobs on deepthought
weft job list --failed                 # Failed jobs
weft job list --unprocessed            # Jobs missing the processed tag
weft job list --rental                 # Rental-tagged or rental-assigned jobs
weft job list --inventory              # Inventory-only or inventory-assigned jobs
weft job list --tag exp-012            # Jobs with a tag
weft job list --attr submitter=agent-review   # Jobs carrying a client attribute
weft job list --attr submitter=agent-review --attr subject=weft/11229  # All pairs must match
weft job list --format json            # JSON envelope; rows include an attributes object
weft job list --status unprocessed     # Jobs missing the processed tag
weft job list --search training        # Search jobs
weft job list --plain | grep failed    # One-shot output for shell pipelines
weft job list --group-by status        # Grouped live/status view on a TTY, plain when piped
weft job list --tui                    # Force the live list
weft job list wj12::wj14                   # List jobs 12 through 14
weft job list wj12...wj13                  # Alternative range syntax
weft job list wj12,wj13,wj14                 # Comma-separated IDs
weft job list --show 42                # Job details
weft job list --cleanup 30             # Remove old jobs
```

### weft session unprocessed

Print the current agent session's recent unprocessed terminal-job inbox as a
versioned JSON object. Use `weft session unprocessed`, optionally with
`--project augur`.

The command resolves the session through Weft's configured submitter-session
environment order and matches the stored id exactly. Its `scope.state` is one
of `scoped_nonempty`, `scoped_empty`, or `unscoped`. An unscoped result means
this process has no attributable session id; its zero counts do not assert
that the session inbox is empty. Each job includes its effective status,
project, age, and the timestamp field used as age provenance.

### weft job lookup

```bash
weft job lookup --idempotency-key KEY
weft job lookup --submit-token TOKEN
```

Reports whether a `weft run` submission was recorded, as JSON with `api_version`
`weft.job.lookup.v1`:

| Field | Meaning |
| --- | --- |
| `idempotency_key` | The key looked up (keyed mode). |
| `submit_token` | The submission identity looked up (token mode). |
| `found` | Whether a submission with that identity was recorded. |
| `fenced` | True when no job exists and the identity is permanently fenced. |
| `receipt` | When found, the `weft.run.receipt.v1` receipt a deduplicated `weft run --json` returns, including `job_id` and, when known, the [`issuer`](#issuer-scope-weftissuerv1) of the ledger that was read. |
| `intake` | Optional durable local intake record (`weft.run.pending-submission.v1`), including `phase` (`received`, `capturing_payload`, `admitted`, `rejected`, or `unknown`), `rejection` reason code, and admitted `job_id`. An unreadable local record is advisory: the ledger answer is still returned with `phase: "unknown"` and `error: "record_unreadable"`. |

The two flags are mutually exclusive and one is required. `--idempotency-key`
reconciles a keyed `weft run --idempotency-key KEY` submission.
`--submit-token` reconciles an unkeyed `weft run` from the submission identity
it preprints before admitting anything (see below); it maps the token to the
job the ledger bound it to. A keyed lookup includes the same durable intake
record using the key-derived submit token.

`"found": false` is conclusive only once no `weft run` with that identity is
still
running, since a submission in flight may not have recorded its job yet; an
absent identity never asserts that the original submission was rejected. A
lookup that cannot read the ledger exits nonzero and prints nothing on stdout;
it never reports `found: false` for a lookup it could not make. Output is always
JSON; `--json` is accepted and changes nothing. `found: false`
with `fenced: true` is final: no later admission can bind that identity.

Keyed admission and fencing also cover dependency-queued submissions using
`--after` or `--after-any`. Repeating a key reuses its recorded job without
replacing that job's dependencies, payloads, or metadata.

Lookup reads the live job binding and permanent fence state atomically. If
the bound job disappears before its receipt can be loaded, lookup exits
nonzero rather than reporting an empty successful receipt.

### Recovering an interrupted unkeyed `weft run`

Every unkeyed hub submission exposes its token (`run-<uuid>`) before
admitting anything:

- the token is preprinted on stderr (never on `--json` stdout), with the
  reconciliation command to run;
- a durable record (`weft.run.pending-submission.v1`) holding the token is
  written under the state directory's `pending-submissions/` directory.

The recovery record is removed after successful receipt delivery, before
entering `--wait` or `--follow` (which can exit the process). Local validation
failures before admission and confirmed no-job refusals also remove it,
including successful cleanup of a never-started provisional admission.

An interrupted command, an ambiguous error once admission has been attempted,
a failed cleanup, or a failed receipt write retains the token for recovery.
This applies to direct and dependency-queued hub submissions. Admission helpers
can return errors without a definitive commit outcome; those errors retain
custody rather than guessing that no job exists. Dry-runs, drafts, and edge
submissions keep their existing identity protocols.
Keyed hub submissions use this same durable record mechanism, keyed by the
key-derived submit token. Their record is written as `received` before slow
intake work, advances to `capturing_payload`, then to `admitted` with `job_id`,
or to `rejected` with the receipt reason code. A process interrupted between
updates leaves its last recorded phase. The keyed record remains available to
`weft job lookup --idempotency-key KEY`; existing keyed deduplication behavior
is unchanged.

Run `weft job lookup --submit-token <token>` to find the job bound to that
identity. The lookup only reads the ledger; it does not replay the submission.
A not-found lookup is a point-in-time observation, not proof that an interrupted
submission was rejected and not a reason to discard its recovery record.

### weft fence

User-authorized, project/file-scoped publication fences. While a fence is
held, new matching execution admission is refused at the database boundary —
direct, socket, edge, batch, and legacy writers included — while existing
positively accepted work drains naturally. Fence records are durable: no TTL,
no expiry, no override API. Only an explicit release with the exact token and
generation lifts one.

```bash
weft fence stop --project ROOT [--path REL]... --key KEY --holder LABEL --owner LABEL --authorized-by LABEL --change-file FILE [--json]
weft fence status --token T [--json]
weft fence release --token T --generation G [--json]
```

`stop` canonicalizes `--project` (symlinks resolved to the physical root) and
accepts repeatable `--path REL` values: regular relative files only — absolute
paths, traversal, and non-canonical spellings are refused, and symlinked
components are observed as unknown, never resolved. Omitting `--path` fences
the whole project. `--change-file` is a JSON array with exactly one
`{"path", "base", "target"}` entry per `--path`, where `base` and `target` are
`null` (absent) or `{"sha256": "<64 hex>", "mode": "0644"}`. `stop` verifies
the tree is wholly at its declared base before registering.

`stop` is idempotent by `--key`: repeating the exact key with the exact
payload recovers the original handle (token, generation, and cutoff) — even
after files changed under its own held publication. A conflicting payload for
the same key refuses and reports the actually-held fence.

Output is always one JSON object; `--json` is accepted and changes nothing.

- Success: `schema_version` `weft.fence/v2` — the canonical project, sorted
  paths with their declared change, `token`, nonnegative `generation` and
  `cutoff`, `authority_id`, the opaque `holder`/`owner`/`authorized_by`
  labels, an RFC3339 `observed_at`, `state` (`held`, `ready`, or `released`),
  an `observations` object with `active`, `capture`, `read`, and
  `legacy_unknown` arrays (always arrays, with `[]` for an empty collection),
  and `file_observations` plus `release_outcome` (`base` or `target`), both
  `null` unless released.
- Refusal: `schema_version` `weft.fence-refusal/v2` with `code`, `message`,
  `file_observations`, and, when a fence is actually held, its receipt under
  `fence`. The process exits non-zero. Codes include `scope_invalid`,
  `payload_conflict`, `base_drift`, `unknown_observation`, `fence_busy`,
  `token_unknown`, `generation_mismatch`, and `partial_publication`.

`state` is `held` while any known active work or admitted lease remains, or
any uncertain old job (reported under `legacy_unknown`, never omitted and
never counted as empty) is still active; it becomes `ready` only when every
observation collection is empty. A matching admitted read/capture lease
(`read`/`capture`), an accepted job (`active`), or a job whose persisted
origin closure is declared incomplete or malformed (`legacy_unknown` with
reason `unknown_origin_closure`) keeps the fence held.

Admission is gated by pure built-in SQLite triggers on the jobs INSERT and
the project/project_root UPDATE columns, so old writers get the same
decision instead of bypassing it, and ordinary accepted status
reconciliation is never broken by a missing function. A trigger fires only
when a held or ready fence positively matches the row by overlapping scope:
its canonical project_root, its claimed project name when identity is
unproven, the sealed original-origin root and positively overlapping file
scope of any capture token the row itself carries
(`job_metadata.publication.captures` — a nonmatching capture of the same
root stays admissible, and an empty path list on either side is the unknown
whole-project scope, never "no files"), the scope an explicit-ID upsert
target already sits in, or a row whose own metadata declares its origin
closure incomplete (`origins_known: false`) — unknown or mixed provenance is
never an empty complete origin set, so it cannot slip through a held fence
merely because the packet cwd or display name is unrelated. Genuinely
complete, valid, nonmatching origins remain admissible; this is not a global
admission pause. A gated statement is refused unless the row already
carries a durable admission sequence strictly below the fence's `cutoff` —
an admission-ordering watermark recorded when the fence stopped, never
second-resolution created_at, so same-second accepted work drains and
backdated timestamps cannot game it. Deleting a job row deletes its
admission record and origin bindings with it, so a borrowed or recycled
pre-cutoff ID is new work and cannot inherit the former row's drain
permission; a retained same-ID retry keeps its genuine prior admission and
custody. The cutoff stays a nonnegative opaque integer in the v2 receipt.

First placement and successor attempts retain original-origin custody.
The selected previous attempt's publication proof takes precedence, with
submission evidence used when that attempt has none. An authenticated edge
submission refused by a held publication fence receives a terminal
`publication_fenced` acknowledgement; the original admission diagnostics are
preserved.

Presented capture evidence is validated inside the boundary itself, for raw
SQL writers exactly as for the native path: a token must exist, be `sealed`
under the current authority, and carry a current origin generation —
unknown, withdrawn, wrong-authority, stale-generation, and malformed tokens
refuse the INSERT, and no raw insertion can turn them into custody.

Successful TARGET releases advance a monotonic durable publication history
(never wall-clock seconds) for exactly the changed canonical root/files. A
capture's origin generation is bound at `weft fence use` Begin — before its
first original read — retained by the seal, and validated inside the actual
admitting transaction and the SQLite boundary, so a seal bound before the
release can never admit stale original bytes afterwards, from any working
directory. Positively nonmatching paths and BASE releases invalidate
nothing; a same-current-generation token may be reused for a batch, and
retained same-ID retries keep their genuine prior custody.

Scope comparison follows physical files, including when one root is a
subdirectory of another. A read or capture of `ROOT/sub/file` cannot become
unrelated by naming `ROOT/sub` as its root and `file` as its path. Parent and
child scopes share readiness and release history; sibling path prefixes and
host-qualified foreign origins remain distinct.

Dispatch reads retain an admitted job's cutoff only for its positively owned
original scope. Non-repository directories and newly discovered dependencies
can acquire fresh read custody when unfenced; they cannot borrow an earlier
job's admission to pass a matching hold. Unknown origin closure remains
unknown.

SkyPilot observation imports and ledger-before-submit records are external
bookkeeping, not permission to read local originals. They remain usable while
a fence is held, including for the fenced project. A native SkyPilot launch
registers its local source upload as a scoped reader before invoking the
executor; matching physical originals refuse regardless of the display label.
A confirmed submission or definitive pre-launch refusal closes that reader.
An unconfirmed launch retains unknown custody. Supplied capture evidence is
validated for external records as well as native execution records.

`release` re-inspects the whole fenced tree: it must be wholly at its declared
base or wholly at its declared target — a mixed tree (`partial_publication`)
or an uninspectable one (`unknown_observation`) refuses and retains the fence,
including its token, generation, and handle. `release` is sticky: repeating it
with the exact token and generation returns the released receipt.

Fence and lease ownership is crash-safe and durable: each fence and each
admitted lease acquires a kernel lock on a retained lease file under the state
directory before its row is registered. The durable row — never the lock,
timestamps, or PID absence — is the custody observation: only an explicit
close completes a read or a sealed capture. A crash, EOF, or a freed lock is
unknown custody that keeps the fence held, is never silently collected, and
has no TTL, PID-only absence proof, or force override.

### weft fence use

The native external-reader ownership session: one long-lived process owning a
read or capture lease on one canonical original project root, driven over
stdio JSON lines. Every stdout line is protocol JSON; nothing else is written
to stdout. Begin registers the original-root lease atomically in the ledger
BEFORE the first stdout receipt, so a stop can never compute readiness from a
snapshot that misses the lease.

```bash
weft fence use --project ROOT [--path REL]... --kind read|capture --json
```

Begin's receipt carries `schema_version` `weft.publication-use/v1`,
`state: "reading"`, an opaque `handle`, `project` (the canonical root),
`paths`, and `kind`. The owner then writes one-line JSON operations on stdin:

- `{"op":"seal"}` — capture only. Positively completes the capture reading
  and replies `state: "sealed"` with `capture_ref.token`, an opaque durable
  original-origin proof. Sealing is idempotent: every seal of the session
  returns the same token. Seal only after every reader descendant of the
  session has completed; the lease itself stays open until an explicit close.
- `{"op":"close"}` — completes a read, or completes a capture. Closing a
  capture without sealing withdraws its ticket durably: `state: "closed"`
  with `withdrawn: true`, and nothing from that capture can ever prove origin.
  A sealed capture's proof survives the close.
- `{"op":"abort"}` — explicitly withdraws unfinished capture/read ownership
  once the caller has joined all of its reader descendants; replies
  `state: "aborted"`.

A typed protocol refusal (`state: "refused"` with `op`, `code`, `message`) is
emitted for invalid input and for operations the session kind cannot do; the
session stays alive so the owner decides. EOF, a killed owner, or a failed
observation does NOT close or abort: the process exits truthfully (non-zero,
with the reason on stderr) and the durable lease remains as unknown custody —
there is no TTL, no PID-only absence proof, no force override, and no fake
receipt. Unknown custody keeps a matching fence held.

Begin refusals use the ordinary `weft.fence-refusal/v2` envelope
(`scope_held` names the actually-held fence) and exit non-zero.

`--project` is validated exactly like a fence root: canonical, physical,
absolute, existing. Begin binds the session's canonical origin scope to the
current durable publication generation before the first original read, and
Seal retains that binding, so the sealed proof proves the origin as it was
when the capture began. The sealed proof persists for later admission
(`weft run --publication-capture-token TOKEN`, repeatable alongside ordinary
native source captures). It is evidence of origin, never a path and never a
permission bypass: unknown, withdrawn, wrong-authority, and
stale-generation tokens refuse at admission — after a successful target
release of an overlapping changed file, the older seal can no longer admit
the stale original bytes it captured — and matching new admission is still
refused while any fence holds, even when the capture predates the stop,
because the admission boundary matches presented tokens against their
sealed original roots and positively overlapping file scopes. A packet
sealed against an original root therefore cannot become unrelated by being
submitted from a private tmp directory or worktree; genuinely unrelated
complete origins remain admissible, and a genuine fresh-source retry binds
its new current proofs without losing its previous canonical origins.

### weft job fence

```bash
weft job fence --idempotency-key KEY
```

Atomically returns the job receipt bound to KEY, or permanently fences the key
so no later direct or edge admission can accept it. Output is always JSON with
`api_version` `weft.job.fence.v1` (`--json` is accepted and changes nothing);
a found job gives `fenced: false` and a receipt, while a newly or previously fenced key gives `fenced: true` without a
receipt. The optional `intake` field carries the local keyed run intake record
with its phase and rejection reason or admitted job ID, matching the version-1
job lookup output. An unreadable local intake record is returned as
`phase: "unknown"` with `error: "record_unreadable"`; it never blocks the
ledger fence. A fence reserves the key for the job it reported: if that job
is later deleted (a provisional `--if-online` record that loses admission, for
example),
the key reports `fenced: true` and can never be bound again. Run this command
against the database that admits the job; for edge submissions, run it on the
hub.

A caller with a time budget can also avoid waiting on the post-submission host
sync altogether with `weft run --no-sync`: the job is recorded before the sync
step, and the daemon dispatches it on its next pass.

### weft tui --read-only

```bash
weft tui --session <agent-session-id> --project <absolute-path> --read-only
```

A session-scoped view of the jobs one agent session submitted from one
project root. All three flags are required together. Job, host, sync, cloud,
and metadata mutations are disabled; logs remain available. It is the view in
agent-config's per-session Jobs pane.

Changes arrive from the daemon's `scoped_jobs` feed
(`docs/design/daemon-subscription-api.md`), which signals only when this
scope's jobs change. If no daemon is running, the view starts one. It never
stops or restarts a running daemon, including one on a stale binary, because
several views share it; replace a stale daemon with `weft daemon restart`.
While the feed is down the status bar shows `live updates unavailable since
HH:MM:SS; retrying`, retries back off from one second to one minute, and the
list still refreshes every 15 seconds (90 when the terminal is unfocused).

**Idle cost requirement.** With no change to its scope and no input, the view
uses at most 1% of one core, averaged over 60 seconds. One view stays open per
agent session for the session's whole life, so its idle cost is paid
continuously and multiplied by the number of sessions. `just check-tui-idle`
measures it in an isolated weft home while unrelated jobs change twice a
second.

### weft project jobs

List jobs grouped by project instead of as one flat table.

```bash
weft project jobs [flags]
```

`weft project jobs` uses the same query flags as `weft job list`, but renders
one block per project. Each block shows the project name, directories, and the
matching jobs for that project.

**Examples:**
```bash
weft project jobs
weft project jobs --unprocessed
weft project jobs --failed --tag exp-012
weft project jobs --host cool30
```

### weft project watch

Watch active and recent jobs grouped by project.

```bash
weft project watch [flags]
```

In an interactive terminal this defaults to a read-only TUI. Otherwise it
polls the database, printing a grouped snapshot of running, queued, and
recent terminal jobs every refresh interval, and exits once all jobs reach a
terminal state. Use `--follow` to keep printing snapshots even when nothing
is active.

**Flags:**
- `--tui`: Force TUI mode
- `--plain`: Force plain text output
- `--sync`: Perform a full sync before loading data
- `--no-sync`: Skip syncing before loading data
- `-f`, `--follow`: Keep printing snapshots even when nothing is active
- `--transitions-only`: Emit one line per status change instead of full snapshots (suppresses the seed snapshot)
- `--jsonl`: Emit JSON Lines output (one JSON object per line). Composes with `--transitions-only` for an event stream; without it, emits one snapshot object per poll
- `--until-any-terminal`: Exit on the first terminal status transition (mutually exclusive with `--follow`)
- `--recent DURATION`: Window for recent terminal jobs (default: `24h`)

The `--transitions-only`, `--jsonl`, and `--until-any-terminal` flags are
also available on `weft watch` and `weft job watch`. See [JSON event
schema](#watch-json-schema) below for the stable v1 fields.

**Examples:**
```bash
weft project watch
weft project watch --plain
weft project watch --plain --follow
weft project watch --recent 48h

# Agent-friendly: stream JSON events, exit on first terminal transition.
weft project watch --plain --transitions-only --jsonl --until-any-terminal

# Human-readable transition stream, keep going after first terminal.
weft project watch --plain --transitions-only --follow
```

<a id="watch-json-schema"></a>
**JSON event schema (v1, stable):**

Transition event (`--jsonl --transitions-only`):
```json
{"type":"transition","timestamp":"2026-04-27T10:30:00Z","job_id":"wj1531","id":1531,"status":"completed","prev_status":"running","host":"cool30","project":"structural-probes","instance_id":1542,"exit_code":0}
```

Snapshot event (`--jsonl` without `--transitions-only`):
```json
{"type":"snapshot","timestamp":"...","jobs":[{"job_id":"wj1531","id":1531,"status":"running","host":"cool30","project":"structural-probes","instance_id":1542,"exit_code":null}]}
```

Stable v1 fields are committed: `type`, `timestamp` (RFC3339 UTC), `job_id`
(canonical `wj<id>`), `id` (numeric), `status`, `prev_status` (transitions
only — empty string for jobs first seen after the seed iteration), `host`,
`project`, `instance_id` (nullable), `exit_code` (nullable). Additional
fields may be added in future versions; existing fields will not be renamed
or removed without a major-version bump.

### weft job tag

Attach or remove tags on jobs stored in the local database.

```bash
weft job tag add <job-id>... <tag>
weft job tag rm <job-id>... <tag>
```

**Aliases:** `weft tag add`, `weft tag rm` (deprecated top-level forms)

**Examples:**
```bash
weft job tag add wj42 exp-012
weft job tag rm wj42 exp-012
weft job tag add wj42 wj43 wj44 rental    # tag multiple jobs at once
```

Most tags are user-defined. For the catalog of tags the scheduler and runner
treat specially (`rental`, `inventory`, `benchmark-isolation`, `exclusive`,
`interruptible`, `cpu-intensive`, `provider:<name>`) and the legacy
aliases `cloud`, `on-prem`, `preemptible`, `compute-intensive`, see the
[Placement guide § Reserved tags](../guides/placement.md#reserved-tags).
`cpu-intensive` also affects rental policy: existing rentals must meet the
`WEFT_COMPUTE_CPU_CORES` effective-CPU floor, and automatic new rentals need at
least a 30-minute estimated completion-time advantage over on-prem placement.

For a job that remains queued on an inventory host, changing a scheduling tag
also publishes an exact-attempt update to that host's queue. The tag and a
run-bound update intent are saved atomically. Repeating a tag command publishes
the current tags even when the local tag already has the requested value.
Ordinary labels, including `processed`, do not contact the host.

Ordinary queued updates require a freshly observed queue-protocol-3-or-newer receiver. If the
host is unreachable, unobserved, or incompatible, the intent remains pending;
an error means remote application is unconfirmed, not that the tag was rolled
back. Use `weft queue update HOST` to upgrade an incompatible receiver. Host
sync retries pending updates. Publishing an update is not an acknowledgment
that the runner has applied it.

The runner updates only the same still-pending physical attempt. It rejects
updates for running, preparing, finished, replaced, or mismatched attempts,
preserves the pinned source closure, and ignores older update ordinals.
Changing a tag creates no attempt and performs no source sync. Tags on running
and finished jobs change locally without editing the active descriptor.

Pinned source correction requires queue protocol 4. A source-bound adoption
changes only the same unstarted descriptor and leaves its dependency edges
unchanged. The descriptor stays execution-held while its producer needs are
failed, unpublished, or unresolved. Host sync retains the update intent and
publishes a ready update of the same generation after authoritative producer
publication is resolved and required HF inputs are available. Artifact
materialization remains a separate pre-execution gate. It creates no attempt
or scientific retry.

### weft job mark-processed / mark-unprocessed

Mark jobs as processed or unprocessed by adding or removing the reserved
`processed` tag.

```bash
weft job mark-processed <job-id>...
weft job mark-unprocessed <job-id>...
```

**Aliases:** `weft mark-processed`, `weft mark-unprocessed` (deprecated
top-level forms)

**Examples:**
```bash
weft job mark-processed wj42
weft job mark-unprocessed wj42 wj43
weft job list --unprocessed
```

### weft sync

Sync job statuses from all remote hosts with running jobs.

```bash
weft sync [flags]
```

**Flags:**
- `-v, --verbose`: Show detailed progress

Automatically finds hosts with running jobs and updates their status in the local database. Connection failures are silently ignored (unreachable hosts are skipped).

Dispatch failures are per job. An unavailable producer publication keeps its
dependent queued without preventing unrelated eligible jobs from dispatching.
A partial-dispatch warning identifies failures; it does not establish that
every queued job on the host was blocked.

**Examples:**
```bash
weft sync              # Sync all hosts
weft sync --verbose    # Show progress
```

### weft sync inspect

Inspect the local source snapshot using the same exclude rules as `weft sync`
source uploads and campaign source tarballs.

```bash
weft sync inspect [dir] [flags]
```

**Flags:**
- `--top-files N`: Show the N largest included files
- `--top-dirs N`: Show the N largest included top-level directories
- `--json`: Emit machine-readable JSON
- `--show-excludes`: Print the effective exclude patterns

**Examples:**
```bash
weft sync inspect
weft sync inspect ~/code/project
weft sync inspect --show-excludes
weft sync inspect --json
```

### weft source

Inspect immutable source snapshots recorded for cloud and inventory jobs,
including pinned drafts that have not started an attempt.

```bash
weft source ls <job-id> [prefix] [flags]
weft source inspect <job-id> [flags]
weft source cat <job-id> [path] [flags]
weft source diff <job-a> <job-b> [path] [flags]
```

**Flags:**
- `--attempt N`: Use a specific attempt number (default: latest)
- `--json`: Emit the versioned `weft.source.inspect.v1` record (`inspect` only)
- `--attempt-a N`: For `diff`, use a specific attempt for the first job
- `--attempt-b N`: For `diff`, use a specific attempt for the second job

When `path` is omitted, `cat` tries to print the script referenced by the job
command. Pass an explicit path if the command references multiple scripts or no
script can be inferred.

`source inspect` compares the submit-time closure with the identity observed by
the worker, but only when both records use the same identity kind. Its verdict
distinguishes verified, mismatch, unavailable R2 objects, legacy attempts that
cannot be compared, and attempts still awaiting worker verification. It also
reports dispatch mode, agent version, verification time, and every pinned root.
A pending verdict on a pinned terminal attempt means its worker receipt has
not been ingested; completion alone does not classify it as a legacy execution.
For R2-pull inventory hosts, host synchronization recovers retained native
completion and source receipts. `weft sync HOST` runs a host-wide pass that can
also dispatch queued jobs; it is not a job-scoped, read-only inspection.
Job-scoped terminal inventory status refreshes update publication and eligible
telemetry, not source receipts. A historical capture without a structured source receipt
stays pending or legacy-unverifiable rather than being verified from completion
alone.

`source inspect JOB --receiver --json` additionally observes the latest
physical attempt's stored inventory queue descriptor through SSH or R2.
`queue_receiver` reports host, observation clocks, agent/protocol, physical run,
update generation, manifest hash, submitted-command hash, and execution hold.
These are receiver-metadata facts, not execution verification or producer
readiness. Missing or unreadable descriptors remain unknown; inspection does
not prove that an earlier command cannot arrive later. It performs no sync,
staging, source capture, retry, or queue mutation.

A closure adopted with `weft run --source-of` also reports its immediate
origin: text output prints `Reused from: wjN attempt #M` (or
`wjN (submitted record)` when it came from an unplaced job's submission
record), and `--json` adds an optional `reused_from` object with `job_id`,
plus `attempt` and `attempt_id` when the origin was an attempt's own record.
The reused job's own verdict starts `pending`: the origin's execution
evidence is never copied.

For pinned jobs, `source ls`, `source cat`, and `source diff` read the root
tarballs and diverted blobs named by the recorded pin. Attempt flags select
historical attempt provenance. Missing pinned objects are reported as errors;
the commands do not substitute files from the current checkout.

Cloud attempts without a pin use their recorded bootstrap source mapping.
Legacy rsync attempts have no immutable file inventory, so the commands report
that limitation explicitly.

For `ls`, `cat`, and `diff`, metadata requests and initial response waits are
bounded at two minutes each. Each blocked network read has the same bound;
progressing transfers and archive processing can continue beyond two minutes.

**Examples:**
```bash
weft source inspect wj1443
weft source inspect wj1443 --json
weft source ls wj1443
weft source ls wj1443 scripts/
weft source cat wj1443
weft source cat wj1443 scripts/exp141_pythia_checkpoint_sweep.py
weft source cat wj1443 --attempt 4 scripts/train.py
weft source diff wj1876 wj1877
weft source diff wj1876 wj1877 scripts/exp_002_gain_vs_freeze.py
```

### weft log

View the full log file for a job.

```bash
weft log <job-id> [flags]
weft job log <job-id> [flags]   # Alias
weft log --ops [flags]
weft log --events [flags]
```

**Flags:**
- `-f, --follow`: Follow log in real-time (like `tail -f`)
- `-n, --lines N`: Number of lines to show (default: 50 for running jobs)
- `--tail N`: Alias for `--lines`
- `--from N`: Show lines starting from line N
- `--to N`: Show lines up to line N
- `--grep PATTERN`: Filter lines matching pattern
- `--full`: Show the entire log (`--from 1`)
- `--attempt N`: Show the log from a specific recorded attempt
- `-t, --timeout DURATION`: SSH timeout for slow connections
- `--sync`: Perform a full sync before showing the log
- `--no-sync`: Skip status and cloud-log sync
- `--ops`: Show the operations log instead of a job log
- `--job ID`: Filter `--ops` or `--events` output by job ID
- `--host HOST`: Filter `--ops` output by host
- `--op NAME`: Filter `--ops` output by operation name
- `--since DURATION`: Filter operations or lifecycle events to a recent time window
- `--errors`: Show only `--ops` entries that include an error
- `--events`: Show structured lifecycle events instead of a job log
- `--kind PREFIX`: Filter `--events` output by event kind or prefix
- `--launch ID`: Filter `--events` output by launch / instance ID
- `--stats`: Show aggregate statistics for `--events`
- Lifecycle-event listings apply `--lines` after filtering (default: 50; `0` prints none). `--stats` counts all matching events.

**Examples:**
```bash
weft log wj42           # Full log (completed jobs) or last 50 lines (running)
weft log wj42 -f        # Follow (like tail -f)
weft log wj42 -n 100    # Last 100 lines
weft log wj42 --tail 30 # Alias for --lines
weft log wj42 --from 100 --to 200  # Lines 100-200
weft log wj42 --from 500           # From line 500 onwards
weft log wj42 --to 100             # First 100 lines
weft log wj42 --grep error         # Lines containing "error"
weft log wj42 -f --grep epoch      # Follow, filter for "epoch"
weft log wj42 --full               # Entire log (explicit)
weft log wj42 --attempt 2          # Log from attempt #2
weft log --ops --job wj42        # Operations for a job
weft log --ops --host vastai:17  # Operations for a rental instance
weft log --events --kind relaunch
weft log --events --job wj42 --lines 20
```

**Notes:**
- Completed jobs show the full log by default; running jobs show the last 50 lines
- Use `-n` to override the default for either case
- `--from`/`--to` cannot be used with `-n`/`--lines`
- `--follow` cannot be used with `--to`
- `--grep` can be combined with any other option
- `--ops` and `--events` do not take a job ID positional argument
- A finite default read normally selects the current attempt. If the current
  retry is queued and has not started, it instead shows the most recent
  attempt that started and prints the selected attempt number. `--follow`
  never makes this substitution because it follows only the current attempt.
- Use `weft info <job-id> --all-attempts` to inspect retry history, then
  `weft log <job-id> --attempt N` to select an earlier attempt explicitly.
- A missing or empty log for a started attempt is authoritative; Weft does not
  search still earlier attempts based on whether a log object exists.

### weft telemetry

Show telemetry for a job attempt. The latest attempt is selected by default.

```bash
weft telemetry <job-id> [job-id...]
weft job telemetry <job-id> [job-id...]   # Alias
```

The command reads the latest attempt's synced telemetry samples, prints the
time range, and summarizes GPU utilisation, temperature / clock data when
available, plus per-GPU memory, activity, and SM / memory clock ranges from the
richer telemetry stream. JSON output records per-device clock minima, maxima,
and means under `summary.gpus`.

For job diagnostics, `--json --samples` adds the rich per-sample records under
`raw_samples`. Use `--run <attempt-id>` to inspect a specific attempt of a
single job. The command rejects attempt IDs that do not belong to that job.

Each JSON result also contains `host_telemetry`: schema version, observation
status, sample bounds, source coverage, and diagnostics. With `--samples`,
`host_telemetry.raw_samples` contains the independent one-Hz records, including
nanosecond wall timestamps, elapsed-clock provenance, collection duration,
CPU ticks, load/PSI, cgroup quota/throttling, and process/thread context switches.
Benchmark jobs enable host collection automatically; other jobs opt in with
`--tag host-telemetry`. `--tag no-host-telemetry` takes precedence.

Historical attempts without host records report `not_observed`; this is not
evidence of zero pressure or disabled collection. Unsupported sources and
permission/read failures are explicit. Cgroup counters describe the containing
cgroup, which may be shared; process identities include start-time ticks.
Archived samples are checksum-verified and remain attempt-scoped.

An unreadable SSH host-telemetry stream remains unknown, not confirmed absent.
Within a sync process, repeated reads of the same database, attempt, host,
path, execution state and receipt identity defer for 30 seconds after the
failed read returns. The returned diagnostic retains the cause, observation
age and retry deadline. A changed identity or expiry permits another read;
restarting the process starts with no deferred observations.

The owner refreshes the current attempt and checks terminal receipt custody
before consulting its bounded cache. Deferral creates no samples or receipts,
does not finalize collection, and does not delay independent GPU telemetry.
SQL, decoding and publication failures retain their own error classes.

Advanced GPU raw samples expose optional hardware throttle reason masks,
volatile ECC counters, PCIe replay counts, and Xid observations with per-source
status. Missing readings are not zero. Xid counts apply only since
`gpu_xid_observed_since_unix_nano`; they are observed device events, not a
lifetime total or proof that the selected job caused them.

**Flags:**
- `--json`: Emit machine-readable JSON
- `--samples`: Include raw samples in JSON output (requires `--json`)
- `--run <attempt-id>`: Select a specific attempt (single job only)

**Examples:**
```bash
weft telemetry wj42
weft telemetry wj42 wj43
weft telemetry wj42 --json
weft telemetry wj42 --json --samples
weft telemetry wj42 --run 314 --json --samples
```

### weft job restart

Requeue one or more jobs using the same job ID.

```bash
weft job restart [job-id]...
```

For terminal jobs (`killed`, `dead`, `failed`, `canceled`, `completed`), this
archives the prior run attempt and sets the job back to `queued`.

The fresh attempt reruns the job as submitted: the recorded immutable source
closure, command, and project/script metadata (inputs, outputs, environment,
GPU and disk requirements) carry over without reading the current working
tree. Rental and non-Slurm inventory retries work when the submitter's working
directory is gone. A missing or incomplete closure refuses the retry without
modifying the job and directs you to `--refresh-source`. Slurm lacks an
immutable source materializer, so its retries require `--refresh-source` to
select its live-tree compatibility path.
`--from-scratch` and `--checkpointed` shape attempt and checkpoint behavior,
not source policy.

`--refresh-source` captures the current working tree as a new closure and
re-reads project and script defaults (input/output declarations and
`[tool.weft]` GPU keys) before requeuing. It is also how a legacy job without
a recorded closure acquires its first one.

`--source-of DONOR [--source-attempt N]` instead adopts another job attempt's
complete recorded closure while retaining the borrower's logical job ID:

```bash
weft job restart wj50 --source-of wj42 --source-attempt 2
```

A positive attempt number selects exactly that record; `0` (the default)
selects the latest. The donor's recorded manifest, roots, and required blobs
are verified before the retry commits. Missing or corrupt objects refuse the
operation; nothing is captured from the current checkout. The donor's job
settings are not copied. The borrower retains its command, project,
environment, user tags, and recorded resource intent, subject to explicit
retry resource overrides.

This route accepts a failed borrower only when every non-abandoned attempt
has decisive closure evidence, or a draft whose attempts are decisively
closed or proven never dispatched. Retained historical rental IDs do not
invalidate positive physical closure. Open, unresolved, superseded, and
bookkeeping-only closed attempts refuse it.
The new physical attempt records its donor origin and starts without
execution verification. Existing source and physical execution evidence
remains intact, as does cumulative spend, time, and attempt accounting; the
retry does not reset its budget.
A concurrent change to borrower custody, admission inputs, target, or budget
binding refuses the commit without adding an attempt or replacing its source.

`--source-of` requires one explicit borrower and a hub lookup. It cannot be
combined with `--refresh-source`, `--unplaced`, or a spend-ceiling override;
Slurm and the edge submission path cannot execute this retained-closure route.

For jobs that are already `queued`, `restart`/`retry` is a no-op unless you
pass override flags such as `--gpu`, `--gpu-class`, `--gpu-mem`,
`--gpu-mem-strict`, or `--refresh-source`; without them it reports that the
submitted source and metadata are retained.

Use `--unplaced` to retry all currently queued unplaced jobs:

```bash
weft retry --unplaced
```

### weft retry

Alias for `weft job restart`.

```bash
weft retry [job-id]...
weft job retry [job-id]   # Alias
```

GPU override flags are supported:

```bash
weft retry wj548 wj549 --gpu 'nvidia>=24GB'
weft retry wj548 wj549 --gpu-class nvidia --gpu-mem 24
weft retry wj548 wj549 --gpu-class nvidia --gpu-mem 24 --gpu-mem-strict
```

Memory embedded in `--gpu` (for example `a100>=80GB`) is treated as an
exact hardware capacity floor. It does not receive the `+2GB` workload
headroom that applies to separate `--gpu-mem` values.

`retry` retains the submitted source closure and project-derived metadata; see
`weft job restart` above. `--refresh-source` instead captures the current tree
and re-reads `[tool.weft]` script metadata for GPU defaults. Explicit `retry`
flags (`--gpu`, `--gpu-class`, `--gpu-mem`, `--gpu-mem-strict`) take precedence
over script metadata in either mode.

A standalone `--gpu-mem-strict` (without `--gpu-mem`) is a memory-intent
change, not just a recorded flag: the effective reservation is recomputed from
the recorded raw `--gpu-mem` intent — strict matching drops the `+2GB`
headroom, clearing strict restores it — without reading the current working
tree, so it also applies when the submitter's checkout is gone.

For terminal jobs, `retry` preserves a concrete destination when one is known:
an explicit command target, stored `placement_host`, current inventory host, or
already-live rental instance. Explicit host placement wins over tags, including
stale `rental` tags from older attempts. If no concrete target exists, the fresh
attempt stays unplaced and requires autopilot or an explicit move/run command to
choose a destination.

### weft job authorize-retry-time

Authorize the named current unstarted, unplaced queued attempt to pass its
historical retry-time gate. The hub checks the numeric attempt ID again in the
launch-claim transaction. The successor placement expires the grant.
The launch group uses the ordinary single-launch claim, with speculative
hedging disabled.

```bash
weft job inspect wj548 --json
weft job authorize-retry-time wj548 --attempt 1234 --reason "operator decision"
weft job authorize-retry-time wj548
```

Without authorization flags, returns `weft.job.retry_time_authorizations.v1`
JSON with each grant's job ID, attempt ID, timestamp, reason and current
`active` state. Historical grants remain readable after expiration.
Granting does not restart or launch work, change source or prior attempts,
waive spend/attempt-count limits, or reset backoff or breakers.

### weft job move

Move one or more queued jobs to a different destination. Jobs that are not
queued are skipped with a warning. Unplaced jobs can be moved (placed)
directly.

Moving to an inventory host preserves the job's existing scheduling tags;
it does not add a `rental` constraint or remove existing constraints.

```bash
weft job move <job-id>... <destination>
weft job move [<job-id>...] --to <destination>
weft job move --from <instance> --to <destination>
```

**Destinations:**
- `<hostname>` — on-prem inventory host (e.g., `cool100`, `studio`)
- `wi<N>` — existing cloud instance (e.g., `wi872`)
- `new` / `create` — launch new instance(s) grouped by GPU affinity
- `distinct` — synonym for `--each --to new` (separate new instance per job)
- `auto` — return to automatic placement, preserving scheduling tags and resource constraints

**Flags:**
- `--each` — with `new`/`create`/`distinct`: launch a separate instance per job
- `--to <destination>` — destination as a flag instead of final positional argument
- `--from <instance>` — select queued jobs from a source cloud instance (e.g., `wi872`)
- `--project <name>` — select all eligible queued jobs in the named project

Exactly one selector mode is required:
- Job IDs (`<job-id>...`)
- `--project <name>`
- `--from <instance>`

**Refusals:**
- A job with host-pool authority (`weft run --host-placement-intent`) moves only to a host in its pool. A move to `auto`, a rental, an instance or `new` is refused. See [Pool-bound jobs](../guides/placement.md#pool-bound-jobs).
- A move to `new`, and the watch TUI move, is refused when the source host's runner state cannot be read fresh or is older than queue protocol 6. See [Moving queued work off a host that cannot be observed](../guides/placement.md#moving-queued-work-off-a-host-that-cannot-be-observed).

**Examples:**
```bash
weft job move wj42 cool100              # Place/move job 42 to cool100
weft job move wj43 wi872                # Submit job 43 to instance wi872
weft job move wj44 new                  # Launch one new instance for job 44
weft job move wj44 wj45 wj46 new       # Launch instance(s) for jobs 44-46
weft job move wj44:wj46 --each new     # Separate new instance per job
weft job move wj44:wj46 --to distinct  # Synonym for --each --to new
weft job move --project myproj --to new
weft job move --from wi872 --to wi900
```

### weft job unplace

Remove the inventory-host or rental-instance assignment from queued jobs.
Like `weft job move <job-id>... auto`, this preserves scheduling tags and
resource constraints; it does not add a `rental` tag. Existing `rental` jobs
remain rental-only, and `inventory` jobs remain inventory-only.

```bash
weft job unplace wj42 wj43
```

### weft replan

```bash
weft replan wj42 wj43
```

Cancel current placement and return jobs to planning. A queued inventory job
retains its placement tags, resources, command, source and limits; replanning
does not add a rental-only constraint. A rental placement is canceled first.
Terminal jobs use retry instead.

An unplaced local projection is not a remote queue-retirement receipt.
Until withdrawal is confirmed, remote execution remains unknown. Do not infer
that the earlier entry cannot execute or start a replacement from that projection alone.

### weft instance new

Launch one new cloud instance and start it with a balanced initial queue of
compatible queued jobs. Unlike `weft instance launch` / `weft place`, this can
include jobs that are already queued on existing cloud instances. Weft opens
move intents before launch so autopilot leaves those jobs alone while the new
instance proves it has accepted the work.

```bash
weft instance new [job-id]... [flags]
weft new instance [job-id]... [flags]   # Verb-noun alias
```

Without arguments, all eligible queued rental jobs are considered. Use
positional job IDs, `--jobs`, or `--project` to narrow the scope. The command
selects one anchor job, adds compatible queued jobs that fit the same launch
group, launches a single instance with that complete job list, and waits for
`agent_ready` before confirming the move intents.

By default, Weft previews the selected anchor, job list, and offer, then asks
for confirmation. Use `--yes` for non-interactive launch or `--dry-run` to
preview without launching.

**Flags:**
- `--jobs IDS`: Comma-separated job IDs/ranges to consider
- `--project NAME`: Restrict queued jobs to a project
- `--strategy cheap|fast|fastest`: Offer selection strategy (default: `fastest`)
- `--min-survival FRACTION`: Minimum Weft learned end-to-end survival probability for offers (default: `0.4`; distinct from provider reliability)
- `--dry-run`: Preview the selected anchor, job list, and offer without launching
- `--yes`: Launch without interactive confirmation
- `--wait`: Wait for `agent_ready` before confirming move intents (default: true)
- `--timeout DURATION`: Maximum `agent_ready` wait (default: `20m`)

**Examples:**
```bash
weft instance new
weft instance new --yes
weft instance new --project myproj --yes
weft instance new wj42 wj43 --dry-run
weft new instance --jobs wj42:wj45 --yes
```

### weft start instance

Launch cloud instances for queued unplaced jobs. This is the primary command
for placing jobs that could not be scheduled on on-prem inventory (for example,
jobs tagged `rental` or jobs whose GPU constraints no inventory host satisfies).

```bash
weft start instance [flags]
weft start instances [flags]             # Plural alias
weft instance launch [flags]             # Shared launch flags
weft place [job-id]... [flags]            # Legacy selection wrapper
```

> **Skip this if an autopilot is running.** Run `weft autopilot status` first.
> If it reports `running`, the autopilot will pick up unplaced jobs and launch
> instances for them on its own — an explicit launch won't be faster, only
> more controllable. Launch manually when you want to choose offers, cap
> spend, or parallelize differently than the autopilot would. See
> [Coordinating with the autopilot](../guides/instances.md#coordinating-with-the-autopilot)
> for details.

A fresh autopilot heartbeat confirms a live owner, not completed scheduling
work. `weft autopilot status --json` reports `pass_started_at`,
`pass_age_seconds`, `last_pass_finished_at` and `last_pass_duration_ms`.
When accepted jobs wait through unusually long passes, preserve their IDs,
source and limits and investigate the controller's progress rather than
resubmitting or forcing placement.

Without selectors, all queued unplaced jobs are considered. Use `--jobs` to
select job IDs/ranges or `--project` to select a project.

**Shared selection flags:**
- `--jobs IDS`: Only the specified job IDs/ranges
- `--project NAME`: Only jobs from the named project

**Additional selection options for `weft place` / `weft job place` only:**
- Positional job IDs select individual jobs.
- `--all`: All queued unplaced jobs (explicit; same as no arguments). Cannot be combined with job IDs or `--project`.
- `--status queued|unplaced`: Filter by effective status (accepts `queued` or the alias `unplaced`).

**Flags (launch mechanics):**
- `--yes`: Skip the interactive confirmation
- `--watch` / `--no-watch`: Explicitly enter or skip watch mode after launching
- `--dry-run`: Preview the plan without launching
- `--max-spend USD`: Per-instance dollar cap, independent of a cumulative budget
- `--budget USD`: Cumulative admission target for the selected jobs across creates and replacements
- `--billing-slop USD`: Shared billing-correction tolerance for `--budget` (default: `[campaign] billing_slop`, `$0.25`; explicit `0` is strict)
- `--max-time DURATION`: Per-instance wall-clock cap
- `--grace-period DURATION`: Grace period after failure (default: `5m`)
- `--runpod-cloud-type community|secure`: Override RunPod cloud type for this launch. The default comes from `[runpod] cloud_type`, or `community` when unset.
- `--strategy cheap|fast|fastest`: Offer selection strategy (default: `cheap`)
- `--min-survival FRACTION`: Minimum Weft learned end-to-end survival probability for offers (default: `0.4`; `0` disables; distinct from provider reliability)
- `--distinct-machines`: Place selected jobs on different provider physical machines. Vast.ai is filtered before create; RunPod is checked after pod create/readback.
- `--avoid MACHINE|wiID|wjID`: Exclude a physical machine when using `--distinct-machines`; repeatable and comma-separated. Raw unqualified machine ids are Vast.ai-compatible; `runpod/<machine_id>` and instance/job ids use provider-qualified machine ids.
- `--affinity MACHINE|wiID|wjID`: Require placement on the same Vast.ai physical machine; repeatable and comma-separated
- `--plain` / `--tui`: Force output mode

**Examples:**
```bash
weft start instance                 # All queued unplaced jobs (interactive)
weft start instance --jobs wj42,wj43 # Only these jobs
weft start instance --project myproj # Unplaced jobs from one project
weft start instance --yes --watch   # Launch everything, then watch
weft start instance --dry-run       # Preview without launching
weft start instance --strategy fastest # Prefer fastest GPUs
weft start instance --min-survival 0 # Disable survival floor
weft start instance --runpod-cloud-type secure # Request RunPod secure cloud
weft start instance --affinity wj789 --jobs wj790 # Run where wj789 last ran
```

A launch is recorded as a **campaign** — a batch row grouping the instances
provisioned together. Per-instance operations live under `weft instance …`;
batch-level operations live under `weft campaign …` (see below).

### weft instance watch / list / status / ssh / terminate / cordon

Per-instance commands.

```bash
weft instance watch [instance-id]                       # Watch active instances (or one)
weft instance list                                      # List instances
weft instance status <instance-id>                      # Single instance details
weft instance inspect <instance-id> --sync --json       # Versioned recorded facts for external consumers
weft instance audit <job-id>                            # Read-only cleanup audit for a job
weft instance reconcile-create <instance-id> --json       # Read-only create-custody preview (failed or launching records)
weft instance reconcile-create <instance-id> --apply      # Guarded create-custody repair
weft instance cost                                      # Rate, duration, and actual cost per instance
weft instance ssh <instance-id>                         # SSH in
weft instance terminate <instance-id>                   # Destroy a single instance
weft instance cordon <instance-id> [--reason "..."]    # Stop new jobs from landing here
weft instance uncordon <instance-id>                    # Clear the cordon flag
weft instance mark-weft-bug <instance-id> --detail "…" # Exclude a confirmed Weft-caused termination from survival training
```

`weft instance audit <job-id>` reports the rental rows associated with a job,
their provider IDs, cached teardown timestamps, live provider lookup status, and
a `remaining` / `gone` / `unknown` resource summary. It is read-only; use
`weft cleanup --provider ... --force` or `weft instance terminate ...` for
actual cleanup.

A rental row without a provider ID reports `unknown` unless canonical
create-attempt receipts positively establish its custody. Failed-create audits
include those receipts in `creation_custody`: unresolved partial allocations
cannot be hidden by a successful teardown of another allocation.

Text and `--json` output report `gone` only with positive teardown and fresh
provider absence evidence for each allocated resource, or positive
no-allocation receipts. Missing, stale, or mismatched evidence is `unknown`.

`weft instance reconcile-create <instance-id> [--apply] [--json]` runs on the
hub and defaults to read-only inspection. JSON uses
`weft.instance.create-custody.v1`. Apply requires an exact failed-create
identity, no execution/admission evidence, and consistent canonical receipts.
It can clean up a positively identified owned allocation, or link an existing
destroy/absence receipt after a fresh provider check. A singular provider ID
and teardown marker are written atomically; multiple allocations remain
aggregate evidence. It does not restart or modify associated jobs. Unknown
custody and refused apply exit nonzero, including when emitting JSON.

For an actively launching record whose launcher lost the provider identity
between the provider accepting its create call and the launch recording it, the
same command recovers the exact original identity presence-only: apply binds a
positively observed allocation (an exact durable attempt receipt, or one
unambiguous exact-label inventory match) to the attempt and launch rows and
changes nothing else. Unresolved sibling attempts defer binding. Existing
lifecycle clocks, including unknown launch time, are preserved. It never
destroys, settles absence, or writes a termination marker; the launch's ordinary
readiness, liveness, and deadline custody resumes unchanged. Empty or failed
inventory listings are never absence, and multiple live allocations refuse
without a singular binding. Identity-less unknown attempts on a failed record whose retained
receipt carries the provider's typed, versioned create-rejection envelope
settle through the canonical no-allocation surface under `--apply`; ambiguous,
timeout, post-create, and server-error receipts stay unknown.

`weft instance reconcile-create <instance-id> --ack-absent --create-attempt ID`
inspects one already-absent canonical allocation. Add `--apply` to obtain an
idempotent provider destroy acknowledgment followed by a fresh absence check.
This mode requires the selected attempt to be the sole canonical allocation,
with exact provider identity, no unresolved siblings, no execution/admission
evidence, and no active termination intent. A present or unconfirmed resource
refuses before destruction. Successful apply settles only the canonical
attempt's real teardown timestamps and conservative provisional charge;
launch identity, launch/job status, clocks, source and scientific caps stay
unchanged. Repeating apply preserves the original settled receipt. Inspection
alone never supplies the missing destroy acknowledgment.

`weft instance reconcile-create <instance-id> --finalize-absent --create-attempt ID`
previews terminal handback of a launching record whose exact sole allocation
already has a real destroy acknowledgment and fresh confirmed absence.
With `--apply`, one transaction rechecks launch and canonical-attempt snapshots,
rejects execution or destination acceptance, records the launch as failed, and
closes only its still-current unstarted attempts for normal same-ID placement.
The never-started attempt is canceled, not credited with a workload failure or
success. Source, inputs, command, financial controls, cumulative history and
unknown start clocks are retained. The terminal timestamp records reconciliation,
not an invented execution start. No provider destroy or replacement allocation
is performed by this mode; ordinary scheduling remains subject to native caps.
It cannot be combined with `--ack-absent`. Inspection writes nothing.

Cordoning lets the current job finish without the autopilot routing new
work to the instance — useful when an instance has a stale agent or you
want to drain just one instance without pausing the autopilot globally.

### weft instance inspect

On the hub, report one cloud instance's recorded facts as the versioned
`weft.instance-inspect/v1` JSON document for external consumers. Edges refuse
this command because it requires the hub's authoritative ledger.

```bash
weft instance inspect wi42 --json          # recorded facts only
weft instance inspect wi42 --sync --json   # plus one bounded provider observation
```

The document reports the exact Weft `instance_id` (`wi...`), the recorded
`provider` and `provider_instance_id` (never an invented identity), the SSH
`endpoint`, the `budget` (declared ceilings in cents; consumers convert to
dollars by `/100`), and the controller's `lifetime` observation. A text
rendering of the same facts is printed without `--json`.

- `endpoint.state` is `bound` only on positive exact binding evidence: a
  fresh provider observation that names the same recorded provider instance
  ID and carries the host and port, with `bound_to` equal to
  `provider_instance_id`. Anything else is `unknown` with a cause, and no
  endpoint fields are shipped. Without `--sync` the binding is unknown: the
  evidence is the observation itself, not a recorded hostname, provider
  name, or default.
- `budget.declared` reports `max_time_seconds`, `max_spend_cents`, and
  `cost_per_hour_cents` only when the launch actually declared them.
  Undeclared values are absent with an entry in `unknown` naming the missing
  writer; they are never fabricated zero.
- `budget.project_attribution` preserves ambiguity: a rental hosting jobs
  from several projects is `ambiguous` with the project list, and Weft never
  guesses a per-project split of the rental or its budget.
- `lifetime.observed_at_unix` is a finite controller-clock timestamp with
  `clock_provenance: controller_local_wall`. `assessment.category` is
  `active`, `expired`, or `unknown` with a nonempty `basis`. Active
  instances carry a positive `remaining_seconds` computed on the controller
  from the recorded anchor (`declared_max_time` from the launch's time
  budget, or `grace_deadline` while the instance is in grace). Consumers
  keep controller time verbatim: age the document against your own
  monotonic query-start/reception clock, treat a document older than 300
  seconds as unknown, and subtract your own elapsed query time from
  `remaining_seconds`.
- `provider_observation` reports one bounded provider-API observation with
  its status, observation time, age, and any error. A failed refresh is an
  error in the document: recorded facts stand, and neither the failure nor
  a provider `not_found` erases recorded values or implies absence.
- Every value the document cannot truthfully provide is listed in `unknown`
  with the exact missing writer or observation prerequisite. Unknown
  observations never authorize terminal or destructive action.

The contract types and checker live in `internal/compat`
(`InstanceInspect.Validate`); the producer refuses to emit a document that
fails the check.

### weft instance mark-credit-exhausted

Reclassify already-terminated cloud instances to record that they failed
because the provider account ran out of credit. The reclassified rows are
excluded from the bidding survival model so credit-exhaustion failures
don't poison machine/SKU/region priors.

Use this after an incident where the provider destroyed running
instances for non-payment. Weft has no programmatic signal that
distinguishes those from generic provider failures at the moment of
destruction, so the operator labels them retroactively.

For a confirmed Weft-caused termination, use `weft instance mark-weft-bug`
instead. It retains the lifecycle and cost record but changes the termination
reason to `weft_bug`, which excludes the row from survival training:

```bash
weft instance mark-weft-bug wi42 \
  --detail "false watchdog teardown; fixed in revision abc123"
```

```bash
# Auto-detect the most recent incident on any provider.
weft instance mark-credit-exhausted --auto --dry-run
weft instance mark-credit-exhausted --auto

# Reclassify all credit-signature failures in a time window.
weft instance mark-credit-exhausted --since 24h --dry-run
weft instance mark-credit-exhausted --since 24h

# Reclassify rows in the window even when the detail string has no
# credit signature (use when you know every failure in the window was
# credit-related).
weft instance mark-credit-exhausted --since 6h --include-generic

# Reclassify by ID.
weft instance mark-credit-exhausted wi1 wi2 wi3
```

**Selection modes** (mutually exclusive):

- **Positional IDs**: always reclassified if eligible — the operator has
  named them explicitly.
- **`--since DURATION`**: failed/canceled launches in the window. By
  default only rows whose `termination_detail` matches a
  credit-exhaustion signature are included (explicit credit-out phrases
  from the provider, plus generic "provider dead" rows that cluster in
  time with the explicit signals, ~15 min before / ~5 min after). Pass
  `--include-generic` to reclassify all generic-reason rows in the window.
- **`--auto`**: auto-detect the most recent credit-exhaustion incident
  on any provider by finding a mass-destroy burst followed by a silent
  gap until a same-provider recovery launch came up. Provider-scoped:
  silence and recovery on one provider can never satisfy a burst on
  another. Tunables:

  - `--auto-lookback DURATION` (default `168h`) — how far back to search.
  - `--auto-burst-window DURATION` (default `8m`) — max time span for a
    cluster of failures to count as simultaneous.
  - `--auto-min-silence DURATION` (default `90s`) — minimum quiet period
    after the burst before declaring credit exhaustion. Rejects bursts
    followed by a quick recovery, which usually indicates a regional
    outage on the provider rather than a wallet event.

**Eligibility**: status must be `failed` or `canceled`, and the current
`termination_reason` must be generic (`provider_failure`,
`infra_failure`, `unknown`, or empty). Specific reasons such as
`disk_full`, `job_failure`, or `weft_bug` are never overwritten. The
prior `termination_detail` is preserved with a timestamped
"reclassified" prefix.

See [Cloud Instance Debugging](../guides/cloud-instance-debugging.md)
for the recommended incident-response walkthrough.

### weft campaign launch / watch / list / show / terminate

Batch-level commands. `weft campaign launch` is a deprecated alias for
`weft start instance`.

```bash
weft campaign watch [campaign-id] [--plain|--tui]   # Watch a batch (incl. relaunches)
weft campaign list [--plain|--tui]                  # List batches
weft campaign show <campaign-id>                    # Inspect a batch
weft campaign terminate <campaign-id>               # Terminate every instance in the batch
weft campaign cost                                  # Estimated vs actual cost per campaign
```

See [Cloud GPU Instances](../guides/instances.md) for lifecycle, grace
periods, interruptible jobs, and survival-based offer selection, and
[Campaigns](../guides/campaigns.md) for the batching concept.

### weft cost

Cross-cutting cost summaries. Instances, jobs, and campaigns also have noun-verb aliases.

```bash
weft cost instances                     # Rate, duration, and actual cost per instance
weft cost jobs                          # Per-job cost with instance context and overhead
weft cost jobs --all                    # Examine every job, not just the newest 200
weft cost campaigns                     # Estimated vs actual cost per campaign batch
weft cost budgets                      # Read-only cached cumulative authorization and exposure
weft cost budgets 1 --json              # One scope, API version weft.cost.budgets.v1
weft cost budgets 1 --sync              # Reconcile abandoned owned creates and refresh provider billing

# Noun-verb aliases
weft instance cost
weft job cost
weft campaign cost
```

`weft cost jobs` / `weft job cost` shows a detail block per job (matching
`weft job status` style) with job cost, instance, jobs-on-instance count,
instance total cost, and per-job overhead. It examines 200 jobs by default,
active first then newest (`--limit`, `--all`), and always reports the selection it used, so an
empty result names the jobs it looked at rather than implying no spend. See
[weft job cost](#weft-job-cost).

`weft cost budgets [budget-id]` includes all create attempts, including unknown
and failed inner attempts. Default reporting makes no provider calls or database
writes. Unknown actual costs are `null`; observed totals carry source,
timestamp, and finality rather than implying a final invoice. `--sync` can
destroy an abandoned owned create before refreshing billing and reporting.

`--budget` excludes its shared billing tolerance: `--budget 1.75
--billing-slop 0.25 --max-spend 1.50` authorizes `$2` total, with a `$1.50`
per-instance limit. Retries share the same durable scope; unknown allocations
retain reservations. See [Cumulative rental budgets](../guides/instances.md#cumulative-rental-budgets)
for admission, provisional settlement, billing corrections, and hedge safety.


### weft narrate

Stream a human-readable LLM-generated narration of job, instance, campaign,
and autopilot transitions. Uses Anthropic directly or OpenRouter when
configured. Commentary, not authoritative status.

```bash
weft narrate                          # narrate DB-driven transitions to stdout
weft narrate --tick 10s               # maximum interval between checks
weft narrate --quiet-window 3s        # coalesce DB-change bursts for 3s
weft narrate --once                   # single description of current state
weft narrate --project myproj         # scope to one project
weft narrate --slack                  # also post to configured Slack webhook
weft narrate --debug                  # write deltas + cache stats to stderr
```

Passes with no transitions are skipped — no API call, no output. Silence
between paragraphs means no narratable transition has been observed.

See [Activity Narration](../guides/narrate.md) for the full reference,
including caching/cost shape and configuration knobs.

### weft job start

Start a queued job immediately, bypassing its queue order. The job is removed
from the remote queue file, marked as running, and launched right away.

```bash
weft job start <job-id>
```

Examples:
```bash
weft start wj512              # Start queued job 512 immediately
weft job start wj512          # Equivalent explicit job command
weft job start wj9001         # Bypass queue order and run now
```

Only jobs with status `queued` can be started this way. The command preserves
the job's working directory, environment variables, and metadata.

This start-now path uses a session wrapper in the recorded host working
directory. It does not materialize the submitted immutable source closure.
Keep pinned-source jobs, including `--source-of` jobs, on the normal queue-runner
or rental dispatch path when exact submitted bytes are required.

**Note:** For running or completed jobs, use `run --from <id>` to create a new job on the desired host.

### weft edit

`weft edit <job-id> --produces PATH [--produces PATH ...]` replaces the job's declared artifact list; `--clear-produces` removes it. These flags are accepted
only before execution starts (queued or draft jobs), and cannot revise a claimed
rental payload or a running/terminal job. Values use the same `PATH` or
`PATH:VERSION` syntax as `weft run --produces`.

### Advanced run options

The `run` command supports several advanced options for more control:

**Copy settings from existing job (`--from`)**:
```bash
weft run --from <job-id> [--host <host>] [<command>]
```

Copies command, working directory, description, and submission settings from an existing job. `--produces` is not copied; declare artifact paths for this submission explicitly. An auto-placed donor's current host is not inherited as a pin; a host is inherited only if the donor had an explicit `--host`. An explicit `--host` on the new submission wins. You can override copied settings:

```bash
weft run --from wj42                    # Rerun job wj42 with same settings
weft run --from wj42 --host atlas      # Rerun on different host
weft run --from wj42 --wall-time 4h     # Rerun with a longer attempt limit
weft run --from wj42 --host atlas "python train.py --epochs 200"  # Override everything
```

Unless the new submission passes `--tag`, scheduling/resource tags and user
labels are inherited. The reserved `processed` result-state marker is excluded:
a copy stays visible to unprocessed-result filters until its own result is
handled. The source job's tags remain unchanged. An explicit `--tag` list
replaces inheritance and may deliberately include `processed`.

Setup policy is inherited unless the new submission explicitly passes
`--setup`. Use `--setup none` for a job-owned environment or `--setup auto`
(also `--setup ""`) for automatic target-project setup. Draft submissions
retain this policy. Inspect or compare it with `weft job inspect --json` and
`weft job diff`.

`--from` copies settings only; it still captures the current tree. To rerun
against the exact source an earlier job submitted, use `--source-of`.

**Reuse a recorded source closure (`--source-of`)**:
```bash
weft run --source-of <job-id> [--source-attempt N] <command>
```

Submits a new job whose source is the complete immutable closure recorded for
an existing job: the same manifest hash, root archives, and blobs. Nothing is
captured, hashed, or uploaded from the current working tree, and the recorded
pin is never replaced. The new job has its own identity; command, settings,
`--needs`, resources, secrets, and every other flag follow normal precedence.
`--from` may be combined to copy settings from a (possibly different) job;
the source, working directory, and project still come from `--source-of`.

```bash
weft run --source-of wj42 "python train.py --lr 3e-4"        # Latest attempt's closure
weft run --source-of wj42 --source-attempt 2 "python eval.py" # Exactly attempt #2
weft run --from wj50 --source-of wj42                          # wj50's settings, wj42's source
```

- Selection follows `weft source`: `--source-attempt 0` (the default) takes
  the latest attempt and, for a job with no attempt record of its own, its
  submission record. A positive `N` uses exactly that attempt's record and
  never falls back to the job record or the current tree.
- The working directory and project are the source job's. An explicit
  `--directory` must name the same directory; an explicit `--project` wins.
- Submit-time inspection reads a private, verified copy of the closure:
  `.weft.toml` inputs and output directories, PEP 723 `[tool.weft]` metadata,
  torch/runtime bounds, auto-detected model inputs, and image defaults.
  Roots use the dispatch layout, with the first root as the project directory
  and other roots as siblings. Root archives are checked against their
  canonical tar SHA-256; inspected blobs are checked against their SHA-256.
  Unreferenced opaque data blobs (weights, datasets, archives, media) require
  an existence check. Blobs needed by declared local inputs are downloaded
  and verified before input validation and resource estimation.
  The private copy is deleted before the command returns.
- Configuration absent from the closure uses the ordinary defaults.
  `.weft.toml` and `.weft.yaml` are excluded from ordinary source sync unless
  explicitly included. `--source-of` does not reconstruct their prior contents
  from the current tree. Combine `--from` to copy recorded job settings.
- Declared `local:` inputs must already be inside the closure.
- The job records `reused_from` (job, and attempt when applicable) on its
  source metadata and starts with no execution evidence. Normal queue-runner
  and rental dispatch execute the pinned closure; transports that only sync a
  live tree refuse it. The separate `weft job start` session-wrapper path does
  not enforce this closure contract.
- No job is created when `--source-attempt` is given without `--source-of`,
  the attempt is negative or unknown, the job is missing, the record is legacy
  or incomplete, any pinned object is missing or fails verification, or the
  submission goes through the edge path (which cannot look up hub jobs).

**Wall time (`--wall-time`)**:
```bash
weft run --wall-time <duration> <command>
```

Limits setup and command execution, excluding input staging (e.g., "2h", "30m", "1h30m"). Use `0` for an unlimited attempt:

```bash
weft run --wall-time 2h "python train.py"
weft run --wall-time 30m --from wj42    # Copy settings with a 30-minute attempt limit
```

**Environment variables (`-e, --env`)**:
```bash
weft run -e VAR=value <host> <command>
```

Set environment variables for the job. Can be repeated for multiple variables:

```bash
weft run -e CUDA_VISIBLE_DEVICES=0 titan "python train.py"
weft run -e BATCH_SIZE=32 -e LR=0.001 titan "python train.py"
weft queue add -e TMPDIR=/mnt/data/tmp titan "python train.py"
```

**Physical-machine anti-affinity (`--distinct-group KEY`)**:
```bash
weft run --distinct-group exp596-target-a "python session.py"
```

All jobs submitted with the same nonempty opaque key in this weft ledger run
on different provider-qualified physical machines (`vastai/49863` and
`runpod/49863` are different machines). The key is stored on the job, so the
autopilot, `weft start instance`, reuse, moves, hedges and retries all honor it
without pausing the autopilot. A machine is taken by another member that is
queued, running or reserved on it, or that completed there; a failed attempt
releases it. A target whose machine cannot be identified, including every
on-prem host, is refused rather than assumed distinct, and members are never
packed onto one instance or into GPU slots of one rental. A blank key is
rejected at submission. `--from` inherits the source job's group unless the
flag is given again. When no eligible machine is left the job stays queued
with a `distinct group` placement blocker. See
[Placement](../guides/placement.md#keeping-a-set-of-jobs-on-different-physical-machines).

**Rental disk sizing (`--disk`, `--disk-max`, `--runtime-disk`)**:
```bash
weft run --disk 120 --runtime-disk 24 --input hf:org/model "uv sync --project scripts/vllm-profiling && python bench.py"
weft queue add --runtime-disk 16 titan "uv run python train.py"
weft run --disk-max 90 --input hf:gpt2 "uv run bench.py"
```

`--disk` sets the total rental instance disk floor. `--runtime-disk` adds
scratch/cache headroom for runtime setup that is not represented by declared
inputs, such as `uv sync`, pip wheels, CUDA wheels, vLLM, and build temp dirs.
Runtime setup headroom is explicit; command text does not automatically add a
runtime cache estimate. Weft combines explicit disk settings with HF input
sizes, cached uv-lock estimates, Docker image overhead, and prior observed disk
usage.

`--disk-max` caps the result. It is the only disk knob that can lower the
request, and it is applied last, overriding both the `--disk` floor and the
built-in minimum. Use it when you know the estimate overshoots — most often
because `--input hf:<model>` prices the whole repository including
serialization formats your loader never fetches. `weft job disk-calibration
--project <name> --rows` shows estimate-vs-actual peak per launch. Capping is
an explicit acceptance of risk: a subsequent out-of-disk failure is
attributable to the cap, and weft logs whenever one binds.

Both are also available as `[tool.weft] disk` / `disk-max` script metadata, and
on `weft restart` / `weft retry` (`--disk-max 0` clears).

Secret values can be stored locally and attached by reference so tokens are not
written into job rows or command output:

```bash
weft secret set hf "$HF_TOKEN"
weft run --hf-token --input hf:meta-llama/Meta-Llama-3-8B "python train.py"
weft run --hf-token-from env:HF_TOKEN --input hf-dataset:org/private-data "python train.py"
weft run --secret WANDB_API_KEY=env:WANDB_API_KEY "python train.py"
```

On macOS, weft stores secrets in the Keychain. On other platforms it uses
`~/.config/weft/secrets.json` with owner-only permissions. Job definitions keep
references such as `HF_TOKEN=secret:hf`. Weft resolves them before sending an
initial job or queued update to an inventory runner or rental, refuses dispatch
when a reference cannot be resolved, and redacts secret-looking env vars in
status output. Dispatch leaves the stored job references unchanged.

When an `hf:` or `hf-dataset:` input is declared and the `hf` secret exists,
weft automatically attaches `HF_TOKEN=secret:hf` unless `HF_TOKEN` is already
set with `--env` or `--secret`.

Rentals receive the `hf` secret only through these job references; an
`HF_TOKEN` in the launcher's own environment is not forwarded. The
`vast-rental` secret holds the Vast.ai key a rental's self-destruct falls back
on. See [Rental and inventory credentials](../guides/instances.md#rental-and-inventory-credentials) for
everything a rental receives.

**Automatic environment file loading**:

The queue runner parses `.env` and then `.env.local` from the job's working
directory as `KEY=value` entries; `.env.local` wins. These files are not
shell-sourced. When detected project setup uses direnv, the runner invokes
`direnv allow` and evaluates `direnv export bash` to resolve `.envrc` exports
for the job. Explicit job environment entries override the resolved values.

**Weft-provided environment variables**:

Weft also injects runtime context variables. All jobs get `WEFT_JOB_ID`. Rental
jobs additionally get:

| Var | Value |
| --- | --- |
| `WEFT_TARGET_KIND` | `rental` |
| `WEFT_INSTANCE_ID` | Weft instance ID (preferred name) |
| `WEFT_LAUNCH_ID` | Identical synonym for `WEFT_INSTANCE_ID` |
| `WEFT_PROVIDER` | Cloud provider, such as `vastai` or `runpod` |
| `WEFT_INSTANCE_TYPE` | `on-demand` or `interruptible` |
| `WEFT_RESUMED` | `1` when the agent restarted on the same retained disk after a provider pause/resume |
| `WEFT_RESTAGED` | `1` when Weft restored the job's previous R2-streamed outputs before starting it on a fresh instance |

Both names identify Weft's instance record, not a provider instance ID,
physical-machine ID, or job-attempt ID.

For interruptible rental behavior and checkpoint resume guidance, see
[Cloud GPU Instances](../guides/instances.md#interruptible-instances).

### weft secret

Store and manage local secret values used by job environment variables.

```bash
weft secret set <name> [value]
weft secret list
weft secret remove <name>
```

`weft secret set` also accepts piped input:

```bash
printf '%s' "$HF_TOKEN" | weft secret set hf
```

Use `secret:<name>` in env vars when you need to attach a stored secret
manually:

```bash
weft run -e HF_TOKEN=secret:hf "python train.py"
```

#### Check repository access before model staging

```bash
weft secret hf-access google/gemma-2-2b-it meta-llama/Llama-3.1-8B-Instruct --json
```

Checks each model with the stored `hf` secret through Hugging Face's
[repository `auth-check` endpoint](https://github.com/huggingface/huggingface_hub/issues/2466).
This is the default `secret:hf` credential attached to HF inputs, not a process
`HF_TOKEN`, the HF CLI's login, or an explicit per-job credential override.
The command makes one bounded request per model, without downloading weights,
copying credentials, changing jobs, or allocating a rental.

`secret doctor` checks token identity through `whoami-v2`; that does not
establish access to a particular gated repository.

The JSON report uses `api_version: weft.secret.hf-access.v1`, names the
credential as `secret:hf`, and includes each model's `status` and safe `detail`:

| Status | Meaning |
| --- | --- |
| `allowed` | The model's authenticated access check succeeded. |
| `denied` | The endpoint explicitly rejected authentication or repository access with HTTP 401 or 403. |
| `unknown` | Access could not be established: unavailable local credentials, timeout, transport failure, redirect, rate limit, server error, or ambiguous HTTP 404. |

HTTP 404 does not establish that the repository is absent. Each model retains
its own result. Exit status is zero only when every model is `allowed`; a
nonzero access result still emits one complete JSON report.


### weft cleanup

Clean up finished sessions and old log files on inventory hosts, or audit/delete
terminal rental provider resources.

```bash
weft cleanup [host] [flags]
weft cleanup --provider runpod --dry-run
weft cleanup --provider runpod --force
```

**Flags:**
- `--sessions`: Kill finished sessions only
- `--logs`: Remove archived log files only
- `--older-than N`: Only clean items older than N days (default: 7)
- `--dry-run`: Preview without actually deleting
- `--provider vastai|runpod`: Restrict cloud cleanup to a provider
- `--force`: Delete matching terminal cloud provider instances

**Examples:**
```bash
weft cleanup deepthought                    # Clean both
weft cleanup deepthought --sessions         # Only finished sessions
weft cleanup deepthought --logs --older-than 3  # Logs > 3 days old
weft cleanup deepthought --dry-run          # Preview only
weft cleanup --provider runpod --dry-run    # Preview terminal RunPod pods that still exist
weft cleanup --provider runpod --force      # Delete terminal RunPod pods that still exist
```

For a per-job read-only cleanup check, use `weft instance audit <job-id>`.

### weft kill

Kill a running job or retract a queued job. A queued rental job may be killed
while its instance is still provisioning; the agent will skip it before start.
If this leaves the instance with no non-terminal assigned jobs, Weft cancels
the instance instead of allowing it to finish launching idle.

```bash
weft kill <job-id>
```

**Example:**
```bash
weft kill wj42    # Kill job #42
```

### weft pause

Pause a running job (SIGSTOP).

```bash
weft pause <job-id>
```

**Example:**
```bash
weft pause wj42   # Pause job #42
```

### weft resume

Resume a paused job (SIGCONT).

```bash
weft resume <job-id>
```

**Example:**
```bash
weft resume wj42  # Resume job #42
```

### weft job draft

Move a job into draft status and make sure it never runs remotely (queued or otherwise).

```bash
weft job draft <job-id>
```

When you draft a job:
- Running jobs are killed and removed from the remote host queue/state
- Queued jobs are removed from queue files so they won’t start later
- Offline hosts keep the “draft pending” request until the next `weft sync`
- Finished jobs become logical drafts only after physical and control custody
  is resolved. Their attempts, exit results, timing, stop attribution, logs,
  and artifacts are preserved. An unresolved attempt, move, placement, or reuse
  acknowledgment refuses the request without changing the job.

Drafting is handy when you realize a queued job shouldn’t run anymore but you
want to keep its metadata/log references around for editing or cloning later.
You can also trigger the same action from the TUI by pressing `d`.

Toggling a never-run draft queues it. A draft holding finished physical history
requires `weft retry <job-id>` to create a fresh attempt; toggling cannot queue
its closed attempt. The retry's retained-source and `--refresh-source` rules apply.

### weft host

Set up and inspect on-prem inventory hosts.

#### weft host setup

Provision an on-prem host for use with weft:

```bash
weft host setup <host>
```

The setup command:

- Installs the required host tools: `tmux`, `jq`, `rsync`, `rclone`, `curl`, and `uv`.
- Installs or verifies a Go toolchain when the agent is built natively on the host.
- Discovers CPU, memory, GPU, NVIDIA driver, CUDA compatibility, and cache information.
- Writes `~/.config/weft/hosts/<host>.yaml` from the discovered hardware (`weft host discover <host>` runs this step alone). When the file already exists, measured fields (OS/arch, CPU cores, memory, GPUs, driver/CUDA/glibc versions, HF cache dir) are refreshed, while the enrollment `capabilities` and `agent_concurrency` and the operator-maintained `network_bw`, `setup_timeout`, and `benchmark` settings are kept. Non-zero `cpu_factor` and `gpu_factor` are kept as operator tuning; unset factors take the newly discovered defaults. Discovery never adds capabilities or concurrency limits. If the existing file cannot be read or parsed, discovery fails and leaves it unchanged.
- SSH user/identity, `queue_transport`, `shared`, and `opt_in_only` belong in `[hosts.<host>]` in `~/.config/weft/config.toml`, not in the host YAML, and discovery never modifies `config.toml`. Non-zero `[hosts.<host>]` fields still override the refreshed YAML at load time, so pin values such as measured container CPU/memory limits there.
- Deploys `weft-agent` to `~/.cache/weft/bin/weft-agent`.
- Deploys R2 and notification configuration when configured.
- Starts the queue runner unless `--no-runner` is set.

Examples:

```bash
weft host setup studio
weft host setup cool30 --no-runner
weft host setup cool30 --skip-prerequisites
```

Use `--skip-prerequisites` only when the target account already has the required
tools on its job PATH. Python jobs submitted through `uv run ...` require `uv`
to be available to the account that runs the queue agent.

#### weft host agent-status

Show the last observed agent identity for every inventory host:

```bash
weft host agent-status
weft host agent-status --json
```

The command reads local SQLite state and makes no SSH or R2 requests. Each row
shows the last verified deployed fingerprint, latest running fingerprint and
queue protocol, target-specific desired fingerprint, and observation ages.
`STATUS` describes the host: `current` means the running agent matches the
verified deployed agent and the protocol is compatible; `stale` means a known
mismatch; `unknown` means the deployment has not been verified or required
evidence is unavailable. An old or future runner observation is
`stale-observation` and does not establish what is running now.

`LOCAL SOURCE` answers a separate question: `matches` means this checkout's
desired build matches the deployed build, or the running build when no
deployment has been verified; `differs` means deploying from this checkout
would change the host, not that the host is broken. `unknown` means there is no
comparable checkout or host identity. The host `STATUS` does not depend on
`desired_version`, so the same cached host observations have the same status
from any worktree.

The JSON document has `schema_version: 3`. Each host row carries its
target-specific `desired_version`, `local_source`, and `local_source_reason`,
and may carry `desired_error` when the desired version cannot be resolved.
Both observation timestamps remain Unix seconds; consumers must distinguish an
absent timestamp from an observed empty legacy version.

Rows with a stored deployment failure also carry `deploy_target_version`,
`deploy_attempts`, `deploy_last_error`, `deploy_last_attempt_at`,
`deploy_failed_at`, and `deploy_next_retry_at`. These diagnostics describe the
deployment retry, independently of `STATUS` and `LOCAL SOURCE`. Host setup,
full sync, queue updates, and normal runner status probes refresh observations.

### weft queue

Manage job queues for CPU-capped execution on remote hosts.

Jobs added to a queue are scheduled in FIFO order, and the queue runner can run
multiple jobs per host. It admits a new job when the declared CPU allotments
fit under the host target and measured host load is below its safety ceiling.
It also reserves host RAM from `--cpu-mem` and the predictor's peak-RSS upper
bound, whichever is larger, and holds a job when the concurrent set would
exceed 90% of host RAM.
After a two-minute warm-up, the runner observes each job's full process tree and
adapts its CPU allotment when persistent 15-second samples show sustained over-
or under-use. This can release capacity for another queued job without treating
a short startup spike as steady demand.
GPU jobs must also obtain compatible device capacity and VRAM headroom.
The CPU gate still applies to them, with a smaller default allotment for
GPU-bound work. The runner does not measure or reserve Apple/MPS utilization.
CPU allotments and NVIDIA GPU memory reservations can be set via
`weft job describe --cpu <percent>` and `--gpu-mem <gb>`.

A job submitted with `--cpu-reserve N` normalizes N absolute cores against
the cores of the host that runs the job (rounded up to a percent), so the
reservation survives requeue, restart, and `weft job describe` edits and is
re-normalized if the job lands on a different host. An explicit
`--cpu <percent>` overrides the normalized reservation; without either, the
runner applies its per-job default.
`weft job describe` can also edit the placement floors after submission:
`--cpu-cores N` (rental core floor), `--cpu-mem N` (workload RAM in GiB, with
2 GiB of headroom unless strict), `--host-mem N` (reported host RAM capacity
in GiB, without headroom), and `--cpu-reserve N`. `0` clears each requirement.
For GPU requirements, `--gpu 'class>=NGB'` with `--gpu-mem` sets an independent
physical-capacity floor; `--gpu-class` replaces the selector and clears that
floor. `--gpu-mem-max 0` clears the memory ceiling. Memory-only edits set the
exact effective reservation and retain the physical-capacity floor.
`weft edit` and `weft retry` also accept `--host-mem`; an explicit clear
suppresses its script metadata. Capacity requirements affect placement, while
queue RAM reservations use only workload declarations and predicted peak RSS.
`weft info` and `weft job inspect --json` also expose independent physical GPU capacity and effective VRAM reservation (when declared), plus the declared and effective RAM
requirements separately.

When the allotment books cannot fit a candidate that declared neither
`--cpu <percent>` nor `--cpu-reserve` (a default estimate), the runner admits
it at the largest reservation the books afford, never below the 10% minimum,
while measured one-minute load is below the utilization target. Sampling does
not run during a job's setup phase, so a quiet setup is not counted as
idleness; a job that loads a large model after startup keeps its granted
reservation until real use is observed, and sustained use then raises it. The
host-load ceiling still caps overload.

Some commands never import the target environment: installed workers such as
`agent-execution-worker` run from their own package, and a project's `uv sync`
can fail outright when its path dependencies point outside a single-root
source snapshot. `weft run --setup none` records that environment ownership on
the job; the runner then skips detected setup on every launch surface instead
of silently standing up an environment the command does not use.

`exclusive` and `benchmark-isolation` jobs run alone. A benchmark job also
waits for consecutive idle checks covering CPU and RAM, plus NVIDIA GPU
utilization and VRAM when `nvidia-smi` is available. Apple/MPS utilization is
not part of the benchmark idle probe. An idle-blocked benchmark at the head of
the queue may let a later ordinary job run while it remains pending.

The RAM gate combines live host usage with the unmaterialized part of running
reservations, so memory used by non-Weft processes counts without double-counting
resident job memory. A host whose memory probes are unavailable remains usable;
in that case the gate fails open and the existing placement checks still apply.

The remote runner keeps working after SSH disconnects. macOS uses a per-user
LaunchAgent when the runner account has a GUI login; Linux and no-GUI macOS
hosts use the `weft-queue-default` tmux fallback. See
[Agent Deployment](../development/agent-deployment.md).

#### weft queue add

Add a job to a remote queue.

```bash
weft queue add [flags] <host> <command...>
```

**Flags:**
- `-C, --directory DIR`: Working directory (default: current directory path)
- `-d, --description TEXT`: Description of the job
- `-e, --env VAR=value`: Set environment variable (can be repeated)
- `--attr KEY=VALUE`: Record an opaque client attribute on the job (repeatable,
  at most 32). Keys match `^[a-z][a-z0-9_.-]{0,63}$`; values are 1–256 bytes of
  UTF-8 with no control characters. A duplicate key, a missing `=`, or any
  limit violation is a usage error naming the offending `--attr` argument, and
  no job is created. As with `weft run --attr`, weft stores, filters, and
  displays attributes and attaches no behaviour to any key.
- `--draft`: Save a draft queue entry locally without touching the remote queue file
- `--after, --depends-on ID`: Start job after another job succeeds
- `--after-any ID`: Start job after another job completes (success or failure)

Draft queue entries behave like sticky notes: they keep the command, env vars,
and metadata in your local database while guaranteeing they never reach the
remote queue runner. Convert them later with `weft job draft <id>` (or
the `d` key in the TUI) once you decide they should be eligible to run.
Host-bound drafts remain editable in `draft` status. For example,
`weft edit <id> --min-survival 0.4` updates the saved rental policy without
activating the job.

**Examples:**
```bash
weft queue add titan 'python train.py --epochs 100'
weft queue add -d "Training run 1" titan 'python train.py'
weft queue add -e CUDA_VISIBLE_DEVICES=0 titan 'python train.py'
weft queue add --after wj42 titan 'python eval.py'       # Run after job wj42 succeeds
weft queue add --after-any wj42 titan 'python cleanup.py' # Run after job wj42 completes (success or failure)
```

#### weft edit

Edit a queued or draft job’s metadata—description, working directory, command, environment variables, tags, or dependencies.
Draft edits are local-only; queued edits are propagated to the remote queue entry when the job is already placed on a host.
Running and starting jobs accept description changes and display-only tags (such as `processed`); execution-affecting tags, including host telemetry tags, and other edits are refused for their current state.
`weft queue edit` is an alias for this command and accepts the same flags.

```bash
weft edit [flags] <job-id>
```

**Flags:**
- `-m, --message TEXT`: Set job description
- `-C, --directory DIR`: Set working directory
- `--command CMD`: Replace the command
- `-e, --env VAR=value`: Replace environment variables (repeat flag to set multiple)
- `--clear-env`: Remove all environment variables
- `--tag TAG`: Replace the job's tags (repeat flag to set multiple)
- `--remove-tag TAG`: Remove one tag without replacing other tags (repeat flag to remove multiple)
- `--clear-tags`: Remove all job tags
- `--depends-on ID[,ID...]`: Require the listed jobs to succeed before running
- `--depends-on-any ID[,ID...]`: Wait for the listed jobs to finish (success or failure)
- `--clear-depends`: Remove all dependencies from the job
- `--input REF`: Replace input declarations (repeat flag for multiple inputs)
- `--clear-inputs`: Persist an empty input selection, suppressing project, script, and inferred inputs across refresh and retries. Producer-artifact `--needs` edges remain intact.
- `--gpu-class CLASS`: Replace the GPU selector, clearing its independent capacity floor
- `--gpu-mem GB`: Set the exact effective per-device VRAM reservation, retaining the capacity floor; `0` clears the workload reservation
- `--gpu-mem-max GB`: Set the per-device VRAM ceiling; `0` clears it
- `--provider vastai|runpod`: Change the job's rental provider preference
- `--runpod-cloud-type community|secure`: Set the job's RunPod cloud type; use `default`, `auto`, `none`, or `clear` to remove the per-job override
- `--max-hourly-rate USD`: Reject rental offers above this hourly rate; `0` clears the cap
- `--max-spend USD`: Set this logical job’s cumulative attributed rental-spend cap; `0` clears only the job cap
- `--max-time DURATION`: Set the rental instance's hard lifetime; `0`, `default`, `clear`, or `auto` clears the cap
- `--wall-time DURATION`: Set the per-attempt setup-and-command limit, excluding staging; `0` clears it and keeps later retries unlimited.
- `--min-survival FRACTION`: Set the job's Weft learned end-to-end survival floor; `0` disables the floor for this job. This is not the provider reliability score.
- `--grace-period DURATION`: Set the post-failure instance grace period; `0` disables it, while `default`, `clear`, or `auto` removes the override
- `--retry`: Requeue a terminal job and apply the requested edits in the same command; follows the retained-source retry default (see `weft retry`)
- `--refresh-source`: With `--retry` or `--status=queued`, capture the current source and refresh project/script metadata instead of retaining the submitted closure
- `--submitter-session ID`: Attach an opaque submitter session for lifecycle routing on a job recorded without one; routing-only, owner-local, and mutually exclusive with every other edit flag

A retry edit keeps the job's submitted source and project/script metadata.
Changing `--command`, `--directory`, `--input`, or `--clear-inputs` as part of
a retry therefore requires `--refresh-source`, so the recaptured closure
reflects the edited command, directory, and input selection. Resource,
environment, tag, dependency, and rental-policy edits keep their normal
meaning on a retry, and explicit values override refreshed script defaults.
`--refresh-source` is never a standalone edit: it requires `--retry` or
`--status=queued`. On an already-queued job, a successful `--refresh-source`
also drops cached placement blockers and reasons so the next placement pass
judges the recaptured source; a failed refresh persists nothing, and a queued
edit never creates a new attempt.

Input and `--needs` edits on a queued rental already claimed by an instance
are refused before mutation: that attempt's manifest has captured its input
selection. Use `weft replan JOB` to withdraw the claimed placement before
editing; normal planning builds the replacement payload from the edited job.
An edit on an unplaced queued job remains supported.

Inventory-queue edits commit locally before remote propagation. If propagation
fails, the error identifies the saved local changes and unconfirmed remote
update; the durable update intent remains pending. Cached placement diagnostics
are invalidated by the local edit even when remote propagation fails. Required
HF inputs are prepared on the host before its updated queue entry is published.

IDs can also be suffixed with `+` or `:any` to mark them as completion-based dependencies, e.g. `--depends-on 101+` or `--depends-on 101:any`.

Success-only dependencies require process exit zero and no declared worker
semantic failure. A worker `harness_failed` result blocks them even when its
process exits zero. Completion-based dependencies (`:any`, `+`, or
`--depends-on-any`) permit either outcome after the attempt completes.
Versioned artifact `--needs` edges also require a successful producer marker;
a failed worker result does not satisfy them even when its process exits zero.

**Examples:**
```bash
weft edit wj1595 --depends-on wj1599
weft edit wj1600 --depends-on wj1400 --depends-on-any wj1401
weft edit wj1700 --clear-depends
weft edit wj1750 --tag benchmark-isolation --tag exp-012
weft edit wj2428 --remove-tag benchmark-isolation
weft edit wj1800 --command "python eval.py" -C ~/project -e FOO=bar
weft edit wj1900 --max-hourly-rate 4.50 --max-spend 12 --max-time 3h
weft edit wj2100 --retry --refresh-source --command "python eval_v2.py"
```

`--tag` replaces the complete tag set. Use `--remove-tag` as the edit-form
synonym for `weft job tag rm` when removing a tag from the existing set.

Dependencies can target local-host jobs or rental/ephemeral jobs. For rental
dependencies, the queue entry is held until dependency completion/artifact sync
is visible in local state. If the host is offline, dependency updates are
deferred like other queue operations and reapplied once it reconnects.

#### weft queue start

Start the queue runner on a remote host.

```bash
weft queue start [flags] <host>
```

The queue runner:
- Uses the installed macOS LaunchAgent, or the tmux fallback (`weft-queue-default`)
- Processes queued jobs in FIFO order with a CPU cap
- Continues running even when you disconnect
- Sends Slack notifications (if configured)
- Enforces a setup-phase timeout (default: `20m`) before the main command starts

**Examples:**
```bash
weft queue start titan
```

Setup timeout can be overridden per host in the inventory file:

```yaml
# ~/.config/weft/hosts/titan.yaml
name: titan
setup_timeout: 90m
```

#### weft queue stop

Stop the queue runner after all running jobs complete.

```bash
weft queue stop [flags] <host>
```

**Examples:**
```bash
weft queue stop titan
```

#### weft queue list

Show jobs waiting in the queue and all jobs currently running.

```bash
weft queue list [flags] <host>
```

**Examples:**
```bash
weft queue list titan
```

#### weft queue status

Show the status of the queue runner.

```bash
weft queue status [flags] <host>
```

**Examples:**
```bash
weft queue status titan
```

#### weft queue update

Deploy the current agent binary and start or restart the queue runner when
needed. Pending and running job state is preserved across the runner re-exec.
Failed build, deploy, verification, start, or restart attempts are recorded in
host-agent state with bounded retry backoff; manual queue update attempts
immediately unless another deploy for that host already holds the deployment lock.

```bash
weft queue update titan
```

#### Queue Workflow Example

```bash
# Start the queue runner (does nothing if already running)
weft queue start titan

# Add jobs to the queue - laptop can disconnect after these commands
weft queue add titan "python train.py --epochs 100"
weft queue add titan "python train.py --epochs 200"
weft queue add titan "python evaluate.py"

# Check queue status (when back online)
weft queue status titan

# View what's in the queue
weft queue list titan

# Stop the queue after current job
weft queue stop titan
```

#### Job Dependencies

You can create job chains where one job runs after another completes:

```bash
# Start the queue runner
weft queue start titan

# Job wj42: Training
weft queue add -d "Training" titan "python train.py"

# Job wj43: Evaluate after training succeeds (waits for job wj42)
weft queue add --after wj42 -d "Evaluation" titan "python eval.py"

# Job wj44: Generate report after evaluation (waits for job wj43)
weft queue add --after wj43 -d "Report" titan "python report.py"

# Job wj45: Cleanup runs regardless of whether job wj42 succeeded or failed
weft queue add --after-any wj42 -d "Cleanup" titan "python cleanup.py"

# Disconnect laptop - jobs run in sequence on the remote host
```

**Dependency flags:**
- `--after ID`: Waits for the job to succeed (exit code 0). Skips if parent fails.
- `--after-any ID`: Waits for the job to complete (any exit code). Always runs.

Inventory-host queue dependencies are evaluated on the remote host and require
the same host for inventory predecessors. Rental or unplaced predecessors use
recorded job dependencies and placement gating, without a universal same-host
requirement. Both flags are available through `queue add` and `run`.

### weft budget

Show your Vast.ai account credit balance.

```bash
weft budget [flags]
```

**Flags:**
- `--open`: Open the Vast.ai billing page in your browser

**Examples:**
```bash
# Check remaining credit
weft budget

# Check balance and open billing page
weft budget --open
```

### weft daemon errors

Count repeated warnings and errors in daemon output by stable site and observed
subject. The command reads a log file without opening SQLite, starting the
daemon, contacting hosts, or changing scheduling policy.

```bash
weft daemon errors --json
weft daemon errors --file /path/to/daemon.stderr.log --lines 200000
```

The default source is `~/.cache/weft/daemon.stderr.log`. `--lines` selects the
most recent physical lines, including informational lines, and defaults to
200000. Accepted windows range from 1 to 1000000 lines. Each record has a 1 MiB
scan limit; memory is bounded independently of the whole log's size.

JSON uses kind `weft.daemon.error-census`, version `1`. `requested_lines`,
`window_lines`, and `scanned_lines` distinguish the requested window from its
actual coverage. `window_start_offset` and `window_end_offset` identify the
physical byte range within the source's initial size. CRLF and a missing final
newline preserve those boundaries. Appended bytes are excluded.

The result includes source size, modification time, age, as-of time, and
`complete`. Unavailable metadata is `null`; a future modification time has an
unknown age rather than zero. Group `first_time` and `last_time` are bounds
over observed zone-qualified timestamps. Zone-less text timestamps and missing
timestamps remain unknown.

Counts identify known warning sites and privacy-safe structured subjects.
Other warnings and errors contribute to `unclassified_warning_error_lines`.
Arbitrary prose does not establish a host, job, or instance identity. The
`sync.host_telemetry.failed` site records a failed telemetry sync, not confirmed
absence of a telemetry file. Raw messages, error text, and command arguments
are excluded.

Malformed records, oversized lines, source modification or replacement, and
incomplete reads produce `complete=false` with a diagnostic and nonzero exit.
Operational read failures preserve the partial JSON result before returning
the error. Ordinary informational lines are not malformed input.

## Running on an edge

A host configured with `role = "edge"` under `[edge]` holds no job or bug
database. Bug reports and notes are submitted to the hub and applied through
the hub's configured bug tracker. Every command on an edge resolves to exactly
one outcome: it runs as documented above with the hub as its source, or it
reports that it is disabled on an edge, or it reports that the hub cannot
currently be reached from the edge.

Commands not listed below either work locally (`help`, `completion`,
`aliases`, `version`, `plan show`, `plan validate`, `sync inspect`,
`bug tracker`, `build-agents`, and everything under `weft edge`) or are
routed through the hub.

The hub view serves these mirror commands:

- `weft list`, `weft list jobs`, and `weft job list`
- `weft status JOB` and `weft job status JOB`
- `weft info JOB`, `weft show JOB`, and `weft job info JOB`
- `weft log JOB` and `weft job log JOB`
- `weft host list` and `weft list hosts`
- `weft autopilot status`
- `weft incidents`

Other mirror-classified commands remain blocked until their view sections are
implemented. `weft run` and `weft job run` submit signed job requests through
the inbound store. They capture the current working tree, so uncommitted files
are part of the submitted source closure just as they are for a hub-local run.
When no host is named, the hub records the job as unplaced and the ordinary
placement engine chooses among the edge policy's allowed targets under the
job's GPU, input, and other constraints. The acknowledgement reports
`placement_pending` until a host is selected.

The job-control payload serves these commands and their `weft job ...`
spellings:

- `cancel` and `kill`
- `pause`, `resume`, and `unpause`
- `restart`
- `mark-processed` and `mark-unprocessed`
- `edit` (including `queue edit`)

Each control submission names one job. An accepted acknowledgement prints what
the hub performed, such as `Job wj42: cancel completed`. A refused request
prints the check and its detail. By default, a plan may control only jobs whose
hub provenance names the same signing key. The hub can widen this with
`[edge] allow_foreign_job_control = true`. A restart or edit that names no spend
ceiling preserves an existing cap below the plan grant and clamps an absent or
higher cap to the grant. An explicit edge `edit --max-spend` installs its
admitted value; `edit --max-spend 0` means the full plan grant, not an unlimited
cleared ceiling. Any required reduction is stored before the job becomes
dispatchable. Every edit that can start work is checked with that resulting
ceiling. A control refused for the job's current state completes with an
`action_failed` result. Process-global flags such as `--verbose`, `--allow-stale`,
and the selected edge view transport are not included in the signed job-control
flags.

`weft bug report` and `weft bug note` submit fact records to the hub's separate
bug database. Their accepted results match the hub form, such as `Reported
wb12: source sync invariant` or `Added note to wb12`. The path does not require
a terminal, so runtime invariant reporting can use it unattended.
State-based operation failures, such as reporting a fingerprint whose bug is
closed, return `action_failed` and drain the pointer. A storage or database
failure leaves the result unknown and the pointer pending.

Submit-classified commands outside these lists remain blocked until their
payload kind and hub handler are implemented.

An admitted job submission prints the hub-assigned job id, for example
`wj123`. Control and bug submissions print the hub's action detail. If the
acknowledgement does not arrive within the configured admission wait, the
command prints the submission nonce instead. The submission still stands: a
missing acknowledgement is unknown, never failure. Use `weft edge wait NONCE`
to wait again. Any command argument documented as a job id also accepts a job
submission nonce; on the edge it resolves through the acknowledgement, and on
the hub it resolves through the admitted job row.

The edge waits for `[edge.expect.job].typical_minutes`, sixty
seconds by default; `[edge] admission_wait_seconds` overrides that bound. The
hub polls every fifteen seconds by default; `[edge] poll_interval_seconds`
sets another positive interval.

Each mirrored text result ends with its source and publication age:

```text
source: hub studio-hub via R2, published 12s ago
```

JSON results carry the same fields under `source`. Mirrored `status --json`
and `info --json` job objects also keep the hub-produced `issuer` object
unchanged, including the hub's `observed_at`. `source` describes the mirror
transport, and `issuer` describes the hub ledger that the view was read from.
The edge never creates an issuer from its own host or read time. A view from
an older hub has no `issuer`, and the edge drops a malformed one with a stderr
warning; in both cases the issuer is unknown. An accepted job-submission
acknowledgement also carries the hub's `issuer` for the admitted job id. A
legacy acknowledgement does not, so its scope is unknown. A stale section is blocked
by default. Pass the global `--allow-stale` flag for diagnosis when rendering
the last published value is preferable; Weft prints a warning with the age and
configured freshness bound. Automation should not use this flag.

### Disabled on an edge

These commands exercise hub authority and are refused by role. The refusal
is the first line of stderr, exit code 20:

```text
disabled on an edge: <reason>
```

| Command | Reason |
| --- | --- |
| `weft autopilot run` / `pause` / `resume` / `budget reset` | placement and instance lifecycle are decided on the hub |
| `weft budget` | placement and instance lifecycle are decided on the hub |
| `weft campaign launch` / `terminate` / `safety resume` | placement and instance lifecycle are decided on the hub |
| `weft cordon` / `uncordon` (also `instance cordon` / `uncordon`) | placement and instance lifecycle are decided on the hub |
| `weft instance launch` / `terminate` / `extend` / `release` / `new` / `submit` / `ssh` / `audit` / `disk-report` / `mark-credit-exhausted` / `mark-weft-bug` | placement and instance lifecycle are decided on the hub |
| `weft job move` / `place` / `unplace` / `authorize-price` / `authorize-retry-time` | placement and instance lifecycle are decided on the hub |
| `weft launch` / `start` `campaign` or `instance` | placement and instance lifecycle are decided on the hub |
| `weft move` (and `move jobs`) | placement and instance lifecycle are decided on the hub |
| `weft new instance` | placement and instance lifecycle are decided on the hub |
| `weft place` (and `job place`) | placement and instance lifecycle are decided on the hub |
| `weft provider constraints` / `diagnose-startup` / `disable` / `enable` / `list` / `offers` / `reset` | placement and instance lifecycle are decided on the hub |
| `weft queue add` / `front` / `remove` / `start` / `status` / `stop` / `update` | host inventory is administered on the hub |
| `weft rebalance` / `replan` | placement and instance lifecycle are decided on the hub |
| `weft runpod backfill-metadata` / `doctor` / `setup` / `template print-bootstrap`, `weft sky import` / `submit` / `sync` | placement and instance lifecycle are decided on the hub |
| `weft terminate` (and `terminate campaign` / `instance`) | placement and instance lifecycle are decided on the hub |
| `weft host discover` / `setup` / `doctor` / `capability observe` / `jobs` / `load` / `data` | host inventory is administered on the hub |
| `weft daemon install` / `logs` / `restart` / `run` / `start` / `status` / `stop` / `uninstall` | the daemon runs on the hub |
| `weft channel install` / `serve`, `weft slack test` | the daemon runs on the hub |
| `weft db archive-telemetry` / `gc` / `snapshot` | local state administration has no meaning on an edge |
| `weft cleanup` (and `job cleanup`), `weft job repair cloud-completions` / `duplicate-attempts` / `sync-state`, `weft retrain`, `weft estimation train`, `weft sync` | local state administration has no meaning on an edge |
| `weft artifact add` / `sync` / `prune`, `weft data fetch` / `evict` | local state administration has no meaning on an edge |
| `weft secret doctor` / `hf-access` / `list` / `migrate` / `remove` / `set` | local secrets never reach a job the hub runs |
| `weft r2 cat` / `content-info` / `ls` / `put-content` / `status` | an edge's credentials have no access to the results store |
| `weft dashboard`, `weft tui`, `weft web`, `weft narrate`, `weft watch` (and `watch jobs` / `campaign` / `instance` / `project` / `system`, `job watch`, `campaign watch`, `instance watch`, `project watch`, `system watch`, `cloud watch`) | interactive displays read the local ledger directly, which only the hub holds |

Commands without an edge-mode classification fail closed with outcome
`blocked` and exit code 21, not the disabled-command refusal above. These
include `weft daemon health`, `weft daemon errors`, and `weft r2 rm`.

### Hub not reachable

Mirror (read) and submit commands on an edge need the hub's published view
or the submission channel. When neither is available the command is blocked,
exit code 21, with the first line of stderr:

```text
hub not reachable from this edge: <cause>
```

The cause is always about what the hub last published or what this binary can
do. An edge never connects to the hub, so a blocked point never means a failed
connection.

### JSON form

When the invoked command declares `--json` and it is passed, the blocked
point is emitted on stdout instead:

```json
{"edge": {"outcome": "disabled", "reason": "…"}}
{"edge": {"outcome": "blocked", "cause": "…"}}
```

A plan can branch on the exit code; a skill can grep the first line. An edge
never prints an empty listing where the truth is that it could not look.
