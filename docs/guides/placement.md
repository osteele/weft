# Placement

Weft placement decides where a job should run when you omit the host:

```bash
weft run --gpu a100 --input hf:meta-llama/Meta-Llama-3-8B 'python train.py'
```

The placement engine uses hard constraints first, then ranks eligible
destinations by estimated completion time, data locality, queue state, and the
active autopilot strategy.

## Scheduled host cordons

An inventory host may declare recurring local-time maintenance windows in its YAML definition. During a window the host is cordoned and is excluded from new placement; running jobs are not interrupted. `weft host list` reports the configured schedule, current cordon (including whether it is schedule-owned), and the next transition in its table and JSON output. The daemon evaluates schedules on autopilot passes. Schedule occurrence and whether the host was previously uncordoned are stored in SQLite, so a restart does not duplicate entry or lose the conditional restore. At window end Weft restores only a cordon it applied itself; operator cordons survive. An operator uncordon during a window ends that occurrence and it is not re-applied until the next scheduled occurrence. Overnight intervals use the listed weekday as the start day; an end time at or before the start time is on the following day.

Cordon state is checked before placement and overload paths collect live host metrics. A cordoned host is neither a placement destination nor an overload-drain source; if its cordon state cannot be read, it is skipped for that probe pass. Explicit `--host` submissions are accepted but remain queued until the host is uncordoned; unreadable cordon state also holds their dispatch. Synchronization of jobs already running on a cordoned host continues.

```yaml
cordon_schedule:
  timezone: Asia/Shanghai # optional; defaults to the control plane local zone
  windows:
    - {days: [wed], start: "09:00", end: "16:00"}
    - {days: [thu], start: "07:00", end: "14:00"}
```

## Cordon enforcement on the host runner

A cordon is also a drain on the host's own queue runner. Every cordon or uncordon of an inventory host (manual, scheduled, or automatic) records a versioned admission policy whose generation advances only when the policy flips; cordoning a host that is already cordoned keeps its generation. The database cordon is the source of truth: it takes effect for placement at once and is never undone because the runner could not be reached. The policy is delivered over the host's configured queue transport (SSH or R2) and nothing else. While the runner holds a cordon, work already queued on the host does not begin input preparation or start, with the pending reason `host admission gate: inventory host is cordoned`; running jobs and transfers already in progress continue, and nothing is stopped, restarted, moved, or killed. Uncordon lifts only this gate and does not clear an operator queue stop. A database cordon alone is a placement decision, not evidence that the host stopped admitting work.

Weft reports one of these enforcement states for a host's current policy:

- `acknowledged`: the runner's fresh published state shows exactly this generation and policy.
- `published`: the policy was sent to the runner but it has not yet been seen applied. A send is never treated as enforcement.
- `pending`: the policy has not been sent yet.
- `unknown`: the runner could not be reached, or its state was missing, stale, or malformed. An earlier acknowledgment followed by an unreadable runner is also unknown. Unknown is never treated as enforcement or as the absence of a runner.
- `not enforced`: the runner predates queue protocol 7 and cannot hold a cordon; nothing is sent to it. Update it with `weft queue update <host>`.

An unacknowledged policy is sent again at most every five minutes, or at once when a runner that had acknowledged the cordon is seen without it.

### Cordoning from the command line

`weft instance cordon <host>` and `weft instance uncordon <host>` commit the change and then make one delivery attempt to the host's runner, bounded by the fast CLI timeout for each remote call. The command prints the result after the usual confirmation:

```text
Host studio cordoned (disk replacement). Autopilot will not route new jobs to it.
Runner enforcement: published (cordon generation 4 was sent to the runner on studio; not yet acknowledged, host sync checks again).
```

Running the same command again once the runner has applied the cordon prints `Runner enforcement: acknowledged (the runner on studio reports cordon generation 4).` If the runner cannot be reached or its state is stale or malformed, the command still succeeds and prints `Runner enforcement: unknown (<cause>); will retry at next sync.`; a runner that predates protocol 7 prints `Runner enforcement: not enforced (...)`. `weft sync <host>` also delivers immediately.

### Enforcement state in `weft host list`

The CORDON column of `weft host list` annotates the placement cordon with the enforcement state, for example `cordoned [remote drain acknowledged g4]` or `cordoned [remote drain g4 published, awaiting runner acknowledgment]`.

`weft host list --json` carries the same state for scripts in each inventory host row's `cordon_enforcement` object. The `cordon_status` field still reports only placement eligibility (`cordoned`, `cordoned (scheduled)`, or `uncordoned`).

```json
"cordon_enforcement": {
  "state": "unknown",
  "cordoned": true,
  "generation": 4,
  "checked_at": 1795000000,
  "published_at": 1794999700,
  "acknowledged_at": 1794999760,
  "reason": "latest runner read failed after the acknowledgment: observe admission receiver studio: queue update receiver on studio has no fresh observation"
}
```

- `state` is `acknowledged`, `published`, `pending`, `unknown`, or `not_enforced`.
- `cordoned` and `generation` name the policy the runner must enforce (`generation` is 0 when no policy is recorded for a cordoned host, which is reported as `unknown`).
- `observed_generation` is the generation the latest runner read showed; it is present only when that read was fresh and well formed.
- `checked_at` is when the runner was last read, whatever the outcome. `published_at` and `acknowledged_at` are present only for the current generation. All timestamps are Unix seconds. An acknowledgment is evidence from `checked_at`, not a live guarantee; compare it with the current time before relying on it.
- `reason` explains `unknown`, `not_enforced`, and `pending`.

The field is absent for rentals and for an uncordoned host that was never cordoned, where there is nothing to enforce. Like other host-list fields it is part of envelope version 1.

### Why a host is held, and its blackout windows

Each host row of `weft host list --json` also says why the host is cordoned and what its blackout schedule is, so a consumer can tell a hold that has an end from one that does not. The command reads the local database and sends nothing to the host.

```json
"cordon_status": "cordoned (scheduled)",
"cordon_reason": "scheduled blackout (Wednesday 09:00-16:00 Asia/Shanghai)",
"cordoned_at": "2026-12-02T01:00:03Z",
"cordon_source": "schedule",
"cordon_until": "2026-12-02T08:00:00Z",
"blackout_windows": [
  {"days": ["wed"], "start": "09:00", "end": "16:00", "timezone": "Asia/Shanghai"},
  {"days": ["thu"], "start": "07:00", "end": "14:00", "timezone": "Asia/Shanghai"}
],
"blackout_active": true
```

- `cordon_reason`, `cordoned_at`, `cordon_source` and `cordon_until` are `null` when the host is not cordoned. Times are RFC 3339 in UTC.
- `cordon_source` is `manual` (an operator, with any reason or none), `schedule` (a blackout window the evaluator applied), `connectivity` or `source_sync_wedge` (the automatic cordons below).
- `cordon_until` is the end of the current window for a `schedule` cordon. For every other cordon it is `null`, which means open-ended: no time is set for it to end. An operator can lift any cordon, and an automatic cordon is lifted by the detector that applied it once its condition clears (for `connectivity`, after the host has been observed continuously for 15 minutes).
- `blackout_windows` lists the schedule as rules (weekdays `mon`..`sun`, local `start` and `end`, and the timezone; an `end` at or before `start` runs into the next day). It is `[]` for a host with no schedule.
- `blackout_active` is whether now falls inside one of those windows, computed from the rules and the clock. It can be `true` while `cordon_status` is still `uncordoned`, in the moments before the daemon applies the window.

These fields are `null`, `[]` and `false` for rentals. They are additive in envelope version 1, alongside `cordon_schedule`, `cordon_schedule_owned` and `next_cordon_transition`, which keep their meaning.

### Idle cordoned hosts

A sync pass that is not given hosts visits hosts with active work, hosts with settling publications, and cordoned hosts whose cordon has not been acknowledged at its current generation. A cordoned host with nothing on it therefore still receives its cordon on the next daemon pass, `weft sync`, or `weft status --sync`. After any attempt at the current generation (a send, or a runner read of any outcome) the idle host is visited again only after five minutes, so an unreachable host, a host without a queue runner, or a runner that predates protocol 7 settles into `unknown` or `not enforced` at the cost of one check per five minutes. A host whose runner had the cordon and was seen without it is visited as soon as a resend is due. Acknowledged hosts and uncordoned hosts are not added to the pass.

## Automatic cordons

Two conditions cordon an inventory host without an operator. Both are reported in `weft host list` like any cordon, both leave a reason beginning with a fixed prefix, and neither ever lifts a cordon it did not apply: an operator cordon, a scheduled cordon, or an operator `weft instance cordon <host>` issued while an automatic cordon is active (which replaces its reason) is left alone.

**Source sync wedged** (`source sync wedged (auto)`). Three consecutive source-sync timeouts on a host cordon it and return its queued jobs to the unplaced pool, so a stuck filesystem mount cannot hold work. The cordon lifts on a clean sync or after a 15-minute retest. It is suppressed when more than one host is timing out at once, which points at this machine's network, not at either host.

**Host unreachable** (`host unreachable (auto)`). A host with active work whose runner state has gone unobserved for 30 minutes is cordoned, and its queued jobs that have no pool authority return to the unplaced pool. The pass is conservative:

- It judges only hosts that have work queued on them. An idle host's runner state is not refreshed, so its age says nothing about the host. A host that has only just received work is measured from when that work was queued on it, not from its old observation.
- It does nothing while no host has a current observation. That means this machine, not the host, is probably offline.
- A host never observed is unknown, not lost, and is not cordoned.

A host under this cordon is still synced, which is how its recovery is seen. The cordon lifts after the host has been observed continuously for 15 minutes. A dropout of any length restarts that clock, so a host that flaps stays cordoned. An observation up to five minutes ahead of this machine's clock counts as current.

### Duplicate-run risk

Both cordons return a host's queued jobs to the unplaced pool. When Weft cannot observe the host's runner, a job it lists as queued may already have been dispatched there, and even started, so re-placing it can run the job twice. The global `[autopilot] duplicate_run_risk` setting in `~/.config/weft/config.toml` chooses which risk Weft takes:

```toml
[autopilot]
duplicate_run_risk = "accept"   # or "avoid"
```

- `accept` (the default) prefers running over waiting. Every queued job on the cordoned host is returned to the pool, at the risk that one already dispatched runs twice. A deferred "remove from queue" cancel is left for the host, so a copy that has not started is dropped when the host returns; a copy that has started is not stopped.
- `avoid` prefers waiting over a duplicate. Only a job with no successful dispatch recorded since its current attempt was created is returned to the pool. Any other job stays on the host, with a placement reason that names the policy that kept it and whether that was the job's own setting or the global one. A job whose dispatch history cannot be read also stays.

Choose `avoid` when running a job twice costs money or corrupts a result, and `accept` when waiting on a host that may be gone costs more. A missing or unreadable configuration, or any other value, behaves as `avoid`. A pool-bound job is never returned to the pool by either cordon, whatever the setting.

A job can set its own policy, which overrides the global setting for that job only:

```bash
weft run --duplicate-run-risk avoid 'python bill_the_customer.py'
```

```python
# /// script
# [tool.weft]
# duplicate-run-risk = "accept"
# ///
```

The flag wins over the script key. Without either, `weft run --from` copies the source job's policy. Any value other than `accept` or `avoid` is refused at submission. A job without its own policy follows the global setting. The job's policy is kept across retry, restart, requeue, and re-placement, and `weft info <job>` shows it (for example `Duplicate-run risk: avoid (set on this job; overrides [autopilot] duplicate_run_risk)`). A stored policy that cannot be read as `accept` or `avoid` behaves as `avoid`. A held job's placement reason ends in either `duplicate_run_risk is avoid (global [autopilot] setting; ...)` or `its own duplicate-run-risk is avoid (job setting, ...)`.

## Pool-bound jobs

A job submitted with `weft run --host-placement-intent <file>` (or attached to a queued job with `weft edit --host-placement-intent <file>`) carries immutable **host-pool authority**: a versioned intent, produced by the placement producer that qualified it, naming the hosts the job may run on. The job has no host pin; it starts on the host the producer qualified, and admission requires that host to be in the pool. Because the pool is part of the job, Weft never widens it:

- `weft job move <job> <host>` accepts only a host in the pool. A move to a rental, an existing instance or `new`, is refused on every manual path, including the watch TUI and the bulk new-instance launch.
- `weft job unplace`, `weft replan`, `weft job move <job> auto`, the autopilot's stuck-dispatch replan and the automatic cordons above all refuse or skip a pool-bound job. A pool-bound job on a host that cannot dispatch stays queued, and its placement reason names the cause. To release one to ordinary placement, cancel and resubmit it.
- A pool-bound job is moved off a cordoned host only by the automatic relocation below.

## Automatic relocation off a cordoned host

When a host's cordon is **acknowledged** by its runner at the current generation, the autopilot relocates the pool-bound jobs queued on it. Relocation never stops running work: a job that has started stays where it is. For each queued job, in the order of its pool:

1. The placement gate qualifies the destination: the job's original resource, source, capability and budget constraints, the destination's cordon and observation state, and a current qualification from the placement producer and the host's consumer. An unknown answer is a wait, not a refusal.
2. If the source runner never received the job (a cordon held its dispatch), the job is re-placed directly, the same way a manual `weft job move <job> <host>` does. Weft requires both that no successful dispatch is recorded since the job's current attempt was created and that the source's fresh runner state omits the job.
3. Otherwise the move is destination-first. The destination holds the job in a queue entry that cannot start. The source runner then retires its own queued entry, and only if the exact run is still queued and unstarted under the cordon generation the move was bound to. The destination is released only after that retirement is observed. If the source starts the job first, the source wins and the destination entry is canceled.

At most two jobs are attempted per autopilot pass. A job whose relocation is refused is not tried again for 30 minutes. Both hosts need a queue runner at protocol 7 or newer (`weft host agent-status`). Without a placement producer that supports qualification, no destination is admitted and the job waits on its cordoned host; it is not moved unqualified.

## Moving queued work off a host that cannot be observed

A move that goes through a move intent (the watch TUI move to a host, an instance or a new instance, and `weft job move <job> new`) first reads the source host's runner state. If that state is unreadable, stale, or from a runner older than protocol 6, the move is refused before any destination is admitted. Unknown state is never read as the work being gone from the source. `weft job move <job> wi<N>` and `weft job move <job> <host>` do not use a move intent and do not read the source this way. To get queued work off an unobservable host:

- `weft job move <job> auto` returns an ordinary job to the unplaced pool.
- `weft job move <job> <host>` places it on another inventory host. A pool-bound job can use only this form, with a host in its pool.

## When Placement Engages

Automatic placement engages when a job has no explicit host. These forms use
placement:

```bash
weft run 'python train.py'
weft run --gpu ampere+ 'python train.py'
weft run --tag rental --gpu a100 'python train.py'
```

Hostless `weft run` records the job locally first. If recent host-state
observations are available, it can select an on-prem host from the database
without probing SSH; otherwise it reports that placement is pending. The
daemon/autopilot performs live host probes, reuses existing rental instances,
or launches new instances after submission.

These forms bypass placement and target the named host directly:

```bash
weft run cool30 'python train.py'
weft run --host cool30 'python train.py'
```

When placement is active, Weft considers destinations in this order:

1. Inventory hosts, using current GPU utilization, queue depth, memory, and
   data locality.
2. Existing cloud instances, with grace-period instances preferred because
   they can be reused before more rental time is purchased.
3. New cloud instances, scored by the active strategy profile and provider
   offers.

The autopilot allows up to one minute for parallel inventory readiness and
status probes, bounded by the remaining placement-pass deadline. A slow cold
SSH connection can still supply eligibility evidence within that window;
missing or failed observations leave the host ineligible for that pass.

Strict `--after` descendants remain unassigned while their producer runs, but
their compatibility, declared-input locality, incremental disk, and remaining
rental lifetime can inform planning. A compatible producer rental may enter a
bounded `handoff` phase after success; the ordinary planner then chooses reuse
versus new parallel capacity. This deferred demand never creates an attempt or
guarantees co-location.

Status and diagnosis re-evaluate `--after` and `--after-any` against the
producer's current recorded outcome. A satisfied ordering edge leaves any old
dependency wait as recorded evidence, not a current blocker. Strict `--after`
requires a completed command with exit zero; `--needs` separately requires the
referenced artifact's verified R2 publication.

If no inventory host fits, a rental-eligible job can remain queued as
unplaced until the autopilot or a manual launch assigns it to an instance.

Run `weft diagnose job JOB_ID` for a live explanation of an unplaced job. In
addition to the recorded blocker, it repeats the exact offer search and tests
active constraints one at a time. The counterfactual section can distinguish
cheap offers with poor predicted survival from reliable offers that exceed the
hourly-rate cap, and can expose excess provider, machine, CPU, RAM, disk, or
compatibility pinning. Every probe keeps the requested GPU class fixed: an L4
diagnosis does not cite an H100. The GPU capacity selector and the effective workload reservation are probed
independently, so relaxing one does not silently remove the other. The probes
are read-only and do not change the job. In the TUI, select a job and press `z` to run the same diagnosis.

Queued placement states are not, by themselves, evidence of a stall. Rental
placement and new-instance startup commonly take 5-40 minutes and may retry
several provider offers or launches as the market changes. Use job-level
monitoring (`weft status <job> --wait`, `weft info <job>`, `weft log <job>`)
unless Weft reports a concrete blocker or terminal failure; avoid killing or
manually relaunching jobs just because placement is still retrying.

## Execution Platform

Use `--platform OS/arch` when dependencies or numerical results require a
specific operating system and CPU architecture, including CPU-only jobs:

```bash
weft run --platform linux/amd64 'uv run analysis.py'
weft run --platform darwin/arm64 'uv run analysis.py'
```

The supported values are `linux/amd64`, `linux/arm64`, `darwin/amd64`, and
`darwin/arm64`. `x86_64` and `aarch64` normalize to `amd64` and `arm64`.
Scripts can declare the same requirement with `[tool.weft] platform = "linux/amd64"`.
An explicit CLI value takes precedence.

Inventory eligibility uses the host's declared OS and architecture. A missing
or incompatible platform excludes that host, even with an explicit `--host`.
Vast.ai and RunPod rentals use Weft's `linux/amd64` agent execution contract;
other required platforms exclude both fresh and reusable rentals. Without a
platform requirement, existing placement behavior applies.

The requirement is saved with the job and retained by retries and `--from`.
Use `weft edit JOB --platform ...` or `weft restart JOB --platform ...` to
change it; an empty value clears it. An edit cannot assign an incompatible
requirement to a queued job on a pinned host or rental. Platform constraints
do not apply to SkyPilot's externally managed resource selection.

## Queued Dispatch Evidence

For an inventory job, diagnosis reports the latest dispatch activity for the
current queue request, including its timestamp. Ten minutes without a recorded
dispatch event prompts inspection of the daemon and queue runner rather than a
claim that the host is busy. Missing history or a failed lookup does not prove
that a runner is idle, busy, or dead.

`weft daemon logs` replays historical files; undated entries have unknown age.
New daemon sync warnings carry timestamps. An old staging warning is not
evidence that a terminal job is still being dispatched.

## Steering Placement

Use `--gpu`, `--gpu-class`, and `--gpu-mem` to describe required hardware.
RunPod catalog searches also apply a declared minimum CUDA version when one is
required, matching the create-time host constraint. A confirmed pre-create
sell-out excludes that exact offer from replans in the current launch pass; an
unknown or timed-out create is not treated as proof that the offer is sold out:

```bash
weft run --gpu nvidia 'python train.py'
weft run --gpu 'nvidia>=24GB' 'python train.py'
weft run --gpu 'nvidia>=24GB' --gpu-mem 8 'python train.py' # example only: choose your own workload budget
weft run --gpu ampere+ 'python train.py'
weft run --gpu-class a100 --gpu-mem 60 'python train.py'
weft run --gpu h100 --gpus 4 --gpu-mem 80 'python train.py'
weft run --gpu h100-pcie 'python train.py'
weft run --gpu h100-hbm3 'python train.py'
```

GPU class matching supports exact models (`a100`, `rtx3090`, `gh200`),
generations (`ampere`, `hopper`), minimum generations (`ampere+`), and
families (`nvidia`, `apple`). Bare RTX model numbers such as `3090` are
normalized to `rtx3090`. Use `gh200` when the job needs a Grace Hopper
superchip specifically; `hopper` remains a broad generation constraint that
can also match H100 and H200.

Some data-center GPU families expose distinct package or memory variants.
For H100, `--gpu h100` remains broad and can match PCIe, SXM/HBM3, or NVL
offers. Use `--gpu h100-pcie`, `--gpu h100-sxm`, `--gpu h100-hbm3`, or
`--gpu h100-nvl` to pin the variant. `h100-hbm3` is an alias for the
SXM/HBM3 class and excludes H100 PCIe offers.

When inventory placement or runner preflight checks the observed device name,
an exact variant must be confirmed by that name or its catalogued part. A
name that omits the variant is not enough to satisfy a pinned selector; a
differing variant is rejected, including one inferred from the catalogued
part. Bare model selectors remain broad. Names such as `NVIDIA RTX 5880 Ada
Generation` still match the catalogued `rtx5880` part.

### Variant and memory are separate axes

A GPU class constrains the **variant** by filtering the provider's `gpu_name`
values, so `--gpu a100-sxm4` excludes A100 PCIe offers. It does **not**
constrain memory, and a trailing memory token in the class name binds nothing:

```bash
weft run --gpu a100-sxm4-80gb 'python bench.py'   # SXM4, ANY memory (40 or 80GB)
weft run --gpu 'a100-sxm4>=80GB' 'python bench.py' # SXM4 AND at least 80GB
```

The suffix is stripped before matching because provider `gpu_name` values carry
no memory component. Vast.ai calls both the 40GB and the 80GB part `A100 SXM4`,
so there is nothing for `-80gb` to match against. Memory can only be
expressed as a `>=NGB` predicate, which becomes a `gpu_ram>=` filter.

This matters when the GPU variant is itself an experimental variable: an
unbound memory axis means a bandwidth or capacity sweep can silently receive
the wrong part. `--gpu a100-sxm4-80gb` has been served by an A100 SXM4 40GB
(2039 GB/s requested, 1555 GB/s delivered). Prefer `--gpu "family-variant>=NNGB"`
whenever the hardware is the independent variable.

`weft info` reports the hardware a rental actually provided on a `Delivered:`
line, and warns when a class carried a memory suffix the delivered card does
not satisfy.

The final launch admission checks each job's GPU memory floor again against the
selected offer, including offers selected by ranking or a create-retry
replacement path. A later launch step cannot relax a hard per-GPU memory
requirement.

Note that `--gpu 'a100>=80GB'` binds memory but *not* the variant, so it can
return either A100 SXM4 80GB (2039 GB/s) or A100 PCIe 80GB (1935 GB/s). Name
the variant too when the distinction matters.

### Memory floors and headroom

The `>=NGB` form on `--gpu` is a hardware capacity floor. Alone it retains
its historical conservative live-memory gate: `--gpu 'a100>=80GB'` selects
80GB A100 offers and requires the effective 80GB reservation to be free.
It does not add the `+2GB` workload headroom used by separate `--gpu-mem`
reservations. When paired with `--gpu-mem`, the two declarations are
independent: `--gpu 'nvidia>=24GB' --gpu-mem 8` selects cards with at least
24 GiB **total** VRAM, but reserves only the effective workload request
(10 GiB with default +2 GiB headroom, 8 GiB if strict). This is a synthetic
example, not a recommended memory budget. Used VRAM still counts against
free-memory admission; neither the capacity floor nor reported total replaces
the live free-memory check. Unknown GPU capacity is not positive evidence.
The capacity floor does not reserve another 24 GiB for competing jobs.
Both are stored with the job. `weft edit JOB --gpu-mem N` sets an exact
effective workload reservation without dropping the capacity selector;
`--gpu-class` replaces the selector and clears that capacity floor.
Retry and restart replay explicit CLI
memory intent over current script metadata; an explicit zero suppresses the
script's workload reservation without restoring it on retry. `--from` carries
both declarations independently.

The separate `--gpu-class` + `--gpu-mem` form **also skips the +2GB headroom
when `--gpu-mem` matches the model's actual hardware ceiling**. So
`--gpu-class a100 --gpu-mem 80` and `--gpu 'a100>=80GB'` produce the same
search (`gpu_ram>=80`) and match the same A100 80GB offers. Hardware
ceilings are recognized per model, including A100 40GB/80GB, H100 80GB, H200 141GB,
RTX 4090 24GB, RTX 3090 24GB, etc. (see `internal/vastai/hardware_memory.go`
for the full table). For non-ceiling values like `--gpu-mem 60`, the +2GB
headroom is still applied (effective floor 62GB), as before.

Rental execution checks this effective floor against observed MiB, with a
512 MiB driver/display allowance, rather than rounding usable memory down to
whole GB. Historical reservations that included headroom above a known hardware
ceiling use the same ceiling normalization as rental placement. An
agent-assigned device with no memory floor does not acquire an extra 20 GB
reservation.

Failed GPU preflight reports each rejected device's physical-capacity,
reservation, or observed-free-memory gate, with MiB measurements and the
512 MiB driver allowance. Missing observations are reported as unknown.
An unknown observation or insufficient physical capacity does not establish
that the device had too little free VRAM.

Host RAM has two independent declarations, both measured in GiB:

- `--cpu-mem N` reserves workload RAM. A positive request receives 2 GiB of
  headroom unless `--cpu-mem-strict` is set. A 32 GiB workload request therefore
  needs 34 GiB for placement and admission.
- `--host-mem N` selects reported host RAM capacity without headroom. It is a
  placement floor, not a per-job RAM reservation. For example, `--host-mem 32`
  selects a target reporting at least 32 GiB without reserving 32 GiB for the
  workload.

When both are set, placement uses the larger of the host-capacity floor and
the effective workload reservation. `--host-mem 64 --cpu-mem 16` requires a
64 GiB target and reserves 18 GiB for the workload. The runner also considers
predicted peak RSS and live host usage; capacity selection does not bypass its
90% RAM admission target.

A nominal installed capacity is not a promise of reported usable RAM. Weft
does not infer capacity intent from powers of two, round insufficient RAM up,
or add an OS allowance. A nominal 32 GB host reporting less than 32 GiB does
not satisfy `--host-mem 32`. Missing capacity facts retain the existing
unknown-RAM eligibility policy.

`weft info` and `weft job inspect --json` show the independent GPU
capacity floor and effective per-device VRAM reservation alongside declared workload RAM, effective
workload RAM with its headroom reason, the declared host-capacity floor, and
the combined placement floor. Use `weft edit JOB --host-mem N`,
`weft job describe JOB --host-mem N`, or `weft retry JOB --host-mem N` to change
capacity intent. `0` explicitly clears it and suppresses script metadata for
that requirement. `weft run --from JOB` preserves the two declarations
independently.

Vast's CLI scales host-RAM query operands by 1000, while Weft's memory floors
use GiB. An effective 26 GiB floor produces `cpu_ram>=26.624`, preserving the
26,624 MiB provider threshold.
Vast offer and instance RAM is converted from reported MiB to whole GiB by
rounding down, so 32,767 MiB cannot satisfy a 32 GiB floor.

Use `--gpus N` when the job needs multiple GPUs visible on the same host or
rental instance. The count is an exact single-host shape: `--gpus 4` searches
for one target with four GPUs, not four separate one-GPU targets. On rentals,
Weft passes the count to provider offer search and instance creation. On
hosts, the runner exposes the selected devices through `CUDA_VISIBLE_DEVICES`.

```bash
weft run --tag rental --gpu h100 --gpus 4 --gpu-mem 80 \
  -m "TP=4 vLLM run" \
  'uv run experiments/multigpu.py --tp 4'
```

Topology constraints are optional:

```bash
weft run --gpu h100 --gpus 4 --interconnect nvlink 'python train.py'
weft run --gpu h100 --gpus 4 --nvlink-required 'python train.py'
weft run --gpu h100 --gpus 4 --interconnect nvlink-uniform 'python bench.py'
```

`--interconnect any` is the default for multi-GPU requests. Provider-measured
NVLink bandwidth takes precedence when available: a positive value satisfies
`nvlink`, while a reported zero satisfies `pcie`. If the provider reports no
measurement, Weft falls back to explicit NVLink/SXM signals in the offer name;
it does not assume that an unknown multi-GPU offer has NVLink.

### `nvlink` and `nvlink-uniform` are different guarantees

`nvlink` asks that NVLink be **present**. It does not ask that every GPU reach
every other one over it. An NVLink bridge connects a *pair* of cards, so a
4-GPU request satisfying `nvlink` can land on two bridged pairs joined only by
PCIe — two NVLink islands, not one domain. This is not hypothetical: job
wj6307 asked for `nvlink` on 4 GPUs, was served a host of two NV12 pairs
bridged by PCIe, and produced collective timings that are not comparable with
a single-domain host.

`nvlink-uniform` asks that **every participating GPU pair** be NVLink
connected. Use it for collective benchmarks (NCCL all-reduce, tensor
parallelism throughput) where a mixed fabric makes results incomparable across
hosts rather than merely slower.

Weft judges uniformity from the part class, not from measured bandwidth,
because a bridged host reports positive bandwidth for its pairs and so cannot
be distinguished from a fully-connected one by that number alone:

| GPUs requested | Satisfies `nvlink-uniform` |
|---|---|
| 1 or 2 | any NVLink signal — one link already spans the pair |
| 3 or more | SXM / NVSwitch parts only (`A100 SXM4`, `H100 SXM`, `H200 SXM`) |

`H100 NVL` and `H200 NVL` are bridged pairs, so they satisfy `nvlink` but
**not** `nvlink-uniform` above two GPUs. A bare model name that does not state
its fabric (`B200`) is treated as unknown and rejected for `nvlink-uniform`
rather than assumed: an unverifiable topology fails closed. If that costs you
an otherwise good offer, ask for `nvlink` instead and record the fabric your
job actually received. Use `--cpu-cores
N` to require a minimum effective CPU core/vCPU count on rental offers;
`cpu-intensive` still uses `WEFT_COMPUTE_CPU_CORES` as its default floor.

Use `--input` to declare data the job needs:

```bash
weft run \
  --gpu a100 \
  --input hf:meta-llama/Meta-Llama-3-8B \
  --input hf-dataset:allenai/c4 \
  'python train.py'
```

Hugging Face inputs influence score reasons and placement ranking. A host that
already has the asset local avoids transfer time and ranks better. `checkpoint:`
and `corpus:` inputs are host-local assets: placement requires a host that
already has each declared asset. `local:` inputs are synced before execution but
are not scored as reusable data assets.

`--needs PATH:VERSION` artifacts from an inventory producer make that host a
placement preference, never a hard target. Without `--host`, the producer host
is reused only when it satisfies every hard constraint and has recent host
observations; when dispatch requires runner state, that observation must also be
fresh. Missing or stale evidence means availability is unknown and the producer
host is not preferred. With an ineligible or unknown host, or producers on
several hosts, ordinary automatic placement continues and consumes the
producer's published artifacts. A locality-selected host is dispatched by the
daemon without submit-time SSH sync. Tags are not changed: add `rental` or
`inventory` yourself to restrict the placement domain. `--host` remains a hard
target and is still refused when incompatible.
Inventory placement also estimates the bytes of ready `--needs` publications.
It uses learned R2-to-host transfer bandwidth after at least two successful
staging observations, adds that time to the completion estimate, and excludes
a host only when both the need size and learned speed are known and the
estimated staging time exceeds the one-hour staging limit by a 10% margin.
Unknown sizes and speeds are reported as unknown and never treated as zero or
as a reason to exclude a host.

Use tags when you need to change the placement domain:

| Tag | Effect |
| --- | --- |
| `rental` | Skip inventory placement and send the job toward rental GPU workflows. Alias: `cloud`. |
| `inventory` | Keep the job on inventory hosts only; do not launch it on rental GPUs. Alias: `on-prem`. |
| `provider:<name>` | Pin rental placement to a provider such as `provider:vastai` or `provider:runpod`. |
| `interruptible` | Allow interruptible cloud offers for this job. Alias: `preemptible`. |

`rental` and `inventory` are mutually exclusive. A provider tag also skips
local placement because it names a rental provider directly.

Batches whose jobs all have `rental` (or its `cloud` alias) skip inventory host
metric probes before rental launch. Mixed batches still evaluate inventory-eligible
jobs.

For benchmark coverage runs, `weft start instance --distinct-machines` changes
new-instance eligibility so selected jobs land on different provider physical
machines. See [Distinct physical machines](instances.md#distinct-physical-machines)
for launch syntax, `--avoid`, and `--affinity`.

## Reserved Tags

Most tags are ordinary labels for grouping jobs. These tags have scheduler or
runner behavior:

| Tag | Behavior |
| --- | --- |
| `processed` | Marks a job as processed; filtered by `--processed` / `--unprocessed` on `weft jobs list`. Set with `weft mark-processed`. |
| `exclusive` | Requires the host to be idle while the job runs. |
| `benchmark-isolation` | Requires an idle host and enables benchmark protections. Alias: `benchmark`. Auto-placement skips hosts marked `shared = true`, but an explicit host still runs there. |
| `cpu-intensive` | Declares that the job is CPU-heavy. Skips the queue-contention penalty in run-time estimation, adds a placement bonus proportional to free CPU capacity, requires rental instances to expose at least `WEFT_COMPUTE_CPU_CORES` effective CPU cores (default `16`), and prefers on-prem placement unless a rental is estimated at least 30 minutes faster. Alias: `compute-intensive` (deprecated). |
| `rental` | Bind the job to cloud rental placement. Alias: `cloud`. |
| `inventory` | Bind the job to on-prem inventory placement. Alias: `on-prem`. |
| `interruptible` | Mark the job as safe for interruptible / spot cloud offers. Alias: `preemptible`. |
| `provider:<name>` | Pin rental placement to a specific cloud provider. |

Benchmark jobs normally avoid shared inventory hosts. Adding `inventory`
keeps the job on inventory hosts and allows benchmark placement on hosts marked
`shared = true`.

CPU-intensive jobs can still run on rentals, but both new offers and
already-running instances must meet the CPU floor. Existing rental instances
with unknown CPU metadata are skipped for cpu-intensive reuse and rebalance.
Set `WEFT_COMPUTE_CPU_CORES` to raise or lower the default 16-core floor.

`cpu-intensive` does **not** exclude offers that have a GPU. Vast.ai is a
GPU marketplace, and every offer ships with at least one card. The tag is
independent of `--gpu cpu` / `gpu = "cpu"`, which records the job with no GPU
requirement: no GPU class, memory reservation, or count. CPU-only and Apple
inventory hosts then stay eligible, and torch-project CUDA bounds bind only
on NVIDIA hosts, as for any job that requests no GPU. A CPU-only
script that lands on a rental still gets a GPU attached, and a script that
auto-detects CUDA will use it. To pin a CPU-only script to CPU regardless
of the rental's hardware, set `CUDA_VISIBLE_DEVICES = ""` in the script's
PEP 723 `[tool.weft.env]` (or pass `--env CUDA_VISIBLE_DEVICES=`). See
[Running CPU-only scripts on cloud rentals](workflow-guide.md#running-cpu-only-scripts-on-cloud-rentals).

## Reading Score Reasons

Use `--dry-run` to inspect placement without creating a job:

```bash
weft run --dry-run --gpu ampere+ --input hf:meta-llama/Meta-Llama-3-8B 'python train.py'
```

Placement reasons are short fragments attached to each candidate. Common
fragments include:

| Reason | Meaning |
| --- | --- |
| `has NVIDIA A100 GPU` | The host passed the GPU class constraint. |
| `no GPU with >=24GB` | The host failed the GPU memory constraint. |
| `no ampere+ GPU` | The host failed the GPU class or generation constraint. |
| `host is opt-in only (specify with --host)` | The host is excluded from automatic placement unless explicitly named. |
| `shared host excluded for benchmark-isolation auto-placement` | A benchmark job skipped a shared host. |
| `3/3 inputs local` | All declared data assets are already present on the host. |
| `~20m transfer for 1 missing inputs (learned, n=4)` | Weft estimated transfer time from observed or static bandwidth. |
| `~20m transfer for 6000000000 need bytes (learned, n=4)` | Weft estimated R2 `--needs` staging time from published size and successful staging observations. |
| `known need staging estimate 70m exceeds the 60m staging timeout with 10% margin (learned bandwidth, n=4)` | A measured slow host was excluded for this job's known need size. |
| `2 jobs queued (~60m drain)` | Queue depth contributes estimated wait time. |
| `25% contention overhead` | Current GPU occupancy inflated the run-time estimate. |
| `GPU perf 1.4x` | Host performance metadata improved the estimate. |
| `est. ~45m total (30m queue + 0m transfer + 15m run)` | The final completion estimate used for ranking. |

If no inventory host matches, unplaced job output groups the strongest
rejection reasons, for example:

```text
no local host matched gpu=ampere+, inputs=1
3 hosts: no ampere+ GPU
1 host: host is opt-in only (specify with --host)
```

For unplaced rental jobs, use the autopilot diagnostics:

```bash
weft autopilot status
weft autopilot blocked
```

Autopilot reuses provider quotes only within the configured
`[autopilot].offer_snapshot_ttl` window. If refresh fails after that
window, the offer observation is unknown; expired quotes cannot establish a
current price-cap rejection or authorize a launch. A recorded blocker describes
its placement pass, while live diagnosis performs a separate offer observation.

See [Autopilot](autopilot.md) for blocked reasons, runaway-breaker trips,
pause/resume, and unattended auto-launch behavior.

## Strategy

Autopilot uses the campaign objective to choose between eligible cloud offers:

```toml
[campaign]
auto_objective = "cost_first" # cost_first | balanced | time_first
```

`cost_first` is the default. `balanced` gives cost and completion time similar
weight, and `time_first` spends more readily to reduce completion time.

## Why Are My Jobs on Separate Instances?

A rental instance runs one GPU job per GPU at a time. Most rentals are
single-GPU, so a job placed on a busy 1-GPU instance waits in that instance's
queue and runs only after the current job finishes. When compatible
single-GPU jobs can use the same GPU shape and a matching multi-GPU rental is
available, Weft may instead choose a packed candidate: one multi-GPU rental,
one job per GPU, each job pinned with its own `CUDA_VISIBLE_DEVICES` value.

Separate instances are still common. The autopilot may buy parallelism with
separate rentals when that scores better than packing, when only single-GPU
offers are available, or when jobs are not safe to co-run. Jobs tagged
`benchmark-isolation` are not packed with other jobs; they keep the idle-host
benchmark protections.

Two related surprises:

- **The instances are different sizes (32 / 48 / 80 GB).** A job with a
  `--gpu-mem` floor accepts any offer at or above that floor. Each instance is
  provisioned independently against whichever provider offer was cheapest and
  available on that pass, so a 24 GB-floor job can land on an 80 GB instance.
  There is no normalization to a single GPU size.
- **A stricter job stays on its own instance.** A job with a tighter memory
  floor or a lower architecture cap (e.g. `gpu-arch-max`) will not share an
  instance whose GPU it cannot use, even if a looser job could.

To see the concurrency limit directly, read `weft instance list`: the `GPUS`
column is the per-instance GPU count and `JOBS` is how many jobs are assigned.
`GPUS 1` with `JOBS 3` means one job runs and two wait; `GPUS 2` with two
compatible packed jobs can run both jobs at once. For a single job, ask why it
landed where it did:

```bash
weft job diagnose wj123   # the `placed:` line explains reuse vs. new launch
```

## Ground Truth

This guide is the operator view. The formal placement model lives in
[`specs/inventory-placement.allium`](../../specs/inventory-placement.allium).
Related behavior for job moves and status synchronization is covered by the
Allium specs in [`specs/`](../../specs/).

## Providers honor constraints differently

The same job does not mean the same thing to every provider. Weft preserves
those differences because normalizing them would require values it cannot
observe. Run:

```bash
weft provider constraints
```

for the per-provider table. The differences that bite most often:

- **Disk.** Vast.ai selects offers by available disk; RunPod sizes container
  disk at creation, so a disk floor shapes provisioning rather than selection.
- **Reliability.** Vast.ai publishes a 0-1 score. RunPod publishes none, but
  distinguishes Secure Cloud (vetted datacenter partners) from Community Cloud
  (peer hosts); weft translates that binary onto the same scale so a
  `--reliability` floor still selects. The mapping is a deliberate
  approximation. Prefer the survival model for quantitative analysis.
- **Driver and CUDA.** Vast.ai publishes driver version, so a floor filters at
  search. RunPod does not, so compatibility is probed *after* launch and an
  incompatible instance is destroyed. A driver pin therefore narrows the pool
  on Vast.ai and burns launch cycles on RunPod.
- **Geo.** `--exclude-geo` is currently honored on Vast.ai only. RunPod
  publishes a datacenter id in a different form than weft parses, so the
  constraint is accepted and **not** enforced there. The table marks this
  `NOT ENFORCED` rather than hiding it.

An axis marked `NOT ENFORCED` is accepted from you and honored by nobody. That
is a known hole, distinct from `not applicable`, which means the provider has no
such concept.

## Pinning a job to a physical machine

`--affinity` requires placement on a specific Vast.ai physical machine, named by
machine ID, instance (`wi...`), or job (`wj...`):

```bash
weft run --affinity wj5504 'python probe.py'      # same machine as that job ran on
weft run --affinity 49863 'python probe.py'       # named directly
weft start instance --affinity wj789 --jobs wj790 # at launch time instead
```

The job form is usually what you want: retroactive investigation starts from a
job whose result looked wrong, not from a machine number.

Use it when the machine is the variable: re-probing disputed vendor specs,
checking whether an anomalous benchmark row came from a noisy neighbor, or
reproducing an environmental outlier. `launches.machine_id`
records the machine for past runs, so "which physical machine produced this row"
is answerable after the fact.

Two things to expect:

- **It may wait.** Vast.ai's offer search has no machine filter, so weft polls
  and matches client-side. A machine that is currently rented, or simply absent
  from the market, leaves the job unplaced until it reappears. The autopilot
  carries the pin across planning ticks instead of failing once. Machines
  rotate in and out over weeks, so a pinned job can sit for a long time. That is
  the design, not a stall.
- **A machine is not a GPU.** Pinning gets you the same physical box. If it
  hosts several cards you may get a different one, and weft cannot tell you
  which card produced an earlier run.
- **An unidentified machine is skipped, not gambled on.** An offer or running
  instance that reports no machine ID is not confirmed to be the pinned one, so
  a pinned job passes it over. This mainly affects providers without per-offer
  machine identity. A pinned job will not reuse a RunPod instance whose machine
  weft cannot name, even when it otherwise fits.
- **On-prem hosts never satisfy a pin.** A pin names a provider physical
  machine, which no inventory host is, so a pinned job is excluded from
  on-prem placement even when its other constraints would fit an idle local
  GPU. Drop the pin if you want the job to float back on-prem.

`--affinity` on a job and on a launch intersect: each narrows the machines under
consideration, so a job pinned outside its launch's set is unplaceable rather
than silently honoring one of the two.


## Keeping a set of jobs on different physical machines

`--distinct-group KEY` is the opposite of a pin: every job submitted with the
same key in this weft ledger runs on a different provider physical machine.
Use it when separate sessions must not share hardware, for example several
replicate sessions per target that each need their own box:

```bash
for i in 1 2 3 4 5 6; do
  weft run --distinct-group exp596-target-a 'python session.py'
done
```

The key is opaque; pick any nonempty string. It is stored on each job, so it
holds whichever path places the job — the autopilot, `weft start instance`,
reuse of a running instance, a move, a hedge, or a retry — without pausing the
autopilot. An exclusive rental is not enough on its own: two separate rentals
can land on the same physical machine, and the group prevents exactly that.

What counts:

- **Machines are provider-qualified.** `vastai/49863` and `runpod/49863` are
  different machines.
- **A machine is taken** by another job in the group that is running, queued on
  it, or reserved on a launch that is still being created, and by completed
  attempts there. Failed attempts do not reserve machines. A job's own
  attempts do not exclude it from that machine.
- **Unknown is not distinct.** An offer or instance that reports no machine ID
  is passed over, and on-prem hosts never qualify. In practice grouped jobs
  place on Vast.ai, whose offers name their machine; RunPod offers do not name
  their machine before create, so they are not chosen. If a launch's machine
  turns out to be unknown or taken after create, the launch is rejected before
  the job starts, and a replacement is sampled within the usual retry limit.
- **Jobs in one group are never packed together.** They are not merged onto one
  instance or into GPU slots of one multi-GPU rental.
- **Simultaneous launches cannot both win.** The machine check runs inside the
  same database transaction that assigns the job, so two launches racing for
  one machine leave one job queued for the next pass.

When every eligible machine is taken or unidentified, the job stays queued
with the blocker `no verified physical machine left outside the job's distinct
group`. `--distinct-group` combines with `--affinity` and other constraints; a
pin whose only machine the group already holds is reported as unplaceable.
`weft info wjN` shows the job's group.

