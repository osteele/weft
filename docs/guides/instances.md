# Cloud GPU Instances

Weft launches cloud GPU instances on Vast.ai and RunPod when local hosts cannot
satisfy a job's GPU requirements. The instance workflow covers launch,
monitoring, and cleanup. [Campaigns](campaigns.md) describes the batch record
that groups instances launched together.

## Terminology

| Term | Meaning |
|------|---------|
| **Instance** | A single Vast.ai (or RunPod) deployment running one or more jobs |
| **Campaign** | A batch record grouping instances launched in one `weft start instance` invocation |
| **Unplaced job** | A queued job with no host assigned (needs a rental GPU unless tagged `inventory`) |

## Quick start

```bash
# 1. Install Vast.ai CLI
pip install vastai
vastai set api-key YOUR_API_KEY
weft provider list

# 2. Configure R2 for result upload (in ~/.config/weft/config.toml)
#    Credential fields accept secret:NAME references; see
#    "Consolidating plaintext credentials" below.
# [r2]
# bucket = "my-results-bucket"
# account_id = "..."
# access_key_id = "secret:r2-access-key-id"
# secret_access_key = "secret:r2-secret-access-key"

# 3. Queue jobs that need rental GPUs
weft run --gpu hopper+ -m "Train on H100" 'python train.py'
# Job accepted (unplaced; needs rental GPU)

# 4. Check whether autopilot already owns placement
weft autopilot status

# 5. Launch manually only when autopilot is idle
weft start instance
```

`weft start instance` (also `weft start instances` and `weft instance launch`)
is the primary manual command for moving unplaced jobs onto cloud GPUs. Check
[Coordinating with the autopilot](#coordinating-with-the-autopilot) first. You
usually do not need to launch by hand.

Provider discovery is automatic until you configure it explicitly. On a fresh
config, Weft searches Vast.ai and leaves RunPod inactive. Once any provider has
an explicit `enabled` setting, Weft searches only providers with
`enabled = true`. Use `weft provider list`, `weft provider enable <provider>`,
`weft provider disable <provider>`, and `weft provider reset <provider>` to
edit `~/.config/weft/config.toml`.

RunPod is also supported. Setup:

Set `RUNPOD_API_KEY` (or set `api_key = "..."` under `[default]` in
`~/.runpod/config.toml`), then run:

```bash
weft runpod doctor
weft runpod setup
```

`weft runpod setup` enables RunPod in the provider policy. RunPod launch
readiness depends on the shared R2 bootstrap config under
`[r2]` plus a compatible `runpod.bootstrap_template_id`. Use
`weft runpod template print-bootstrap` to inspect the exact startup command
that the managed template must run.

RunPod cloud type defaults to `community` for Weft launches. To request
secure cloud pods by default, set:

```toml
[runpod]
cloud_type = "secure"
```

Valid values are `community` and `secure`. For a single manual launch, use
`weft start instance --runpod-cloud-type secure`.

For selected queued jobs, use job-level intent instead of changing the global
default:

```bash
weft run --runpod-cloud-type secure 'uv run python bench.py'
weft edit wj3423 --runpod-cloud-type secure
```

Job-level `--runpod-cloud-type secure` records that job as RunPod-bound and
does not affect other RunPod jobs.

## Coordinating with the autopilot

If the autopilot is running, you usually do **not** need to launch instances
by hand. The autopilot continuously watches for unplaced jobs and launches
instances for them on its own. Check first:

```bash
weft autopilot status            # text
weft autopilot status --json     # machine-readable
weft autopilot status --quiet    # exit 0=idle, 10=running, 11=stale, 12=paused
```

If `running`, queue jobs and wait. The autopilot will pick them up. It
may take some time before an instance appears (a launch pass runs at most
once per autopilot cycle). **Launching manually is not faster than waiting
for the autopilot's next pass**. Put persistent rental limits on the job:

```bash
weft run --tag rental --gpu h200 --gpus 8 \
  --max-hourly-rate 33.20 --max-spend 83 --max-time 2h30m \
  --min-survival 0.6 --grace-period 0 'python train.py'
```

The same flags work with `weft edit <job-id>`. `--max-hourly-rate` filters
offers before ranking, using the total recurring rate including storage for
the job's requested disk size. If no offer satisfies the cap, the job stays
queued and its diagnosis explains the constraint. Job `--max-spend` bounds that
logical job’s attributed setup + run cost across attempts, independently of
other jobs on the rental. Job `--max-time` remains a hard rental lifetime.
Manual `start instance --max-spend` and aggregate `--budget` remain independent
hard rental ceilings. `--grace-period 0` terminates
the instance without a post-failure grace window.

Job-spend authorization follows the logical job across retries, moves, and
concurrent attempts. Each physical attempt has a persisted, renewable allowance
and completion receipt. All attempts draw from the same remaining logical-job
cap; an allowance is not a separate fixed-fraction cap. Renewing an allowance
adds funding without restarting its meter or reducing configured concurrency.

The meter charges setup and execution at the whole rental's recurring hourly
rate, including HF input prewarm, but excludes time queued behind another job
and post-execution publication. Concurrent slots each use that rate. Input
prewarm remains outside the job's setup-and-command wall-time budget.

If renewal is unavailable or refused, the attempt stops at its last funded
deadline without stopping unrelated jobs. Cancellation and monetary deadlines
apply during environment preparation, input downloads, setup, and execution.
The owned process group receives its normal termination grace. Actual shutdown
cost remains recorded even when it exceeds the funded allowance.

Physical stop must be confirmed before finalizing a spend receipt or removing
an attempt's source and scratch directories. For an owned stop, the waiter
retains an unreaped leader during bounded post-SIGKILL drainage checks;
signal delivery alone does not confirm physical stop. Unknown stop or missing
receipt evidence withholds the job's completion summary instead of inventing
an exit code, zero cost, or successful publication.

Missing rates, receipts, or historical allocation evidence withhold further
authorization. They do not imply zero cost or permit a fresh allowance.
A positively confirmed no-allocation record can settle an attempt at zero;
an empty provider lookup or missing create journal cannot. Existing rental-wide
ceilings remain hard limits, including ambiguous job-derived legacy caps.

An admission failure before provider creation releases that launch's claims and
closes only admissions that actually began. A spend-policy refusal cancels the
launch rather than reporting infrastructure failure. Unknown create custody
retains both claims and reservations. Applying positive no-allocation evidence
releases the failed launch's claims without clearing a successor or healthy
hedge sibling.

A confirmed pre-start reuse rejection settles only the exact pending request's
admission. Missing or unreadable acknowledgments and transport errors retain the
offered reservation. Local claim and move-intent rollback still runs when
reservation closure is withheld; rollback does not establish remote absence.

`--min-survival` filters on Weft's learned end-to-end survival estimate, which
combines GPU/price history with machine or geographic evidence. It is not a
provider reliability score such as Vast.ai's `reliability2`; `[campaign]
reliability` controls that separate provider-offer filter and defaults to
`0.95`. Use `weft provider offers --min-survival <floor> ...` or `weft campaign
survival --floor <floor>` to calibrate a learned floor before setting a strict
per-job value.

An explicit hourly cap also authorizes autopilot to exceed its global hourly
soft target for that launch group. This exemption applies only when every job
in the group has a cap and the selected offer satisfies all of them. The
launch still counts toward actual spend and the runaway breaker.

Launch manually when you need direct control over:

- *Strategy*: select `--strategy cheap|fast|fastest` for this launch rather
  than using the autopilot's configured objective.
- *Parallelism*: pick a subset of jobs (`--jobs`) or split a large batch
  across separate launches.
- *Offer selection*: review and pick offers in the TUI rather than letting
  the autopilot choose.

Manual launches require pausing a running autopilot first. This prevents
double-launches:

```bash
weft autopilot pause --reason "manual launch"
weft start instance --yes --watch
weft autopilot resume
```

Pause is sticky across restarts; remember to resume.

## Launching instances

If manual launch is the right call (see
[Coordinating with the autopilot](#coordinating-with-the-autopilot)), the
following commands are how.

### Interactive launch

```bash
weft start instance
```

The TUI groups unplaced jobs by GPU class, searches for offers in parallel,
and presents an interactive selector:

1. **Job selection**: All eligible jobs are pre-selected. Use `Space` to
   toggle individual jobs, `a` to select all, `n` to deselect all.
2. **Cost review**: A cost table shows the best offer per GPU group with
   estimated setup time and total cost.
3. **Launch**: Press `Enter` to provision instances. All instances are
   launched **in parallel** for faster startup.
4. **Watch**: As soon as the rows are registered, the TUI switches into the
   watch-style view so you can follow provisioning, bootstrap, uptime, and
   job progress without waiting for the full launch to finish.

### Non-interactive launch

For scripted or agent-driven workflows, use `--yes` to skip the TUI:

```bash
weft start instance --yes --watch       # Launch all unplaced jobs, then watch
weft start instance --yes --jobs wj42,wj43  # Launch specific jobs only
weft start instance --yes --no-watch    # Launch and exit (print IDs)
```

This fetches offers, prints a cost summary, provisions instances in parallel,
and (unless `--no-watch`) transitions to watch mode.

### Project-scoped launch

To launch only jobs from a specific project:

```bash
weft project launch --yes --watch       # Launch unplaced jobs for cwd's project
weft start instance --project myproj    # Explicit project filter
```

When `weft project launch` transitions to watch mode it watches only
project-scoped instances and filters unplaced jobs to that project. Plain
`weft start instance` watches all active instances and shows all unplaced
jobs.

### Options

```bash
weft start instance --dry-run           # Preview plan without launching
weft start instance --watch             # Enter watch mode after launch
weft start instance --no-watch          # Launch and exit (print IDs only)
weft start instance --project myproj    # Filter to a specific project's jobs
weft start instance --max-spend '$10'   # Budget limit per instance
weft start instance --budget 1.75 --billing-slop 0.25 --max-spend 1.50
weft start instance --max-time 2h       # Time limit per instance
weft start instance --yes               # Skip TUI, launch all groups
weft start instance --jobs wj42,wj43    # Filter to specific job IDs
weft start instance --runpod-cloud-type secure  # Use RunPod secure cloud for this launch
weft start instance --min-survival 0    # Disable survival floor (allow all offers)
weft start instance --min-survival 0.6  # Stricter survival floor
weft start instance --distinct-machines --jobs wj42,wj43
weft start instance --distinct-machines --avoid wi123 --avoid wj456
weft start instance --affinity wj789 --jobs wj790
```

### Cumulative rental budgets

`--budget USD` authorizes one cumulative admission target for the selected jobs,
including provider-create retries and replacement instances. `--max-spend` remains
a separate per-instance cap. A scope follows its original job IDs across
restarts and moves; selecting more jobs does not enlarge an existing scope. Jobs with
different scopes, including unbudgeted jobs, cannot share a paid instance or donor.

`--billing-slop USD` supplies one shared tolerance for provider billing
corrections. It defaults to `$0.25` through `[campaign] billing_slop`; an explicit
`0` is strict. It requires `--budget` and never funds planned creates. For a
`$2` total authorization, use `--budget 1.75 --billing-slop 0.25`. Reusing a scope
does not reset its target, tolerance, or spending history.

Before each provider create, Weft atomically reserves its per-instance allowance.
An explicit no-allocation result releases the reservation. An unknown result
retains it. Positive destruction followed by a fresh explicit absence observation
replaces the reservation with a conservative provisional charge, allowing the
unused portion to fund another attempt without waiting for an invoice.

If provider inventory later contradicts a no-allocation result, Weft journals the
observed allocation and restores its original reservation before cleanup. This
can expose an overrun if the released allowance has already funded another
attempt; the overrun remains visible and blocks further admission.

The watcher and reconciler settle primary attempts during teardown; recovery
preserves the recorded charge and absence time. Job completion alone is not
proof of provider teardown. If absence is confirmed only during delayed recovery,
the provisional charge covers that delay and can exceed the reservation.

Provider charges replace provisional charges rather than adding to them.
Nonfinal charges cannot reduce exposure below the provisional amount; positively
final charges can. Missing billing records mean unknown, not zero. Billing
overruns remain visible even when they exceed the authorization.

New admission must satisfy all three conditions: reservations plus admission
bases and the new reservation fit the target; total exposure and the new
reservation fit target plus tolerance; and the aggregate positive correction
above original provisional charges fits the shared tolerance. A final charge
below its provisional base may reduce that base. A higher charge never increases
the base to hide a correction. Corrections above the tolerance block new
admissions even if some target remains unused.

Budget holds leave jobs queued rather than reporting an infrastructure retry
failure. The existing retry counts remain unchanged, and there is no cumulative
workflow time limit. Funds do not grant permission for duplicate execution:
unresolved creates retain the existing hedge-safety restrictions. Provider
outages can prevent physical enforcement; retained reservations and unknown
resource status remain visible.


### Hedged rentals

Hedging lets the autopilot try the same eligible jobs on multiple rentals
when launch survival is uncertain. It is disabled by default. Enable it in
`~/.config/weft/config.toml`:

```toml
[campaign.hedge]
enabled = true
count = 2
max_cost_per_hour = 0.25
max_speculative_cost = 0.25
max_startup_minutes = 20
excluded_gpu_classes = ["a100", "h200"]
```

Defaults are `enabled = false`, `count = 2`, a whole-instance
`max_cost_per_hour` of `$0.25`, a cohort `max_speculative_cost` of `$0.25`,
and `max_startup_minutes = 20`. The default excluded GPU classes are A100 and
H200. Set `excluded_gpu_classes = []` to rely on the price limit alone.
`count` includes the primary rental and may be 2 or 3.

Every job in the group must have the explicit `hedge-safe` tag:

```bash
weft run --tag hedge-safe --gpu "nvidia>=24GB" 'python train.py'
```

This is consent to execute the command more than once. Use it only when
duplicate side effects are safe. A job with existing hedge history cannot be
hedged again. Groups with dependencies between their jobs are ineligible;
blocked descendants remain unassigned until their producer's authoritative
attempt publishes the required output.

Each offer must have a known provider, physical machine ID, GPU name, and
positive price within `max_cost_per_hour`. The offers must identify distinct
provider-and-machine pairs. The startup deadline is reserved before provider
creation and is the earlier of `max_startup_minutes` or the time the aggregate
quoted rates fit within `max_speculative_cost`. Failed creates consume their
reserved share; the controller does not refill the cohort or hedge the same
job again.

Selection considers eligible known-machine alternatives even when the
ordinary top-ranked offer cannot be hedged. If fewer than two eligible
distinct machines are available, Weft uses an ordinary single rental.

Launch-plan cost estimates and recommendations cover primary rentals.
Hedging limits are displayed separately; eligible groups may create up to
`count` distinct rentals. The launch result reports the actual rental count.

Weft adopts a job's attempt only after the command process starts successfully
and fresh live-process evidence reaches the controller, or after a successful
command completion is recorded. A live observation is fresh for 45 seconds.
Agent readiness and setup markers do not select an attempt. A stale or
unavailable observation is unknown, so it cannot promote one attempt or
authorize culling another. Different rentals can remain productive for
different jobs. After adoption, the selected attempt receives the normal
command and output-publication lifetime.

The absolute speculative deadline is enforced by OnStart, bootstrap, and agent
supervision. At expiry, Weft records stop intents for open, unadopted attempts;
this is explicit expiry and does not treat a failed provider lookup as proof
that a rental was destroyed.

The limits bound quoted speculative authorization, not the provider's final
bill. If the provider is unavailable or the rental never executes OnStart,
in-container deadline enforcement cannot guarantee teardown.

### Distinct physical machines

Use `--distinct-machines` for benchmark or coverage runs where selected jobs
should land on different provider physical machines. Vast.ai exposes
`machine_id` during offer search, so Weft filters covered, in-flight, and
avoided machines before create. RunPod exposes `machine_id` only after pod
create/readback, so Weft may briefly create a pod, reject it before bootstrap
when it lands on a covered or avoided machine, hold it while sampling a
replacement, then release it after a distinct replacement is accepted or the
bounded retry budget is exhausted.

`--avoid` can be repeated or comma-separated. Each token may be a raw
`machine_id`, an instance id such as `wi123`, or a job id such as `wj456`.
Unresolvable avoid tokens produce warnings and are skipped. Instance and job
tokens resolve to provider-qualified machine identities, so avoiding a RunPod
job avoids that RunPod physical machine rather than a same-named Vast.ai
machine. Raw unqualified machine ids are treated as Vast.ai ids for backwards
compatibility; use `runpod/<machine_id>` when entering a RunPod machine id
directly.

Use `--affinity` when a job should run on the same Vast.ai physical machine as
another job, instance, or raw `machine_id`. It accepts the same token forms as
`--avoid`; a job id resolves to that job's latest attempt. Unresolvable tokens
produce warnings, and the launch fails if none resolve. Reusable rental
instances and new offers are both restricted to the requested physical machine.

### Interruptible jobs

Mark jobs that can tolerate interruption with:

```bash
weft run --tag rental --tag interruptible --gpu a100 'python train.py'
```

or via script metadata:

```toml
[tool.weft]
interruptible = true
```

The tag and key `preemptible` are accepted as synonyms for backwards
compatibility.

Only jobs marked interruptible are eligible for interruptible offers. Weft
keeps non-interruptible jobs on normal offers and does not mix the two on the
same instance.

**Price.** The initial bid is the offer's asking `cost/hr` (`max_bid = ask`,
rounded up to whole cents). There is no separate user bid knob. If the provider
later reports that an interruptible instance has been stopped/offline, Weft may
raise the bid up to the recorded on-demand reference price for a comparable
offer with the same selected GPU model. The rescue cap is never recorded below
the initial bid. The launch plan table annotates interruptible groups as
`$X.YY/hr (int, bid $X.YY)` so the initial bid is visible in `--dry-run`;
`weft instance info` shows both the current max bid and rescue cap when known.

**Not compatible with `benchmark-isolation`.** The submission path rejects jobs that
combine `benchmark-isolation` and `interruptible`: preemption pauses the container
mid-measurement (invalidating timing; the GPU is cold on resume), and a
stale-pause relaunch moves the job to a different physical machine, breaking
the "same hardware" control that benchmark analyses rely on.

**Historical accounting.** Every launch records its `instance_type`
(`on-demand` / `interruptible`), `max_bid_price_cents` (nil for on-demand),
and `on_demand_ref_cents`, the cheapest concurrent on-demand ask for the
same GPU class at launch time. This supports per-run savings calculations
without inferring prices from tag history.

**Pause time and relaunch chains.** Provider status transitions (every move
into and out of `stopped`) are persisted in `provider_status_transitions`;
`db.LaunchPausedSeconds(launchID, refTime)` sums the stopped intervals to
give wall-clock-vs-runtime split. When a preempted launch is replaced, the
new attempt records its predecessor via
`job_attempts.predecessor_attempt_id`, and the old attempt's `cloud_outcome`
is set to `preempted` (distinct from generic `orphaned`). Together these let
runtime-estimation queries follow a job across the full relaunch chain and
account for pause time separately.

**Job-visible env vars.** Jobs get the following on every run:

| Var | Value |
|-----|-------|
| `WEFT_JOB_ID` | weft DB job id |
| `WEFT_TARGET_KIND` | `host` or `rental` |
| `WEFT_INSTANCE_ID` | Weft instance ID (rental only; preferred name) |
| `WEFT_LAUNCH_ID` | Identical synonym for `WEFT_INSTANCE_ID` (rental only) |
| `WEFT_PROVIDER` | `vastai` / `runpod` (rental only) |
| `WEFT_INSTANCE_TYPE` | `on-demand` / `interruptible` (rental only) |
| `WEFT_RESUMED` | `1` if the agent's container has restarted on the same disk (typical Vast.ai pause/resume); unset on first boot |
| `WEFT_RESTAGED` | `1` if Weft restored this job's previous R2-streamed outputs before starting it on a fresh instance |

Both names identify Weft's instance record, not a provider instance ID,
physical-machine ID, or job-attempt ID.

User-supplied secret env vars are resolved before the job is sent to the
instance. Store `hf` with `weft secret set hf "$HF_TOKEN"` and use
`--hf-token` or declare an `hf:` / `hf-dataset:` input to attach
`HF_TOKEN=secret:hf` without writing the token into the job database. The
resolved value travels in the launch manifest; see
[Rental and inventory credentials](#rental-and-inventory-credentials).

Jobs that may run on interruptible instances should normally load the latest
checkpoint when it exists on disk. `WEFT_RESUMED=1` identifies a same-disk
provider pause/resume; `WEFT_RESTAGED=1` identifies a fresh instance where Weft
has restored the previous attempt's uploaded `output/` files from R2.

To see how much interruptible currently saves vs on-demand for a given GPU
class, run:

```bash
weft cloud price-spread                       # default: rtx_3090 rtx_4090 a100 h100
weft cloud price-spread rtx_5090 h200         # specific classes
weft cloud price-spread --min-gpu-mem 40      # filter by per-GPU memory
weft cloud price-spread --json                # machine-readable output
```

The table reports min and median `$/hr` for on-demand vs interruptible in
each market, plus the savings ratio. In practice median savings are roughly
25-30% across most tiers; the larger gaps (50-75%) show up at the min on the
less-liquid ends of the market.

**Policy.** Interruptible instances are *pause-tolerant*: when the provider
marks them `stopped` or `offline` (typically after losing a bid) weft raises
the bid within the recorded on-demand cap when possible, leaves them in place,
and waits for the provider to resume them. For a budgeted launch, Weft first
records the raised quote as a monotonic hourly-rate ceiling on the exact rental
attempt; if that durable update, custody check, or remaining finite reservation
check fails, it does not send the bid change. The ceiling is applied to the
attempt's full elapsed dispatched time, including time before the raise, so
provisional accounting can conservatively overestimate earlier lower-rate
time. It is an accounting ceiling, not a claim about actual provider billing or
finality. A provider error/timeout after recording the ceiling does not lower
it because the external bid mutation may have succeeded. If the pause lasts longer than
~6 hours after the provider status transition, weft gives up, fails the launch with
`termination_reason = preempted`, and the standard retry path relaunches the
jobs on a fresh offer. Jobs that already completed are not re-run. The
runaway breaker (see [Unattended runaway protection](#unattended-runaway-protection))
is the backstop against a pathological offer churning launches.

## Monitoring instances

### Watch mode

```bash
weft instance watch                     # Watch active instances and unplaced jobs
weft instance watch <instance-id>       # Watch a specific instance
weft campaign watch <campaign-id>       # Watch a specific batch
weft campaign watch --tui <campaign-id> # Interactive TUI
```

Watch mode shows per-instance details:
- Vast.ai instance ID and status
- SSH connection command
- Uptime and estimated cost
- Job progress (completed/total)

Press `Ctrl-C` to exit watch mode. Instances continue running in the
background.

### Listing and status

```bash
weft instance list                      # List all cloud instances
weft instance status <instance-id>      # Single instance details
weft instance info <instance-id>        # Alias for status
```

### Read-only cleanup audit

Inspect the rental instances associated with a job without changing provider
state:

```bash
weft instance audit wj42
weft instance audit wj42 --json
```

The audit reports `remaining`, `gone`, or `unknown` and includes the job's
recorded instance lifecycle and teardown evidence. JSON uses the
`weft.instance.audit.v1` API version and includes the provider observation
time, errors, and summary counts. A provider timeout or an ambiguous response
is `unknown`, not evidence that an instance is gone. A successful teardown
marker and fresh provider not-found observation must identify the same
allocation. Failed-create audits also inspect canonical create-attempt receipts:
every allocated resource needs a recorded destroy acknowledgment and a fresh
absence observation; positive no-allocation receipts need no provider ID.
The JSON `creation_custody` field preserves this evidence and its source.
An unresolved partial allocation prevents an all-gone result. Provider
`dead`/`destroyed` statuses are not proof of removal.
This command is read-only; it never terminates resources.

### Reconciling a failed create

On the hub, inspect one failed instance's canonical create attempts:

```bash
weft instance reconcile-create wi42 --json          # Read-only preview
weft instance reconcile-create wi42 --apply --json  # Guarded repair
```

JSON uses `weft.instance.create-custody.v1`. A preview performs provider reads
but changes neither the ledger nor provider resources. Apply can destroy an
exact owned allocation whose provider, ID, and label match its receipt, then
confirm absence. A previously settled allocation requires a fresh absence
check but is not destroyed again. For a single settled allocation, provider
identity and the canonical teardown marker are projected atomically onto the
failed instance. Multiple allocations retain aggregate receipts without
inventing a primary ID.

Canonical cleanup receipts also cover allocations with no rental budget.
Budget absence does not waive exact identity, successful teardown, or confirmed
provider absence.

Execution or destination-acceptance evidence, conflicting identities, active
termination intent, incomplete receipts, and unavailable provider observations
refuse repair. Missing evidence remains `unknown`; unknown or refused apply
exits nonzero while preserving JSON evidence. This command does not restart
jobs or change their source, command, resource requirements, or financial caps.
Repeat apply preserves the original successful teardown receipt.

The same command also recovers a launching record whose launcher crashed
between the provider accepting its create call and the launch recording the
provider ID. Custody there is presence-only. Apply binds one positively
observed allocation, identified by an exact durable attempt receipt or one
unambiguous exact-label inventory match, to the attempt and launch rows.
Unresolved sibling attempts defer binding. Identity-only recovery preserves
existing lifecycle clocks, including an unknown launch time, and retains the
launch's jobs, readiness, liveness, and deadline custody. It never destroys,
never treats an empty or failed inventory listing as absence, never binds
multiple live allocations, and never forces the launch terminal. Failed records
additionally settle an identity-less unknown attempt whose retained receipt
carries the provider's typed, versioned create-rejection envelope as explicit
no-allocation under `--apply`; ambiguous receipts stay unknown.

Identity-bearing unknown receipts retain rejected-create cleanup custody;
launching-identity repair does not adopt those allocations.

### Reconciling a legacy terminal teardown identity

For an already terminal launch whose legacy successful teardown marker omitted
provider identity, use the identity-only repair:

```bash
weft instance reconcile-teardown wi42 --json          # Read-only preview
weft instance reconcile-teardown wi42 --apply --json  # Bind the proven identity
```

This route requires exactly one canonical settled create allocation, matching
launch/provider/label ownership, consistent chronology and financial receipt,
a completed succeeded teardown marker with no conflicting identity, no active
work, and a fresh exact provider `ShowInstance(id) == (nil,
ErrInstanceNotFound)` observation. Apply changes only the launch's provider
identity projection and the missing identity fields on the existing marker;
its prior history and timestamps remain unchanged. Dry-run writes nothing.
The legacy marker and canonical settlement may record separate cleanup
operations. Each history must be ordered; their timestamps need not be identical.
Contradictory or missing evidence remains unknown and exits nonzero in JSON mode.
The route never invokes destroy or recreates a rental and is hub-only. It is
separate from failed-create custody reconciliation: historical execution is
permitted here, while failed-create custody retains its execution fence.

### Inspecting recorded facts for external consumers

On the hub, `weft instance inspect wi42 --sync --json` emits the versioned
`weft.instance-inspect/v1` document for agents and scripts that need one
instance's identity, endpoint binding evidence, declared budget, and
lifetime without scraping `weft info` text. Default inspection is read-only
recorded facts; `--sync` adds one bounded provider observation. Unknown
values are explicit and carry causes — a failed provider refresh does not
erase recorded facts or imply absence — and unknown observations never
authorize destructive action. See
[weft instance inspect](../reference/commands.md#weft-instance-inspect).

In `weft instance list`, the `GPU` column is the per-GPU spec, `GPUS` is the GPU
count, and `JOBS` is how many jobs are assigned to the instance. An instance
runs one GPU job per GPU at a time: `GPUS 1` with `JOBS 3` means one job is
running and two are waiting in that instance's queue, while a compatible packed
`GPUS 2` instance can run two single-GPU jobs concurrently. See
[Why are my jobs on separate instances?](placement.md#why-are-my-jobs-on-separate-instances)
for why the autopilot may spread jobs across instances rather than packing them.

### Cost reporting

```bash
weft cost instances                     # Rate, duration, and actual cost per instance
weft cost jobs                          # Job cost with instance context and overhead breakdown
weft cost campaigns                     # Estimated vs actual cost per campaign batch
weft cost budgets                       # Cached cumulative authorization and exposure
weft cost budgets 1 --json               # Versioned report for one scope
weft cost budgets 1 --sync               # Reconcile owned abandoned creates and refresh billing
```

Noun-verb aliases also work:

```bash
weft instance cost
weft job cost
weft campaign cost
```

`weft cost jobs` shows the instance each job ran on, how many jobs shared that
instance, the instance's total cost, and the per-job overhead. These values help
attribute instance cost to each job, particularly when only one job ran on the
instance.

`weft cost budgets` reads a coherent cached snapshot without provider calls,
migrations, or database writes. JSON uses `weft.cost.budgets.v1` and includes
scope job IDs, every create attempt, reservations, provisional and observed
actual amounts, observation timestamps, billing source, and finality. Unknown
actual amounts are `null`. Known actual totals can be partial and nonfinal;
they are not proof of a final invoice. Vast.ai's current charges source does
not provide a finality signal.

`--sync` is an explicit side-effecting operation: it can destroy an abandoned
owned create during reconciliation and query provider billing. Unreachable
providers and absent billing rows retain uncertainty; they do not establish
that a resource is gone or its cost is zero.
Automatic orphan recovery can settle resource ownership and teardown evidence
without refreshing provider billing.
Run these commands on the hub; edge mirrors do not carry rental budget ledgers.

### Unattended runaway protection

While the autopilot is enabled, weft includes a runaway breaker to prevent
launch/die loops from running unattended for long periods.

The breaker watches relaunch behavior at the campaign/project scope and
trips when it detects no-progress churn (for example repeated orphaned
retries with no completed jobs), even when failures happen after long
runtimes.

Infrastructure-side failures use a separate threshold. That threshold counts
distinct failed instance launches, not affected jobs, so one failed rental
with several queued jobs contributes one failure sample.

Default thresholds:

- `auto_runaway_window = "24h"`
- `auto_runaway_chain_no_progress_limit = 3`
- `auto_runaway_orphan_churn_limit = 8`
- `auto_runaway_infra_failure_limit = 5`
- `auto_runaway_spend_no_progress_limit = 5.0`

Configuration (`~/.config/weft/config.toml`):

```toml
[campaign]
auto_runaway_enabled = true
auto_runaway_window = "24h"
auto_runaway_chain_no_progress_limit = 3
auto_runaway_orphan_churn_limit = 8
auto_runaway_infra_failure_limit = 5
auto_runaway_spend_no_progress_limit = 5.0
```

If the breaker trips, auto-relaunch is blocked until you manually resume.
For a per-campaign trip:

```bash
weft campaign safety resume --campaign <campaign-id> [--project <project-name>]
```

For a global trip (or to inspect what's currently tripped):

```bash
weft autopilot blocked              # list tripped scopes + affected jobs + metrics
weft autopilot blocked --unblock    # list and reset in one shot
weft autopilot budget reset         # reset only
```

`weft info wj<N>` also surfaces the trip inline on any paused job. See the
[Autopilot guide](autopilot.md) for the full inspection and reset workflow.

### External reaper (last-resort runaway protection)

`weft instance reap` is the backstop watchdog for rentals that every other
layer missed: the last-resort killer for when the laptop is off or its
reconciler starves, and for instances that never booted far enough to run
their on-instance supervisor. It is designed to run from an always-on host
(e.g. an AWS node) and reads **only the provider listing and R2 — it never
opens the SQLite database**, so it works on hosts that do not have one.

```bash
weft instance reap                # dry run: print verdicts, destroy nothing
weft instance reap --apply        # write termination intents and destroy
weft instance reap --every 15m    # sweep repeatedly until interrupted
```

It lists weft-labeled provider instances (`weft/i<id>`, `weft-i<id>`), dates
each launch from the earliest of its R2 launch-requested marker (written just
before the provider create) and its campaign manifest (uploaded after it),
and evaluates five rules whose thresholds all sit far above the
reconciler's and the supervisor's so those act first:

| Rule | Default | Fires when |
| --- | --- | --- |
| `NeverBooted` | 45m | launch age ≥ 45m and the onstart stage, bootstrap stage, and heartbeat markers are all confirmed absent |
| `BootstrapStuck` | 90m | no heartbeat (confirmed absent) and the later of the onstart/bootstrap stage markers was last written ≥ 90m ago |
| `AgentGone` | 60m | the heartbeat was last written ≥ 60m ago |
| `LifetimeExceeded` | +30m margin | the manifest's `max_lifetime_seconds` (already including grace and drain allowance) plus the margin has passed since the agent's startup marker was written, and there is no grace activity under the launch's grace prefix (an extension or a grace resubmission moves the end) |
| `SelfDestructFailed` | 30m | the campaign-complete marker was written ≥ 30m ago but the instance is still billable |

An instance the provider lists as paused (`stopped` / `offline`) waits 7h
before the age and heartbeat rules apply: a paused container writes nothing,
and the reconciler waits 6h for an outbid interruptible to resume.

Every R2 marker read is three-valued — present (with time), confirmed
absent, or unknown — and unknown on any marker a rule consults means that
rule does not fire for that instance this sweep; the sweep reports the skip.
An unlabeled instance is never touched, and a provider whose listing fails
is reported and skipped entirely: the reaper never destroys on an incomplete
listing.

The default is a dry run that prints each instance, the rule that would
fire or why it was skipped, and the evidence. `--apply` writes a termination
intent naming `reaper:<rule>` (so the laptop records the cause) and then
destroys; a failed intent write never blocks the destroy. Thresholds are
overridable (`--never-booted`, `--bootstrap-stuck`, `--agent-gone`,
`--lifetime-margin`, `--complete-margin`, `--read-timeout`).

## Managing instances

### SSH access

```bash
weft instance ssh <instance-id>         # SSH into running instance
```

If the instance is still provisioning, the command waits until the Vast.ai
instance ID is available, then connects.

For unattended operation, configure a dedicated cloud SSH key that does not
require 1Password, Touch ID, or another interactive approval:

```toml
[cloud.ssh]
identity_file = "~/.ssh/weft_cloud_ed25519"
public_key_file = "~/.ssh/weft_cloud_ed25519.pub"
```

With this set, Weft adds `BatchMode=yes`, `IdentitiesOnly=yes`, and
`-i <identity_file>` to cloud SSH commands. New Vast.ai instances get the
public key attached during launch; RunPod registers the public key before pod
creation.

### Terminating

```bash
# Single instance
weft instance terminate <instance-id>

# Multiple instances (terminated in parallel)
weft instance terminate <id1> <id2> <id3>

# All instances in a campaign batch (terminated in parallel)
weft campaign terminate <campaign-id>
```

`cancel` is an alias for `terminate` on both commands:

```bash
weft instance cancel <id>
weft campaign cancel <id>
```

Termination destroys the provider instance, resets associated jobs to
unplaced (queued with no host), and updates the instance status to
`canceled`.

An individual job may also be killed while it is queued on a provisioning
instance. If the instance still has other work, Weft records a distinct durable
kill request for that job so several queued kills cannot overwrite one another,
and the agent checks the request before starting the command. If no non-terminal
jobs remain assigned, Weft records a durable instance cancellation instead.
Provider creation is skipped if it has not begun; if it is already in flight,
the returned provider instance is destroyed as soon as its ID becomes
available.

### Cordoning (drain without terminating)

Cordon an instance when its current job should finish but no new jobs should
land on it. This is useful when the agent build is outdated or the instance
needs investigation:

```bash
weft instance cordon <instance-id> --reason "stale agent"
weft instance uncordon <instance-id>
```

A cordoned instance keeps running, its active job continues to
completion, and grace-period behavior is unchanged. The autopilot and
explicit reuse paths simply skip it when assigning new jobs. Cordon
state is shown in `weft instance list` (as `[cordoned]` next to the
status), in `weft instance info`, and in the watch TUI.

Use this instead of pausing the autopilot globally when you only need
to drain one instance. The flag clears immediately on `uncordon`.

## Grace period

Cloud instances have a default 15-minute grace period after job failures.
Instead of self-destructing immediately, the instance waits for you to fix
the issue and resubmit. This avoids repaying provisioning overhead (~100s
startup + model downloads).

### Launching with a grace period

```bash
# Default: 15-minute grace period
weft start instance

# Custom grace period
weft start instance --grace-period 30m

# No grace period (immediate self-destruct on failure)
weft start instance --grace-period 0
```

### Responding to failures

When a job fails on a grace-period instance, you can resubmit, extend, or
release:

```bash
# Resubmit the job with updated sources (re-syncs project files)
weft instance submit <instance-id> <job-id>

# Resubmit with a modified command
weft instance submit <instance-id> <job-id> --command 'python train.py --batch-size 16'

# Extend the grace period (default: +15m)
weft instance extend <instance-id> 15m

# Clean shutdown (self-destruct immediately)
weft instance release <instance-id>
```

### How it works

1. The agent wrapper captures exit codes from each job.
2. On failure, the wrapper invokes `weft-agent grace-wait` instead of
   self-destructing.
3. The agent polls R2 for control messages under `grace/<INSTANCE_ID>/`:
   - `jobs.json`: new job submission
   - `extend`: extend the deadline
   - `release`: clean shutdown
4. The CLI writes control messages to R2 when you run `instance submit`,
   `instance extend`, or `instance release`.
5. If the grace period expires with no action, the instance self-destructs.

The grace period is tracked in the database (`grace_period_seconds`,
`grace_started_at`, `grace_deadline`) and the instance status changes to
`grace` during the wait.

## Successful scheduling handoff

Failure grace is distinct from the short `handoff` phase after a successful
job. When autopilot has observed compatible strict `--after` descendants, it
writes a bounded lease before the producer finishes. The agent then keeps the
rental alive while those newly eligible jobs are considered alongside fresh
capacity. The lease creates no child attempt or placement claim, expires
automatically, respects the rental time limit, and can be released through the
same instance release control.

New job handoffs to a running or grace-period rental require a fresh heartbeat
advertising native agent protocol 5 or later. Missing, stale, or incompatible
receiver evidence blocks new assignments without interrupting work already
admitted to the rental. Protocol 5 keeps busy-source requests queued and protects
source directories while commands and publication readers still use them.

## Exact-GPU allocation checkpoints

An instrument can freeze one relative artifact after successful command
completion and publication, then hold its allocation for an explicit decision:

```bash
weft run --tag benchmark --tag rental --max-time 2h \
  --allocation-checkpoint outputs/instrument.json \
  --allocation-checkpoint-wait 2m 'python instrument.py'
```

This mode requires one source-bound, non-hedged rental job and a positive
original rental time limit. The decision wait is bounded by that original
deadline. Ordinary job handoffs are disabled while the checkpoint owns the
allocation. Failure grace is not used to extend the hold.

The checkpoint ID is `job-<job-id>-run-<physical-run-id>`. Inspect its versioned
record with `weft instance checkpoint show`, and fetch its digest-verified
frozen bytes with `weft instance checkpoint artifact`. Both commands take the
instance ID and checkpoint ID. The record includes the producer attempt, source
digest, observed GPU UUIDs, artifact SHA-256, hold expiry and decision state.

Create the main phase as a separate `weft run --draft` job with `benchmark` and
`rental` tags and its own frozen source. After validating scientific eligibility
and the forecast, use `weft instance checkpoint continue` with the instance ID,
checkpoint ID, draft job ID and `--artifact-sha256`. Weft treats the artifact as
opaque: it does not interpret the forecast or grant scientific authorization.

Each instrument has a dedicated launch group. Ordinary instance reuse and
late job handoffs cannot introduce a checkpoint producer into another sequence.
Checkpoint-bound mains also stay separate from ordinary placement groups,
including queued mains retained from interrupted recovery.

The receiver materializes the frozen artifact into the main's private attempt
tree. The main reads its path from `WEFT_ALLOCATION_CHECKPOINT_ARTIFACT` and its
digest from `WEFT_ALLOCATION_CHECKPOINT_SHA256`. Before starting the command,
the receiver rechecks the exact decision, consumer attempt, artifact bytes and
fresh GPU UUIDs. The main retains a durable checkpoint requirement across
rejection and retries. A rejected claim or placement reset returns the main to
draft, outside ordinary placement, without releasing its checkpoint binding.
Retry through explicit checkpoint admission while the checkpoint remains live;
ordinary reuse and replacement-rental launch are refused.
Status requests report the persisted draft state when an ordinary queue request
cannot release the checkpoint requirement.

Use `weft instance checkpoint deny` with the instance ID, checkpoint ID and
`--artifact-sha256` to refuse main admission. `weft instance checkpoint request`
reads an exact decision acknowledgment using those IDs plus its request ID.
An acknowledgment confirms admission, not execution. Expiry, explicit release
and unknown custody never authorize a main or replay the instrument.
On checkpoint closure and instance teardown, undecided requests receive matching
checkpoint and job-admission rejections. Existing decisions are preserved.
Unreadable decisions remain unknown; they are not replaced by rejection.
Existing spend caps, original rental lifetime and teardown controls remain active.

## Watch TUI single-job launch

For launching a single job without the batch flow, use the TUI:

1. Open `weft tui`
2. Navigate to an unplaced job (queued with no host)
3. Press `c` to open the rental GPU menu
4. Select a Vast.ai offer and confirm the cost

This launches a single instance for that job (recorded as a one-instance
campaign).

In the watch TUI, queued jobs that are already attached to a cloud instance
also have two move paths:

- `m`: deliberative move. Opens the picker with existing destinations and new
  cloud offers, showing cheap/fast/fastest choices and prices.
- `N`: atomic launch. Launches a new instance immediately with the fast
  strategy, without opening the picker or asking for confirmation.
- `n` in the unprocessed-jobs TUI (`weft uj`): launches one new instance with
  a compatible initial job list, using the same move-intent path as
  `weft instance new`.

For the same workflow from a script or shell, use:

```bash
weft instance new
weft instance new --yes
weft instance new --project myproj --yes
weft new instance wj42:wj45 --dry-run
```

Without `--yes`, the shell command previews the selected launch group and asks
for confirmation before creating move intents or launching.

`weft place` / `weft instance launch` starts instances for unplaced queued
jobs. `weft instance new` is for scaling out an existing queued cloud backlog:
it chooses an anchor job, adds compatible queued jobs from the selected scope,
and launches one instance with the complete initial queue. The command opens
move intents before launch so autopilot and manual rebalance do not race the
in-flight transfer. If the provider launch fails before an instance is created,
source queues are left untouched; after instance creation, normal cloud
reconciliation owns success or rollback.

## How it works

### Instance lifecycle

1. **Provisioning**: Weft creates a provider instance with the configured
   Docker image, disk, and SSH access.
2. **Setup**: Once the instance is running, weft deploys rclone
   configuration, the Go agent binary (`weft-agent`), and rsyncs project
   sources via SSH. Agent deployment and source sync run in parallel for
   faster setup.
3. **Execution**: The agent runs assigned jobs with full telemetry:
   per-process CPU/RSS, GPU memory, timeseries sampling, structured completion
   records, and failure detection (OOM, segfault, signals). Sequential groups
   run one job at a time; packed multi-GPU groups run compatible single-GPU
   jobs concurrently, one job per GPU slot.
   - **GPU warmup** (opt-in): The agent can run a lightweight CUDA warmup
     (context init + cuBLAS handle creation) before the first GPU benchmark
     job. Disabled by default. Enable in `~/.config/weft/config.toml`:
     ```toml
     [campaign]
     gpu_warmup = true
     ```
   - **Benchmark barrier**: Benchmark jobs (tagged `benchmark-isolation` or `benchmark`) wait for all
     background uploads from prior jobs to complete before starting,
     preventing I/O interference with measurements. Benchmark jobs are not
     included in packed concurrent GPU-slot groups.
   - **Benchmark admission**: Before GPU assignment and again immediately before
     the user command, the agent checks every visible GPU for compute processes,
     utilization, and VRAM use. Explicit device pins and single-GPU requests
     receive the same checks. Admission waits for the configured consecutive
     idle samples. Rentals use a separate five-minute admission budget per
     check; earlier setup, wall-time, rental-lifetime and cancellation limits
     take precedence. Hardware probes have finite timeouts. Environment setup
     and inventory queue waiting retain their existing allowances.
     The check before the command requires a fresh confirmation interval after
     setup. Cancellation or an expired budget prevents command entry even if
     the final telemetry sample reports idle.
     While admission waits, the agent reports the gate identity, physical run,
     latest observation (for example `GPU 0 utilization=100%>5%` or explicitly
     unknown telemetry), and deadline through its R2 phase marker. Diagnosis
     labels this as the last reported gate and identifies its source. Evidence
     for another job or run, outside setup, past its deadline, or on a terminal
     launch does not become the current job's blocker.
     If initial NVIDIA device discovery fails, idle samples retry discovery;
     recovered devices must still satisfy every telemetry threshold.
     Host-wide CPU/RAM idle thresholds apply to inventory queues, not rental
     containers whose `/proc` counters can include unrelated tenants.
     Positive occupancy persisting until the admission budget expires, or a
     memory preflight rejecting insufficient free VRAM after observing more
     than the 512 MiB driver allowance already used on an otherwise adequate
     rental GPU, records `infra_gpu_occupied`,
     stops the sequence, and retires the instance without warm grace. Reuse
     rejects that instance while termination propagates. Subsequent placement
     excludes the observed provider/machine identity for that job; unrelated
     jobs are not permanently excluded. Expiry of the job's wall-time budget
     records `wall_timeout` and does not establish contamination. Missing or
     malformed benchmark telemetry records `benchmark_not_idle`; unknown memory
     telemetry or a capacity-floor shortfall remains `gpu_preflight_failed`.
     These unknown or capacity cases do not establish contamination. An ordinary
     user-code GPU OOM likewise does not identify another tenant or exclude a
     physical machine.
   - **Torch environment deadline**: A runner-observed deadline while preparing
     the torch probe records `infra_torch_environment_timeout`. Before terminal
     evidence is published, the agent stops accepting jobs and durably retires
     that rental. A restarted agent retains this boundary; requests it has not
     accepted remain pending. Acknowledged, unstarted jobs remain in the
     completion manifest's job index; retirement does not rewrite their original
     attempts. Controller reuse rejects the rental while termination propagates.
     Existing bounded recovery applies without excluding its physical machine.
     Dependency-resolution or import errors, user exit 124, and a job wall-time
     expiry do not establish this infrastructure condition.
4. **Result upload**: After each job, the wrapper uploads results (logs,
   completion record, timeseries, phases) to R2 under `jobs/<job-id>/`. Command
   completion, required-artifact readiness, and final upload drain are tracked
   separately; `weft info` and `weft job inspect --json` show these publication
   facets without changing the job's execution status.
5. **Sweep**: The local sync/autopilot sweep polls R2 for completed markers,
   downloads results, extracts phase timings and GPU stats into the
   `job_phase_timings` table, updates job statuses, and cleans up R2.
6. **Teardown**: The instance self-destructs after the wrapper completes.
   Time/budget limits also trigger automatic destruction.

Provider-confirmed absence or a terminal provider state takes precedence over a
retained running phase during reconciliation. Terminal job outcomes remain
intact; queued members follow the instance's recovery policy. An unavailable
provider lookup leaves death unconfirmed.

Post-job publication uses one worker per agent by default, including packed GPU
slots. The queue is bounded, preserves the same-workdir and benchmark barriers,
and publishes declared artifacts before unrelated convention output. Optional
limits are configured in `~/.config/weft/config.toml`:

```toml
[cloud.publication]
workers = 1
queue_capacity = 16
# max_retained_bytes = 68719476736 # 64 GiB; zero/unset disables the byte bound
```

When `max_retained_bytes` is set, the agent waits before accumulating another
post-job chain that would exceed the measured retained-source bound. It still
allows one chain to make progress when its size is unknown or individually
larger than the bound.

### Parallel operations

- **Launch**: Instances launched in one batch are provisioned concurrently
  using goroutines. Each instance goes through create → wait-for-ready →
  deploy → start independently.
- **Terminate**: When terminating multiple instances (directly or via a
  batch), all provider destroy calls run in parallel.

### Failure handling

- If one instance fails to provision, others in the same batch continue.
- Jobs on failed instances are reset to unplaced (queued with no host) for
  re-launch.

- If an authoritative per-instance provider lookup confirms that a rental is
  absent, Weft fails the launch and detaches still-queued jobs for normal
  placement/retry. A provider-wide list omission, malformed response, timeout,
  transport failure, or missing client is unknown evidence and does not release
  the assignment.
- The sweep loop detects orphaned instances (exceeded time limits, exited
  unexpectedly) and marks associated jobs as failed.
- Exit code 137 and dmesg/nvidia-smi analysis detect OOM failures.

### Stall detection

The reconciler monitors instance progress and auto-terminates stuck
instances:

- **Bootstrap stall**: Instance is running but the agent never started a
  job. Uses historical bootstrap durations per provider. Each threshold is
  learned only if the survival curve crosses its cutoff; otherwise the default
  remains in force. Default: warn at 15m, terminate at 20m.
- **Setup phase stall**: Agent started the setup phase (e.g., `uv sync`)
  but never transitioned to running. Uses historical setup durations for the
  same command and workspace, falling
  back to workspace-level or all-jobs data when per-command samples are
  insufficient (< 20). Each threshold may be learned or remain at its default
  (warn at 15m, terminate at 25m). Termination requires a recorded setup start;
  unknown phase timing is not replaced with launch age.
- **Structured task progress does not terminate anything.** `Progress:` values
  drive progress bars and ETA estimates only. Parsing them is a scrape of an
  output convention, so an unrecognized format cannot be told apart from a
  stalled task; a running job is bounded instead by the stdout-silence and
  GPU-idle watchdogs below, by heartbeat and provider status, and by its
  explicit runtime and spend ceilings. See
  `docs/decisions/0025-progress-parsing-never-terminates-an-instance.md`.
- **Heartbeat stale**: Agent heartbeat is older than 5 minutes (8 minutes in
  the early-life window). This is a control-plane liveness warning, not a claim
  that the task is stalled. The reconciler's SSH probe logic handles actual
  agent-loss termination.
- **Normal terminal-job cleanup waits for publication.** When every job has
  finished but the instance lingers, the reconciler requires both required
  artifacts and drain to settle for the deciding attempts on that launch.
  Pending, unknown, or missing reports defer this cleanup with a diagnostic
  naming the unsettled attempt. Once every deciding attempt has settled, a
  failed publication permits bounded cleanup and remains recorded as failed.
  Provider death, explicit termination, spend/time ceilings, and stall
  watchdogs retain their independent termination rules.
- **On-instance supervision**: The watchdogs above run inside a weft process
  on your laptop, so none of them fires while it is asleep or the daemon is
  down. Each rental also supervises itself: the startup scripts destroy the
  instance when rclone cannot be installed, when the bootstrap hits an error,
  or when the agent has not written its ready file by the bootstrap deadline
  (the learned per-provider threshold, default 20m); once the agent runs, a
  heartbeat sidecar bounds its phases and its total lifetime using the
  thresholds delivered in the launch manifest. The lifetime bound is the
  launch's time budget plus grace plus 20 minutes of drain allowance. See
  `docs/decisions/0029-rentals-enforce-their-own-lifetime.md`.

Terminated instances have their jobs reset to queued for automatic retry.

## Configuration

In `~/.config/weft/config.toml`:

```toml
[vastai]
# enabled = true              # optional; Vast.ai is the default when no providers are explicit
default_image = "pytorch/pytorch:2.1.0-cuda12.1-cudnn8-runtime"
max_runtime = "4h"

[runpod]
# enabled = true              # set by `weft runpod setup` or `weft provider enable runpod`
# cloud_type = "secure"       # default is "community"; valid values: community, secure

[campaign]
reliability = 0.95             # provider-offer reliability floor (0 disables)
retry_first_time_limit = "45m" # first retry tier
retry_first_cost_limit = 1.0   # USD
retry_next_time_limit = "45m"  # second+ retry tiers
retry_next_cost_limit = 0.25   # USD
billing_slop = 0.25            # shared USD billing-correction tolerance for --budget

[cloud.ssh]
identity_file = "~/.ssh/weft_cloud_ed25519"
public_key_file = "~/.ssh/weft_cloud_ed25519.pub"

[r2]
bucket = "my-results-bucket"
account_id = "..."
access_key_id = "secret:r2-access-key-id"     # or a literal value
secret_access_key = "secret:r2-secret-access-key"
```

Retry limits apply to both automatic relaunch and manual `r` retries in
watch mode. Each retry tier stops when either its time limit or cost limit is
reached, whichever happens first.

An operator can authorize one current queued attempt past the historical
retry-time gate without changing financial or execution limits:

```bash
weft job inspect wj548 --json
weft job authorize-retry-time wj548 --attempt 1234 --reason "operator decision"
weft job authorize-retry-time wj548  # JSON authorization history
```

The numeric attempt ID must still identify the unstarted, unplaced queued
attempt. The launch claim rechecks it atomically and creates a successor,
which expires the grant. A failed placement or execution does not carry the
grant forward. Source, command, prior attempts, spend limits, attempt-count
limits, backoff, breaker state and execution-time ceilings remain unchanged.
The command itself does not restart, place or launch the job.
Launch groups containing an authorized attempt use a single ordinary launch;
speculative hedging is disabled for that group.


`max_runtime` (per provider) bounds each rental of that provider: a launch
with no explicit time budget inherits it as the instance's `max_time`. It
also caps job time on the agent, which is the documented "auto-kill
threshold" meaning. A malformed value is reported as a config error and
ignored. The on-instance lifetime bound adds the grace period plus 20
minutes of drain allowance on top of it.

`campaign.reliability` is used during provider offer search. The default is
`0.95`; set it to `0` to allow offers regardless of provider reliability.

### Rental and inventory credentials

Weft's R2 settings live in one config table with two optional scoped
overrides. Credential fields accept either a literal value or a
`secret:NAME` reference into weft's secret store:

```toml
# ~/.config/weft/config.toml
[r2]
account_id = "..."
bucket = "..."
access_key_id = "secret:r2-access-key-id"        # or a literal value
secret_access_key = "secret:r2-secret-access-key"

[r2.rental]                  # optional: the key rental instances receive
access_key_id = "secret:r2-rental-access-key-id"
secret_access_key = "secret:r2-rental-secret-access-key"

[r2.inventory]               # optional: the key inventory hosts receive
access_key_id = "secret:r2-inventory-access-key-id"
secret_access_key = "secret:r2-inventory-secret-access-key"
```

`[vastai.r2]` and `[vastai.r2.rental]` remain read as a legacy location when
`[r2]` has no fields set, and `[edge.inbound]` / `[edge.view]` credential
fields accept references the same way. A scoped key with only one half
configured is an error, never a silent fallback to the launcher's key.

References resolve at the boundary that consumes the credential — instance
launch, rclone deploy, edge transport, LLM clients. A reference the store
cannot serve fails the operation with an error naming the config field; it
never falls back to a literal value or a different credential. Config display
and serialization always show the reference, never the resolved value.

| Credential | Where weft reads it | How it reaches the instance or host |
|---|---|---|
| R2 launcher key | `[r2]` (legacy `[vastai.r2]`), literal or `secret:` reference | Stays on the launching machine; also the fallback when a scoped key is unset |
| R2 rental key | `[r2.rental]`, or the launcher key when unset | `R2_ACCESS_KEY_ID` / `R2_SECRET_ACCESS_KEY` in the rental container environment |
| R2 inventory key | `[r2.inventory]`, or the launcher key when unset | The `[r2]` remote in the host's `~/.config/rclone/rclone.conf`, converged by `weft host setup` and whenever weft starts the host's queue runner |
| Vast.ai launcher key | the `vast` weft secret, or the vastai CLI's own key files when unset | Stays on the launching machine |
| Vast.ai rental key | the `vast-rental` weft secret | Inside the self-destruct command in the launch manifest |
| Hugging Face token | the `hf` weft secret | `HF_TOKEN` in the environment of jobs that request it (`--hf-token`, `--secret`, or an `hf:` / `hf-dataset:` input); donor instances that stage HF assets receive it in the container environment |
| Other job secrets | `--secret KEY=secret:<name>` | In that job's environment |

The launcher's own credentials stay on the launching machine: the `[r2]` key
when a rental or inventory key is configured, the Vast.ai launcher key (the
`vast` secret, else the vastai CLI's `~/.config/vastai/vast_api_key`), and
any `HF_TOKEN` in the launcher's environment. RunPod pods destroy themselves
with the pod-scoped `RUNPOD_API_KEY` RunPod injects; Vast.ai instances use
the instance-scoped `CONTAINER_API_KEY` first and fall back to the
`vast-rental` key only if that fails. With no `vast-rental` secret stored,
the fallback is omitted.

Set the rental credentials on every machine that launches rentals, as the
account that runs weft there:

```toml
# ~/.config/weft/config.toml
[r2.rental]
access_key_id = "secret:r2-rental-access-key-id"
secret_access_key = "secret:r2-rental-secret-access-key"
```

```bash
pbpaste | weft secret set r2-rental-access-key-id
pbpaste | weft secret set r2-rental-secret-access-key
pbpaste | weft secret set vast-rental   # the value is read from piped stdin
pbpaste | weft secret set hf            # the token rentals should use
```

A rental key with only one of its two fields set fails the launch rather than
falling back to the launcher's key. A credential store that cannot be read
fails the launch as well.

Resolved job secrets and the Vast.ai rental key are written into the launch
manifest, an object in the weft R2 bucket. Anyone holding an R2 key for that
bucket, including every rental, can read them. Scope each rental credential to
what a rental needs: read and write on the weft bucket for R2, permission to
destroy instances for Vast.ai, and read access for Hugging Face.

`--hf-token-from env:<NAME>` stores the named variable's value as the `hf`
secret, replacing whatever token was stored there.

### Consolidating plaintext credentials

`weft secret migrate` moves plaintext Weft credentials into the secret store
and replaces them with `secret:` references:

- `config.toml` credential fields: the `[r2]`, `[r2.rental]`,
  `[r2.inventory]`, legacy `[vastai.r2]`, `[edge.inbound]`, and `[edge.view]`
  pairs, and `[llm] api_key`;
- the same credential fields in the legacy `config.yaml` that weft loads
  when no `config.toml` exists (both files are covered when both exist, so
  no plaintext is left behind in a shadowed file);
- the legacy `~/.config/weft/config` `KEY=VALUE` file, for the keys weft
  reads there (`ANTHROPIC_API_KEY`, `OPENROUTER_API_KEY` and its `CLAUDE` /
  `CLAUDEM` variants, `TYPESAFE_API_KEY`, `SLACK_WEBHOOK`);
- `fly-builder.env` in the weft config directory, for credential-looking
  keys;
- `~/.config/weft/vastai/vast_api_key`, a weft-owned Vast.ai key file that is
  removed once its value is verified in the store under `vast`.

Third-party files are never rewritten or removed: the vastai CLI's own
`~/.config/vastai/vast_api_key` and `~/.vast_api_key` are imported at most,
clearly labeled as external, and left in place (if a weft-owned source also
holds a Vast key, the external files are only compared and noted);
flyctl's `~/.fly/config.yml` is entirely outside the migration. 
`fly-builder.env` keys that do not start with `WEFT_` are imported too, with
a note that only `WEFT_*` keys are read back out of that file.

The command is a value-redacted dry run by default; `--apply` performs it.
Every value is written to the store and read back before any plaintext is
rewritten, so a failed store write leaves every original in place and usable,
and each failure names the step that failed. Each source is also verified
unchanged since inventory immediately before it is rewritten, so a value that
rotates mid-migration is left in place rather than clobbered with a reference
to the old credential. A secret that already exists
under a target name with a *different* value refuses the migration until you
choose: `--conflict overwrite` replaces it (this is the rotation case), or
`--conflict keep` points the config field at the existing value. Two
Weft-owned sources that hold *different* values for the same target name (for
example a `config.toml` and a leftover `config.yaml` that disagree) refuse the
run before anything is written and name the sources: the conflict flags decide
what happens to an existing store value, never which input wins. Identical
duplicate sources coalesce onto the one stored value. Re-running
after a partial failure or a completed migration is safe and reports nothing
to do. No plaintext backups or journals are written. Because plaintext keys
may already have been exposed (for example in a shared transcript), schedule
their rotation alongside the migration; the migration itself never rotates
anything.

### Checking credentials: `weft secret doctor`

`weft secret doctor` reports, per stored credential, the backend holding it,
where weft references it (config.toml or legacy config.yaml credential
fields, the legacy config file, `fly-builder.env`, weft's built-in
rental/launcher names, or the env of the 500 most recent jobs), and whether
the credential still works:

- `valid` — a bounded read-only probe succeeded: HF `whoami-v2`, the Vast.ai
  current-user endpoint, OpenRouter's `/key`, `flyctl auth whoami` for
  Fly tokens referenced from `fly-builder.env`, or a one-object bucket
  listing for a referenced R2 key pair (credentials, endpoint, and bucket all
  exercised);
- `invalid` — the provider explicitly rejected the credential (for example
  an HTTP 401 from the HF or Vast endpoints, or flyctl's own
  not-authenticated output); this is how a stale `hf` token after a rotation
  shows up;
- `unknown` — network failure, timeout, or a probe that could not decide.
  Never treated as invalid, and never a reason to distrust a credential. An
  R2 listing that answers 404 proves the bucket is misnamed but not that the
  key works, and a generic 403 can be scope denial for a valid restricted
  key, so both read as unknown with a diagnostic instead of invalid;
- `unvalidated` — no read-only probe exists. Anthropic keys read as
  unvalidated (validating one would spend tokens), Slack webhooks would post
  a message, and custom job secrets have no known provider. This is an
  explicit verdict, never a fake success;
- `missing` — a config field references a name the store does not have; the
  consuming command will fail closed.

The built-in rental/launcher names (`hf`, `vast`, `vast-rental`) are optional:
they are reported only when the store actually holds them, or when something
explicitly references them. A fresh store — or a setup that never uses those
providers — is not reported as missing three credentials.
Names nothing references are flagged unused, together with the scope of the
usage scan (which narrows honestly when a surface could not be scanned);
unused names are never deleted. The `hf` / `hf_token` pair is
called out explicitly in both directions — a stale `hf_token` sitting beside
a working `hf` cannot hide. Exit status is non-zero only when something is
`invalid` or `missing`; `--json` prints the same report as versioned JSON.

Backend limits to keep in mind: on macOS the values live in the Keychain
(service `weft`) and `~/.config/weft/secrets.json.index.json` holds only the
list of names, so `weft secret list` (and therefore the doctor's store scan)
misses items an older weft version stored without updating the index — the
doctor additionally probes the known names directly. On other platforms the
store is `~/.config/weft/secrets.json` with owner-only permissions. Set
`WEFT_SECRET_BACKEND=file` to force the file backend (this is what tests and
non-macOS hosts use).

A safe rotation workflow: rotate the credential at the provider, `weft
secret set <name>` the new value, then `weft secret doctor` to confirm the
probe passes and no launch still references the stale name. Rotation itself
is a provider-side action weft does not perform.

### Source sync

When launching with the agent (`--use-agent`), project sources are rsynced
to the cloud instance. The same exclude patterns as persistent hosts apply
(`.git`, `.venv`, `__pycache__`, etc.), plus app-level excludes from
`~/.config/weft/config.toml` and project-specific excludes and output dirs
from `.weft.toml`.

Current app-level defaults also exclude `runs`, `wand`, and `wandb`.

Example app config:

```toml
[sync]
exclude_dirs = ["lab-notebook"]
```

Example project config:

```toml
[sync]
exclude_dirs = ["data"]
```

### Per-project Docker image

By default, cloud instances use the image from `vastai.default_image` in
the global config. Projects that need a different base image (e.g., `devel`
instead of `runtime` for JIT kernel compilation) can override this in
`.weft.toml`:

```toml
[cloud]
image = "nvidia/cuda:12.4.1-devel-ubuntu22.04"
```

When a launch contains jobs from multiple projects with different images,
weft automatically splits instances so each one uses the correct image.
Jobs with no `[cloud] image` setting share the global default.

Projects can also set script-specific image defaults with glob patterns
relative to the `.weft.toml` directory:

```toml
[cloud.image-overrides]
"train*.py" = "ghcr.io/example/train:cuda129"
"scripts/infer.py" = "ghcr.io/example/infer:cuda124"
```

An image declared in a script's PEP 723 `[tool.weft]` block takes precedence
over a matching pattern. A matching pattern takes precedence over the project
`[cloud] image`.

Custom images can also declare explicit driver/CUDA requirements and private
registry credentials:

```toml
[cloud]
image = "ghcr.io/acme/custom-runtime:cuda129"
min_driver = "535"
min_cuda = "12.9"
image_pull_secret = "ghcr.io"
```

Weft also attempts to read `NVIDIA_REQUIRE_CUDA` from the image's OCI config
and derive the required NVIDIA driver and CUDA floors automatically. Explicit
`min_driver` and `min_cuda` values are useful for private images, custom images
that do not publish this metadata, or when you want a stricter floor.

On Vast.ai, `min_driver` becomes a `driver_version>=...` offer filter and
`min_cuda` becomes a `cuda_vers>=...` offer filter. Providers that do not
expose CUDA/driver compatibility in searchable offer metadata are treated as
unknown: they lose to any known-compatible offer, but may still be used when no
known-compatible offer is available. Weft then probes compatibility after
launch and rejects incompatible hosts before running the job. Configured
registry credentials are translated into provider-specific auth records.

Private registry credentials live in `~/.config/weft/config.toml`:

```toml
[registry."ghcr.io"]
username = "osteele"
password_env = "WEFT_GHCR_TOKEN"
runpod_auth_name = "weft-ghcr" # optional
```

Use `password_command = "gh auth token"` instead of `password_env` if the token
should be fetched dynamically. Configure only one password source per registry.

### CUDA toolkit compatibility

Weft automatically filters out GPU offers that require a newer CUDA toolkit
than the Docker image provides. Each GPU generation has a minimum CUDA
version needed for kernel compilation:

| Generation | GPUs | Min CUDA Toolkit |
|---|---|---|
| Turing | RTX 2080 Ti, T4 | 10.0 |
| Ampere | RTX 3090, A100, A10 | 11.0 |
| Ada Lovelace | RTX 4090, L40S, L4 | 11.8 |
| Hopper | H100, H200 | 12.0 |
| Blackwell | B200, RTX 5090 | 12.8 |

With the default image (`nvidia/cuda:12.4.1-runtime`), Blackwell GPUs (RTX
5090, B200) are automatically excluded since they need CUDA 12.8+. To use
newer GPUs, set a compatible image in `.weft.toml`:

```toml
[cloud]
image = "nvidia/cuda:12.8.0-runtime-ubuntu22.04"
```

## Cost estimation

When launching, weft estimates the total cost per GPU group. If the
job-duration predictor is configured (`predictor.project_path` in config),
the estimate combines startup, SSH setup, provisioning, job setup,
predicted run time, and upload time. Otherwise the runtime falls back to a
default of 1 hour per job and the other phases use static defaults. The
cost table shows:

- Resolved GPU name (e.g., "HOPPER+ → H200 NVL")
- Number of jobs, GPU memory, hourly rate
- Estimated duration and total cost

See [Estimation and Modeling](../reference/estimation.md) for the full
estimation pipeline, including the statistical models and telemetry
sources.

## Data collection

Cloud jobs run the same Go agent as persistent-host jobs, producing
identical telemetry. The agent collects data for duration prediction and
cost analysis:

### Phase timing

Each job records structured phase timing as `{jobID}.phases.json`: wrapper
start, setup start/end, run start/end, and cache probes. These are stored
in the `job_phase_timings` table, allowing the predictor to model setup,
execution, and upload phases independently.

### Cache-state probes

Before and after each job, the agent records the size of
`~/.cache/huggingface` and `~/.cache/uv` in the phases file. This lets the
predictor distinguish cold-cache first jobs from warm-cache subsequent
jobs.

### Telemetry (timeseries)

The normal GPU and process telemetry interval is one second. Benchmark jobs
use a five-second GPU interval to reduce observer work.

Benchmark jobs also collect an independent one-Hz host stream in
`{jobID}.host-telemetry.jsonl`. Add `--tag host-telemetry` to enable this stream
for other jobs; `--tag no-host-telemetry` overrides either enablement.
The host collector does not invoke GPU tools or change GPU sampling cadence.

On Linux, the host stream records visible `/proc/stat` CPU ticks, load averages,
CPU PSI, the job process's cgroup v1/v2 CPU quota and throttling counters,
cpuset, cgroup CPU PSI when available, and per-process/thread context switches.
PID/TID start-time identities distinguish reused IDs. Each source carries its
scope, path, observation status, and diagnostic; unsupported or unreadable
measurements are absent, not zero. A containing cgroup may include unrelated
work, and visible procfs counters are not necessarily physical-host-wide.
Non-Linux agents report unsupported sources explicitly.

Samples carry nanosecond wall timestamps, elapsed time, and collection duration.
Elapsed time uses the monotonic clock during execution; a sampler resumed after
agent re-execution labels its restored elapsed anchor `wall_recovered`.
Missed sampling deadlines are skipped rather than replayed.

Advanced GPU samples include actual NVML clock-throttle reason masks, volatile
ECC counters, PCIe replay counts, and observed Xid events when supported.
Xid counts describe events observed since the exported observation-window
timestamp, not lifetime totals or exclusive job attribution. Hardware-source
failures are separate from GPU utilisation and memory observations.

Use `weft telemetry <job-id> --json --samples` to export both streams for a
specific attempt. R2 is the durable raw copy; summaries remain in SQLite and
raw bodies use a disposable OS cache. `db archive-telemetry` can bank known
samples in a content-addressed R2 snapshot and evict covered relational rows
without asserting producer completeness. Terminal status alone does not seal
a live checkpoint. A completed diagnostic stream supplies full-stream authority
and can supersede a snapshot. Recent completed inventory attempts remain
eligible for telemetry backfill for 24 hours independently of output readiness.
To refresh an already completed inventory attempt before export, run
`weft status <job-id> --sync`.
Keep scientific condition and request timestamps in the experiment script.

### Completion records and publication

On job completion, the agent writes `{jobID}.completion.json` with exit
code, peak metrics, failure reason (OOM, segfault, signal), and discovered
outputs. The attempt-scoped `.complete` record is published from that execution
result before waiting for optional live diagnostic uploader shutdown or the
opslog transfer. It records process/semantic outcome, not artifact readiness.
Optional post-execution diagnostics share one aggregate 30-second shutdown
budget. It covers the final opslog and live-log transfers, waiting for the
opslog upload slot, progress and live-file uploader shutdown, and provisional
checkpoint deletion. When the budget expires, the agent cancels the shared
transfer context, kills its in-flight `rclone` children, and joins the workers.
Optional cleanup can leave attempt-scoped provisional checkpoints behind;
required-publication retries do not retry these deletions. A stalled diagnostic
cannot block the preceding completion publication or fabricate readiness.

The periodic output uploader is resilience-only: the
attempt's final output and required-artifact publication is owned by the
post-job publication chain, which re-reads the workdir under the attempt's
fenced window. A failed or incomplete required publication leaves artifact
readiness unknown/not-ready and must not be inferred from successful
execution. The instance drain and teardown still wait for bounded publication
work, and same-workdir successors remain fenced while publication may read
their predecessor's files.

### Upload sizes

The wrapper records the byte sizes of the results directory and workspace
before uploading, so upload duration can be correlated with transfer size.

### Position within a batch

Jobs launched together are assigned a 0-based `campaign_job_index`
indicating their position in the execution sequence. This lets the
predictor use position as a feature (index 0 = cold caches, index 1+ =
warm caches).

## DB schema

Cloud instances span three tables:

- **`cloud_instances`**: Individual provider deployments, tracking GPU
  spec, resolved GPU name, cost per hour, bandwidth, reliability, spend
  limits, provider instance ID, and lifecycle timestamps (`created_at`,
  `ready_at`, `launched_at`, `ended_at`)
- **`campaigns`**: Batch record grouping instances launched together, with
  status (`planned`, `launching`, `running`, `completed`, `failed`,
  `canceled`)
- **`job_phase_timings`**: Per-job phase timestamps, cache state, upload
  sizes, and GPU monitoring summaries

Jobs link to instances via `cloud_instance_id` and record their position
within the launching batch via `campaign_job_index`.
