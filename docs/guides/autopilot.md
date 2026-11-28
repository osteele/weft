# Autopilot

The **autopilot** is the engine that drives auto-placement and auto-launch
decisions. It is either globally enabled or disabled — a single state shared
by every weft process; there is no per-window toggle. While enabled, whichever
process is around drives the passes: the managed daemon, any open TUI
(`weft list`, `weft watch`, `weft project watch`), or an unattended
`weft autopilot run` process. This guide covers the operator surfaces: how to see
what the autopilot is doing, how to interpret its blocked-state diagnostics,
and how to clear stuck state.

## Inspecting state

```bash
weft autopilot status              # idle | running | stale | paused
weft autopilot status --json       # machine-readable
weft autopilot status --quiet      # exit 0=idle, 10=running, 11=stale, 12=paused
```

**States.** `idle` means no pass is in flight and it's safe to run manual
commands without racing. `running` means a TUI or `autopilot run` loop is
currently driving a pass — wait or pause before issuing manual launches.
`stale` means a runner claimed the slot but its heartbeat has aged out
(usually a crashed TUI); the next runner reclaims it once the old runner's
process is confirmed gone. A runner that is still alive keeps its claim however
late its heartbeat is, up to ten times the stale bound; past that the claim is
reclaimed even from a living process, so a wedged runner cannot block the slot.
Under heavy load the slot can read `stale` while the pass is still running; the
staleness bound itself stretches with load. `paused` is sticky
across restarts and means the autopilot is disabled — every runner is skipping
its pass — see "Enabling and disabling" below.

**Pass timing.** `pass_age_seconds` measures an unfinished pass, not a configured
delay. The heartbeat runs independently: a fresh heartbeat confirms the runner
still owns the slot, not that planning is making progress. Use the operations log
and daemon diagnostics to identify an unusually long pass before intervening.

**Last pass error.** `last_pass_error` is the error the most recent pass
returned; the pass itself finished. `last_pass_error_kind` classifies it:
`provider_unavailable` (no cloud provider was usable — unreachable, or a
check timed out with status unknown), `canceled` (the pass was canceled or
ran out of time), or `error` (anything else). A runner that crashed records no
error at all: its slot goes `stale`. The daemon activity snapshot carries the
same pair as `autopilot.last_error` / `autopilot.last_error_kind`, and
`autopilot.consecutive_failed_passes` counts the passes in a row that returned
an error of any kind (0 after a pass that returned none), so a surface can tell
one failed pass from a pass that keeps failing.

Offer-snapshot preparation, initial final-plan disk estimates, and each merged
or packed candidate's disk estimate use two-minute cancellation budgets for
local database reads. The offer snapshot's budget starts after the queue is
read and grouped, so a slow queue read cannot spend it. A snapshot that fails
while the pass is live is not fatal: the pass plans with live offers, and
inventory placement proceeds. In the final plan, an expired or canceled
estimate aborts the placement plan; an earlier split candidate is not used as
a fallback. Caller cancellation takes precedence. These are preparation
budgets, not an overall pass deadline: provider quote requests retain their
own contexts and timeouts.
Preparation cancellation also aborts planning when an earlier derived estimate
has already failed for another reason.
Instance-launch TUI disk preparation inherits the caller's context.

Rental launches inside a pass are bounded by phase rather than by a total pass
limit. Each small startup object (campaign manifest, agent version, bootstrap
script, startup admission) must publish within two minutes; asset staging and
provider calls keep their own existing bounds. A launch that cannot publish its
startup objects fails before any provider create, so no rental exists and its
jobs return to placement for the next pass. When the pass's context ends
(daemon shutdown), launches that have not reached provider create stop and the
pass starts no further launches; the slot is released only after launches
already in progress have returned. Once a provider instance exists, ending the
pass no longer interrupts it: if its startup admission cannot be confirmed
within the bound, the outcome is reported as unknown, the launch keeps its
provider identity and jobs, nothing is destroyed, and no replacement is
launched for those jobs; its bootstrap deadline and the reconciler settle it.
A batch with only unknown-admission launches stays running. Reporting those
errors does not cancel its rentals or release their jobs back to placement.
The same bounds apply to every pass owner, including manual `weft job place`.

Preparation shares historical disk readings, observed inputs and admission-payload
sizes across the initial groups, per-job estimates and regrouped candidates in
one pass. Each new pass reads fresh facts. Group-specific input unions, image
overhead and explicit disk floors and ceilings are still evaluated separately.
Failed or incomplete database reads abort preparation rather than admitting an
underestimated candidate.

An active pass reserves a database connection for its heartbeat and release.
Ordinary queue and activity reads cannot consume that connection. Claim and
release writes have five-second cancellation budgets; shutdown cancels the
heartbeat and waits up to five seconds for it to stop. If it does not stop,
the caller receives an unconfirmed-release error instead of waiting indefinitely.
This capacity reservation does not eliminate SQLite writer contention or
operating-system I/O stalls.

Paused autopilot is not paused sync. While autopilot is paused, weft does not
make new placement decisions, launch new rental instances, or auto-relaunch
orphaned jobs. Host sync still runs: explicit `weft sync`, daemon sync, and TUI
background sync can dispatch queued jobs whose host or live rental-instance
target is already known.

The managed daemon synchronizes inventory hosts on a worker independent of
placement and cloud reconciliation. Assigned inventory jobs can dispatch while
provider discovery or placement is still running. The worker waits five seconds
between refreshes while work is active; relevant database changes can wake it
sooner. Quiet systems use a five-minute interval, with backoff for incomplete
idle-host refreshes. These waits are separate from each refresh's timeout.
The cadence-only wake-state lookup after a refresh has a five-second
cancellation budget. Unreadable wake state keeps the short cadence, allowing
another dispatch attempt without treating unknown counts as an idle system.
Each refresh requests cancellation after ten minutes, including its deployment
retry-state lookup and lease acquisition. Cancellable database reads stop at
that deadline; the host keeps its worker slot until the refresh actually
returns. Owned-lease cleanup has a separate five-second budget.
Unreachable or slow hosts produce independent warnings with status unknown.
Shutdown cancels the worker and waits for its refresh to stop before closing
the database.

## Read-only activity HTTP view

The daemon can expose the same activity snapshot used by Weft Status as a
read-only JSON endpoint and server-sent event stream. It is disabled by
default. Enable it in `~/.config/weft/config.toml`:

```toml
[daemon]
activity_http_listen = "127.0.0.1:7477"
```

Only loopback IP literal addresses (`127.0.0.1` or `::1`) are accepted. The
HTTP listener itself is never exposed to the LAN or tailnet; publish it through
Tailscale Serve when desired:

```bash
tailscale serve --bg --https=7477 http://127.0.0.1:7477
```

Device restriction belongs in tailnet ACLs. Tailscale Serve adds
`Tailscale-User-*` identity headers only for requests from user-owned devices,
not tagged devices such as Studio, so those headers are not a reliable
authorization mechanism for the wall display.

`GET /api/activity` returns schema `weft.activity.v1`; `GET
/api/activity?jobs=1` adds the current activity jobs list. `GET
/api/activity/stream` emits the same JSON snapshots as SSE `data:` events and
comment heartbeats while idle. Other methods are rejected. A request made
before the first activity snapshot receives `503`, not placeholder zeroes.
The HTTP view is demand-driven: a request or connected stream starts refreshes,
which continue only while a reader has been seen within the last two activity
heartbeat intervals. With no recent HTTP readers it performs no snapshot work.
Refreshes use the same daemon caches as Weft Status subscriptions and run no
more often than the activity subscription cadence, so concurrent readers share
an in-flight load. The first request starts the initial refresh and receives
`503` until a snapshot is ready. `snapshot_at` advances after every successful
refresh, even when activity content is unchanged. A slow refresh adds
`refreshing_since` after one cadence interval; the field is omitted when idle.
SSE sends content changes plus heartbeats rather than an event for every
freshness-only update.

Counts, autopilot state, run rate, and unprocessed-result details come from
the daemon's existing activity/status-line computation:

```json
{
  "schema": "weft.activity.v1",
  "snapshot_at": "2026-11-21T12:34:56Z",
  "running_jobs": 2,
  "queued_jobs": 1,
  "starting_jobs": 0,
  "pending_placement": 1,
  "active_instances": 1,
  "grace_instances": 0,
  "launching_instances": 0,
  "run_rate_usd_per_hour": 0.42,
  "budget_usd_per_hour": 2.5,
  "projects": ["example"],
  "autopilot_state": "running",
  "unprocessed_scope": {"state": "unscoped"},
  "unprocessed_completed": 0,
  "unprocessed_failed": 0
}
```

Job entries include `id`, `project`, `status`, `host`, and `started_at` when
known; unavailable values such as ETA are omitted.

If a launch is stopped by the spend gate, `weft autopilot status` includes a
`blocked_on_price_authorization` section listing the affected jobs, GPU bucket,
reason, and an authorization command such as
`weft job authorize-price wj2404 --up-to 2.50`. The same data appears in
`weft autopilot status --json` under `blocked_on_price_authorization`.

## Enabling and disabling

The autopilot is enabled or disabled globally. Toggle it from the CLI:

```bash
weft autopilot pause --reason "manual launch run"
# ... do work ...
weft autopilot resume
```

or press `A` in any grouped-status or instance TUI — the `A` key toggles the
same global state, and the footer (`A:auto (ON)` / `A:auto (OFF)`) reflects it.

Disable the autopilot when you need to launch instances or restart jobs by
hand without it picking the same work in parallel. The disabled state is
sticky: restart and reboot do not clear it. Always remember to re-enable.

## Why is a job paused? — the runaway breaker

When the autopilot keeps placing jobs that fail without progress, it trips
the **runaway breaker** to stop spending. This includes repeated job-level
orphans and repeated infrastructure-side launch failures such as provider
status loss, bootstrap timeouts, and stale agent heartbeats. While the
breaker is tripped, any job in the affected scope reports

    paused: repeated launch failures without progress

Trip, reset, and probe chronology follows event insertion IDs, not event
timestamps. Global auto-resume checks exclude project- and instance-scoped
trip/reset events without limiting how much scoped history can precede them.

Infrastructure-only trips may instead report `paused: repeated infrastructure
failures without progress`. The focused diagnostic is:

```bash
weft autopilot blocked
```

Output names every currently-tripped scope, when it tripped, and which
threshold caused the trip:

```
global (project=<all>)
  tripped 7h40m33s ago (2026-05-01 18:16:09 UTC)
  metrics: chain=2 orphaned=8 infra_failures=0 spend=$0.41 window=24h0m0s
  jobs (11): wj1238, wj1241, wj1656, wj1657, wj1662, wj1663, wj1664, wj1677, wj1678, wj1679, wj1680

Reset with: weft autopilot budget reset
Or rerun:   weft autopilot blocked --unblock
```

Reading the trip metrics:

| Field      | Meaning                                                        |
| ---------- | -------------------------------------------------------------- |
| `chain=N`  | Longest run of trailing-orphaned attempts in the window        |
| `orphaned=M` | Total orphaned attempts in the window                        |
| `infra_failures=K` | Distinct failed instance launches with infrastructure-side reasons |
| `spend=$X` | Dollars spent without any job completion in the window         |
| `window=…` | Policy window over which the metrics were computed             |

The metric whose threshold fired tells you the failure pattern. A high
`chain` with low `spend` is a tight loop of fast failures — usually a single
bad worker or a thin offer pool. A high `spend` with low `chain` is a
slow-burn issue: instances are coming up cleanly but never producing work,
e.g. user code stuck in a download loop. A high `infra_failures` count means
multiple rentals failed for infrastructure-side reasons such as provider
loss, bootstrap failure, or stale agent heartbeat; one failed rental only
counts once even if several jobs were queued on it. A very large `orphaned`
is a wider job-attempt symptom.

`weft info wj<N>` also surfaces the trip directly inline:

```
Status:      queued
Blocked by:  runaway-breaker (global (project=<all>)), tripped 7h43m ago
             chain=2 orphaned=8 infra_failures=0 spend=$0.41 window=24h0m0s
             reset: weft autopilot blocked --unblock
```

so the operator who asks "why is wj1656 blocked?" gets the answer where
they already look.

JSON form for scripts:

```bash
weft autopilot blocked --json
```

returns `{"scopes": [{scope, campaign_id, project, tripped_at,
age_seconds, chain, orphaned, infra_failures, spend_cents, window, jobs}, …]}`.

## Resetting the breaker

After fixing the underlying cause (or accepting risk and proceeding
anyway), clear the trip so the autopilot resumes placement.

### CLI

```bash
weft autopilot budget reset
```

Clears the global runaway-breaker trip (campaign=`<none>`, project=`<all>`).
Source recorded as `CLI`. Equivalent to:

```bash
weft autopilot blocked --unblock
```

which lists the trips it's about to clear, then resets in the same
invocation.

Per-campaign trips are cleared by their campaign-scoped resume flow; the
budget reset only manages the global scope.

### TUI

In any TUI's grouped-status or instance view (`weft list`, `weft watch`,
`weft project watch`):

1. Press `$` to open the run-rate / daily-cap prompt.
2. Press `h` or `d` to edit the hourly target or daily cap. `Enter` saves and
   returns to the main screen.
3. Press `H` or `D` to clear the hourly target or daily cap. `Enter` or `Esc`
   closes the confirmation.
4. Press `r` to reset the runaway breaker.

This calls `campaign.ResetGlobalRunawayBreaker(db, "TUI")` and re-triggers
an autopilot pass immediately. The footer hint reminds you of the binding:
`set run-rate + daily cap (H/D clear; r resets breaker)`.

The hourly target is a default authorization boundary, not a substitute for
per-job price limits. A launch group may exceed the remaining hourly headroom
when every job in the group has an explicit `--max-hourly-rate` and the
selected offer is within all those caps. Such a group does not consume the
soft-target headroom used to choose uncapped groups. It still contributes to
recorded run rate and spend, and it remains subject to its job limits, the
daily cap, and the runaway breaker.

## Running autopilot without a TUI

```bash
weft autopilot run                    # adaptive cooldown
weft autopilot run --interval 30s     # fixed cooldown between passes
weft autopilot run --once             # single pass and exit
weft autopilot run --once --json      # machine-readable per-pass output
```

After each pass, the headless runner waits for the jobs database to change
before planning again. The adaptive or fixed interval is still a maximum wait:
on timeout, `weft autopilot run` performs a cloud sync, and only replans if
that sync updates local state. This keeps unattended autopilot from repeatedly
planning against an unchanged DB.

A database write only counts as a change when it moves something the autopilot
reads: the newest lifecycle event, the number of unplaced, queued, or running
jobs, live instances, open placement or move intents, or the committed run
rate. Unrelated writes do not trigger a pass. The weft config file is watched
alongside the database, so editing the hourly target or daily cap wakes the
autopilot immediately rather than at the next interval.

## When a blocked job is retried

An idle pass does not replan when its cooldown expires — there was nothing to
act on, and anything that makes work actionable is a change the runner already
waits for.

A blocked pass depends on what blocked it:

- Blockers that only a fresh provider query can clear — no offers, offer fetch
  failures, an offer that vanished between search and create — are retried on
  the cooldown. Nothing local ever signals that the rental market moved.
- Blockers waiting on a retry backoff are retried too, on a slower cadence. A
  backoff expires on a clock and no row is written when it does, so a timer is
  the only way to notice — but the deadline is local and at most a couple of
  minutes out, so it does not need the market's cadence.
- Blockers that clear through a local change — the run-rate budget, the daily
  cap, reuse rejections from running instances — wait for that change. A
  finishing instance frees run-rate headroom and wakes the autopilot at once.
- A blocker weft does not recognize is retried on the cooldown, so an
  unclassified reason is never a reason a job sits still.

An unpaused runner carries a 10-minute planning deadline across sync-only
refreshes. Planning attempts re-arm it; pause disables it until the next
planning attempt. Wake-state reads and quiet cloud probes receive cancellation
at the earlier scheduling deadline. Failed observations preserve the previous
baseline. An executing pass retains its own cancellation budget.

The backstop covers clock-driven work: source-sync auto-cordons become eligible
for retesting, and deferred checkpoint publishes pass their cooldown without
a database write. Host definitions also live in YAML outside the database.

## What the autopilot costs while it waits

The three runners share one dispatch policy, so `weft autopilot run`, the
daemon, and the TUI all agree on when a pass is worth running. What differs is
what else they own:

- `weft autopilot run` only runs passes. It waits for a change, a
  market-sensitive cooldown, or the backstop.
- The daemon also owns host and cloud freshness, so it keeps waking to sync
  even when replanning would be pointless. With nothing queued, running, or
  live it drops to a 5-minute sync cadence; if a host or provider could not be
  reached, it holds the short cadence instead, since unreachable is unknown
  rather than idle.
- A TUI stands down entirely while a live daemon is present.

Cloud sync is process-coordinated with the same provider lease used by the
TUIs and monitor paths. If another process is already reconciling providers,
the headless runner uses the database-only fallback and waits for the winning
process to publish changes into SQLite.

`--once --json` is the right tool for cron jobs and ops scripts: each line
is one JSON pass record with `outcome`, `placed`, `rebalanced`,
`launched`, and `blocked_reasons`. `outcome` is one of `progress` (work
done), `idle` (nothing to do), `blocked` (work waiting, with the reasons in
`blocked_reasons`), `error`, `paused`, `busy` (another runner holds the
slot). The outcome describes the autopilot pass only; sync results appear in
the daemon's own `sync=`, `hosts=`, and `offline=` fields rather than being
folded into it.

## Host health and relocation

Each pass also looks after inventory hosts that cannot take work. It cordons a host whose runner has gone unobserved for 30 minutes while another host is being observed, and lifts that cordon after 15 minutes of continuous observation. Whether the cordon returns a job that may already be running there to the pool is set by the job's own `--duplicate-run-risk` (or `[tool.weft] duplicate-run-risk`) when it has one, otherwise by `[autopilot] duplicate_run_risk` (see [Duplicate-run risk](placement.md#duplicate-run-risk)). It relocates pool-bound jobs (those submitted with a host-pool intent) off hosts whose cordon the runner has acknowledged, at most two jobs per pass, and does not retry a refused job for 30 minutes. Relocation never stops running work. Automatic replan of stuck dispatch skips pool-bound jobs. The cordons, their reasons and the relocation rules are in the [Placement guide](placement.md#automatic-cordons).

## Rebalancing queued work

The autopilot can move queued jobs between already-running cloud instances
when the move improves the projected queue drain score without exceeding the
cost ceiling. Configure the behavior in `.weft.toml`:

```toml
[autopilot]
rebalance_enabled = true
rebalance_cost_ceiling = 1.10
rebalance_strategy = "fast"          # cheap | balanced | fast
rebalance_score_epsilon = 0.01       # require 1% relative improvement
```

`fast` is the default and weighs time heavily while keeping some cost pressure.
`balanced` uses equal cost and time weights. `cheap` mostly prefers dollar
savings, but still considers queue drain time. `weft rebalance --strategy ...`
uses the same choices for manual dry-runs or `--yes` applies.

Manual scale-out uses the same hands-off coordination. `weft instance new`
launches one additional instance with a precomputed initial job list and opens
move intents for those jobs before launch, so autopilot and manual rebalance do
not also try to place them while the new instance is bootstrapping. The `n`
binding in `weft uj` uses the same orchestration path.

Jobs tagged `cpu-intensive` (deprecated alias: `compute-intensive`) are
conservative about cloud reuse and new rentals. Autopilot only routes them to
an existing rental when the instance has at least `WEFT_COMPUTE_CPU_CORES`
effective CPU cores, default `16`; unknown CPU metadata is treated as not
eligible. For new rentals, autopilot prefers an eligible on-prem host unless
the rental estimate completes at least 30 minutes sooner.

## Concurrency

The autopilot enforces a single-runner-at-a-time rule via the
`autopilot_state` row. A TUI claims the slot, drives one pass, releases.
External commands that walk through placement (`weft autopilot run`,
`weft autopilot blocked`) safely co-exist: the read-only commands don't
claim the slot, the writers do. If you start `weft autopilot run` while a
TUI is open, the writers serialise — no double-placement.

Installing a new Weft binary is a graceful controller handoff. A TUI that
already owns the slot finishes and releases its current pass, but after its
on-disk executable changes it cannot claim another pass. It then leaves future
passes to the restarted daemon running the installed binary. This also closes
the brief launchd unload/load window during `just install`: an old TUI cannot
start a new pass while the replacement daemon is coming up.

If you need an immediate halt (the autopilot is mid-pass and you want it
out of the way), wait for the active runner to finish (`weft autopilot
status` shows the heartbeat age) before issuing manual commands. Pause
does not interrupt a pass already in flight.

## Related

- See [Cloud GPU Instances](instances.md) for the launch flow the autopilot
  drives.
- See [Campaigns](campaigns.md) for the batching concept that scopes some
  trips.
- See [Debugging](debugging.md) for the broader troubleshooting context.
