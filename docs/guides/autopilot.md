# Autopilot

The **autopilot** is the engine that drives auto-placement and auto-launch
decisions. It is either globally enabled or disabled — a single state shared
by every weft process; there is no per-window toggle. While enabled, whichever
process is around drives the passes: any open TUI (`weft list`, `weft watch`,
`weft project watch`) takes a turn, or an unattended process runs it directly
with `weft autopilot run`. This guide covers the operator surfaces: how to see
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
(usually a crashed TUI); the next runner will reclaim. `paused` is sticky
across restarts and means the autopilot is disabled — every runner is skipping
its pass — see "Enabling and disabling" below.

**Last pass error.** `last_pass_error` is the error the most recent pass
returned; the pass itself finished. `last_pass_error_kind` classifies it:
`provider_unavailable` (no cloud provider was usable — unreachable, or a
check timed out with status unknown), `canceled` (the pass was canceled or
ran out of time), or `error` (anything else). A runner that crashed records no
error at all: its slot goes `stale`. The daemon activity snapshot carries the
same pair as `autopilot.last_error` / `autopilot.last_error_kind`.

Paused autopilot is not paused sync. While autopilot is paused, weft does not
make new placement decisions, launch new rental instances, or auto-relaunch
orphaned jobs. Host sync still runs: explicit `weft sync`, daemon sync, and TUI
background sync can dispatch queued jobs whose host or live rental-instance
target is already known.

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

Every runner also replans at least once every 10 minutes regardless. This
backstop is not only there in case a wake-up is missed: some of what a pass
does is driven by a clock rather than by a change. Auto-cordons placed on hosts
whose source sync wedged are lifted once their retest window elapses, and
deferred checkpoint publishes become eligible again after their cooldown —
neither writes anything when its deadline passes. Host definitions also live in
YAML outside the database. The backstop bounds how late any of that can be.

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
