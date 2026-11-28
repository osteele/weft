# Network Resilience

Weft keeps jobs alive and observable while laptops change networks, SSH servers
become temporarily unavailable, and VPN connections drop.

## Persistent execution

Remote runners own job processes independently of the control machine.
macOS queue runners use a per-user LaunchAgent when the runner account has a
GUI login; Linux and no-GUI macOS hosts use a tmux fallback. Dispatched jobs survive:

- Local SSH disconnects
- Laptop sleep / network changes
- Dropped VPN tunnels

Metadata, PID files, log files, and status files are written to
`~/.cache/weft/logs/` on the host so that the CLI can reconstruct the job
state even if it was restarted elsewhere.

Rental agents and R2-enabled inventory runners continue publishing outputs
while the control machine is offline. Direct-SSH inventory hosts retain their
outputs for synchronization after reconnection.

## Connection-aware job submission

When you start a job (`weft run` or `weft job start`), the CLI
records the job locally before touching the remote host. Hostless `weft run`
uses recent database host state when it can, then leaves slow live probing,
rental reuse, instance creation, and SSH dispatch to the daemon/autopilot. If
recent host state is stale, the command returns with placement pending instead
of blocking on SSH.

After successful local admission, execution-host connectivity failures can leave
queue publication deferred. Host synchronization can replay the retained queue
intent when the host becomes reachable. Source pinning is a separate prerequisite
and can require R2 network access before a durable job ID is allocated.

Queue-entry replay and runner startup are separate. Ordinary `weft sync` can
restore entries without starting a stopped runner. Startup requires an
already-running supervisor, a daemon pass configured to start runners,
`weft sync --full`, or an explicit `weft queue start HOST`.

Queued jobs that are manually started via `weft job start` use the same
mechanism. If the host goes down while removing the entry from the queue file,
the CLI records exactly what happened and replays it later.

## Syncing

Host synchronization reconciles recorded job and queue intents with remote
observations when connectivity returns. This is not a durable replay mechanism
for every remote command. Queue-runner controls such as `weft queue stop` require
live connectivity; an inspection failure returns an error without saving a
deferred stop. Do not assume a later sync will perform a failed control command.

## Monitoring while offline

Blocking commands (`weft status --wait`, `weft plan submit --wait`)
now treat intermittent SSH failures as informational instead of fatal:

- When a host drops, the CLI prints `Connection to HOST is unavailable. Polling
  will continue...` and keeps waiting.
- When the connection returns, it prints `Connection to HOST restored. Resuming
  monitoring.` before reporting fresh statuses (unless the job already finished,
  in which case you only see the final result).

This makes it safe to start a wait on one network and finish it on another;
the CLI always falls back to the local database and periodically re-syncs when
possible.

## Offline logs

Completed logs are mirrored into `~/.cache/weft/logs/` so `weft log`
and the TUI can show cached output while offline. SSH completion-log capture
uses the configured size limit; cloud result-log imports can exceed it.
`weft sync` refreshes the cache and prunes expired files. Cache hits avoid SSH.

## Recovering job status

`weft sync` continuously reconciles local records with the remote host:

- Uses runner/process evidence and recorded completion captures to reconcile execution outcomes; unavailable observations remain unknown.
- Records terminal outcomes and exit codes: successful executions become
  `completed`; nonzero exits or failed supported semantic results become `failed`.
- Updates `start_time` from metadata if the queue runner launched the job.

Because the job record lives locally, you can always inspect, search, or clean
up jobs even while offline. The next sync run will fold in remote changes once
the host is reachable again.

## Summary

Weft expects unreliable networks. Jobs can keep running remotely, supported job
and queue intents survive connectivity loss, and sync/watch commands distinguish
unobserved state from confirmed outcomes. Some control operations still require
live access, and queue replay does not by itself guarantee runner startup.
