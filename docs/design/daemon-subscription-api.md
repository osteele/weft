# Daemon Subscription API

The daemon subscription API is Weft's long-term local live-state boundary.
It is a Unix-domain-socket protocol used by trusted local clients such as
the CLI, TUIs, a web bridge, and macOS companion apps.

The API is intentionally local-only. Remote and mobile clients should talk to
a small authenticated bridge on the Mac, not directly to the socket.

## Layering

Weft keeps separate boundaries for separate responsibilities:

1. **Core services** own validation, database mutations, and reconciliation.
2. **Daemon subscriptions** own live-state fanout and repeated reads.
3. **CLI JSON/JSONL** is the stable scripting surface, backed by daemon
   subscriptions where available.
4. **Web, menu-bar, and mobile bridges** adapt daemon subscriptions to
   HTTP/WebSocket or platform-native notifications.
5. **TUIs** should become daemon subscribers for live state while keeping UI
   state local to Bubble Tea models.

SQLite remains an internal source of truth, not an integration contract.
External local projects should use CLI JSON/JSONL or the versioned daemon
subscription described below. Remote clients should use an authenticated
bridge rather than access SQLite or the Unix socket directly.

## Canonical read-only job feed

Local GUI consumers should use the versioned `activity` subscription rather
than query SQLite or repeatedly spawn `weft job list`. The canonical request
is one newline-terminated JSON object sent to `~/.cache/weft/daemon.sock`:

```json
{
  "type": "subscribe",
  "client_pid": 12345,
  "subscribe": {
    "resource": "activity",
    "follow": true,
    "include_delta": true,
    "include_status_line": true,
    "include_formatted": false,
    "max_event_bytes": 67108864
  }
}
```

This is a cached/no-sync read: handling the subscription reads local database
state and does not contact hosts or providers. The first
`subscription_snapshot` is a complete initial snapshot. Later snapshots carry
the complete current active-job map plus an optional delta.

Disconnecting cancels producer-dependency reads owned by that subscription.
Subscribers sharing a project can rebuild after an earlier owner disconnects.
An abandoned build cannot replace healthy shared inputs or publish a partial
snapshot to another subscriber.

`subscription_ready` is returned immediately, but the first
`subscription_snapshot` is not prompt: the daemon starts building it when the
subscription opens and emits it when that build finishes. The build's cost
scales with the activity snapshot and with machine load, and is
not bounded by the heartbeat interval — first-snapshot latencies of tens of
seconds have been measured on a large database under heavy load. **Clients
must not set a deadline on the first snapshot that is shorter than the
heartbeat interval**, and should treat a slow first snapshot as normal rather
than as a failed subscription. `subscription_ready` is the signal that the
subscription was accepted; it says nothing about when data will arrive.

The daemon emits a snapshot when the stable payload changes; an idle feed is
kept fresh by a full-snapshot heartbeat every 45 seconds (see the activity
resource below).
The daemon does not infer an agent session from its inherited environment.
Activity subscriptions therefore report the unprocessed scope as `unscoped`
and omit inbox rows rather than presenting a global or reassuringly empty
session inbox. Agent status lines should use the versioned
`weft session unprocessed` query. Consumers may still add
`"project": "<name>"` to scope the rest of the activity snapshot.

The feed's rows are time-bounded by active jobs, active instances, and the
14-day unprocessed inbox. Its serialized frames are additionally bounded by
the negotiated `max_event_bytes`. Clients should reconnect after daemon
restart and replace their local model from the new initial snapshot.

## Transport

The daemon listens on a Unix domain socket under `~/.cache/weft/daemon.sock`.
Each connection carries one JSON request followed by a newline. Subscription
requests keep the connection open and stream newline-delimited JSON events
until completion, timeout, daemon shutdown, or client disconnect.

The daemon closes the subscription when the client closes the socket. Clients
should reconnect rather than polling SQLite directly.

Socket observation is non-destructive. A client or status probe never unlinks
the socket after an unknown or transient dial failure. Only daemon startup,
while holding the singleton process lock, may remove a path whose refusal is
confirmed stale. If the recorded daemon PID is live but the pathname is
missing, lifecycle control restarts the daemon to recreate it.

After a lost job subscription, recovery starts a daemon only when the endpoint
is missing or refuses connections, the recorded PID is absent or returns
`ESRCH`, and the singleton process lock is available. A separate recovery lock
serializes concurrent waiters through process start and endpoint readiness.
A live PID, held process lock, unreadable identity, unrecognized socket
protocol, or failed probe is insufficient authority to start or stop a process.
Recovery never invokes binary replacement or socket removal.

The recovery budget is 15 seconds (launchd's documented default 10-second
`ThrottleInterval` plus a five-second startup allowance), capped by the
caller's remaining job-wait deadline. Connection establishment and subscription
readiness share that budget; a successful subscription retains the job-wait
deadline rather than the shorter connection deadline. The first reconnect in
an episode may initiate recovery, with at most one process-start request.
Transient connection failures retry with backoff within that budget.
Three consecutive subscriptions that reach readiness but close before a
snapshot exhaust the retry allowance.
A fresh snapshot resets the episode. Exhaustion ends daemon observation: the
caller logs the observation failure and falls back to remote status sync and
database polling under the original job-wait deadline. Observation failure
does not mutate job state.

## Cached daemon observations

`{"type":"health","client_pid":12345}` requests one read-only response:
`{"type":"health","api_version":1,"health":{...}}`.
The `health` payload is the version-1 shape exposed by
`weft daemon health --json`; it is checked by `HealthSnapshot.Validate`.
This request is independent of subscriptions and closes after its response.

The owner caches loop transitions in memory. Reads take no SQL connection
and trigger no host, provider, or resource probe. `captured_at` is response
time, while `loop.observed_at` records the cached transition;
`loop.age_ns` measures its age without refreshing it. `generation` advances
on transitions, not reads. A missing observation is null with an explicit
unknown reason and generation zero.

Source identity names the responding daemon: `kind=local_daemon_cache`, PID,
nullable version and executable, and nullable `reported_started_at` in Unix
seconds. The reported timestamp is not a native kernel process-start
reference and grants no process-control authority.

`loop.state=working` includes the current iteration's pass and wake-state
observation. `waiting` means the iteration reached its wait boundary.
`current_iteration` and `last_completed_iteration` carry separate numbers,
timestamps, and nullable nanosecond durations. Completion is not an operation
success verdict. Reversed clocks produce null age or duration with
`clock_reversed`. These observations do not establish provider or job health.
An older daemon without this operation returns an error; clients must retain
unknown health rather than replace it with a successful database read.

## Request

```json
{
  "type": "subscribe",
  "client_pid": 12345,
  "subscribe": {
    "resource": "job_status",
    "job_ids": [1531],
    "timeout_seconds": 3600,
    "poll_seconds": 1
  }
}
```

Common fields:

| Field | Meaning |
| --- | --- |
| `type` | Must be `subscribe`. |
| `client_pid` | Local client PID for diagnostics. |
| `subscribe.resource` | Subscription resource name. |
| `subscribe.timeout_seconds` | Optional subscription deadline. |
| `subscribe.poll_seconds` | Optional minimum polling interval; default is one second. |
| `subscribe.follow` | Resource-specific flag to keep streaming after idle state. |
| `subscribe.include_delta` | Resource-specific flag to include transition deltas. |
| `subscribe.include_status_line` | Resource-specific flag to include deterministic summary counts. |
| `subscribe.include_formatted` | Activity-only flag for formatted duplicates; omitted means true for v1 compatibility. |
| `subscribe.max_event_bytes` | Activity-only requested frame ceiling; the ready event reports the accepted value. |
| `subscribe.submitter_session`, `subscribe.project_root` | `scoped_jobs` scope; both required. |

## Events

Every subscription first emits a ready event:

```json
{
  "type": "subscription_ready",
  "api_version": 1,
  "resource": "job_status",
  "subscription_id": "12345:..."
}
```

Snapshot events use the same v1 job snapshot shape as CLI watch JSONL:

```json
{
  "type": "subscription_snapshot",
  "api_version": 1,
  "resource": "job_status",
  "subscription_id": "12345:...",
  "snapshot": {
    "type": "snapshot",
    "timestamp": "2026-04-27T10:30:00Z",
    "jobs": [
      {
        "job_id": "wj1531",
        "id": 1531,
        "status": "running",
        "host": "cool30",
        "project": "structural-probes",
        "instance_id": 1542,
        "exit_code": null
      }
    ]
  }
}
```

Completion uses `done` and may include the final snapshot:

```json
{
  "type": "done",
  "api_version": 1,
  "resource": "job_status",
  "subscription_id": "12345:...",
  "snapshot": {"type": "snapshot", "timestamp": "...", "jobs": []}
}
```

Errors use `error`:

```json
{
  "type": "error",
  "resource": "job_status",
  "subscription_id": "12345:...",
  "error": "context deadline exceeded"
}
```

Clients must ignore fields they do not understand. New fields may be added to
API version 1, but existing v1 fields must not be renamed or removed without a
major-version bump.

## Resources

### `job_status`

Watches specific jobs by numeric ID.

Request fields:

| Field | Meaning |
| --- | --- |
| `job_ids` | Required numeric job IDs. |
| `timeout_seconds` | Optional wait deadline. |

The subscription emits a snapshot whenever the effective status payload changes.
It emits `done` once all watched jobs are terminal.

### `project_watch`

Watches active jobs plus recent terminal jobs, optionally filtered by project.
This is the daemon-side data boundary for `weft project watch` and future
project-oriented TUIs.

Request fields:

| Field | Meaning |
| --- | --- |
| `project` | Optional exact project label. |
| `recent_seconds` | Recent terminal-job window; default is 24 hours. |
| `follow` | When true, continue streaming while idle. |

The subscription emits a snapshot whenever the job payload changes. If
`follow` is false, it emits `done` when there are no active jobs.

### `scoped_jobs`

A change signal for the jobs one agent session submitted from one project
root: the rows a session-scoped dashboard (`weft tui --session <id> --project
<root> --read-only`) shows. It carries no job rows. A client that reads the
database itself re-reads when the version changes, rather than watching the
database file and waking on every unrelated write.

Request fields:

| Field | Meaning |
| --- | --- |
| `submitter_session` | Exact stored submitter session. Required. |
| `project_root` | Exact stored project root. Required. |

Each `subscription_snapshot` carries a `scoped_jobs` object:

| Field | Meaning |
| --- | --- |
| `version` | Opaque. Changes when any column of any scoped job's `job_status` row changes, or when a job enters or leaves the scope. Clients compare it for equality only. |
| `job_ids` | Scoped job IDs in ascending order. |
| `observed_at` | RFC3339 time of the check that produced `version`. |

The first snapshot follows `subscription_ready`. After that the daemon emits
only when `version` changes. It checks when the database changes, using one
file watcher shared by every subscription, and also every 30 seconds, so a
missed file event delays a change by at most that long. An idle subscription
re-emits its last snapshot unchanged, `observed_at` included, one heartbeat
interval (45 seconds) after the last emission; as with `activity`, clients
treat silence beyond a few intervals as a lost daemon.

Fingerprint checks use a single read-only connection separate from the
placement and writer pool. The query selects attributed job IDs before
expanding the status view. Database-change wake-ups are coalesced to at most
one check per second per subscription; each query has a five-second context
covering connection wait and execution. A failed check emits an error and
ends the stream. Clients retain their last observation and reconnect rather
than interpreting that failure as an empty scope.

### `activity`

Streams the richer activity model used by `weft narrate`. This is the daemon
boundary for status surfaces that need semantic state rather than raw job rows.

Request fields:

| Field | Meaning |
| --- | --- |
| `project` | Optional exact project label. |
| `include_delta` | Include a `narrate.Delta` against the previous emitted snapshot. |
| `include_status_line` | Include deterministic status-line counts and unprocessed inbox counts. |
| `include_formatted` | Include `formatted_snapshot` and `formatted_delta`; defaults to true. Native clients should request false. |
| `max_event_bytes` | Requested serialized NDJSON frame ceiling, including the newline delimiter. Zero uses 64 MiB; larger values are clamped to 64 MiB; nonzero values below 1 KiB are rejected. |
| `follow` | When true, continue streaming while idle. |

Activity events use the same outer `subscription_snapshot` envelope and carry
an `activity` payload:

```json
{
  "type": "subscription_snapshot",
  "api_version": 1,
  "resource": "activity",
  "subscription_id": "12345:...",
  "activity": {
    "snapshot": {
      "time": "2026-04-27T10:30:00Z",
      "jobs": {},
      "instances": {
        "7616": {
          "id": 7616,
          "status": "running",
          "activity_status": "finalizing",
          "phase": "post_job_uploads_drained:6399",
          "provider": "vastai"
        }
      },
      "autopilot": {"state": "idle"}
    },
    "delta": {},
    "status_line": {
      "running_jobs": 1,
      "queued_jobs": 2,
      "active_instances": 1,
      "autopilot_state": "idle"
    },
    "runaway_breakers": [
      {
		"scope": "campaign 42, project=augur",
		"campaign_id": 42,
		"project": "augur",
		"reason": "repeated_infrastructure_failures_without_progress",
		"tripped_at": "2026-04-27T08:30:00Z",
		"chain": 1,
		"orphaned": 2,
		"infra_failures": 3,
		"spend_cents": 125,
		"window": "24h0m0s"
      }
    ],
    "unprocessed": {
      "completed": 1,
      "failed": 0
    },
    "unprocessed_jobs": [
      {
        "id": 1532,
        "status": "completed",
        "project": "structural-probes",
        "command": "python eval.py",
        "exit_code": 0
      }
    ],
    "formatted_snapshot": "{\"at\":\"...\",\"jobs\":[]}",
    "formatted_delta": "1 job added."
  }
}
```

For instance rows, `status` is the authoritative persisted launch lifecycle.
`activity_status` is the stable semantic state for display clients and may
refine a live `running` launch to `finalizing` or `self_destructing`. `phase`
is the raw agent observation included for provenance and diagnostics; clients
must not mechanically parse it to recreate Weft's activity semantics. Terminal
launch status always wins over a stale live phase.

Activity snapshots are emitted on change. When nothing changed, the daemon
still re-emits a full snapshot one heartbeat interval (45 seconds, subject to
normal timer slack) after the last emission of any kind — change or
heartbeat. The heartbeat is independent of payload construction: builds run in
a worker goroutine, so a build slower than the heartbeat interval cannot
silence the feed. A heartbeat re-emits the last built payload **unchanged** — in
particular `snapshot.time` is not refreshed, because clients derive data age
from it; the heartbeat proves the daemon is alive while the preserved
timestamp tells the truth about how old the data is. Before the first build
completes there is no payload to re-emit, so heartbeat ticks emit nothing
(the client already has `subscription_ready`). A client may
therefore treat silence beyond a small multiple of the heartbeat interval
(for example two or three intervals) as staleness: the daemon is gone, the
socket broke, or the subscription died.

The structured `snapshot`, `delta`, and `status_line` fields are for native
clients. `runaway_breakers` is omitted when no breaker is active; a non-empty
collection means autopilot has stopped automatic relaunches in at least one
scope visible to the subscription. `tripped_at` is the stable timestamp clients
can use to distinguish a fresh trip from an old one without requiring
per-second payload updates. `reason` is either
`repeated_launch_failures_without_progress` or
`repeated_infrastructure_failures_without_progress`. Project-filtered
subscriptions include matching project scopes and global (`project=<all>`)
scopes. When the unprocessed scope is attributable, `unprocessed_jobs`
contains the recent terminal-job rows that correspond to the `unprocessed`
counts. An unscoped daemon payload carries no such rows. The formatted fields match the compact
prompt inputs used by `weft narrate`, so the CLI can sit on the same daemon
resource without recreating DB queries in the command process.

The activity ready event includes the accepted `max_event_bytes`. Every
subsequent activity snapshot or done event fits that ceiling. API v1 preserves
its complete-snapshot guarantee: it never truncates rows or emits a partial
snapshot to satisfy the limit. If a complete event would be too large, the
daemon instead sends a terminal error and closes the subscription:

```json
{
  "type": "error",
  "api_version": 1,
  "resource": "activity",
  "subscription_id": "12345:...",
  "error_code": "frame_too_large",
  "error": "activity event is 70000000 bytes, exceeding negotiated maximum 67108864",
  "event_bytes": 70000000,
  "max_event_bytes": 67108864
}
```

That error is not a continuation token. The client begins a new subscription,
discarding its previous model and replacing it from the next complete initial
snapshot. It can reduce the payload with a `project` filter or
`include_formatted: false`. If the structured snapshot still exceeds the hard
ceiling, API v1 cannot represent it; pagination requires a future major API
contract rather than silently weakening v1 completeness.

The daemon refreshes runaway-breaker state at most once every five seconds and
shares that result across activity subscribers. This bounds the lifecycle-event
query cost while keeping trip and reset notifications prompt.

### Activity job schema (API v1)

Both `activity.snapshot.jobs` and `activity.unprocessed_jobs` use the same job
object. Snapshot jobs are keyed by numeric ID; each object also contains `id`.

| Field | Meaning |
| --- | --- |
| `id` | Stable numeric logical-job ID. Display it as `wj<id>`. |
| `status` | Status stored in SQLite. This is retained for audit and compatibility. |
| `effective_status` | Status clients should render; applies the documented pending-intent/unplaced refinement from `Job.EffectiveStatus()`. |
| `project` | Stored project label. |
| `submitter_session` | Opaque agent-session ID of the process that submitted the job, as recorded by Weft; omitted when none was recorded. Consumers must not treat it as a resolved agent-mail name. |
| `project_display_name` | The project's short display name, from the user config's `[project_short_names]` or the project's `.weft.toml` `[project] short_name`; omitted when the project has none. Display only: show it in place of `project` and fall back to `project` when absent. Filters, copy payloads, and actions use `project`. Present on snapshot jobs, delta jobs, and `unprocessed_jobs`. |
| `host` | Current host target, when assigned. |
| `instance_id` | Numeric rental-instance ID, when assigned. |
| `description` | Effective description: user text, generated text, then command fallback. |
| `command` | Compatibility command summary, capped at 200 bytes. |
| `command_full` | Complete effective command; new consumers should prefer this field. |
| `tags` | Stored job tags. |
| `gpu` | Assigned device indices when known, otherwise the requested GPU class. |
| `gpu_class`, `gpu_mem_gb` | Structured requested GPU constraints. |
| `exit_code` | Process exit code when known. |
| `start_time` | Unix seconds at authoritative execution start. It is never a placement or queue timestamp. |
| `end_time` | Unix seconds at terminal completion when known. |
| `placement_bucket` | Current semantic display bucket (`running`, `paused`, `placing`, `launching`, `queued`, `unplaced`, `completions`, `failures`, or `killed_canceled`). |
| `placement_at` | Unix seconds at the start of the current placement condition. Omitted outside a timestamped placement condition. |
| `placement_reasons` | Prose explaining why the job is currently unplaced, built by the planner and the pass. Display-only: its wording can change at any time and clients must not parse it. Clients that need structure should read `placement_diagnosis` and fall back to this field only when that is absent. |
| `state_since` | Best authoritative Unix timestamp for the current `placement_bucket`: execution start for `running`, placement/queue epoch for placement buckets, and end time for terminal buckets. Omitted when Weft did not record a matching transition timestamp (notably some paused/legacy rows). |
| `queue_wait` | What a job that has not started is waiting for: `unplaced` (no target yet; placement owns it), `target_gated` (the assigned target reported a gate for the current attempt in its latest queue observation, carried in `queue_blocked_reason`), `awaiting_dispatch` (assigned to an inventory host or rental that has not been observed holding the current attempt; assignment or a published queue request alone does not count), `awaiting_start` (the target was observed holding the current attempt and has not reported it started; this is no fresher than the host's `last_synced_at`), or `external`. Omitted for jobs not waiting to start, and for an inventory job whose gate is unknown: its latest queue observation did not name the attempt the reported reason belongs to (SSH-transport hosts report pending jobs without one). |
| `source` | Bounded source provenance: working directory, source identity and pinned-snapshot hashes, source roots, and VCS revision/change ID/dirty flag. Blob manifests and storage keys are intentionally excluded. |

### Activity hosts and autopilot fields (API v1)

`snapshot.hosts` maps each inventory host targeted by an active job to
`{"last_synced_at": <unix seconds>}`, the last time a sync observed every
active-job status on that host, or `0` when none is recorded. Host contact that
observes no job status (repair-mode work, deferred queue operations) does not
advance it. A job's status on that host is no fresher than this. The map is omitted when the sync record could not be read;
clients must treat an absent map as unknown, not as fresh.

`snapshot.autopilot.consecutive_failed_passes` counts autopilot passes in a
row that returned an error, including the latest; it is omitted (0) after a
pass that returned none. `last_error` and `last_error_kind` describe the latest
of those passes.

### `placement_diagnosis` (schema 1)

`placement_diagnosis` is a structured, versioned explanation of why an
unplaced job is blocked, carried on the persisted blocker and surfaced on the
activity job object. Unlike `placement_reasons` it is a contract: clients may
read its fields and match its codes. The contract's one universal rule is
**omitted means unknown**: a field is left out unless a construction site
recorded it from an authoritative source, and it is never filled in by parsing
prose. Clients must treat an absent field as unknown, not as zero or false.

```json
{
  "schema": 1,
  "category": "no_offers",
  "summary": "…",
  "search": {
    "gpu_class": "A100", "vram_gb_min": 80, "disk_gb_min": 60,
    "num_gpus": 1, "reliability_min": 0.95, "driver_min": 570,
    "cuda_min": "12.8", "provider": "vastai", "offers_found": 14
  },
  "filter_stage": "vram",
  "survival": {"threshold": 0.4, "best_rejected": 0.397},
  "rejected_instances": [
    {"instance_id": "wi3022", "label": "RTX 4090 24GB",
     "reason": "gpu_class_mismatch", "detail": "GPU class mismatch: job=A100 instance=RTX 4090"}
  ],
  "incident_fingerprint": "vastai/search-offers/empty-result:no-offers",
  "structural": false,
  "structural_basis": "…"
}
```

| Field | Meaning |
| --- | --- |
| `schema` | Always `1` today. Bumped on an incompatible change; additive fields keep the number. |
| `category` | Stable snake_case code for the authoritative blocker; omitted when no site could classify it. Codes: `no_offers` (the provider search completed and returned nothing, or every offer was filtered out), `offer_fetch_unavailable` (market unknown: the provider search failed or no cached snapshot existed), `instances_incompatible` (reserved for a blocker where reuse was the only avenue considered; not currently emitted), `rental_headroom` (the run-rate/budget gate), `backoff` (a retry cooldown), `precondition` (a database-observable gate: dependency, checkpoint publish pending, inventory awaiting host, paused). |
| `summary` | The one-sentence prose summary, mirroring `placement_reasons`' lead line. |
| `search` | The launch search the planner ran for the job's own group: `gpu_class`, `vram_gb_min`, `disk_gb_min`, `num_gpus`, `reliability_min`, `driver_min`, `cuda_min`, `provider` (only when pinned). Zero-valued members are omitted. `offers_found` is the raw provider count and is present only when the search actually completed — a failed or never-run search omits it (unknown is not zero). |
| `filter_stage` | When offers existed but filtering removed them all, the stage that emptied the set. Codes, in pipeline order: `platform`, `authorized_target` (outside the jobs' authenticated execution-target grants; no memory check ran), `sku_memory`, `vram`, `gpu_count`, `host_ram`, `interconnect`, `cuda`, `provider_driver`, `forward_compat_driver`, `torch_arch`, `hourly_rate_cap`, `survival`. Named only when that stage removed offers and left none; omitted when the search returned zero raw offers or no stage shows that evidence. |
| `survival` | Present only when `filter_stage` is `survival`: `threshold` is the survival floor applied to the job's launch group, and `best_rejected` the highest predicted survival among the offers it rejected. Launch groups are keyed on each job's survival override, and an explicit per-job override replaces the default even when lower, so setting this job's floor at or below `best_rejected` admits that offer on the next pass. |
| `rejected_instances` | Running instances that refused the job: `instance_id` (display id, `wi<n>`), `label` (the instance's GPU description, when the capacity record has one), `reason` (stable code, below), `detail` (the prose from the same verdict). |
| `incident_fingerprint` | The incident coalescing key, mirroring the structured blocker's fingerprint. |
| `structural` | Tri-state. Omitted when Weft cannot prove either direction. `true` only where Weft can prove that waiting cannot help under the current job spec and config: the job's per-GPU memory floor exceeds every catalogued GPU its class matches (resolved as placement resolves classes, so families and generations count every part they cover). An unrecognized class is not proof: the catalog is incomplete, and an uncatalogued part can still be offered. `false` only where the blocker is by construction transient: `offer_fetch_unavailable` and `backoff`. Market emptiness is never structural — an offer for a catalogued class can appear. |
| `structural_basis` | The proof for a `structural` value; always present when `structural` is present. |

Rejected-instance `reason` codes, one per mismatch axis of the reuse
matcher. Returns on the same axis share a code and are told apart by
`detail`: `machine_affinity_unknown`, `machine_affinity_mismatch`,
`distinct_group_machine_unknown`, `distinct_group_machine_held`,
`provider_mismatch`, `spend_ceiling_missing`, `spend_ceiling_exceeded`,
`time_ceiling_missing`, `time_ceiling_exceeded`, `instance_type_mismatch`,
`cloud_type_requires_runpod`, `cloud_type_unknown`, `cloud_type_mismatch`,
`image_incompatible`, `cpu_cores_unknown`, `cpu_cores_insufficient`,
`host_ram_insufficient`, `interconnect_mismatch`, `gpu_class_mismatch`,
`gpu_count_insufficient`, `gpu_memory_insufficient`, `compute_cap_unknown`,
`compute_cap_too_new`, `compute_cap_too_old`, `cuda_compatibility_unknown`,
`cuda_compatibility_insufficient`, `compatibility_mismatch`,
`premium_accelerator_mismatch`, `disk_insufficient`,
`grace_period_too_short`. New codes may be added; existing codes are not
reused or renamed.

Durations are intentionally absent. Clients calculate elapsed or state age from
the snapshot's RFC3339 `time` and the applicable Unix timestamp. In particular,
clients must not treat `placement_at` as execution start: use `start_time` for
execution elapsed time and `state_since` for the age of the current display
bucket.

All fields added to API v1 are additive. Clients must continue ignoring unknown
fields. A field with unknown evidence is omitted rather than populated from a
timestamp with different semantics.

## Compatibility

The older `watch_jobs` request remains supported for legacy clients.
`weft status --wait` uses `subscribe` with `resource: "job_status"`. It
reconnects after EOF, preserves the pending job set and absolute wait deadline,
and consumes the replacement subscription's initial snapshot.

CLI JSON/JSONL remains the recommended external process boundary. Over time,
those commands should prefer daemon subscriptions internally and retain direct
database fallback only for resilience.
