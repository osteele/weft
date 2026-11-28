# Agent-Oriented Workflows

Weft includes CLI and notification surfaces that are designed for coding agents
and other unattended automation. These features favor durable job-level state,
bounded waits, explicit exit codes, and machine-readable output so agents do
not need to infer scheduler health from local processes or ad hoc polling.

## Job-Level Monitoring

Use job-level commands as the primary contract:

```bash
weft status wj42 --wait
weft status wj42 wj43 wj44 --wait
weft info wj42
weft log wj42
```

`weft status --wait` blocks until the named jobs reach terminal states and exits
successfully only when they succeed. It is designed to replace shell polling
loops such as `while true; do weft status ...; sleep ...; done`.

If the daemon connection closes, `status --wait` reconnects and resumes from a
fresh snapshot. If the daemon is confirmed absent, the waiter starts it through
launchd or as a detached process. Concurrent waiters coordinate that start.
Recovery never stops a live daemon or deletes a socket whose state is unknown.

Each recovery episode has a 15-second budget, shortened by the remaining
`--wait-timeout`. This allows launchd's default 10-second respawn throttle plus
a five-second startup allowance; it is a policy limit, not a measured latency
guarantee. Only the first reconnect attempt in an episode may start a daemon.
Repeated connections that close before a snapshot are also bounded.

If recovery fails or the subscription breaks, the command logs the observation
failure and continues by polling remote status and the local database.
`--wait-timeout` bounds both phases together; reconnecting or switching to
polling does not reset it. A broken subscription does not change job state
or justify submitting the job again.

When a queued job is still waiting for placement or dispatch, `weft run`,
`weft status`, `weft status --wait`, and `weft info` print expectation lines:

```text
Normal range: rental placement commonly takes 5-40m and may retry 1-6 provider offers or launches
Action: wait; autopilot owns placement, monitor with weft status wj42 --wait
```

These lines are intentionally population-level guidance, not a job-specific
ETA. Job runtime estimates can be noisy, so the agent-facing contract is:
ordinary rental placement, launch, and retry states are not evidence of a stall
unless Weft reports a concrete blocker, terminal failure, or diagnostic action.

## Claude Code Channels

Claude Code channels let Weft push job events into an active Claude Code
session. After channel delivery is confirmed, an agent can submit work and keep
working instead of blocking on `status --wait`.

See [Claude Code Channels](claude-code-channels.md) for installation and the
event payload shape.

## Job Lifecycle Hooks

Use repeated `[[events.hooks]]` entries for durable machine-to-machine event
delivery. Each hook has a stable ID and an argument-vector command:

```toml
[[events.hooks]]
id = "review-ingest"
command = ["agent-review", "daemon", "hook"]
```

Weft writes one `weft-job-event/v1` JSON object to the command's standard input.
The object contains a stable `event_id`, the public `job_id`, a per-job
`event_sequence`, attempt ID and number, event kind and status, occurrence time,
project name and root, and the opaque submitter session. Commands run directly;
Weft does not pass the argument vector through a shell.

The hook returns one `weft-hook-ack/v1` JSON object on standard output. Its
`disposition` is one of:

- `handled`: processing completed.
- `ignored`: the event is intentionally outside this hook's scope.
- `retry`: processing should be attempted again, optionally after
  `retry_after_seconds`.
- `rejected`: the event is permanently invalid for this hook.

Delivery is tracked independently for each `(event_id, hook ID)`. A hook failure
does not block another hook or change job state. Pending delivery is durable and
at least once: a crashed or retrying hook can receive the same `event_id` again,
so consumers must commit idempotently before returning `handled`.

Weft kills a hook command after 10 seconds on an idle machine. When this
machine's 1-minute load average exceeds its CPU count, the limit stretches in
proportion, up to 60 seconds, so a hook slowed only by load can still
acknowledge. An invocation that exits nonzero, is killed at that limit, or
prints no valid acknowledgement counts as a failure. Failures back off
exponentially to about 17 minutes between attempts. Weft abandons a delivery
once its hook has failed 32 consecutive times and the event is more than 24
hours old: the delivery becomes `rejected`, and its recorded error begins
`weft abandoned delivery after`. Any acknowledgement, including `retry`,
resets the failure count.

A `retry` acknowledgement's `retry_after_seconds` is honored up to 5 minutes
and acts as a minimum: repeated retries of one delivery back off to about 2
minutes apart however short the requested delay, and a request above 5 minutes
is shortened to 5. A delivery still unresolved 7 days after its event is
abandoned whatever the hook answers, recorded as `rejected` with an error
beginning `weft abandoned delivery still pending`.

The resident Weft daemon retries due deliveries on each reconciliation pass,
spending at most about 30 seconds per pass on them, with each hook limited to
an equal share.
Its pass log reports `hooks=` (deliveries attempted), `hookdur=`, and
`hooks-deferred` when due deliveries were left for the next pass. A job's own
events are delivered as soon as its transition is recorded; other jobs'
pending deliveries wait for the daemon.
CLI completion does not drain the hook backlog or wait for hook acknowledgements.
Keep the daemon running to deliver pending retries.

### Legacy Job-Completion Command

The `[notifications] command` compatibility hook runs once per job reaching a
terminal status, with job context in environment variables: `WEFT_JOB_ID`,
`WEFT_JOB_STATUS`, `WEFT_JOB_EXIT_CODE`, `WEFT_JOB_DIR`,
`WEFT_JOB_DESCRIPTION`, `WEFT_JOB_HOST`, `WEFT_JOB_SUMMARY`, and
`WEFT_JOB_SESSION_NOTE`, and `WEFT_JOB_SUBMITTER_SESSION`.

The command runs only when the job's terminal transition dispatches it, and
the daemon never runs it later. If that dispatch fails or never happens, the
daemon closes the delivery an hour after the event: a failure is recorded as
`rejected` with the command's error, and a delivery that was never dispatched
as `ignored`.

`WEFT_JOB_SUMMARY` is only the job-completion fact and is safe to broadcast to
the project. `WEFT_JOB_SESSION_NOTE` is the project-scoped unprocessed count for
the submitting session; do not broadcast it to other recipients.

`WEFT_JOB_SUBMITTER_SESSION` identifies the agent session that submitted the
job, so a notifier can wake that one session instead of every session working
in the directory. Weft captures it at submit time from the first non-empty of
`CLAUDE_CODE_SESSION_ID`, `CODEX_THREAD_ID`, `AGENT_SESSION_ID` — override the
list, in priority order, with `[notifications]
submitter_session_env_vars`. The value is opaque to Weft: it is stored and
re-exported unchanged.

It is empty whenever no session can be identified — a job submitted from a
plain shell, or one recorded by a process that is not the submitter. A harness
that exports none of those variables can pass `weft run --submitter-session ID`
to record an explicit routing identity. Do not infer an owner from the
sessions present when a job finishes.

### Repairing a missing routing identity with `weft edit --submitter-session`

The database owner can attach an approved opaque session to a job with a NULL
or empty `submitter_session`:

```bash
weft edit wj42 --submitter-session "$CLAUDE_SESSION_ID"
```

The supplied ID is trimmed. An exact existing identity succeeds without
changing the row; a different nonempty identity or nonexistent job is an
explicit error. Weft does not infer ownership from source, project, or ancestry.

This local routing operation refuses other edit flags and edge job controls;
inherited global flags such as `--verbose` remain allowed. Status, source,
inputs, resources, budgets, attempts, placement, processed tags and timestamps
are unchanged. It performs no source capture or sync, retry, launch or AP reset.

The current `weft session unprocessed` inbox and future terminal events use
the attached identity. Historical lifecycle events retain their original
sessions and are not rewritten, backfilled or replayed; past legacy
notifications are not re-dispatched. The attachment records routing intent,
not proof of who submitted the job.

Submitter sessions beginning with `agent-review-daemon/` are reserved for
review-worker jobs. Weft records their lifecycle events for structured hooks
but skips the legacy notification command, preventing worker completion from
being mistaken for a user job notification.

With [agent-mail](https://github.com/osteele/agent-mail), an empty, unknown, or
ambiguous explicit `--session` is an error, not permission to broadcast. The
job and its completion remain in Weft for triage when a notification cannot
reach its owner:

```toml
[notifications]
  command = "agent-mail notify --from weft --project \"$WEFT_JOB_DIR\" --message \"$WEFT_JOB_SUMMARY\" --session \"$WEFT_JOB_SUBMITTER_SESSION\" --no-slack"
```

## Machine-Readable Commands

Several commands are intended for scripts and agents:

- `weft autopilot status --quiet` returns exit codes for idle, running, stale,
  and paused autopilot states.
- `weft autopilot status --json` exposes the same state as structured JSON.
- `weft session unprocessed --group-by project,session` returns the versioned
  all-sessions grouped inbox, including explicit unattributed-session and
  unknown-project-root buckets.
- `weft plan submit --wait <duration>` gives bounded execution for plan-driven
  batches.
- `weft status --wait --wait-timeout <duration>` gives bounded blocking
  behavior for agents that must eventually return control to the caller.

Prefer these first-class command modes over process-list inspection, provider
CLI polling, or repeated retries.

### Atomic fallback submissions

Use `weft run --if-online --json` when another scheduler owns the assignment
and Weft is only the preferred immediate path. Weft either dispatches to a
currently reachable inventory worker and returns a
`weft.run.receipt.v1` receipt, or exits unsuccessfully with a `not_accepted`
receipt for a confirmed refusal before admission (including a source-pin
failure, when no job was recorded) or a refusal whose provisional job was
successfully removed. The caller can use its fallback only when that receipt
confirms `not_accepted`; an error, missing receipt, or uncertain/post-admission
outcome alone is not permission to fall back. Receipts are not promised for
every command error.

Pass a stable external assignment ID with `--idempotency-key`; retrying that ID
returns the existing job instead of submitting a duplicate. If an outcome is
unknown and no further submission under that key should be accepted, use
`weft job fence --idempotency-key KEY`; it returns an existing job or
permanently fences the key. Run the fence on the host whose database admits the
job (for edge submissions, this is the hub). `weft job lookup` reports
`fenced: true` when a missing job is now final. Agent workers can be selected
with `--agent codex` (equivalent to
`--require-capability agent:codex`). Weft does not validate the name — `--agent`
accepts any string and prefixes `agent:`. Required capabilities are a hard
eligibility filter, so a name no host declares makes every target ineligible and
the job never places, rather than failing at submission. The names in use today
are `claude`, `codex`, `gemini`, `opencode`, and `kimi`.

Provisioned capabilities are explicit host configuration — weft does not probe
for them, so a capability a host does not declare is invisible to placement even
when the CLI is installed and authenticated there:

```toml
[hosts.studio]
capabilities = ["agent:codex", "agent:gemini", "agent:opencode", "agent:kimi"]
```

Capability admission is uncapped when `agent_concurrency` is absent. The queue
runner still applies its CPU, NVIDIA GPU, exclusive-job, and benchmark gates.
Add limits only when the authenticated worker pool needs a bound independent
of those execution gates:

[hosts.agent-worker.agent_concurrency]
"*" = 4
codex = 2
gemini = 1
opencode = 1
kimi = 1
```

The `"*"` entry caps all authenticated-agent jobs together; named entries add
stricter per-CLI limits. Queued, starting, running, and paused jobs consume
slots so admission reserves worker capacity before execution.

The receipt contains the job ID, placement decision, selected host, immutable
source pin, immediate-acceptance flag, and deduplication status. Human progress
and warnings remain on stderr so stdout stays parseable JSON.

## Plans

YAML job plans are shaped for agent emission as well as human editing. They let
an agent describe a batch, dependencies, runtime metadata, and expected outputs
in one file instead of issuing many loosely-related commands.

See [Job Plans](../reference/job-plans.md) for the plan format.

## Agent-Safe Instance Operations

For workflows that intentionally create or move jobs to rentals, use explicit
non-interactive flags:

```bash
weft start instance --jobs wj42 --yes
weft move wj42 --new --yes
```

These commands still leave lifecycle ownership with Weft: launch retries,
bootstrap failure detection, job requeueing, grace periods, and teardown are
tracked in the database and surfaced through `weft status`, `weft info`, and
`weft instance audit`.

## Recommended Agent Loop

1. Submit work with `weft run`, `weft plan submit`, or a workflow-specific
   command.
2. Capture the returned job IDs.
3. If channel notifications are active, continue other work and react to pushed
   terminal events.
4. Otherwise, use one `weft status <ids> --wait` call, optionally with
   `--wait-timeout`.
5. Use `weft info`, `weft log`, `weft diagnose`, and `weft artifact` only when
   status reports a concrete failure, blocker, or completed result.

Do not treat unplaced jobs, provider retries, launch replacement, or script log
retry/backoff as infrastructure failure by themselves. Weft records those states
so agents can wait at the job level instead of intervening manually.
