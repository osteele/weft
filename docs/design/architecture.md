# Weft Architecture

This document describes the architecture and design of weft. Current operation
uses local CLI/TUI placement and durable remote agents.

Per-subsystem deep dives live in [docs/architecture/](../architecture/):
[placement](../architecture/placement.md),
[sync](../architecture/sync.md),
[job lifecycle](../architecture/job-lifecycle.md), and
[instance lifecycle](../architecture/instance-lifecycle.md).

## Overview

Weft is a workload scheduler for GPU compute clusters. It has two main runtime
components:

1. **CLI / TUI** (laptop) — places jobs, dispatches work, syncs status, monitors progress
2. **Go agent** (each remote host) — autonomous queue runner with GPU management

```
┌─────────────────────────────────────────────────────────────────────┐
│                       Laptop (CLI / TUI)                             │
├─────────────────────────────────────────────────────────────────────┤
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────────────┐  │
│  │   CLI (cmd)  │───▶│   Database   │    │   Config (YAML)      │  │
│  │              │    │   (SQLite)   │    │   Host Inventory     │  │
│  └──────┬───────┘    └──────────────┘    └──────────────────────┘  │
│         │                                                           │
│         │ Placement, sync, SSH dispatch                             │
│         ▼                                                           │
├─────────────────────────────────────────────────────────────────────┤
│                      Remote Host(s)                                  │
├─────────────────────────────────────────────────────────────────────┤
│  ┌──────────────┐    ┌──────────────┐                              │
│  │  Go Agent    │───▶│   Job Logs   │                              │
│  │  (weft-agent)│    │   (.log)     │                              │
│  └──────────────┘    └──────────────┘                              │
└─────────────────────────────────────────────────────────────────────┘
```

The CLI/TUI performs placement scoring and dispatch; remote agents continue
running already queued jobs when the laptop disconnects.

### Facades vs Core

The CLI and TUI share operations in `internal/ops` for job control and remote
reconciliation. Some workflows, including restart overrides and fresh-attempt
creation, own their database transactions in the CLI. Shared operations reduce
duplication but do not cover every mutation. See
[CLI, TUI, and Core Responsibilities](facade-core.md) for the responsibilities
split.

Live monitoring is moving behind a daemon subscription boundary. The local
daemon exposes a versioned Unix-socket subscription API for repeated reads and
watch fanout, while CLI JSON/JSONL remains the stable external scripting
surface. See [Daemon Subscription API](daemon-subscription-api.md).

### Local Mutation Boundary

The local SQLite database remains the correctness boundary for writes. CLI
commands, the TUI, daemon socket handlers, autopilot, and sync code may all
write to the same database; correctness comes from SQLite transactions, WAL
serialization, busy-timeout retry loops, and operation-level idempotency. The
daemon does not own every database write.

The daemon's `WriteExecutor` serializes mutation requests that arrive through
the daemon socket, currently job submission and tag updates. This keeps socket
handlers from competing with each other for SQLite's single writer slot, but
it does not order direct CLI writes or daemon-internal autopilot/sync writes.
Multi-step CLI mutations that must not be observed halfway through, such as
`weft restart`, must use an explicit transaction around their local database
updates and must not hold that transaction across SSH, provider, or R2 calls.

## Job States

Every job lives in the local SQLite database and transitions through a finite
set of states. The CLI records each transition so commands such as `status`,
`list`, and `sync` can reason about progress even when the host is offline.

| State       | Description                                                                 |
|-------------|-----------------------------------------------------------------------------|
| `starting`  | The runner is preparing the admitted attempt and its runtime. |
| `running`   | The runner-owned command process is executing. |
| `completed` | Job exited successfully and no supported declared semantic result failed. |
| `dead`      | Failed to start, or orphan/stuck-job recovery marked the attempt dead without a usable completion outcome. |
| `failed`    | Process or declared worker result failed, or completion evidence was missing. |
| `killed`    | Job was terminated in response to an explicit user action.                  |
| `canceled`  | User explicitly canceled queued or active work. |
| `queued`    | Job was added to a remote queue and awaits the queue runner.                |
| `paused`    | Execution is suspended and can be resumed. |
| `skipped`   | A prerequisite or execution policy prevented the command from running. |
| `unresolved` | Execution evidence requires reconciliation before an outcome can be confirmed. |
| `draft`     | Job saved locally but not yet submitted to a remote host.                   |
| `pending_placement` | Job recorded for placement but not yet assigned to a host.        |

Pending intent is separate metadata (`pending_status` and `pending_at`), not a
job status.

```mermaid
stateDiagram-v2
    [*] --> queued : run (queued by default) / plan series
    [*] --> starting : run
    queued --> starting : queue runner / job start
    queued --> canceled : user cancel
    starting --> running : command process started
    starting --> dead : setup error
    running --> completed : successful completion evidence
    running --> failed : nonzero exit or failed semantic result
    running --> dead : orphan or stuck recovery
    running --> unresolved : execution evidence needs reconciliation
```

Running and paused jobs can also transition to `canceled` after user cancellation.

Note: Jobs that need cloud GPUs are `queued` with no host assigned (unplaced).
The TUI displays these as `$ needs rental`.

## Directory Structure

```
weft/
├── main.go                 # Entry point
├── cmd/                    # CLI commands (Cobra)
│   ├── root.go            # Root command, default command handling
│   ├── run.go             # Queue jobs (--from, --wall-time, --input, --output)
│   ├── host.go            # Host inventory and data locality commands
│   ├── sync.go            # Sync job statuses + deploy agent binary
│   ├── queue.go           # Queue commands (add, start, stop, list)
│   ├── tui.go             # Launch interactive TUI
│   └── ...                # job, kill, log, restart, cleanup,  etc.
├── cmd/agent/              # Go agent binary (deployed to remote hosts)
│   └── main.go            # Entry point for weft-agent run-queue
├── internal/
│   ├── placement/         # Placement scoring (GPU, data locality, utilization)
│   ├── inventory/         # Host YAML specs (embedded), GPU/CPU capabilities
│   ├── dataloc/           # Data locality tracking (HF cache scanner, asset DB)
│   ├── prestage/          # Pre-staging (rsync missing data before dispatch)
│   ├── runner/            # Go queue runner (production agent)
│   ├── agentdeploy/       # Cross-compile and deploy agent binary to hosts
│   ├── campaign/          # Internal cloud batch engine (launch, cost estimation, formatting)
│   ├── vastai/            # Vast.ai cloud GPU CLI wrapper and wrapper scripts
│   ├── db/                # Database operations (SQLite)
│   ├── ops/               # Unified job operations (CLI + TUI)
│   ├── ssh/               # SSH operations and connection pool
│   ├── session/           # Session/file path management
│   ├── ui/                # Terminal and dashboard UI packages
│   ├── web/               # Web dashboard (cluster overview, API endpoints)
│   ├── config/            # Configuration management
│   ├── logcache/          # Offline cache for finished job logs
│   ├── oplog/             # Structured operation logging (JSON lines)
│   └── ...                # progress, llm, queuejob, plan, etc.
└── docs/
    ├── design/architecture.md    # Architecture overview
    └── guides/workflow-guide.md # Common workflows with examples
```

## Core Components

### 1. CLI Layer (`cmd/`)

Built with [Cobra](https://github.com/spf13/cobra), the CLI provides subcommands for all operations.

**Command Flow:**

```
weft run [--from ID] [--wall-time DURATION] [--host HOST] <command>
    │
    ├── 0. (If --from) Copy the selected job settings
    ├── 1. Record submission recovery identity and pin the source closure
    ├── 2. Admit the durable job record and placement intent
    ├── 3. Dispatch the queued attempt through its host transport
    ├── 4. Runner materializes source, dependencies, and payloads
    ├── 5. Runner prepares the environment and exit-capture wrapper
    ├── 6. Launch the command in a supervised process group
    ├── 7. Persist PID/PGID evidence and reconcile execution state
    └── 8. Publish completion and outputs; the CLI observes them
```

**Key Flags:**
- `--from <id>`: Copy settings from existing job (command, directory, description)
- `--wall-time <duration>`: Bound job wall-clock time, including setup (e.g., "2h", "30m")

**Key Design Decisions:**
- Job admission precedes remote execution; source-store network operations can precede admission.
- Dispatch failures remain recorded for reconciliation; runner setup and execution outcomes are tracked separately.
- Connection failures automatically record the job locally and defer the queue
  append so it starts once the host is back online—no special retry flag needed.
- `weft run --from <id>` lets you copy settings into a brand-new job when
  you want to make edits before re-running.

### 2. Operations Layer (`internal/ops/`)

Shared job-control operations use queued intent and remote reconciliation for
network resilience. Individual workflows can also own transactional updates.

**Pattern:**
1. Update the local database to reflect the intended state (e.g., `pending_status` = "killed").
2. Attempt to drain the queue for that host
3. If host unreachable, operation stays queued for next sync
4. If host reachable, execute and remove from queue

**Key Functions:**

| Function | Purpose |
|----------|---------|
| `KillJob` | Signal a queue job's process group, cancel a Slurm job, or kill a session-backed job's tmux session |
| `RunJob` | Start a new job on a host |
| `RequeueJob` | Archive current run and requeue job with same ID |
| `SyncAndReconcile`           | Probe remote, then reconcile local and remote states  |

**Conflict Resolution:**

When operations conflict, later operations cancel earlier incompatible ones:
- Killing a job removes any pending run/restart operations for that job
- This prevents "zombie" operations from executing after a job is killed

**Benefits:**
- Consistent behavior between CLI and TUI
- Network-resilient: operations survive disconnections
- Idempotent: duplicate operations are detected and skipped

### 3. Database Layer (`internal/db/`)

Uses [modernc.org/sqlite](https://gitlab.com/cznic/sqlite) (pure Go SQLite) for zero CGO dependencies.

**Schema:** See `initSchema()` in `internal/db/db.go` for the current schema.
The `jobs` table stores all job state, with status constants defined at the top
of the same file.

### 4. SSH Layer (`internal/ssh/`)

Wraps SSH/SCP commands with error handling and retry logic.

See `internal/ssh/` for the full API. The SSH layer distinguishes connection
errors (which may be transient) from command errors (which indicate real
failures), using regex pattern matching on SSH output.

### 5. Session Management (`internal/session/`)

Manages tmux session naming and remote file paths.

Manages remote file paths for job logs, status, metadata, and PID files
under `~/.cache/weft/logs/`. See `internal/session/` for path conventions.

Jobs run inside a wrapper that changes to the working directory, runs the
command, and captures the exit code to a status file. The wrapper is generated
by the runner; see `internal/runner/` for details.

Cloud completion ingestion preserves the captured process exit code. Supported
worker result envelopes are ingested separately as semantic outcome evidence,
so a worker harness failure can surface as `failed` even when the worker
process itself exited 0.

### 6. TUI (`internal/ui/dashboard/`)

Built with [Bubble Tea](https://github.com/charmbracelet/bubbletea) (Elm architecture) and [Lipgloss](https://github.com/charmbracelet/lipgloss) (styling).

`weft tui` constructs the dashboard model. The separate `internal/ui/terminal/`
package supplies stdio capture and list/watch functionality.

**Architecture:**

```
┌─────────────────────────────────────────────────────────┐
│                      Model                               │
├─────────────────────────────────────────────────────────┤
│  Jobs View:                    Hosts View:               │
│  - jobs []*db.Job              - hosts []*Host           │
│  - selectedIndex               - selectedHostIdx         │
│  - selectedJob (for logs)      - host info cache         │
│  - processStats                                          │
│  - logContent                                            │
├─────────────────────────────────────────────────────────┤
│  Background Operations:                                  │
│  - syncInterval (15s)          - Sync job statuses       │
│  - logRefreshInterval (3s)     - Refresh logs/stats      │
│  - hostRefreshInterval (30s)   - Refresh host info       │
└─────────────────────────────────────────────────────────┘
           │
           │ Update(msg)
           ▼
┌─────────────────────────────────────────────────────────┐
│  Message Types:                                          │
│  - tea.KeyMsg              - Keyboard input              │
│  - jobsRefreshedMsg        - DB query result             │
│  - syncCompletedMsg        - Background sync done        │
│  - dbWatchEventMsg         - SQLite DB/WAL/SHM changed   │
│  - logFetchedMsg           - SSH log fetch result        │
│  - processStatsMsg         - CPU/GPU stats               │
│  - hostInfoMsg             - Host system info            │
│  - tickMsg                 - Timer for background ops    │
└─────────────────────────────────────────────────────────┘
           │
           │ View()
           ▼
┌─────────────────────────────────────────────────────────┐
│  ╭─────────────────────────────────────────────────────╮│
│  │ ID   HOST         STATUS    STARTED   COMMAND      ││
│  │ 52   deepthought  ● running 2h ago    python ...   ││
│  │ 51   deepthought  ✗ exit 1  3h ago    python ...   ││
│  ╰─────────────────────────────────────────────────────╯│
│  ╭─────────────────────────────────────────────────────╮│
│  │ Details / Logs                                      ││
│  │ Job 52 on deepthought                               ││
│  │ Cmd: python train.py                                ││
│  │ CPU: 45% (1h23m user, 5m sys)                       ││
│  │ GPU 0: 85% util, 12.5GiB                            ││
│  ╰─────────────────────────────────────────────────────╯│
│  ↑/↓:nav l:logs r:refresh n:new R:restart k:kill q:quit │
└─────────────────────────────────────────────────────────┘
```

**Key TUI Features:**
- Two views: Jobs (default) and Hosts
- Split-screen: list at top, details/logs at bottom
- DB-change driven refreshes with timer fallbacks for background sync
- Real-time CPU/GPU stats for running jobs
- Modal overlays for job creation and long operations

### 7. Configuration (`internal/config/`)

Configuration at `~/.config/weft/config.toml`:

```toml
default_command = "tui" # "help", "watch", "list", "tui", or "web"
sync_interval = 15       # Seconds between status syncs
log_refresh_interval = 3 # Seconds between log refreshes
host_refresh_interval = 30
web_enabled = true
web_port = 8127

[runner]
# Optional path override; otherwise searches PATH then ~/.cargo/bin.
# with_limits = "/opt/homebrew/bin/with-limits"
# Disable wrapping with with_limits_enabled = false.
with_limits_enabled = true
```

When available, queue jobs run through `with-limits --foreground --quiet -- bash -c ...`.
The foreground mode keeps the monitored command in the runner-created process
group; `with-limits` remains the runner's direct child and process-group leader
(PID equals PGID), preserving restart adoption and group-wide signals. Weft does
not pass a background-priority override, so the host's with-limits policy is
respected. If the executable is absent, jobs start unwrapped and the runner
writes one warning. Studio's `background = "never"` policy therefore preserves
its normal foreground priority.

### 8. Log Cache (`internal/logcache/`)

Remote log files are mirrored into `~/.cache/weft/logs/` whenever a job
finishes (or the queue runner writes a status file) so that `weft log`
and the TUI can fall back to an offline copy. The cache honors the configurable
age/size caps, prunes stale entries during `weft sync`, and quietly skips
files that are too large. Terminal jobs default to full logs and prefer a
complete cache. A partial cache cannot satisfy that default; full-log,
explicit-range, and explicit-line-count requests can require a remote fetch.

### 9. Progress Tracking (`internal/progress/`)

The progress subsystem tracks how much of each log has already been tailed and
parses progress lines to present inline percentages. Supported formats include
`Progress: 75%`, `Progress: 9/14`, tqdm bars (`45%|████▌ |`), and epoch
counters (`Epoch 3/10`). The tracker feeds both the job list (status column
shows `● 42%`) and the detail pane (progress bar plus `step/total`) without
constantly re-downloading entire logs from the host.

Resource use, process activity, and task progress are separate signals. CPU or
GPU utilization—even when sustained—does not prove that a job is advancing.
New stdout/stderr bytes or writes beneath a configured output directory prove
process activity and reset the agent's silence/idle watchdogs, but they still do
not reset the semantic task-progress clock. Only a changed structured progress
tuple for the active `(job, phase, percent)` does that; jobs without such
instrumentation have unknown semantic progress and rely on explicit runtime or
spend bounds.

For multi-phase jobs (where progress resets from 100% back to 0%), a
`PhaseTracker` detects restarts and the display layer estimates total phases
using a truncated Poisson prior. Multi-phase progress is shown with an `≈`
prefix (e.g., `≈52%`) to indicate the value is estimated. See
[Logging and Progress](../reference/logging-and-progress.md) for details.

### 10. AI Descriptions (`internal/llm/`)

If AI is enabled in config, a background generator polls for jobs missing
descriptions and uses the configured LLM backend. OpenRouter is selected when
configured or when an OpenRouter environment key is available; otherwise the
default backend is [Ollama](https://ollama.com/). Each description stores a
model/prompt/settings hash so future runs can skip processed commands. The TUI
callback updates rows when a description is written. Manual
`weft job describe -m` edits take precedence over generated text.

### 11. Queue Helpers (`internal/queuejob/`, `internal/plan/`)

Queue-heavy workflows use dedicated helpers. `internal/queuejob` knows how to
update the append-only command log in `~/.cache/weft/queue/*.commands`,
rehydrate metadata, and start a job immediately even if it never reached the
remote queue (pending deferred op). `internal/plan` parses YAML plans, expands
IDs/aliases, validates per-host dependency DAGs, and emits queue operations that
match the semantics documented in [Job Plans](../reference/job-plans.md). Together
they let both humans and agents orchestrate large job graphs while keeping
local/remote state consistent even when connections flap.

## Data Flow

### Starting a Job

`weft run` resolves the target host (via placement scoring or explicit flag),
records the job in SQLite, generates remote paths, dispatches via SSH, and
updates the job status. For queued jobs, the remote Go agent picks them up.
See `cmd/run.go` for the full flow.

### Checking Job Status

`weft sync` queries the database for active jobs, probes each host via SSH,
and reconciles local state with remote reality (status files, process checks).
See `cmd/sync.go` and `internal/ops/` for the reconciliation logic.

### Job Outputs and Artifacts

How job outputs are captured, stored, listed, retrieved, and staged onto
consumer hosts — including the durability model and the role of R2 — is
covered in [Artifact Store](artifacts.md).

## External Dependencies

| Package | Purpose |
|---------|---------|
| `github.com/spf13/cobra` | CLI framework |
| `github.com/charmbracelet/bubbletea` | TUI framework (Elm architecture) |
| `github.com/charmbracelet/bubbles` | TUI components (text input) |
| `github.com/charmbracelet/lipgloss` | TUI styling |
| `modernc.org/sqlite` | Pure Go SQLite (no CGO) |
| `gopkg.in/yaml.v3` | YAML config parsing |

## Remote Host Requirements

- **tmux**: Creates persistent sessions
- **bash**: Shell for wrapper commands
- **curl**: Slack notifications (optional)
- **nvidia-smi**: GPU stats (optional)

## File Locations

### Local (Client Machine)

| Path | Purpose |
|------|---------|
| `~/.local/state/weft/jobs.db` | SQLite database (`$XDG_STATE_HOME/weft/jobs.db`) |
| `~/.config/weft/config.toml` | Configuration |
| `~/.config/weft/config` | Legacy config (Slack webhook) |
| `~/.local/share/weft/artifacts/` | Payload staging and legacy local artifact bodies |
| `~/.local/share/weft/artifacts/system/{timeseries,telemetry}/sha256/` | Legacy raw telemetry awaiting R2 banking or verified local-copy release |

### Remote (Server)

| Path | Purpose |
|------|---------|
| `~/.cache/weft/logs/{id}.log` | Primary job output |
| `~/.cache/weft/logs/{id}.status` | Primary exit status |
| `~/.cache/weft/logs/{id}.meta` | Primary metadata |
| `~/.cache/weft/logs/{id}.pid` | Primary process ID |
| `~/.cache/weft/bin/notify-slack.sh` | Notification script (deployed at runtime) |
| `~/.config/weft/notify-slack.env` | Notification credential, mode `0600` (deployed at runtime) |

Timestamped `{id}-{ts}.*` files are archived or legacy paths. Dependency checks
look for the primary `{dep}.status` first, then archived status files, and bind
modern completion evidence to the matching capture token.

## Design Decisions

### Execution supervision

The Go queue runner starts commands in process groups and retains PID/PGID
evidence for recovery and signaling. Its supervisor can run under a LaunchAgent
or tmux. Session-backed jobs use individual tmux sessions; Slurm jobs use the
batch scheduler's execution and cancellation interfaces.

### Why SQLite?

- **Zero setup**: No server process needed
- **Single file**: Easy backup, portability
- **modernc.org/sqlite**: Pure Go, no CGO required
- **Local queries**: Fast filtering, searching, cleanup

SQLite retains operational state and compact per-attempt telemetry summaries,
not archived terminal raw sample history. Complete terminal raw streams are
banked as immutable, verified R2 objects for inventory and rental jobs alike.
SQLite records their digests and locators; receipt-covered archives need no
local body. Unverified publication remains pending and preserves relational
samples and summaries. Legacy local raw objects remain until their R2 custody
is verified. Active attempts may retain rows temporarily for live status.

### Why Bubble Tea for TUI?

- **Elm architecture**: Clean separation of state, updates, and views
- **Async-friendly**: Natural handling of SSH operations
- **Good ecosystem**: lipgloss for styling, bubbles for components

### Slack script provisioning

Host setup and queue-runner provisioning deploy the embedded notification
script and configure its restricted webhook file. The Go runner's completion
path writes status, metadata, and completion records without invoking the script.

### Agents as first-class users

- **Suggested next commands**: CLI responses include ready-to-run follow-ups so
  autonomous agents keep context without bespoke skills files.
- **TUI monitoring**: Humans can supervise and adjust queues while agents focus
  on issuing CLI operations.
- **Plan syntax**: YAML plans were intentionally shaped so agents can emit them
  directly from prompts, harnessing the same dependency/queue logic as humans.

### Occasionally connected hosts

- **Durable admitted intent**: Admitted jobs and queued operations persist in
  SQLite before dispatch. Source publication, placement, and `--if-online`
  host probes can run before job admission.
- **Deferred operations**: Recorded host operations remain available for
  reconciliation when the host reconnects.
- **Most-recent view**: The CLI/TUI always show the latest known state and make
  it obvious which operations are pending for the next successful sync.

## Error Handling

### Connection Errors

- Detected via regex pattern matching on SSH output
- Connection retries use a fixed five-attempt policy with 30-second delays
- Failed operations are recorded locally and replayed once the host reconnects

### Job Failures

- Completion captures include an exit code and supported semantic results.
- Nonzero exits or failed semantic results produce `failed`; successful
  completion evidence produces `completed`.
- A missing status file alone does not establish failure. Incomplete probes
  preserve the known state; unresolved execution enters reconciliation.
- Error messages are stored in the database for debugging.

### TUI Resilience

- SSH operations use timeouts to prevent UI blocking
- Failed fetches preserve previous data
- Background operations continue even if some hosts unreachable

## Queue System

The queue runner executes remote jobs without requiring the client to stay
connected. It keeps concurrent CPU allotments and RAM commitments under host
targets. Per-job CPU allotments come from the database and adapt to observed
process-tree use after warm-up. RAM reservation is the larger of the effective
`--cpu-mem` workload requirement, including safety headroom, and predicted peak
RSS. `--host-mem` is a separate placement-capacity floor, not a job reservation.

### Queue Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                          Local Machine                               │
├─────────────────────────────────────────────────────────────────────┤
│  ┌──────────────┐    ┌──────────────┐                               │
│  │  queue add   │───▶│   Database   │  Records job with             │
│  │              │    │   (SQLite)   │  status="queued"              │
│  └──────┬───────┘    └──────────────┘                               │
│         │                                                           │
│         │ SSH: Append to queue command log                           │
│         ▼                                                           │
├─────────────────────────────────────────────────────────────────────┤
│                         Remote Host                                  │
├─────────────────────────────────────────────────────────────────────┤
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────────────┐  │
│  │ Queue Runner │◀───│  Queue Log   │    │   Job Logs           │  │
│  │ (Go agent)   │    │  (.commands) │    │   (.log, .status)    │  │
│  └──────────────┘    └──────────────┘    └──────────────────────┘  │
└─────────────────────────────────────────────────────────────────────┘
```

### Remote Queue Runner (Go Agent)

Jobs enqueued via `weft queue add`, `weft run`, or plan
`series` blocks are executed by the Go agent (`weft-agent`) on each host.

- The agent binary is cross-compiled and deployed via `internal/agentdeploy/`
  to `~/.cache/weft/bin/weft-agent` on remote hosts.
- On macOS, a per-user LaunchAgent supervises `weft-agent run-queue` when
  the runner account has a GUI login. Boot-time startup requires that account
  to auto-login. Linux hosts and macOS hosts without that domain use the
  `weft-queue-default` tmux fallback. Both continue after SSH disconnects.
  See [Agent Deployment](../development/agent-deployment.md).
- Queue data is purely file-based to avoid keeping a network service running:
  - `~/.cache/weft/queue/default.commands`: append-only JSONL command log.
  - `~/.cache/weft/queue/default.state.json`: runner state (pending list,
    running jobs, current job).
  - `~/.cache/weft/queue/default.current`: ID of the most recently
    started job (used by `status`/`sync` to detect runner progress).
  - `~/.cache/weft/queue/default.runner.pid`: PID of the runner itself.
  - Runner control uses JSON `stop` and `handover_stop` operations. A regular
    `stop` prevents new starts. Its normal exit gate also requires the pending
    queue to be empty, no running jobs, and completion of finalization; it does
    not execute pending entries to drain them. `handover_stop` leaves pending
    work for a successor while active process groups survive. Use
    `weft queue stop` for the supported CLI process-control path; a
    `default.stop` file does not control the Go runner.
  - A canceled attempt keeps its running slot and deferred-successor fence
    until its process group is confirmed absent. After re-exec or handover,
    recovery without a registered supervisor uses matching completion or fresh
    status; missing exit evidence records cancellation failure. Live or unknown
    groups retain occupancy without signals from persisted PIDs. Handover waits
    for these canceled drains and their publication handoffs; other active work
    remains for the successor.
- Each queue entry includes environment variables, dependency metadata, and
  optional CPU allotment so the runner can schedule concurrent jobs while
  keeping total CPU usage under a target cap.

```mermaid
flowchart TD
    A[CLI queues job] --> B["Append JSON command to ~/.cache/weft/queue/default.commands"]
    B --> C["Remote Go agent: LaunchAgent or tmux"]
    C --> D{Queue runner loop}
    D -->|Read pending list| E[Update .state.json / .current]
    E --> F[Check dependency status files]
    F -->|blocked| G[Keep pending, sleep]
    F -->|ready| H[Create log/status/meta paths]
    H --> I[Run job command]
    I --> J[Write exit code to .status]
    J --> L[Update .state.json, loop]
```

**Activity Notes**

- Dependencies: The runner reads `~/.cache/weft/logs/{dep}.status` first and
  falls back to archived `{dep}-*.status` files. Modern attempts also require
  matching token-bound completion evidence. Missing evidence keeps the job
  pending. A failed success-required dependency causes the job to be skipped.
- Environment: The queue entry includes `env` as a JSON array of `VAR=value`
  strings. The runner exports them before launching the command.
- Metadata: A `.meta` file is written before execution so later `sync` calls can
  recover `start_time`, display-friendly command, etc.
- Queue persistence: Command log and state files survive host reboots.
  The macOS LaunchAgent starts at the runner account's GUI login; hosts using
  tmux need a runner start after reboot. A machine reboot interrupts running
  processes even though their queue records persist.

The remote agent owns queued and running work independently of the local CLI.
Its supervisor and persistent queue files allow it to continue after the
control machine disconnects.

### Cloud Instances

Rental instances run the Go agent with `weft-agent run-instance` coordinating
instance-local setup, telemetry, and execution. The launcher publishes the
manifest, agent binary, immutable source objects, and bootstrap through R2.
The bootstrap downloads the agent and source archives with rclone before
starting the agent loop; asset delivery is not an SSH/rsync source copy.
Provider-specific startup triggers launch the bootstrap.

The agent supervises jobs, publishes their results and completion records,
and participates in instance teardown. See `internal/campaign/bootstrap.go`
and `internal/campaign/lifecycle.go` for the generated bootstrap and launch flow.

## Shell Escaping and Quoting

Data passes through multiple shell contexts between the Go CLI and job
execution. This is a frequent source of bugs and requires careful attention.

### Data Flow Through Shell Contexts

1. **Go CLI** builds an SSH argument vector and a remote command string.
2. **SSH process** starts directly through `exec.Command`, without local-shell expansion.
3. **SSH transport** delivers the command and any stdin to the remote host.
4. **Remote shell** executes the command or appends JSON to the queue log.
5. **Go agent** parses queue entries and starts each command through `bash -c`.

### Current Escaping Strategy

Queue commands are stored as JSONL entries in the `.commands` file:

```
{"ts":"...","op":"add","job":{"id":123,"dir":"...","cmd":"...","desc":"...","env":["..."],"deps":"...","cpu":60}}
```

On the remote side, the Go agent (`weft-agent run-queue`):
1. Reads each JSONL line from the command log
2. Parses the JSON `job` object natively in Go
3. Executes the command string as provided

### Known Bug Pattern

With the JSONL format, the main failure mode is malformed JSON or a truncated
command log line. These show up as parse errors in the agent logs.

### Architectural Alternatives

The JSONL format is simple and debuggable. Potential alternatives:

1. **Length-prefixed binary**: Unambiguous parsing, no escaping needed. Not
   human-readable.

2. **Structured file per job**: One JSON/YAML file per queued job in a
   directory. Eliminates multi-field parsing entirely but adds filesystem
   overhead.

The current approach is retained for debuggability (queue logs/state files are
human-readable text) and relies on standard JSON escaping instead of custom
parsing rules.

### Testing Escaping

`TestQueueCommandSerialization`, including its `add multi-line command`
subtest, in `internal/opsqueue/commandqueue_test.go` checks that serialized JSON
contains no literal newlines. It also checks round trips for the operation and
selected manifest, payload, dependency, and deadline fields. It does not compare
the round-tripped command string or execute it in a shell.
