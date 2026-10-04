# Roadmap

Planned and in-progress work. Completed work lives in the commit log, not here.

## Consultation: inventory-runner warm-up admission

`Runner.tryStartNextJob` refuses every start while any running job is inside
its CPU warm-up interval (`internal/runner/runner.go`). The default interval
is 120 seconds (`internal/runner/cpu.go`). This serializes starts even when
the next job fits the current CPU reservations.

Consult before changing this scheduling policy: should reservation-fitting
jobs start during warm-up while admission based on measured load waits for
samples? The tradeoff is higher startup throughput versus overlapping
unmeasured startup bursts. Preserve benchmark isolation, memory admission,
and explicit CPU reservations; verify those boundaries with a bounded
multi-job run before deploying a change.

## Consultation: Studio verification environment

The 2026-10-05 bug-fix verification reached `go vet` but `just check` stopped
at the Allium version gate: the repository requires 3.5.3 and Studio provides
3.6.1. Choose an isolated pinned toolchain or review a repository version
upgrade; changing the shared installation can affect other projects.

A separate full Go run also failed in unchanged packages. Investigate the
runner's SIGTERM, setup, PEP 723, and torch-preflight fixtures, SkyPilot's
writer-error termination deadline, and Vast.ai's self-destruct shell tests.
The Vast.ai fixtures reached the real API and received HTTP 404 authorization
errors. Establish shell/PATH isolation before treating these as product
regressions or weakening their assertions.

## Edge submission

The protocol core, key management, diagnostics, hub view, job submission, and
the control and fact payload kinds are in place.

### Verify the R2 transport against a real bucket

The filesystem transport is exercised on every test run. The R2 transport has
never run against a bucket, because the separate inbound bucket that decision
0026 requires does not exist yet. Provision it, then `weft edge doctor` against
it — that is the first real exercise of the R2 path, and no test can substitute
for it.

## Artifact store hardening

### Remove standing write credentials from inventory hosts

An inventory host running `queue_transport = "r2_pull"` holds a standing
Object Read & Write credential on the results bucket, which it uses for three
things: queue command acknowledgements (`inventoryqueue.RequestKey`), runner
state snapshots (`inventoryqueue.StateKey`), and job result and artifact
upload.

That credential lets a compromised host rewrite any artifact in the results
bucket. Decision 0026 narrows what an *edge submission* credential can reach; it
does not touch this one, so the artifact store stays writable by a compromise of
any inventory host.

The replacement is presigned PUT URLs minted by the hub for exactly the keys the
host may write, delivered through the decision 0017 mailbox, which is already a
hub-to-host channel over R2. `PresignPutURL` exists and is used today for
instance probe and stage keys (`internal/campaign/lifecycle.go`). The host would
then need read access and nothing more.

Two things make this more than a credential swap, and both want thinking through
before it starts:

- **Silent failure modes.** A host that cannot acknowledge a queue command gets
  that command re-delivered, because mailbox delivery is at-least-once and the
  daemon checks acknowledgements before re-appending. A host that cannot publish
  a state snapshot reads as *status unknown* rather than as an error. A partial
  migration would present as an intermittently wedged host, not as a permission
  failure.
- **Distinguish never-written from unreadable.** When these writes move to
  presigned URLs, the status surface gains a new way to be absent: a URL that
  was never minted, versus one that was minted and whose write failed, versus a
  snapshot that exists and cannot be read. Today all three arrive as "no
  snapshot", which the controller reads as *unknown*. The migration is the
  moment to give them distinct states rather than reproduce the false-absence
  shape in a new place.
- **URL lifetime versus job duration.** A presigned URL expires; a job does not
  necessarily finish first. Result upload needs either a lifetime that bounds
  the longest job or a way to obtain a fresh URL mid-job.

This earns a decision record when it is designed, not before.

### Cross-platform CLI installation

`weft host setup` installs the CLI to `~/.local/bin/weft` by copying the running
binary, which is correct only when the host matches this machine's platform. A
Linux host is refused with an explanation rather than served, so an edge on
Linux cannot mint its own key yet. Closing this needs either cross-compilation
of the CLI alongside the agent, or the native-on-host build path the agent
already falls back to.

### Consult memory pressure at placement

`AssessHostLoad` (`internal/placement/overload.go`) classifies a host on CPU and
GPU metrics, and `ReasonOverloaded` refuses placement on that basis alone.
`MemPressureLevel` — normal, warn, critical — is computed in
`internal/runner/resources.go:272` and read by nothing in `internal/placement`
or `internal/orchestration`.

So weft will place a job on a host whose memory is exhausted, provided its CPU
looks calm. Measured on this machine on 2026-09-05: load 21 on 8 cores, a mild
2.7x, while swap sat at 21205 MB of 22528 used and free pages at 32 MB. CPU load
is a lagging and indirect proxy; the binding resource was memory the whole time,
and a CPU threshold strict enough to catch it would refuse everything on a
machine running many concurrent sessions.

The signal already exists. What is missing is a path from the runner's
measurement to the placement decision, and a threshold expressed in the terms
the kernel already reports rather than re-derived from free pages.

Two properties worth carrying from the equivalent gate in `coding-delegate`:
an unreadable signal must refuse rather than admit, since a check that reads
"cannot tell" as "fine" is the failure it exists to prevent; and any wait
before retrying should be jittered, because independent pollers on a fixed
backoff retry in lockstep and re-create the condition they waited out.

### Cumulative spend accounting

A plan's spend ceiling is enforced per submission with no running total, so a
plan holding a live key can spend up to its ceiling once per submission. Capping
a plan's total spend would need accounting the hub does not keep.

## Telemetry storage

### Columnar sidecar for telemetry, if the tables outgrow SQLite

The transactional tables and the telemetry tables have different shapes and are
currently in one file. Job, attempt, and launch state is small, is written by
several processes at once, and depends on 21 triggers and foreign keys to hold
its invariants. Telemetry is append-mostly and read by scans: `lifecycle_events`
413k rows, `host_contention_obs` 124k, `job_timeseries` 123k,
`job_telemetry_samples` and `job_telemetry_gpus` 48k each, in a 126 MB database.

Nothing needs doing yet. Measured on 2026-09-09, a full `GROUP BY event_kind`
over all of `lifecycle_events` takes 85 ms and a grouped min/max/count over the
same 413k rows takes 347 ms. Those are the queries a columnar store would
accelerate, and they are already fast enough to be uninteresting.

The trigger to act is telemetry reaching tens of millions of rows *and*
interactive aggregates becoming a bottleneck — both, not either. The move at
that point is a separate columnar store (DuckDB or Parquet files) holding
telemetry only, with the transactional state staying in SQLite. `bugs.db` is
the existing precedent for splitting a store by workload rather than by table
count.

Replacing SQLite outright is not the move and should not be reconsidered
without new information. DuckDB permits one read-write process and no mixing
with read-only attachments, which is incompatible with the CLI, TUI, daemon,
autopilot, and `weft web` all writing the same file; it has no triggers, so
every in-engine invariant would become application code holding under
concurrent writers; and its Go driver requires cgo, which would put a C
toolchain in the cross-compilation path that currently produces agent binaries.
DuckDB's `sqlite_scanner` already reads `jobs.db` in place for ad-hoc analysis,
which covers the exploratory case without changing anything.
