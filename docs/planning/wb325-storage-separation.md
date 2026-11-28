# wb325: separating bulky payloads from migrated database state

Status: storage separation plan; receipt-backed raw telemetry banking and
automatic migration recovery retention are implemented. The measurement below
identifies host telemetry as the dominant class in a verified historical
recovery image. Current live per-class allocation remains unmeasured.

## Why database size matters for wb325

Every automatic pre-migration recovery copy is a full `VACUUM INTO` of the
jobs database. It contains every page in use and omits free pages, so each copy
costs about as much disk as the live database's used pages. A copy is useful
only as the rollback point for a migration. Anything that leaves the migrated
SQLite file shrinks the live database and every recovery copy by the same
amount.

### Measured recovery-image allocation

On 2026-11-12, a read-only SQLite `dbstat` aggregation and `quick_check(1)`
were run on the v94 recovery image
`jobs.db.pre-migration-v94-20261111-171706.db`. The image is 5,626,556,416
bytes; its SHA-256 is
`4007f880cf652b3af991c72a962e5a46e436e66ffb6e402479aaf1606f30639d`.
The copied diagnostic image matched that digest and passed the integrity check.

| Table | Allocated bytes |
| --- | ---: |
| `job_host_telemetry_samples` | 5,133,975,552 |
| `job_telemetry_gpus` | 103,198,720 |
| `lifecycle_events` | 50,638,848 |
| `job_attempts` | 40,411,136 |
| `jobs` | 39,026,688 |
| `job_timeseries` | 24,821,760 |

Host telemetry occupies 91.2% of this historical image. These are not current
live-database allocations. The first reclamation path is the existing
`weft db archive-telemetry` receipt-backed bank-and-evict flow, including host
samples, followed by separately coordinated compaction. Deleting the retained
recovery image does not fix that accumulation source.


### Backup cost (established from source)

Automatic migration recovery keeps one completed copy and serializes migrators
on a per-database lock:

- The lock is a persistent `flock` file beside the database
  (`.jobs.db.migration.lock`), not in the backup directory. A full, read-only
  or missing backup directory therefore cannot remove the fence.
- Every pending migration, including the initialization of a fresh file, holds
  the lock from the pending recheck through the copy, `migrations.Up` and
  retention. A caller that waited rechecks under the lock and does nothing if
  another caller already migrated. A database whose schema is current is
  opened without the lock.
- A caller that cannot obtain the lock returns an error and does not migrate.
  A failed copy does not stop the migration, which still runs under the lock.
- SQLite writes the copy under a staging name,
  `.jobs.db.pre-migration-staging-v<version>-<YYYYMMDD>-<HHMMSS>-<pid>.db`. The
  copy is published by `rename` only after `VACUUM INTO` has returned, the copy
  reads back on a separate read-only connection as a complete rollback-journal
  weft database at the pre-migration version, and no companion file remains
  after that connection closes.
- When the copy fails, only that copy's staging set is removed. Staging left by
  a killed owner is removed by the next owner, under the same lock. Only
  regular files whose names parse exactly in the staging format (or that name
  plus `-journal`, `-wal` or `-shm`) are removed. Lookalike names, symlinks and
  other entries are kept.
- Before `migrations.Up` first runs, the owner writes a recovery record,
  `.jobs.db.migration-recovery.json`, beside the database with the same
  temp-file, fsync and rename pattern used elsewhere. The record names the
  pending migration (from and target version) and the copy taken before its
  first attempt, or records that it has none. A failed, killed or partially
  applied attempt leaves the record in place. A database can be at the same
  version and schema and still be partial: a Go migration can drop views
  before goose records it, and a data migration changes no schema. So the
  retry reuses the recorded copy and never copies again. Repeated retries
  therefore cost no disk. A pending migration whose copy failed stays
  without a copy.
- A newer binary extends the pending target durably before applying any
  additional migrations; the first pre-image covers the extended sequence.
  A binary targeting an earlier version refuses to resume it.
- A record that cannot be read or is in an unknown format, a pending copy that
  no longer verifies under its recorded name, size and version, or a database
  older than the pending migration's start stops the migration (fail closed).
  The record is then left for an operator.
- A successful migration verifies its replacement copy before recording it as
  retained or removing the prior copy. A missing or unverifiable replacement
  preserves the prior copy and pending record for operator recovery. The prior
  copy is removed only if it still verifies under its recorded name and size
  at the applied version in its name. The version is read with
  `migrations.Version`, the reading used for the live database; a database
  migrated forward and back again reads at the version it was reverted to.
  Copies the record does not name are never removed automatically. This covers
  copies from before records existed, which may be the only clean image of an
  interrupted migration, as well as manual snapshots, sets with companion
  files, unreadable copies and unrelated files.

Version zero identifies a database with no applied migrations, including a
pre-goose database with no version table. The version reader returns read
errors separately. A verified version-zero copy can be recorded and retired;
an unreadable version history remains unknown and is kept.

During a migration the disk briefly holds two full copies (the retained copy
and the new one). Afterward it holds one recorded copy, plus any unrecorded
copies from before the record existed until `weft db gc` removes them. That one
copy is still about the size of the live database's used pages. The only ways
to shrink it further are the options below.

## What is measured, and what is not

Measured read-only on 2026-11-10, honoring the live WAL, with no snapshot.
These are allocation metadata only:

| Quantity | Value | Derived bytes |
|---|---|---|
| `page_size` | 4096 | |
| `page_count` | 1,637,330 | 6,706,503,680 (≈6.25 GiB) |
| `freelist_count` | 260,423 (≈15.9% of pages) | 1,066,692,608 (≈0.99 GiB) |
| pages in use | 1,376,907 | 5,639,811,072 (≈5.25 GiB) |

Separately, on 2026-11-09 the newest v93 recovery copy had a logical size of
5,618,606,080 bytes. That was a different time from the metadata sample, so the
two numbers cannot be subtracted. They are the same order of magnitude, which
fits `VACUUM INTO` copying only pages in use.

**Unknown:** allocation by table, by index, or by data class. The aggregation
pass was interrupted at its 20-second budget (`allocation_state: unknown`).
That result is an absence of measurement, not a zero, and no class below has a
known size.

Without a per-class measurement, nothing in this document claims which class
dominates.

## Required follow-up measurement (bounded)

Run each object as its own bounded step against the live database, read-only
with WAL honored, and record a per-object outcome, so that a timeout loses one
object rather than the whole pass:

1. List objects: `SELECT name, tbl_name, type FROM sqlite_master WHERE type IN ('table','index')`.
2. For each object, with a per-object time budget, run
   `SELECT name, pageno AS pages, pgsize AS bytes, payload, unused FROM dbstat WHERE name = ? AND aggregate = TRUE`.
   Record `measured`, `timed_out`, or `error` per object. Never record zero for
   an object that did not finish.
3. Group indexes under their `tbl_name`, then group tables into the classes
   below.
4. Separately and only if step 2 leaves gaps, run
   `SELECT COUNT(*), SUM(length(<column>)) FROM <table>` for the JSON or text
   columns listed below, one at a time with the same budget, to split a table's
   bytes between narrow relational columns and payload columns.

The output contains only object names, page counts, and byte totals. No row
content or credentials appear in it. If `dbstat` is not compiled into the SQLite
used, `sqlite3_analyzer` gives the same per-object totals. Run either on Studio
or another host with headroom.

## Classification (from the schema)

### Authoritative relational identity and state: stays migrated

These rows are the identities and references that other rows, R2 keys, and
user commands resolve through. Moving them changes rollback and access
contracts for everything else.

- Jobs and attempts: `jobs`, `job_attempts`, `job_open_attempts`,
  `external_job_bindings`, `submit_token_fences`, `job_lifecycle_events` and
  hook delivery tables, `move_intents`, `placement_intents`.
- Rentals and targets: `launches`, `launch_live_state`, `campaigns`,
  `execution_targets`, `hedge_*`, `hosts`, rental budget, price authorization
  and retry-time authorization tables.
- Output and input custody metadata: `artifacts` (logical path, attempt,
  `sha256`, evictable `stored_path`), `artifact_remote_copies` (exact R2 key or
  host and remote path per attempt), `attempt_publication_state` and
  `attempt_publication_artifacts`, `job_payloads` (name, `sha256`, `r2_key`),
  `named_assets`.
- Raw telemetry receipts and summaries: `job_timeseries_raw_objects`, which
  holds key, size, SHA-256, ETag, and complete-stream versus snapshot key, plus
  `job_timeseries_summaries`, `job_telemetry_summaries`, and
  `job_host_telemetry_summaries`. Status and estimation reads use the summaries
  without fetching raw bodies.

Some authoritative rows carry JSON columns (`job_attempts.placement_meta`,
`job_metadata`, `error_diagnosis`; `jobs.job_metadata`, `env_vars`,
`placement_blocked`; `launches.termination_intent_json`;
`launch_live_state.heartbeat_json`). These are read with their rows and are
bounded per job, attempt, or launch. Splitting them out is a per-column
decision that should wait for step 4 of the measurement.

### Candidate bulky payloads: append-only, high-cardinality observations

Each class below has its own object backing today, or none, and its own
readers. Sizes are unknown.

| Class | Tables (payload columns) | Object backing today | Readers |
|---|---|---|---|
| Raw per-sample telemetry | `job_timeseries`, `job_telemetry_samples`, `job_telemetry_gpus`, `job_host_telemetry_samples` (`sample_json`) | Yes. `weft db archive-telemetry` publishes terminal attempts to attempt-scoped R2 keys, binds a verified receipt, keeps summaries, and evicts covered rows in one transaction. Active attempts are never selected. | Raw reads verify size and SHA-256. Snapshot-plus-local reads are labelled provisional (`r2+db`). |
| Placement and prediction records | `placement_decisions` (`details_json`), `placement_candidates` (`reasons_json`, `details_json`), `prediction_history` (`prediction_json`, `level0_json`…`level3_json`, `metadata_json`) | None | Estimation and placement analysis |
| Market observations | `offer_availability_snapshots` (`details_json`) | None | Offer availability and pricing reads |
| Operational event history | `lifecycle_events` (`detail`, `error_text`), `provider_status_transitions`, `bootstrap_transitions`, `host_contention_obs`, `transfer_observations`, `llm_calls`, `diagnosis_shadow` | None | Diagnostics, survival and bootstrap statistics, usage dashboard |

Artifact, output, and payload bodies are already outside SQLite. The database
stores locators and digests, while the bodies live in R2 per-run keys,
host-custody paths, or the OS-evictable cache. They are not candidates.

## Contracts any separation must preserve

- **Identity.** Job, attempt, launch, artifact, payload, and checkpoint
  identities, plus every reference between them, stay in SQLite. A moved
  payload is addressed by that identity: attempt-scoped key, plus a digest
  where the content can change.
- **Completeness receipts.** Rows are evicted only in the same transaction that
  binds a receipt naming the exact bytes (key, size, SHA-256). That matches the
  raw telemetry rule. An unknown upload outcome is never recorded as durable.
- **Rollback.** A recovery copy restores the database and does not restore
  objects. Moved payloads must therefore be immutable and append-only, so that
  locators in an older copy still resolve after rollback. Content-addressed
  snapshot keys already give raw telemetry this property. A migration must not
  rewrite or delete objects that an older recovery copy can reference.
- **Read access.** Reads that work today keep working without new credentials.
  Summaries remain local, and a failed object read reports an error rather than
  empty data. ADR 0004 keeps R2 optional for on-prem hosts, so a class whose
  readers run without R2 needs a local object store or must stay in SQLite.
- **No silent loss.** Retention or TTL deletion of observations is a separate
  owner decision. It is not part of a storage move.

## Options and costs

1. **Drain raw telemetry with the existing path, then compact.** Run
   `weft db archive-telemetry --apply` in bounded batches, then `--compact`
   once at a quiet point. No schema change. This also reclaims the measured
   ≈0.99 GiB freelist, although recovery copies already exclude free pages.
   Costs: R2 operations and transfer; `VACUUM` needs writer quiescence and
   transient disk about the size of the database; attempts that are still
   active keep their rows. The benefit is unknown until the measurement.
2. **Extend receipt-backed objects to placement, prediction, and market
   records.** Write immutable attempt-scoped or content-addressed objects with a
   receipt table, read object first, and keep a summary row where readers need
   one. Costs: new writer and reader code per class; R2-optional hosts need a
   local object root under `XDG_DATA_HOME`; analysis reads become fetches.
3. **Move append-only observation tables into a second SQLite file** that is
   attached at open and migrated and copied separately. Costs: no foreign keys
   across files. In WAL mode a transaction spanning both files is not atomic
   across them, which breaks "receipt and eviction commit together" unless the
   receipt lives in the same file as its rows. Views such as `job_status` must
   not depend on the second file. Rollback then needs a matching pair of
   copies, or the second file must be forward-compatible.
4. **Copy-on-write recovery copies.** On APFS, a `clonefile` of a checkpointed
   database taken while holding the SQLite writer lock costs almost no space
   until the two files diverge. Costs: macOS-specific; the writer is held for
   the clone; it needs a fallback to `VACUUM INTO`; and space returns as the
   live file is rewritten. It changes the cost of a copy, not the size of the
   database.
5. **Back up only the tables a migration touches.** Rejected. Goose Go
   migrations are arbitrary code, so the touched set cannot be known in
   advance, and partial restore has no tested contract.
6. **Prune old observations.** Not a storage move. It needs an explicit
   retention decision per class from the owner.

## Bounded migration and cutover outline (per class)

1. **Measure** (follow-up above). Choose a class only if its measured share
   justifies the cost.
2. **Raw telemetry first.** Its contract and tooling exist. Drain, then compact
   once, after a current recovery copy exists and with a headroom check.
3. **For one chosen non-telemetry class:**
   1. Add an additive receipt table in a migration, with no column drops. Older
      binaries ignore it.
   2. Dual-write: new rows also publish an immutable object and bind its
      receipt.
   3. Backfill closed rows in resumable batches. Each batch verifies size and
      digest before binding.
   4. Switch reads to object first, falling back to SQLite rows while they
      exist.
   5. Evict rows only in the transaction that binds their receipt. Run
      compaction separately.
   6. Drop or narrow columns only in a later migration, after one release has
      run with object-first reads.
4. **Rollback at each step.** Steps 3.1–3.4 leave every row in place, so
   restoring the recovery copy or running the older binary loses nothing.
   After step 3.5, an older binary reads summaries and treats evicted raw rows
   as archived, as raw telemetry does today.

## Prerequisites and open questions

- Current live per-object allocation; the historical recovery-image measurement
  above establishes the first class to inspect, not current reclaimable bytes.
- Whether placement, prediction, and market readers run on hosts without R2,
  which decides whether option 2 needs a local object root.
- Whether option 4 is acceptable as a macOS-only optimization.
