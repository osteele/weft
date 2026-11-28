# Payload staging and reclamation

Admission payloads (`weft run --payload NAME=PATH`) are immutable,
logical-job-scoped inputs. This note records who owns their bytes, when local
copies may be removed, and how removal stays bounded.

## Custody policy

- Submitting a workload is not archival. Durability is owed to successful
  explicit artifact uploads, replication of uploaded jobs, and outputs.
- A job is accepted only after R2 holds each payload's verified bytes at
  `assets/<sha256>`. That object is the packet's durable custody;
  `job_payloads.stored_path` is a locator with no residency promise.
- Every accepted job's sole local packet is preserved until R2 identity is
  proven. This includes draft, queued, unplaced, unknown-status, and finished
  jobs: completion does not cancel uploaded-job replicability.
- Proven-abandoned pre-acceptance staging is disposable. No R2 upload is
  required first.
- Unknown custody is never treated as abandonment. When a body's deletion
  requires association or remote evidence, unavailable database or R2 evidence
  retains it with an explicit blocker. Independently proven disposable stages
  do not require those lookups.

## Identity, not existence

Publication and collection both use `artifacts.VerifyRemotePayload`:

1. HEAD the key. If it is not found, the object is absent.
2. If the sizes differ, the object is a mismatch.
3. If the ETag is a single-part MD5 equal to the local MD5, the object is
   verified without being read.
4. Otherwise, stream the object and compare its SHA-256. This covers
   multipart and encrypted ETags.

On submission, a verified object is reused. An absent object is uploaded. A
mismatched object is replaced, because the key is content-addressed. If the
check cannot be decided, submission fails.

## Owned staging

The data artifact root (`LocalArtifactsDir()/payloads`) is laid out as
follows:

| Path | Meaning |
| --- | --- |
| `staging/p-<id>` | one operation's transient body (mode 0600) |
| `staging/p-<id>.lease` | its lease: JSON kind/phase/pid/digest |
| `staging/.capture-*` | unleased stage from an earlier client |
| `<sha256>` | legacy content-addressed capture |
| `.capture-*` | legacy interrupted capture temporary |
| `.sweep.lock`, `.sweep-cursor` | collector serialization and progress |

The owner keeps an exclusive `flock` on the lease for the stage's whole life:
capture, upload, and retrieval verification. The kernel drops that lock when
the process exits. A collector that obtains the lock without blocking, after a
short creation grace (2 minutes), therefore has proof that the owner is gone.
Stage IDs are random, and lease creation is `O_EXCL`, so equal-content
operations never share or remove one another's bytes. The source file is only
read.

There are two lease kinds:

- `capture`: submission staging. It is released after verified publication
  or on any failure, always before acceptance. An abandoned capture stage is
  never an accepted packet's sole copy, so the collector removes it without
  consulting the database or R2.
- `download`: one retrieval's verification stage. It is always disposable.

## Retrieval

`weft artifact get|cat JOB payload:NAME` reads the verified local body when
one exists. This is how accepted packets from older clients remain readable
without R2. Reading never removes or rewrites the body.

Otherwise, retrieval downloads into an owned `download` stage. Its writer
refuses bytes beyond the recorded size. The size and SHA-256 are verified
before any byte reaches stdout or the destination, and the stage is released
on success, on error, and when the writer fails. For a file destination, the
verified stage is renamed into place when possible. Nothing persists in the
data root afterwards.

## Collection

`artifacts.CollectPayloadStaging(ctx, opts)` returns a structured report.
Each entry has an outcome (`eligible`, `removed`, `retained`, or `error`), a
precise reason, the referencing jobs with their statuses, any named-asset
references, and the remote state. Byte totals are logical file sizes, not a
claim of physical free space. Clones, hardlinks, and snapshots can keep
blocks allocated.

A body is removed only with positive evidence:

| Reason | Evidence |
| --- | --- |
| `abandoned_capture_stage`, `published_capture_stage`, `abandoned_download_stage`, `orphan_lease` | free lease past the stage grace |
| `remote_verified` | every referencing job's R2 object is proven identical |
| `unreferenced_inactive` | no job association; no explicit artifact needing it; no active capture with the same digest; unowned bodies inactive for 24 hours |
| `interrupted_capture_temp` | a capture temporary, never a locator, inactive for 24 hours |

Blockers name exactly what is missing. Examples include `active_owner`,
`stage_grace`, `accepted_packet_sole_copy`,
`accepted_packet_remote_mismatch`, `accepted_packet_remote_unverified`,
`explicit_artifact_sole_copy`, `output_artifact_reference`, `custody_unknown`,
`unreferenced_within_grace`, `pending_capture_identity`,
`deferred_read_budget`, and `unrecognized_entry`. Failed reads are reported
as errors, never as absence: `custody_query_failed`, `remote_check_failed`,
and `local_read_failed`.

Collection never touches source directories, outputs, the database, backups,
or R2, and it never accepts or replays jobs. A path is unlinked only after
re-checking that it still names the classified file.

### Automatic bounded pass

There is no timer. Every operation that accumulates staging, payload capture
and R2 retrieval, runs `artifacts.SweepPayloadStaging` once. The pass is
nonblocking: it skips entirely when another collector holds `.sweep.lock`.
For each region (staging, then the legacy root), it enumerates at most 512
directory entries in batches without sorting the directory and inspects at
most 8 units. Across both regions, it hashes or reads at most 32 MiB and
makes at most 4 remote checks.

The cursor in `.sweep-cursor` persists a bounded directory page, native
directory position, and the next unit to inspect in each region. The page is
consumed before advancing, regardless of retained entries. At the end it wraps
to the beginning. Replacing a directory resets its cursor. Thus held entries
do not pin collection to the directory's first page. A sweep failure is
printed as a warning and never fails or alters the operation that paid for it.

### Explicit prune

`weft artifact payload prune [--apply] [--json]` runs the complete,
unbudgeted collector. The default is a dry run, which takes no lock, writes
no cursor, and unlinks nothing. The command exits nonzero when any entry is
an error. A top-level prune composes `collectPayloadStagingForPrune` (in
`cmd`) or calls `artifacts.CollectPayloadStaging` directly.
