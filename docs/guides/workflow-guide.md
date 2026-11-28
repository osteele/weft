# Weft Workflow Guide

This guide walks through common workflows with complete examples drawn from real
usage patterns. Each section shows how weft's features work together in practice.

## Quick orientation

Weft manages jobs on remote GPU hosts. You submit from your laptop, and the
remote queue runner handles execution even while your laptop sleeps.

```
laptop$ weft run titan 'uv run python train.py'
# Job 100 queued on titan
# Next: weft tui (or weft log 100)
```

If you omit the host, weft picks one automatically based on GPU requirements,
data locality, and current load:

```
laptop$ weft run --gpu-class a100 'uv run python train.py'
# Auto-placed on atlas (gpu_class match, 2 queued jobs)
```

## Copy job settings with `--from`

`weft run --from <job-id>` copies a job's settings, but an auto-placed donor's
current host is not a pin: the new job goes through normal placement, remains
unplaced for the unplaced pool, or can be placed by autopilot. A donor submitted
with an explicit `--host` passes that pin on to the copy. `--produces` is not
inherited: each submission declares only the artifact paths it will publish. An explicit `--host`
on the new command takes precedence.

```bash
weft run --from wj42                         # copy settings; place normally
weft run --from wj42 --host atlas            # explicitly pin the new job
```

## Pre-submit checks

`weft run`, `weft queue add`, and `weft sky submit` run pre-submit hooks and
check command arguments against the source snapshot before creating a new job.
Hooks are configured in the user config (`~/.config/weft/config.toml`) and
optionally in the project `.weft.toml`:

```toml
[[submit.hooks]]
id = "python-ruff"
command = ["ruff", "check", "--select", "F", "--no-fix"]
match = ["*.py", "**/*.py"]
mode = "block"
timeout = 60
```

User hooks run before project hooks. `match` patterns select entry scripts
relative to the submission directory; an empty list runs the hook regardless.
Hooks run in that directory and receive `WEFT_SUBMIT_DIR`,
`WEFT_SUBMIT_COMMAND`, newline-separated `WEFT_SUBMIT_SCRIPTS`, and
`WEFT_SUBMIT_PROJECT`. Exit 0 passes. Exit 3 means the check is unavailable and
warns without blocking. Other non-zero statuses refuse submission in `block`
mode; `warn` mode reports the output and continues. The idle timeout is
multiplied by the machine's load per CPU (between one and six); timed-out checks
are unknown, warn, and do not block.

The built-in snapshot preflight finds existing relative command paths excluded
from source sync (including `output/`, `outputs/`, and ignored paths). It
refuses submission unless the path is declared with `--input`, `--needs`, or
`[tool.weft] inputs`. `--no-verify` on those submission commands skips hooks and
preflight; Weft records this bypass on the job. The command prints a notice when
checks are skipped.

Install the default Python checks with `weft hooks install python`. This installs
`ruff check --select F` as a blocking hook and `ty check` as a warning hook.
Python entrypoints under `$WEFT_PAYLOAD_DIR/<name>` or
`${WEFT_PAYLOAD_DIR}/<name>` are checked against the local source captured by the
matching `--payload <name>=<path>` declaration. An entrypoint without a matching
explicit or inherited payload is refused. When `--from` inherits the matching
payload, local hooks visibly skip that entrypoint because no local source path
is declared for the inherited bytes; the inherited payload itself remains
unchanged.

The default `python-ty` hook skips standalone `uv run
--no-project` and PEP 723 commands with a visible reason because it does not use
their declared runtime environment; `python-ruff` still checks their resolved
source file. Use `weft hooks list` to see configured hooks and whether they came
from user or project config.

## Source sync: the working tree, not commits

When you submit a job, weft tarballs the project's **working directory** and
ships it to the remote host. The sync reflects the *filesystem state* of your
working tree — **not** the committed state of the underlying git or
Jujutsu repository.

Three consequences worth internalizing:

- **Uncommitted edits are synced.** Edit a file, skip the commit, run
  `weft run` — the remote job sees the edit. There is no "commit before you
  submit" step.
- **A file that exists only in another commit/revision is not synced.** If a
  file is present in some branch or revision but not checked out into the
  current working tree, weft cannot see it. This bites hardest in Jujutsu,
  where every revision is its own filesystem snapshot and the working copy
  tracks whichever revision `@` points at: a `jj edit`, `jj new`, `jj abandon`,
  or `jj restore` that moves files in or out of the working copy changes what
  the next sync captures. The git equivalents are `git checkout`,
  `git stash`, and `git restore`.
- **Each submission pins its own immutable source snapshot.** Before recording
  a job, `weft run` hashes the working tree, uploads missing content-addressed
  source objects, and stores the manifest with the job. Editing the tree after
  job A is queued does not change job A. A later job B receives a new manifest.
  Rental and non-Slurm inventory queue jobs execute that closure, including all
  adjacent roots and diverted blobs, without consulting the live tree.

Pinned jobs start in their materialized working directory. A leading literal
`cd` naming the recorded working directory is omitted when followed by a
same-shell sequential command, so a redundant absolute path cannot redirect
execution into the live source tree. A deliberate `cd` to another directory
remains part of the command; Weft does not translate that target into a source
root.
Rental source grouping and mount mapping use the recorded working directory,
so a retained directory change runs once after materialization.

`weft retry` retains the submitted source closure, command and project/script
metadata, including inputs, outputs, environment, GPU and disk requirements.
It works without the submitter's working directory. Explicit resource overrides
remain effective. `weft retry wj123 --refresh-source` captures the current tree
and re-reads project/script defaults. A missing or incomplete closure refuses a
plain retry without changing the job. Slurm requires `--refresh-source` for its
live-tree compatibility path.

A refreshed closure is captured outside write transactions and published
atomically to the admitted successor. Ended attempts retain the pin and
execution verification recorded for their own run. Rejected or canceled
admission changes no source history.

The sync respects `.gitignore`, `.weftignore`, and `.weft.toml`
`[sync] exclude_dirs`: ignored paths such as `cache/`, `build/`,
`__pycache__/`, and `.venv/` are excluded from the tarball. Use `.weftignore`
for trees that must stay in version control but should not ship to a job — a
checked-in fixture corpus, a model file, a local database. Both files are
read from the project root. A pattern without a slash matches a name at any
depth; a pattern with a slash is anchored to the root, so `/agent` excludes a
top-level `agent` binary but not `cmd/agent/`. Negation (`!`) and `**`
patterns are skipped. On the remote host, extraction is additive —
files already present that are not in the tarball are left untouched, so
`.gitignore`'d caches written by prior jobs persist across syncs.

Test fixtures, including root and nested `testdata/` directories, are source
inputs and ship by default. Exclude a bulky fixture corpus explicitly in
`.weftignore` or `[sync] exclude_dirs`; caches and virtual environments inside
fixture trees still follow the normal exclusions.

Run `weft sync inspect` to see exactly what the tarball will contain. When a
job fails with `bash: <script>: No such file or directory` or a
`ModuleNotFoundError` on a file you believe exists, check the working tree
(`ls`, `jj status`, `git status`) before suspecting a sync bug — the usual
cause is that the working copy was moved off the revision that holds the file.

## Original-origin custody and the publication fence

Every source read a submission performs is owned. Before the first byte is
read, Weft registers a durable publication-use lease on the **canonical
original root** — the symlink-resolved physical directory, never a display
label or a copied packet's working directory — plus the positively known file
scopes inside it. A user-authorized publication fence (`weft fence stop`,
`weft fence status`, `weft fence release`) holds that same scope: while it is
held, matching new admission is refused atomically, and genuinely unrelated
work that positively declares its own origins stays admissible.

### Sealed captures travel with the submission

A submit-time capture does not merely copy bytes: once the last original read
completes, every capture hold is **sealed** into a durable capture record that
retains its canonical original root and file scope, and returns an opaque
token. `weft run` and `weft queue add` carry those tokens with the submission,
and the job row is admitted with that evidence in the same transaction that
records it. Consequences worth internalizing:

- **A sealed packet keeps its origins.** Submitting the captured closure later
  from a private tmp directory or a different worktree does not turn it into
  "unrelated" work — admission binds the sealed references, not the caller's
  current directory.
- **No proof is not an empty proof.** A submission without complete origin
  evidence (legacy payloads, unknown roots) stays *unknown* during a fence; it
  is never treated as positively unrelated. Unknown/unregistered origins are
  never waived and jobs are never marked terminal merely for readiness.
- **Retries and batches keep their origins.** Reusing an immutable closure for
  a retry or another batch member reuses the recorded evidence; refreshed
  retries seal a new capture and carry the fresh references.

### Cooperative external readers: `weft fence use`

External packet producers and other native readers take ownership through a
long-lived stdio session:

```bash
weft fence use --project /code/titan --kind capture --json
```

The first stdout line is a `weft.publication-use/v1` receipt naming the
canonical root, its file scopes, and the kind; the registration is durable
before that line exists. The lifetime is strictly ordered: **begin reading →
seal (capture only, once every original reader descendant has joined) →
explicit close finishes the lease**. One-line JSON ops drive it:

- `{"op":"seal"}` (capture only) — after **all reader descendants have
  completed**, seals the original-root capture: it returns `state=sealed` with
  `capture_ref.token`, the durable origin proof a later
  `weft run --publication-capture-token TOKEN` supplies alongside native
  captures. Sealing mints and retains the proof; it does **not** by itself
  finish the session's read of the world — the lease is still yours until you
  close it.
- `{"op":"close"}` — explicitly finishes the lease, for reads and for captures
  that already sealed. This is the only op that completes the session's
  lifetime.
- `{"op":"abort"}` — explicitly withdraws unfinished capture/read ownership,
  once the caller has joined all readers. A capture aborted before sealing
  mints no proof and can never later admit anything.

**EOF after a seal alone is not explicit completion.** Ending the process
another way — EOF, crash, kill — is *not* a close, whether it happens before
or after sealing: the registration stays held as unknown, with no TTL and no
PID-only absence proof. Resolve a retained registration explicitly (rerun the
session and close or abort it, or `weft fence status`/`release` as an
operator). Errors go to stderr or appear as typed refusal receipts; stdout
carries protocol JSON only, and the frozen `weft fence stop` / `weft fence
status` / `weft fence release` consumer contract is unchanged.

## Declaring data dependencies

### Admission-time file payloads

Use `--payload NAME=PATH` for a single file whose exact bytes must be bound to
the logical job at submission time:

```bash
laptop$ weft run --payload config=./private-eval.json 'python evaluate.py'
```

Weft reads, copies, hashes, and uploads the file before accepting the job. Later
changes or deletion of `./private-eval.json` do not affect retries, restarts, or
host migration. Every attempt receives the same bytes at
`$WEFT_PAYLOAD_DIR/config`. Payload names are safe single path components;
duplicates, directories, missing files, and unreadable files are rejected.

For a Python payload used as the script, place the interpreter's `--` before
the variable-expanded script path:

```bash
laptop$ weft run --payload diag.py=./diag.py \
  'uv run --locked python -u -- "$WEFT_PAYLOAD_DIR/diag.py"'
```

The same boundary applies to direct `python -u -- "$WEFT_PAYLOAD_DIR/diag.py"`
invocations. Keep the job command single-quoted so the payload path expands on
the execution host. The diagnostic `Python interpreter scope admission:
cannot safely distinguish Python interpreter options from the workload` means
the command does not provide a statically identifiable boundary before a
variable-expanded workload path. Explicit `--` supplies that boundary while
preserving interpreter options such as `-u`; it does not bypass scope admission.

`weft info JOB` prints each payload's name, byte size, SHA-256 digest, and a
retrieval command without printing its contents. Retrieve the original bytes
with `weft artifact get JOB payload:config` or stream them with
`weft artifact cat JOB payload:config`. Payloads are job-scoped input artifacts,
not permanent named assets and not attempt-scoped outputs. Their byte sizes are
included in rental disk estimates.

When using `weft run --from JOB`, payloads are inherited if no `--payload`
flags are supplied. Weft verifies each donor payload's stored size and SHA-256
against its content-addressed R2 object, then records a new job association to
the same immutable key; it neither reads the laptop's staging copy nor uploads
the bytes again. The child's association retains that object independently of
the donor's job row. If you pass any `--payload` flags, they replace the
inherited set entirely. Missing or unverifiable donor payloads refuse the new
submission.

Jobs that need HuggingFace models, datasets, or other data assets should declare
them with `--input`. Weft uses these declarations to:

1. **Pick the best host** — prefer hosts that already have the data cached
2. **Pre-stage data** — rsync assets from another host if needed
3. **Download automatically** — fetch HF models/datasets onto the target
   on-prem host if no host has them yet

```
laptop$ weft run \
  --input hf:EleutherAI/pythia-160m \
  --input hf-dataset:wikitext \
  -m "EXP-010: Developmental dynamics (Pythia-160M)" \
  'uv run python scripts/developmental_dynamics.py \
    --checkpoints 64,512,4000,32000,143000 --device cuda'
# Auto-placed on atlas (pythia-160m cached there)
```

Use `hf:<repo>` for Hugging Face model repositories and
`hf-dataset:<repo>` for dataset repositories. If a dataset is declared with
`hf:`, Weft treats it as a model and the Hugging Face model lookup can fail
before staging starts.
Use the full Hub repo ID for model inputs; local shorthand aliases such as
`hf:llama-3.1-8b` are rejected at submission with the canonical repo suggestion.

When a job reads specific files from a model repository — not the whole
repo — declare each file with `hf-file:[ORG/]REPO@<full-40-hex-commit>/path`:

```
laptop$ weft run \
  --input hf-file:google/gemma-scope-9b-it-res@e86af97a5b6fbbccca28ab654f2fda1b0768f770/layer_9/width_16k/average_l0_88/params.npz \
  --input hf-file:google/gemma-scope-9b-it-res@e86af97a5b6fbbccca28ab654f2fda1b0768f770/layer_20/width_16k/average_l0_91/params.npz \
  -m "EXP: read pinned SAE params without downloading the repo" \
  'uv run python train_sae.py'
```

The revision must be the complete 40-character commit hash — branches and
tags can move, so they cannot pin an immutable file. Weft sizes the exact
files from Hub metadata (three ~470 MB files count as ~1.4 GB, not the
multi-GB whole-repo footprint), stages only the requested filenames at the
pinned revision with `hf_hub_download(repo_id, filename, revision)` into
the ordinary HF cache layout, and marks an input ready only after verifying
that exact file on the host — a partial or whole-repo cache entry does not
certify an `hf-file:` input. `hf:` / `hf-dataset:` continue to stage whole
repositories and are unchanged.

The Hub repository ID may be unqualified (`gpt2`) or namespaced
(`openai-community/gpt2`). Weft preserves the supplied ID and its cache
namespace: `models--gpt2` and `models--openai-community--gpt2` are distinct.
One repository's cached files do not satisfy the other's exact-file inputs.

Known zero-byte files are valid; missing size metadata and directories are
errors, not zero-byte inputs. `weft data fetch --revision` cannot override an
`hf-file:` revision, including an explicit `--revision main`.

A file-only cache satisfies only its verified pinned files. It does not make
the enclosing `hf:` repository ready: repository readiness requires a successful
whole-repository download, not merely an existing snapshot directory. Staging
individual files preserves an already-ready whole-repository cache.

If the system Python cannot import the Hugging Face SDK, staging uses an isolated
`uv` environment for `huggingface-hub[hf_xet]`, independent of the project's
environment and uv indexes. This supports externally managed system Python
installations without modifying the project's dependencies.

Whole-repository prewarm checks for a reachable HF CLI or importable Python SDK.
After `uv tool install`, it adds the directory reported by `uv tool dir --bin` to
staging's `PATH` and verifies reachability before downloading. The uv tool
environment stays separate from the project's dependencies.

If the model is on atlas but not titan, Weft places the job on
atlas. If neither host has it, Weft can download it before the job
starts using `huggingface-cli`, after checking that the target HF cache volume
has enough free space. When you want to warm a cache ahead of time or ensure a
specific host has the asset, use `weft data fetch`; you do not need a separate
prefetch job.

HF cache downloads have a no-progress watchdog: a live download whose cache
size stops growing past the stall deadline is terminated with exit code 124
and a cache-lock diagnostic. A download that finishes during a progress check
retains its own exit status instead of being reported as stalled.

For declared `hf:` / `hf-dataset:` inputs on cloud rentals, Weft's staging
download runs before the job command and is allowed to contact the Hub even if
the job itself requests offline runtime mode. Weft preserves credentials and
cache/proxy settings such as `HF_TOKEN`, `HF_HOME`, `HTTPS_PROXY`, and custom
certificate variables, but forces Hugging Face offline toggles off only for the
managed staging subprocess. The job command still receives the environment you
declared, so this pattern is portable across hosts with and without direct Hub
access:

```
laptop$ weft run \
  --input hf:gpt2 \
  --env HF_HUB_OFFLINE=1 \
  --env TRANSFORMERS_OFFLINE=1 \
  'uv run python train.py'
```

On shared filesystems, Hugging Face cache directories can be owned by a
different UID than the job process. If cache writes fail with `PermissionError`,
use a project-local cache:

```
laptop$ weft run \
  --env HF_HOME=/home/oliver/code/research/my-project/cache/hf \
  --input hf:gpt2 \
  'uv run python train.py'
```

For scripts that call Hugging Face APIs at runtime, make sure host-level offline
settings are not inherited unintentionally:

```
laptop$ weft run \
  --env HF_HUB_OFFLINE=0 \
  --env TRANSFORMERS_OFFLINE=0 \
  'uv run python train.py'
```

**Declare all models your job downloads**, not just the primary one. If your
script uses `AutoTokenizer.from_pretrained("bert-base-uncased")` in addition to
the main model, declare both:

```
laptop$ weft run \
  --input hf:meta-llama/Llama-3.1-8B \
  --input hf:bert-base-uncased \
  'uv run python scripts/collect_all.sh'
```

This matters because weft uses input declarations to:
- **Estimate disk space** for cloud instances (undeclared models can cause disk-full failures)
- **Score host placement** based on data locality
- **Pre-stage data** to avoid download delays during job execution

For runtime setup that is not an input asset, such as `uv sync`, pip wheel
caches, CUDA wheels, vLLM, or temporary build trees, add explicit scratch
headroom:

```
laptop$ weft run \
  --input hf:meta-llama/Llama-3.1-8B \
  --runtime-disk 24 \
  'uv sync --project scripts/vllm-profiling && python scripts/profile.py'
```

Use `--disk N` when you want to force the total rental disk floor. Weft sizes
declared inputs, cached uv-lock estimates, Docker image overhead, and prior
observed disk peaks when available, but runtime setup caches are explicit:
add `--runtime-disk` when command startup needs extra scratch space.

Use `--disk-max N` to cap the request in the other direction. Every other knob
can only raise the estimate; `--disk-max` is the only one that lowers it, and it
is applied last — it overrides the `--disk` floor and the built-in minimum. This
matters because disk is a hard placement filter: the estimate becomes a
server-side `disk_space>=N` predicate in the offer search, so an over-estimate
shrinks the offer pool and can empty it.

The most common reason the estimate overshoots is `--input hf:<model>`, which
prices the *whole repository* from HuggingFace's `usedStorage` — including every
serialization format the repo ships (`.bin`, `.h5`, flax `.msgpack`,
`.safetensors`, ONNX, Rust). If your loader only ever fetches one of those, the
declared size can be several times what actually lands on disk. Check the real
figure with `weft job disk-calibration --project <name> --rows`, which compares
the current estimate against recorded peak disk per launch, then cap
accordingly:

```
laptop$ weft run --disk-max 90 --input hf:gpt2 --input hf:gpt2-xl 'uv run bench.py'
```

Capping is an explicit acceptance of risk. If the job then runs out of disk, the
failure is attributable to the cap rather than the estimator — weft logs the
estimated size, the cap, and the affected jobs whenever a cap binds.

The "prior observed disk peaks" path reads `disk_used_bytes` from
`job_phase_timings` and the time-series peak from `job_timeseries`. The
estimator rejects any historical sample above a 2 TB plausibility bound
(`DiskTelemetryPlausibilityBytes`) — that range is reachable only when an
agent-side `statfs` probe misreports on an overlay/fuse container root, and
the estimator chooses to surface the bad sample (via `weft job anomalies`,
structured logs, and a one-line note prepended to `placement_reasons`)
rather than silently clamp it. If your job is being held up by an
"anomalous historical disk reading" note, run `weft job anomalies` to see
which prior job produced the bogus sample.

Weft gives each execution a fresh, owner-only scratch directory under a short
system temporary root when its job environment does not define `TMPDIR`.
The default leaves room for UUID-named Unix-domain sockets, is independent of
the working directory, and is removed after execution succeeds or fails.
Scratch is not a conventional output directory; write results intended for
publication to `output/`, `outputs/`, or another declared output.

An explicit `TMPDIR` from the job environment, `.env`, or direnv takes precedence,
including an explicitly empty value. Weft does not create or remove a caller-owned
directory. Use `-e TMPDIR=...` for a different scratch location, and keep the path
short if the job creates Unix-domain sockets beneath it.

### Named assets — `asset:NAME`

When a file needs to be available to jobs on any host but isn't on Hugging
Face Hub and wasn't produced by another weft job (e.g. a hand-curated
evaluation corpus, a preprocessed pickle on your laptop), publish it as a
**named asset**. The file is uploaded to R2 once and staged onto whichever
host the consumer lands on.

```
# Publish a local file under a stable name:
laptop$ weft data publish output/exp207_eval_texts.pkl \
  --name exp207-eval-llama8b
# Published asset:exp207-eval-llama8b — uploaded, 187 MB (target path output/exp207_eval_texts.pkl)

# Publish a file that currently lives on an on-prem host:
laptop$ weft data publish --host cool30 /data/traces/toolagent.jsonl \
  --name toolagent-trace \
  --target-path data/traces/toolagent.jsonl

# Consume from any cloud rental or on-prem host with R2 access:
laptop$ weft run --gpu a100 \
  --input asset:exp207-eval-llama8b \
  -m "EXP-207 Phase 2" \
  'uv run python scripts/exp207_phase2_slicegpt_only.py'
```

Machine-readable callers can pass `--json` to get a versioned
`weft.data.publish.v1` receipt (asset name and ref, sha256, size, content
type, R2 key, target path, and whether the bytes were uploaded or reused)
instead of the human summary; see the command reference for the field
contract.

At launch time weft stages the asset into the consumer's working directory
at the path recorded when you published (or the path given by
`--target-path`). The consumer script reads it the same way it would in the
producer's workspace.
Submissions that reference an unpublished `asset:NAME` fail before the job is
recorded; `asset:` takes the published name, not a workspace path.

Name registration retries transient SQLite writer contention after the blob
has been published. A publish reports success (and emits its JSON receipt) only
after the name and target path are durably registered; non-contention errors
are returned immediately. Canceling the command context stops contention
retries and the publish fails without a success receipt. The content-addressed
blob may already be present in R2 in either failure case, so retrying the same
publish safely reuses it.

**`asset:NAME` vs `checkpoint:NAME`.** `checkpoint:` is a placement-scoring
hint that pins the consumer to a host where the file is already present
(registered via `weft data add`). It does not transport bytes. `asset:`
transports the bytes through R2 and works from any host. Use `checkpoint:`
when the file is already on a specific GPU host (e.g. a fine-tuned model on
cool100) and you want to avoid re-copying it. Use `asset:` when the file is
on your laptop, on a remote host but should become portable, or you want
any-host availability.

**`asset:NAME` vs `--needs path:<version>`.** Use `--needs` with a numeric or
`wj`-prefixed positive version when the file is the output of another weft job —
weft already auto-tracks files in
`output/` and pulls them from the producer's R2 artifacts. Use `asset:` for
files you publish explicitly (no producer job).

For multi-step data pipelines, choose the edge type by how the bytes should
move:

- Use `--produces`/`--needs` for files produced by an upstream weft job.
- Use `weft data publish --host HOST PATH --name NAME --target-path PATH` and
  `--input asset:NAME` for a host-local file that should become portable.
- Use `weft data add --host HOST PATH --name NAME` and
  `--input checkpoint:NAME` only when the consumer must run on a host that
  already has that file or directory.

Republishing under the same name overwrites the name → hash mapping.
Identical bytes skip the upload (content-addressed). v1 is single-file only;
directory publishing is planned. R2 must be configured.

### Declaring outputs

Use `--output` to declare what a job produces. This lets downstream jobs find
the data and lets Weft pre-stage it to the right host:

```
laptop$ weft run titan \
  --output file:~/outputs/traces/entropy-sweep/ \
  -m "Generate entropy traces" \
  'uv run python scripts/generate_traces.py --output ~/outputs/traces/entropy-sweep/'
# Job 4674 queued

laptop$ weft run atlas \
  --after 4674 \
  --input file:~/outputs/traces/entropy-sweep/ \
  -m "Analyze traces on A100" \
  'uv run python scripts/analyze_traces.py --input ~/outputs/traces/entropy-sweep/'
# Job 4675 queued (depends on 4674)
# Weft rsyncs traces from titan → atlas before starting
```

Weft handles the cross-host rsync automatically. You declare what the
job needs and what it produces; Weft figures out the rest.

Jobs also auto-track files written under project-local `output/` or `outputs/`.
Files staged for an artifact `--needs` dependency (including every member of a
directory need) are not republished as outputs when their content is unchanged.
If the job modifies staged bytes, the changed file is collected; an explicit
`--output` or `[tool.weft].outputs` declaration always takes precedence. If
Weft cannot establish the staged content identity, it keeps the candidate rather
than silently dropping a possible output.
Use repeated `--output` flags, or `[tool.weft].outputs` in script metadata, for
additional output files or directories outside those conventional paths. For an
exact versioned artifact edge between jobs, use `--produces PATH` on the
producer and `--needs PATH:JOB_ID` on the consumer instead of embedding tarballs
or large payloads in logs.

To inspect and retrieve files from one specific run, use the recorded attempt
number shown by `weft info <job> --all-attempts`:

```bash
weft artifact list wj23437 --attempt 2 --json
weft artifact get wj23437 output/exp011-bank/results.jsonl \
  --attempt 2 -o ./results.jsonl
```

The listing is read-only and includes each exact R2 key, size, SHA-256, and
publication state. `--json` emits `weft.artifact.attempt-list.v1`. A missing
attempt prefix or failed R2 listing is `unknown`, not an empty output set;
objects without a ready publication are labeled `unpublished`. Listing does
not mark outputs ready or create a publication report.

When querying several jobs with `--json`, stdout contains one complete JSON
object per line and no human-readable headers.

### Script metadata

Instead of passing `--gpu`, `--gpu-mem`, `--input`, etc. on every invocation,
you can declare requirements inside the script using a
[PEP 723](https://peps.python.org/pep-0723/) inline metadata block with a
`[tool.weft]` table:

```python
# /// script
# requires-python = ">=3.10"
# dependencies = ["torch", "transformer_lens"]
#
# [tool.weft]
# gpu = "h100"
# gpus = 4
# gpu-mem = 40
# inputs = ["hf:gpt2"]
# ///
```

Supported keys (all optional):

| Key         | Type             | Equivalent CLI flag |
|-------------|------------------|---------------------|
| `gpu`       | string           | `--gpu`             |
| `gpu-class` | string           | `--gpu-class`       |
| `gpus` / `gpu-count` | int    | `--gpus`            |
| `gpu-mem`   | int or `">=NGB"` | `--gpu-mem`         |
| `gpu-mem-strict` | bool       | `--gpu-mem-strict`  |
| `interconnect` | string (`any`, `pcie`, `nvlink`, `nvlink-uniform`) | `--interconnect` |
| `platform` | string (`linux/amd64`, `linux/arm64`, `darwin/amd64`, `darwin/arm64`) | `--platform` |
| `cpu-cores` | int             | `--cpu-cores`       |
| `cpu-mem` | int or `">=NGB"` (GiB) | `--cpu-mem` |
| `cpu-mem-strict` | bool | `--cpu-mem-strict` |
| `host-mem` | int or `">=NGB"` (GiB) | `--host-mem` |
| `disk` / `disk-gb` | int or `"NGB"` | `--disk`      |
| `runtime-disk` / `runtime-disk-gb` | int or `"NGB"` | `--runtime-disk` |
| `disk-max` / `disk-max-gb` | int or `"NGB"` | `--disk-max` |
| `wall-time` | duration string | `--wall-time` |
| `duplicate-run-risk` / `duplicate_run_risk` | string (`accept` or `avoid`) | `--duplicate-run-risk` |
| `gpu-arch-max`   | string      | *(no CLI flag — overrides auto-inferred GPU arch upper bound; see below)* |
| `inputs`    | list of strings  | `--input`           |
| `outputs`   | list of strings  | `--output`          |
| `tags`      | list of strings  | `--tag`             |
| `interruptible` | bool        | `--tag interruptible` |
| `image`     | string           | `.weft.toml [cloud] image` |
| `min-driver` / `min_driver` | string or int | `.weft.toml [cloud] min_driver` |
| `cuda-driver-min` (or legacy `min-cuda` / `min_cuda`) | string | `--cuda-driver-min` |
| `image-pull-secret` / `image_pull_secret` | string | `.weft.toml [cloud] image_pull_secret` |
| `runpod-cloud-type` / `runpod_cloud_type` | string (`community` or `secure`) | `--runpod-cloud-type` |
| `vast-cap-add` | list of strings | Vast.ai `--cap-add` (cloud instance launch) |
| `uv-args`   | list of strings  | *(injected into `uv run`)* |
| `env`        | table of strings | `--env` (merged)           |
| `pre-install` | string          | *(prepended to command)*   |

CLI flags override script metadata; tags are additive (merged from both
sources). `weft run --no-script-tags` opts out of newly inferred tags from the
command script, including its `preemptible`/interruptible default, without
removing explicit `--tag` values or system/client tags from other sources.
The intent is recorded on the submission and retained by copies and retries;
`--no-script-tags=false` restores normal metadata-tag merging.
`--from` copies the source job's stored tags without reconstructing their
origin. An explicit `--tag` replaces that copied set; combine `--tag=` with
`--no-script-tags` to copy no stored tags and infer no new script tags.
Inputs, outputs, environment, setup, UV options, and resource metadata retain
their normal precedence. With `--from`, payloads are copied by immutable R2
reference unless one or more explicit `--payload NAME=PATH` flags are supplied;
that explicit list replaces the inherited payload set. Inherited donor objects are verified before admission, and a missing or
unverifiable inherited payload refuses the copy rather than silently dropping
it. An explicit payload replacement does not depend on the donor objects.
For inputs, repeated CLI `--input` flags replace script-inferred
inputs, while project-level `.weft.toml` inputs remain included. This lets a
one-off run select a smaller model set without losing project data declarations.
The replacement is recorded on the job at submission. Retries keep the
submitted inputs unchanged; a later `--refresh-source` re-reads project and
script declarations but honors the recorded replacement, so the replaced
script inputs stay excluded while project inputs remain.
`gpu = "cpu"` (or `gpu-class = "cpu"`) explicitly requests no GPU, the same as
`--gpu cpu`. Declaring `gpus`, `gpu-mem`, `gpu-mem-max`, or a nonempty
`CUDA_VISIBLE_DEVICES` alongside it is an error. A CLI `--gpu cpu` overrides
every GPU key in the script. This format is compatible with `uv`'s own PEP 723
support — you can declare both Python dependencies and weft resource requirements
in the same block.

`cpu-mem` declares workload RAM, with 2 GiB of headroom unless
`cpu-mem-strict = true`. `host-mem` declares a reported host-capacity floor
without headroom or a workload reservation. Placement takes the larger of
these independent requirements. For example, `host-mem = 64` and
`cpu-mem = 16` require 64 GiB capacity and reserve 18 GiB workload RAM.
An explicit `--host-mem 0` clears the capacity requirement even when the script
declares it. See [memory floors and headroom](placement.md#memory-floors-and-headroom).

`--wall-time` bounds setup and command execution on inventory hosts and rentals; input/source staging occurs before the wall clock starts. Staging is independently bounded to one hour per attempt. `weft info` reports the staging duration separately. It is distinct from `--max-time`, which bounds the
lifetime of a rental instance and does not apply to inventory jobs. A wall-time
expiry records `wall_timeout`; the job log prints `weft: command starting`
immediately before launching the user command so a timeout before that marker is
unambiguously pre-command work.

`duplicate-run-risk = "avoid"` (or `"accept"`) sets this job's own
duplicate-run-risk policy, overriding the global `[autopilot]
duplicate_run_risk` for this job only. Use `avoid` for a script that must not
run twice (it costs money or corrupts a result) and `accept` for one where
waiting on a lost host costs more than a duplicate. Any other value is a
submission error. See [Duplicate-run risk](placement.md#duplicate-run-risk).

`runpod-cloud-type = "secure"` is a per-job RunPod placement override. It
records the job as RunPod-bound and searches/creates RunPod secure-cloud pods
for that job without changing the global RunPod default for other jobs.

Malformed PEP 723 metadata is a submission error. Weft does not ignore a broken
`[tool.weft]` table, because doing so would silently drop resource constraints,
inputs, and environment defaults.

The `uv-args` key injects extra arguments into `uv run` commands. For example,
`uv-args = ["--system"]` rewrites `uv run script.py` to
`uv run --system script.py`. For common direct Python invocations like
`python script.py` and `python3 script.py`, weft also rewrites to `uv run`
before applying `uv-args`.

The `env` key sets environment variables for the job. Declare it as a TOML
sub-table:

```toml
[tool.weft.env]
UV_SYSTEM_PYTHON = "1"
CUDA_HOME = "/usr/local/cuda"
```

This is equivalent to passing `--env UV_SYSTEM_PYTHON=1 --env CUDA_HOME=/usr/local/cuda`.
Env vars from script metadata are merged with `--env` flags (both sources are
kept; `--env` flags take precedence for duplicate keys at the runner level).
This is useful for container-based jobs that need specific environment
configuration, such as `UV_SYSTEM_PYTHON=1` for scripts that import packages
from the container's system Python.

The `pre-install` key specifies a shell command to run before the job command.
It is prepended to the command with `&&`. This is useful for installing system
packages on cloud instances:

```toml
[tool.weft]
pre-install = "apt-get update && apt-get install -y libnuma-dev"
```

The `interruptible` key opts the job into interruptible cloud placement:

```toml
[tool.weft]
interruptible = true
```

Use this only for jobs that are safe to resume/retry (for example, periodic
checkpoint writes to declared output directories). The key `preemptible` and
tag `preemptible` are accepted as synonyms.

### Project display short names

Long project names (`llm-performance-models`) can crowd the job list's capped
project column. Either the project or the viewer can declare a short display
name. In the project's `.weft.toml`:

```toml
[project]
short_name = "augur"
```

or per viewer in `~/.config/weft/config.toml`:

```toml
[project_short_names]
llm-performance-models = "augur"
```

The user config takes precedence over the project config, and either beats the
real name. The job list's project column, grouped-status rows, and
group-by-project headers show the short name, and the `--project` / TUI `/`
filter matches either form. Display only: JSON/TSV output, the database, and
job submission always use the real project name.

#### `[tool.uv]` index settings

Weft also reads `[tool.uv]` settings from the PEP 723 metadata block. Since
`uv run` does not natively read `[tool.uv]` from inline script metadata, weft
extracts `index-url` and `extra-index-url` and converts them to `UV_INDEX_URL`
and `UV_EXTRA_INDEX_URL` environment variables. This is useful for scripts that
need packages from custom PyPI indexes (e.g., CUDA-specific wheels):

```python
# /// script
# dependencies = ["sglang[srt]>=0.4", "pynvml>=12.0"]
# [tool.uv]
# index-url = "https://docs.sglang.ai/whl/cu124"
# extra-index-url = ["https://pypi.org/simple", "https://flashinfer.ai/whl/cu124/torch2.5"]
# [tool.weft]
# gpu = "nvidia>=20GB"
# image = "nvidia/cuda:12.4.1-devel-ubuntu22.04"
# pre-install = "apt-get update && apt-get install -y libnuma-dev"
# ///
```

Explicit `[tool.weft.env]` entries for `UV_INDEX_URL` or `UV_EXTRA_INDEX_URL`
take precedence over `[tool.uv]` values.

#### vLLM and SGLang

For vLLM, keep the dependency in PEP 723 or `pyproject.toml` and run through
`uv`. Weft treats `vllm` as a CUDA-heavy dependency, adds disk headroom, and can
select a PyTorch CUDA image when no image is configured:

```python
# /// script
# requires-python = ">=3.10,<3.13"
# dependencies = ["vllm>=0.6", "transformers"]
# [tool.weft]
# gpu = "ampere+>=24GB"
# inputs = ["hf:gpt2"]
# ///
```

For serving jobs that need a pinned CUDA base image, keep the vLLM and
Transformers versions matched. This pin set is known to work on CUDA 12.4:

```python
# /// script
# requires-python = ">=3.10,<3.13"
# dependencies = [
#   "vllm==0.8.5",
#   "transformers==4.51.3",
# ]
# [tool.weft]
# gpu = "ampere+>=24GB"
# image = "nvidia/cuda:12.4.1-devel-ubuntu22.04"
# inputs = ["hf:gpt2"]
# ///
```

Invoke PEP 723 scripts as `uv run script.py`, not `uv run python script.py`.
The direct form selects the script's dependency environment and adjacent script
lock. The form with an extra `python` runs in the project environment and uses
the project `uv.lock` instead. Weft warns before submission because the nearly
identical commands can therefore resolve different dependency graphs. Console
scripts such as `vllm` may also be missing even though they are declared in the
script metadata.

For SGLang, use the project runtime image path unless you have a known-good
custom image. Weft infers this image for commands whose script name clearly
contains `sglang`, but declaring it in script metadata is more robust:

```python
# /// script
# requires-python = ">=3.10,<3.13"
# dependencies = ["sglang[srt]>=0.4", "pynvml>=12.0"]
# [tool.weft]
# gpu = "ampere+>=24GB"
# image = "lmsysorg/sglang:v0.5.10.post1"
# min-driver = "535"
# min-cuda = "12.9"
# ///
```

For FP4 KV cache jobs (`kv_cache_dtype=fp4_e2m1`), Weft selects the current
SGLang CUDA 13 development runtime automatically when it sees the FP4 setting
in the command or referenced script. You can also request it explicitly:

```toml
[tool.weft]
image = "sglang:dev-cu13"  # resolves to lmsysorg/sglang:dev-cu13
min-cuda = "13.0"
```

If a vLLM or SGLang job fails with a missing framework package, missing
`libnuma`, or missing `flashinfer`, `weft status` and `weft info` include the
diagnosis and the runtime path to use on retry.

The `image` key specifies a Docker image for cloud execution. Image precedence
(highest to lowest): script `image` > matching `.weft.toml [cloud.image-overrides]`
entry > `.weft.toml [cloud] image` > auto-selected image > global
default. Auto-selection picks a `pytorch/pytorch` image when the project uv
environment is the one that imports torch, and an `nvidia/cuda` base image at
the resolved CUDA floor when a PEP 723 script owns its own environment
(`isolated`, or its own inline torch/CUDA dependencies); it uses a `-devel`
variant when a dependency needs `nvcc` at run time. Script metadata works with
any command that references a `.py` file,
including `uv run script.py`, `python script.py`, and compound commands like
`pip install foo && python script.py`.

For custom or vendor-curated images, weft reads OCI image metadata and applies
NVIDIA `NVIDIA_REQUIRE_CUDA` constraints during cloud placement when it can
fetch the image config. You can also declare explicit floors:

```python
# /// script
# [tool.weft]
# image = "ghcr.io/acme/custom-runtime:cuda129"
# min-driver = "535"
# cuda-driver-min = "12.9"
# image-pull-secret = "ghcr.io"
# ///
```

`min-driver` filters Vast.ai offers by NVIDIA driver version. `cuda-driver-min`
filters providers that report CUDA compatibility (`cuda_vers>=X.Y` on Vast.ai);
providers that do not expose CUDA/driver compatibility are treated as unknown
and lose to any known-compatible offer. If every available offer is unknown,
weft may still use one and will diagnose driver/runtime incompatibility if the
job fails. `image-pull-secret` names a configured `[registry]` entry; if it is
omitted, weft matches by the image registry hostname.

`cuda-driver-min` accepts a CUDA version (`"12.9"`), a torch wheel tag
(`"cu128"`), or a generation name (`"hopper"`, `"blackwell"`). Legacy key names
`min-cuda` / `min_cuda` remain accepted as synonyms; the equivalent CLI flag is
`--cuda-driver-min` on `weft run`.

When `uv.lock` or `pyproject.toml` pins torch/CUDA wheels, weft also infers a
provider CUDA floor from the wheel variant and NVIDIA CUDA package versions
(for example `nvidia-cusparse-cu12==12.8.x` implies `cuda-driver-min = "12.8"`).
Explicit `cuda-driver-min` values are still useful when the lockfile is
unavailable, when a script orchestrates an isolated venv that resolves torch on
the rental, or when custom runtime packages require a stricter floor. Prefer
the PEP 723 declaration over `--cuda-driver-min` on the CLI when the floor is
a permanent property of the script.

The `vast-cap-add` key requests extra Linux capabilities on Vast.ai
instances. Example:

```python
# /// script
# [tool.weft]
# gpu = "nvidia>=24GB"
# vast-cap-add = ["SYS_ADMIN"]
# ///
```

This maps to `vastai create instance ... --cap-add SYS_ADMIN` for any launch
group containing that job. If a grouped launch contains mixed jobs and any job
sets `vast-cap-add`, the new instance is launched with the union of requested
capabilities. For safety, groups that request `vast-cap-add` are not placed on
existing reusable instances with unknown launch capabilities.

`[tool.weft]` metadata is applied when submitting a new job (`weft run`). A
retry reuses the submitted GPU requirements without reading the script again;
`weft retry --refresh-source` re-reads the script block and re-applies its GPU
defaults. Explicit `weft retry --gpu/--gpu-class/--gpu-mem/--gpu-mem-strict`
flags win in either mode.

**Setup environment ownership:** For a direct `uv run script.py` invocation,
including forms such as `uv run --script --python VERSION path.py`, Weft
recognizes the script's PEP 723 block and skips project-level `uv sync`
automatically. The same applies when uv itself is pinned through
`uv tool run --from uv==VERSION uv run ...`. A self-contained script resolves
its own dependencies, so preparing the project environment adds setup time,
disk use, and another failure path. The job log records why
project setup was skipped. Compound, ambiguous, and project-importing commands
keep project setup. So do tool launchers Weft cannot prove, such as another
`--from` distribution, extra tool options, or a dynamic version.

CUDA preflight follows the submitted Python interpreter and shell environment.
Quoted interpreter paths, inline assignments, and `env` wrappers retain their
environment selection. A direct uv script probe preserves the script metadata
and lockfile without executing the script body or submitted preparation steps.
Project uv probes receive the workload's post-setup run environment, including
the image-managed no-sync policy. A uniquely attributable Python or uv step in
a compound command is probed without running preceding neutral preparation
or opening workload redirection targets. Multiple explicit Python stages can
share a probe when each uses the identical `uv run --locked` interpreter and
environment prefix, without shell redirections or intervening directory or
environment changes. Preparation between shared stages must have literal
arguments and cannot assign shell variables, including through `printf -v`.
For example, `uv run --locked python check.py && uv run --locked python train.py`
uses one project environment. Different interpreter prefixes, direct uv scripts,
isolated environments, and other unproven multi-stage scopes are rejected
rather than replaced by an ambient interpreter.

**Image Torch reuse:** On a PyTorch image, project `uv sync` can reuse the
image's installed Torch instead of reinstalling Torch and its NVIDIA runtime
wheels. Reuse skips every image-provided package that `uv.lock` lists (`torch`,
`torchvision`, `torchaudio`, `nvidia-*-cuNN` runtime libraries, `triton`), so
Weft requires each of them to conform. It reuses the image only when:

- the image interpreter satisfies the project's interpreter requests, and no
  explicit `UV_PYTHON` or `UV_PROJECT_ENVIRONMENT` selects another interpreter
  or environment;
- `uv.lock` resolves each of those packages exactly once, for every platform,
  and uv confirms offline that the lock is current for `pyproject.toml`;
- for each of those packages, the image's installed distribution is the locked
  release and build, and the lock identifies a supported publisher. Image
  metadata records a name and version, not artifact provenance: reuse therefore
  accepts only PyPI (`https://pypi.org/simple`, with files on
  `https://files.pythonhosted.org/packages/`) or a canonical PyTorch CUDA index
  (`https://download.pytorch.org/whl/cuNNN`, with files under
  `https://download.pytorch.org/whl/cuNNN/` for that same variant). Private
  registries/mirrors, nightly or variant-less indexes, direct URLs, local
  wheels/projects, editable/virtual projects and git sources decline to normal
  locked sync. A locked local label
  such as `2.7.0+cu128` needs that exact label. A PyPI Torch-family version
  such as `2.7.0` needs an image label naming the single CUDA variant the lock
  implies through its wheel index or `nvidia-cuda-runtime-cuNN` version. Other
  packages need the exact version;
- the project `.venv`, started as the workload starts it, imports exactly those
  image distributions. NVIDIA runtime ownership is established from each
  distribution's RECORD, including its import namespace portions and native
  library tree; unresolved files, symlinks/escapes, or an earlier conflicting
  `nvidia/<library>` tree decline reuse. This checks code-only trees on
  `PYTHONPATH` and in `.venv` even when they have no distribution metadata,
  without executing package initializers. Unrelated children of the shared
  `nvidia` namespace are harmless. A Torch already installed in `.venv`, a user
  site, or `PYTHONPATH` would shadow the image.

Anything else gets normal `uv sync` with the locked packages: a different
version or build, a lock that resolves Torch per platform or is stale or
unreadable, an image whose packages cannot be read, or a shadowing `.venv`.
Weft does not fall back to a `pyproject.toml` pin or pick one of several
locked Torch entries. The workload then keeps uv's normal run synchronization.
Only a setup that applied reuse records it, and the workload gets
`UV_NO_SYNC=1` only while that record matches its command and project files
and `.venv` still imports the image packages. The job log records the compared
versions or the reason reuse was declined or `UV_NO_SYNC` withheld. Weft never
rewrites `uv.lock` to match the image. A direct PEP 723 script owns its
environment and skips project setup, so this decision does not apply to it.

Use `isolated = true` in `[tool.weft]` only as an explicit override for a
self-contained command whose environment ownership Weft cannot infer. A script
that needs the project package must declare it in the script environment (for
example through PEP 723 `[tool.uv.sources]`) or deliberately run in the project
environment. Running project `uv sync` first does not make that package visible
to a PEP 723 script environment. See decision 0023.

### GPU architecture upper bound (auto-inferred from torch pin)

Pinned PyTorch wheels target a fixed set of CUDA compute capabilities. Running
on a newer GPU than the wheel was built for fails at kernel-launch time —
sometimes with a clear "no kernel image is available for execution" error,
sometimes with a confusing illegal-memory-access. To prevent this, weft infers
an upper bound on GPU compute capability from the project's torch pin and
filters out incompatible hosts and cloud offers.

How it works:

- At submission time, weft reads `uv.lock` (preferred) or `pyproject.toml`,
  finds the pinned torch version and CUDA wheel variant (e.g. `cu121`, `cu128`),
  and looks up the highest compute capability supported by those wheels.
- That cap becomes a **hard filter**: hosts and cloud offers whose GPUs
  exceed the cap are excluded. GPUs with unknown caps are accepted.
- Weft prints the inferred ceiling once at submission, e.g.
  `Inferred GPU arch ceiling: compute cap <= 9.0`.

With `--setup none`, bare `python` commands use the ambient runtime, including
the selected container image; the project's Torch pin does not describe that
runtime. Explicit script architecture bounds and CUDA/driver floors still
apply. `uv run` project environments, qualified interpreter paths, Python
environment redirection, and unresolved shell scope retain project bounds.
This includes `PATH`, `PYTHONPATH`, `PYTHONHOME`, `VIRTUAL_ENV`, or
`UV_PROJECT_ENVIRONMENT` set through `--env` or `[tool.weft.env]`.
Weft's automatic attempt-private environment paths enforce isolation; they do
not count as user declarations of Python environment ownership. Setup,
preflight probes, and the workload still receive those confinement settings.

For a direct PEP 723 invocation, automatic bounds come from the script's own
wheels. Explicit environment redirection can also expose the project wheels.
In that case, both environments contribute: the stricter architecture ceiling
and higher CUDA and architecture floors apply under either setup policy.

Queued jobs re-resolve these inferred bounds without changing their identity
or requiring a replacement submission.

Clearing or replacing a recorded architecture ceiling requires readable
script sources with valid metadata, or a confirmed absence of metadata in
those sources. Missing, unreadable, malformed, or incomplete script metadata
keeps the recorded ceiling; metadata refresh reports the error without
overwriting the stored bounds.

To override, set `gpu-arch-max` in `[tool.weft]`:

| Value          | Effect                                                     |
|----------------|------------------------------------------------------------|
| `"any"`        | Disable filtering (use when wheels are source-built/nightly with broader arch coverage). |
| `"hopper"`     | Cap at the highest cap for that generation (`9.0`).         |
| `"9.0"`        | Cap at exactly that compute capability.                     |
| `""` *(default)* | Auto-infer from `uv.lock` / `pyproject.toml`.            |

Example: a project pinned to `torch==2.4.1+cu121` only ships kernels up to
`sm_9.0`. Without this filter, a Vast.ai offer for an `RTX PRO 4500 Blackwell`
(`sm_12.0`) would be picked, the instance would launch, and the job would die
on first kernel call. With the filter, the offer is rejected before launch.

For cloud auto-placement, a pyproject range such as `torch>=2.5` is not enough
for compatibility inference unless it has been resolved into `uv.lock`.
Otherwise the rental can resolve a newer CUDA wheel than the lower bound
suggests. Run `uv lock`, use an exact torch dependency plus a CUDA-specific
`[tool.uv]` index or `cuda-driver-min`, or target an explicit `--host`.

If you've upgraded to wheels that *do* include newer arches but `uv.lock` hasn't
been refreshed, set `gpu-arch-max = "any"` for that script as a temporary
escape hatch.

### Avoiding GPU over-provisioning

To select hardware without reserving all its VRAM, declare both
`gpu = "nvidia>=24GB"` and `gpu-mem = 8` in `[tool.weft]`, or use
`--gpu 'nvidia>=24GB' --gpu-mem 8` (illustrative workload budget only).
The capacity selector checks total VRAM; workload reservation, including
headroom unless strict, checks free VRAM. A lone `>=` selector retains its
conservative live gate.

The `gpu-mem` value is a **requested floor**. By default, weft adds a `+2GB`
safety margin for placement and queue admission checks. For example,
`gpu-mem = 8` is treated as an effective `10GB` requirement. Use strict mode
(`gpu-mem-strict = true` or `--gpu-mem-strict`) to keep exact matching.

**Hardware-ceiling values skip the +2GB headroom automatically.** When
`gpu-class`/`gpu` names a specific model and `gpu-mem` matches that model's
actual capacity (A100 80GB, H100 80GB, H200 141GB, RTX 4090 24GB, and other
known sizes), weft recognises the request as "I want this exact hardware"
and does not inflate the filter above the model's `gpu_ram`. So
`gpu-class = "a100"` + `gpu-mem = 80` and `gpu = "a100>=80GB"` produce the
same search — both target `gpu_ram>=80` and match A100 80GB offers. Without
this, adding the headroom would yield `gpu_ram>=82`, which excludes every
A100 80GB host because their `gpu_ram` reports exactly 80GB. The known-
hardware table lives in `internal/vastai/hardware_memory.go`.

Memory inside a GPU selector is different. `gpu = "a100>=80GB"` or
`--gpu 'a100>=80GB'` means "use an A100-class GPU whose advertised capacity is at
least 80GB"; weft does not add `+2GB` to that hardware floor. Use separate
`gpu-mem` / `--gpu-mem` when the number is the workload's expected VRAM use.

GPU selectors can also pin known data-center variants. `gpu = "h100"` remains
broad, while `gpu = "h100-pcie"` selects H100 PCIe and `gpu = "h100-hbm3"`
selects the H100 SXM/HBM3 class. `h100-sxm` and `h100-nvl` are also accepted
when the job needs those variants specifically.

The default floor is 20GB when any GPU flag is used and no explicit `gpu-mem`
is provided. For lightweight workloads, this default causes the bidding system
to consider all GPU tiers including expensive H100 and H200 instances that
provide no speedup.

Set `gpu-mem` to actual peak VRAM usage (with headroom) to keep the floor low.
A lower floor means the bidding system can select cheaper, smaller GPUs that are
just as fast for the workload:

```python
# /// script
# [tool.weft]
# gpu = "nvidia"
# gpu-mem = 8
# inputs = ["hf:gpt2", "hf-dataset:wikitext"]
# ///
```

For example, GPT-2 small (124M params) training uses ~3GB of VRAM. Declaring
`gpu-mem = 8` gives an effective `10GB` floor by default, which still allows
placement on GPUs like the T4 (16GB), while avoiding exact-capacity 8GB cards.
If you need exact 8GB matching, set `gpu-mem-strict = true`.

### Running CPU-only scripts on cloud rentals

Vast.ai is a GPU marketplace — every offer ships with at least one GPU
attached. A "CPU-only" job that spills to a rental will still land on a
machine with a GPU, and a script that auto-detects CUDA
(`device = "cuda" if torch.cuda.is_available() else "cpu"` is the common
idiom) will happily start using it. Three failure modes follow:

1. **Old GPU rejects the workload.** Cheap offers often have Pascal (sm_61)
   or Volta (sm_70) cards. Recent PyTorch wheels (2.5+) drop support for
   sm_60/sm_61 and surface as
   `CUDA error: no kernel image is available for execution on the device`
   on the first tensor allocation. The `gpu-arch-max` weft auto-infers from
   your torch pin is an *upper* bound; it does not exclude too-old offers.
2. **CUDA wheel download eats the budget.** Linux torch wheels from PyPI
   include CUDA runtime and weigh ~2.5 GB. On a slow rental (Vietnam,
   intermittent peering) `uv sync` can blow past your max-time before the
   script ever starts. The job exits with code 124 and you pay for nothing.
3. **GPU rental wasted on CPU work.** Even when the script runs, you are
   paying GPU `$/hr` for code that never touches the GPU.

The `cpu-intensive` tag does NOT prevent GPU placement on rentals — it only
filters offers for adequate CPU cores (see [placement.md](placement.md)).
Declaring `gpu = "cpu"` (or passing `--gpu cpu`) records the job with no GPU
requirement. It gets no GPU class, no GPU memory reservation, and no GPU
count, so CPU-only and Apple hosts stay eligible. It does not hide a GPU that
the machine happens to have. A torch project's CUDA bounds still apply on
NVIDIA hosts, because torch would use that GPU. To actually run on CPU, hide
the GPU from the script:

```python
# /// script
# [tool.weft]
# tags = ["cpu-intensive"]
# [tool.weft.env]
# CUDA_VISIBLE_DEVICES = ""
# ///
```

An empty `CUDA_VISIBLE_DEVICES` makes `torch.cuda.is_available()` return
`False`, so the standard auto-detect idiom falls through to CPU. This works
regardless of which GPU the rental ships with — Pascal, Volta, or H100. The
equivalent on the CLI is `--env CUDA_VISIBLE_DEVICES=`.

The runner preserves that empty value and skips its Torch CUDA preflight.
GPU placement constraints can still select rental hardware; they do not
override explicit CPU execution. The `cpu-intensive` tag alone does not
disable GPU assignment or the CUDA preflight.

For a *one-off* CPU run inside a normally-GPU project, the CLI form is fine.
For a script whose intent is permanently CPU-only, put it in PEP 723 so
retries and re-submissions inherit it. If you want to be doubly explicit,
also override the device in the script itself:

```python
import os
os.environ.setdefault("CUDA_VISIBLE_DEVICES", "")
import torch
DEVICE = torch.device("cpu")
```

This still pays the CUDA wheel download cost. To avoid that as well, pin
torch to the CPU index in `pyproject.toml`:

```toml
[tool.uv.sources]
torch = [{ index = "pytorch-cpu" }]

[[tool.uv.index]]
name = "pytorch-cpu"
url = "https://download.pytorch.org/whl/cpu"
explicit = true
```

That cuts the wheel from ~2.5 GB to ~200 MB, which is what makes the slow-
rental scenario tolerable. It changes the lockfile though — if other
collaborators or environments need CUDA torch, isolate this in a CPU-only
lock or a uv group. `UV_TORCH_BACKEND=cpu` alone is **not** enough: uv
honors the lockfile over the env var, so a CUDA-pinned `uv.lock` will still
download the CUDA wheel.

**Steering placement toward a small instance.** The submission path will
reuse any rental whose GPU satisfies the job's constraints. A CPU-only job
with no GPU flag will happily queue behind big jobs on an existing A100.
Either let the autopilot pick this up (the cheapest instance wins on
$/hr), or pass `--gpu rtx_3090 --gpu-mem 4 --gpu-mem-strict` (or another
cheap class) plus `--tag rental` to force `weft start instance` onto a
fresh small box. Pick whichever cheap GPU class your provider has plenty
of offers for; the constraint exists only to lose the placement competition
with an expensive idle instance.

### Project-relative data inputs

Use the `local:` prefix to declare project-relative directories that should be
synced to the remote host before the job runs:

```python
# /// script
# [tool.weft]
# inputs = ["local:data/conllu/", "hf:bert-base-uncased"]
# outputs = ["local:cache/representations/"]
# ///
```

Or via CLI:

```
weft run --input local:data/conllu/ -- uv run python src/extract_representations.py
```

`local:` paths are resolved relative to the project directory and synced via
rsync as extra paths — they bypass default sync excludes (like `cache/`). Use
subdirectories rather than syncing an entire large `data/` tree.

A retry (`weft job restart`) retains the submitted input/output declarations
and GPU keys, reusing the recorded `local:` paths without re-reading the
project. `--refresh-source` re-scans project and script metadata so updated
`local:` declarations take effect without manual `--input` flags. Explicit
retry resource flags take precedence in both modes.

### Checking data locality

See what's cached where:

```
laptop$ weft data where hf:meta-llama/Meta-Llama-3-8B
HOST     SIZE     LAST SEEN   PATH
titan    15.2GB   3m ago      /home/oliver/.cache/huggingface/hub/models--meta-llama--Meta-Llama-3-8B
atlas    15.2GB   8m ago      /home/oliver/.cache/huggingface/hub/models--meta-llama--Meta-Llama-3-8B
```

To refresh inventory from an existing cache:

```
laptop$ weft host data atlas --scan
```

To request that a host download a model or dataset now:

```
laptop$ weft data fetch hf:meta-llama/Meta-Llama-3-8B --host atlas
# Request 17 completed

laptop$ weft data requests --host atlas
ID  HOST   ASSET                           REVISION  STATUS     REQUESTED  SIZE
17  atlas  hf:meta-llama/Meta-Llama-3-8B  main      completed  0s ago     15.2GB
```

If the observing CLI exits before it confirms the download, inspect the recorded
request rather than starting another fetch:

```bash
weft data requests reconcile 17 --json
```

Reconciliation uses the request's durable host/run binding. It completes only
after a zero exit and verified cache readiness, or records a positively observed
nonzero exit as failure. Unknown evidence leaves the request unchanged. Legacy
requests without that binding stay unknown; matching a directory by time or
process ID cannot establish ownership. This command does not launch a download.

`localhost` is also supported as a fetch target when you want to populate the
local machine's Hugging Face cache without going through SSH:

```
laptop$ weft data fetch hf:meta-llama/Meta-Llama-3-8B --host localhost
# Request 18 completed
```

### Registering research checkpoints

For non-HuggingFace data (model checkpoints, gradient snapshots, etc.), register
them manually so weft can use them for placement scoring:

```
laptop$ weft data add ~/code/research/LM2/runs/gpt2-ft-v1
# Registered checkpoint:LM2/runs/gpt2-ft-v1 on studio

laptop$ weft data add ~/code/research/LM2/runs/gpt2-ft-v1 --host cool100
# Registered checkpoint:LM2/runs/gpt2-ft-v1 on cool100

laptop$ weft data where checkpoint:LM2/runs/gpt2-ft-v1
HOST     SIZE   LAST SEEN   PATH
studio   -      0s ago      ~/code/research/LM2/runs/gpt2-ft-v1
cool100  -      0s ago      ~/code/research/LM2/runs/gpt2-ft-v1
```

For data outside a repository, use `--name` to set an explicit asset ID:

```
laptop$ weft data add ~/research/data/gradient-datasets/gpt2-grads \
  --host studio --name gpt2-grads-wikitext
```

Then use `--input checkpoint:<name>` for auto-placement:

```
laptop$ weft run --input checkpoint:LM2/runs/gpt2-ft-v1 'uv run python eval.py'
# Auto-placed on studio or cool100 (whichever has the checkpoint)
```

## Ablation sweep with a fan-out dependency chain

A common ML research pattern: run one baseline configuration, then fan out
multiple ablation variants that each depend on the baseline completing first
(e.g., to reuse a shared cache, confirm the pipeline works, or serialize GPU
access).

### Baseline first

```
laptop$ weft run atlas --gpu 1 \
  --tag markov-attention --tag EXP-112 \
  -m "EXP-112: Unpruned + LoRA control (GPU 1)" \
  'uv run python -u scripts/exp112_pruning_lora_recovery.py \
    --device cuda --criterion unpruned'
# Job 4823 queued
```

### Fan out ablations with `--after`

```
laptop$ weft run atlas --gpu 1 --after 4823 \
  --tag markov-attention --tag EXP-112 \
  -m "EXP-112: Reverse L1 (GPU 1)" \
  'uv run python -u scripts/exp112_pruning_lora_recovery.py \
    --device cuda --criterion reverse_l1'
# Job 4828 queued (depends on 4823)

laptop$ weft run atlas --gpu 1 --after 4828 \
  --tag markov-attention --tag EXP-112 \
  -m "EXP-112: Gamma + Alpaca (GPU 1)" \
  'uv run python -u scripts/exp112_pruning_lora_recovery.py \
    --device cuda --criterion gamma'
# Job 4829 queued (depends on 4828)

laptop$ weft run atlas --gpu 1 --after 4829 \
  --tag markov-attention --tag EXP-112 \
  -m "EXP-112: L1-norm + Alpaca (GPU 1)" \
  'uv run python -u scripts/exp112_pruning_lora_recovery.py \
    --device cuda --criterion l1_norm'
# Job 4830 queued (depends on 4829)
```

The whole chain runs sequentially on GPU 1. If any step fails, downstream jobs
don't start, so you can fix the issue and retry from that point.

### Multiple random seeds as a sub-chain

```
for seed in 0 1; do
  weft run atlas --gpu 1 --after 4830 \
    --tag markov-attention --tag EXP-112 \
    -m "EXP-112: Random seed=$seed + Alpaca (GPU 1)" \
    "uv run python -u scripts/exp112_pruning_lora_recovery.py \
      --device cuda --criterion random --seed $seed"
done
# Job 4832 queued (depends on 4830)
# Job 4833 queued (depends on 4832)
```

### Use `--after-any` for jobs that should run regardless

If you want a cleanup or summary job to run even if a step fails:

```
laptop$ weft run atlas --after-any 4830 \
  -m "Summarize EXP-112 results" \
  'uv run python scripts/summarize_exp112.py'
```

## Running parallel experiments across GPUs

On a multi-GPU host like atlas (2x A100 + 8x RTX 2080 Ti), you can run
independent experiments in parallel by pinning them to different GPUs.

### Two independent signal sweeps, one per A100

```
# GPU 0: entropy-based signals
laptop$ weft run atlas --gpu 0 \
  --tag adaptive-escalation --tag EXP-005 \
  -m "EXP-005: entropy signal (A100 GPU 0)" \
  'uv run python scripts/run_backtracking_search.py \
    --signal entropy --dtype bfloat16 --resume'
# Job 4822 queued

laptop$ weft run atlas --gpu 0 --after 4822 \
  --tag adaptive-escalation --tag EXP-005 \
  -m "EXP-005: entropy_delta signal (A100 GPU 0)" \
  'uv run python scripts/run_backtracking_search.py \
    --signal entropy_delta --dtype bfloat16 --resume'
# Job 4825 queued (depends on 4822)

# GPU 1: different signals in parallel
laptop$ weft run atlas --gpu 1 \
  --tag adaptive-escalation --tag EXP-005 \
  -m "EXP-005: random signal baseline (A100 GPU 1)" \
  'uv run python scripts/run_backtracking_search.py \
    --signal random --dtype bfloat16 --resume'
# Job 4834 queued (runs simultaneously with 4822)

laptop$ weft run atlas --gpu 1 --after 4834 \
  --tag adaptive-escalation --tag EXP-005 \
  -m "EXP-005: varentropy signal (A100 GPU 1)" \
  'uv run python scripts/run_backtracking_search.py \
    --signal varentropy --dtype bfloat16 --resume'
# Job 4836 queued (depends on 4834)
```

GPU 0 and GPU 1 each have their own sequential chain, but the two chains run
concurrently. This doubles throughput for independent experiments.

## Combinatorial grid: every combination of parameters

When you need to run the same tool across every combination of inputs and
settings — e.g., measuring compression across datasets, data types, and codecs:

```
for dataset in gpt2-baseline gpt2-gct gpt2-backslash gpt2-gct-backslash; do
  for dtype in gradients weights; do
    for granularity in whole-file per-layer; do
      weft run titan \
        --tag compression-lab --tag reg-matrix-ans \
        -m "sparse-ans $dataset $dtype $granularity" \
        "uv run compression-lab measure \
          --data ~/code/research/data/regularization-matrix/$dataset/${dtype}_*.safetensors \
          --codec sparse-ans --granularity $granularity"
    done
  done
done
```

This produces 16 jobs (4 datasets x 2 data types x 2 granularities). Tags let
you filter them as a group in the TUI or when listing:

```
laptop$ weft list --tag reg-matrix-ans --status completed
```

Run a second codec variant by changing the tag and codec:

```
# Same grid, different codec
for dataset in gpt2-baseline gpt2-gct gpt2-backslash gpt2-gct-backslash; do
  for dtype in gradients weights; do
    for granularity in whole-file per-layer; do
      weft run titan \
        --tag compression-lab --tag reg-matrix-bitcast \
        -m "sparse-ans $dataset $dtype $granularity bitcast16" \
        "uv run compression-lab measure \
          --data ~/code/research/data/regularization-matrix/$dataset/${dtype}_*.safetensors \
          --codec sparse-ans --granularity $granularity --bitcast float16"
    done
  done
done
```

## Validate on a small host, then run the full sweep

When developing a new experiment script, iterate on a cheap/fast host first,
then move to the big GPU for the full run.

### Iterate on titan (RTX 3090)

```
laptop$ weft run titan \
  --tag head-type-ontology --tag EXP-013 \
  -m "EXP-013 validation: single config (12h, 100 GFLOPs) to test pipeline" \
  'uv run python scripts/head_count_sweep.py --design A --n-heads 12 \
    --target-gflops 100 --device cuda'
# Job 4768 completed (exit 1 — found a bug)

laptop$ weft run titan --after 4768 \
  --tag head-type-ontology --tag EXP-013 \
  -m "EXP-013 validation v2: 12h, 500 GFLOPs, attentions fix" \
  'uv run python scripts/head_count_sweep.py --design A --n-heads 12 \
    --target-gflops 500 --device cuda'
# Job 4773 completed (exit 1 — another issue)

laptop$ weft run titan --after 4773 \
  --tag head-type-ontology --tag EXP-013 \
  -m "EXP-013 validation v3: fingerprint fix" \
  'uv run python scripts/head_count_sweep.py --design A --n-heads 12 \
    --target-gflops 500 --device cuda'
# Job 4777 completed (exit 1 — still not right)
```

### Once the pipeline works, move to atlas for the full sweep

```
laptop$ weft run atlas --gpu 1 \
  --tag head-type-ontology --tag EXP-013 \
  -m "EXP-013 validation v4: head_count_sweep (atlas GPU 1)" \
  'uv run python scripts/head_count_sweep.py --design A --n-heads 12 \
    --target-gflops 500 --device cuda'
# Job 4784 completed (exit 0 — success!)

laptop$ weft run atlas \
  --tag head-type-ontology --tag EXP-013 \
  -m "EXP-013 full sweep Design A: 4,8,12,24,48 heads" \
  'uv run python scripts/head_count_sweep.py --design A --device cuda'
# Job 4798 queued

laptop$ weft run atlas \
  --tag head-type-ontology --tag EXP-013 \
  -m "EXP-013 full sweep Design B: 4,8,12,24 heads (fixed d_head=64)" \
  'uv run python scripts/head_count_sweep.py --design B --device cuda'
# Job 4799 queued
```

The description versioning (v1, v2, v3...) makes it easy to see the iteration
history in `weft list` or the TUI.

## Bursting to cloud GPUs

When local GPUs are busy or no local host has the right hardware, weft can run
jobs on Vast.ai cloud instances.

### Automatic acceptance for unplaceable jobs

If you request a GPU that no local host has, weft accepts the job instead of
rejecting it:

```
laptop$ weft run --gpu-class hopper+ 'python train.py'
No local host matches constraints: gpu-class=hopper+
Job #4820 accepted (needs rental host)
Use 'weft place' or press 'c' in the TUI to launch on a rental GPU.
```

The job appears in the TUI with status `$ needs rental`. From there, press `c`
to open the rental menu for a single job, or use `weft place` to batch-
launch all unplaced jobs at once.

### Prerequisites

```
# Vast.ai
pip install vastai
vastai set api-key YOUR_API_KEY

# RunPod
export RUNPOD_API_KEY=YOUR_API_KEY
weft runpod doctor
weft runpod setup
```

### Using `weft start instance`

> **Check the autopilot first.** Run `weft autopilot status` — if it's
> `running`, you usually don't need to launch by hand: the autopilot will
> pick up unplaced jobs on its own. Manual launching is not faster, just
> more controllable (cost limits, offer selection, parallelism). See
> [Coordinating with the autopilot](instances.md#coordinating-with-the-autopilot).

`weft start instance` (also `weft start instances` and `weft instance
launch`) groups unplaced jobs by GPU requirements, searches enabled cloud
providers in parallel, and launches instances concurrently:

```
laptop$ weft start instance
```

The interactive TUI shows jobs grouped by GPU class with checkboxes.
Deselect jobs you don't want to launch, review cost estimates, and press
Enter. Weft provisions one instance per GPU group **in parallel** (recorded
together as a campaign batch), then segues into watch mode.

```
laptop$ weft start instance --dry-run    # Preview without launching
laptop$ weft start instance --watch      # Explicitly enter watch mode after launch
laptop$ weft start instance --no-watch   # Launch and exit immediately
laptop$ weft start instance --project X  # Only jobs from project X
laptop$ weft start instance --jobs wj42,wj43  # Only these specific jobs
laptop$ weft start instance --yes        # Non-interactive batch of everything unplaced
laptop$ weft start instance --runpod-cloud-type secure  # RunPod secure cloud for this launch
```

On a fresh config, Weft searches Vast.ai only. Enable RunPod with
`weft runpod setup` or `weft provider enable runpod`. RunPod launches use
community cloud by default; set `[runpod] cloud_type = "secure"` in
`~/.config/weft/config.toml` to make secure cloud the default.

To launch only jobs for the current directory's project:

```
laptop$ weft project launch --yes --watch # Non-interactive, watch progress
laptop$ weft project launch --dry-run     # Preview for this project only
```

`weft place` and `weft campaign launch` remain as compatibility aliases.

After launch, monitor and manage:

```
laptop$ weft instance watch               # Live status of active instances
laptop$ weft instance list                # List instances
laptop$ weft instance ssh <id>            # SSH into an instance
laptop$ weft instance terminate <id>      # Destroy a single instance
laptop$ weft campaign watch <id>          # Watch a specific batch (and its relaunches)
laptop$ weft campaign terminate <id>      # Terminate every instance in the batch
```

See [Cloud GPU Instances](instances.md) for the full instance guide
(launching, monitoring, grace periods, configuration, lifecycle), and
[Campaigns](campaigns.md) for the batching concept.

### Using the TUI rental menu (single job)

For launching a single job from the TUI:

1. Open the TUI: `weft tui`
2. Navigate to a **queued** or **needs rental** job
3. Press `c` to open the rental GPU menu

```
┌─ Send to Rental GPU ────────────────────────────────────────┐
│                                                              │
│  > Free: wait ~25 min (queue: ~15 min + run: ~10 min)        │
│    Vast.ai RTX 4090 24GB: ~$0.45 (~2m setup + ~15m run)      │
│    Vast.ai A100 80GB:     ~$1.20 (~3m setup + ~10m run)       │
│                                                              │
│  ↑/↓ navigate  Enter select  Esc cancel                      │
└──────────────────────────────────────────────────────────────┘
```

For **queued** jobs, the **Free** option keeps the job in the local queue.
For **needs rental** jobs, the local option is omitted since no local host
can run the job. Vast.ai options show estimated cost and time. Select with
Enter, confirm the cost, and weft handles the full lifecycle: instance creation,
rsync, `uv sync`, job execution, output collection, and teardown.

If the job has `--gpu-class` or `--gpu-mem` constraints, the cloud search
respects them — only matching offers appear.

For provider-specific testing, add `--provider vastai` or `--provider runpod`
when submitting the job. Leave the provider unset for normal automatic provider
selection.

## Exclusive jobs for GPU-hungry workloads

Some jobs need exclusive access to all GPU memory. Tag them `exclusive` so the
queue runner runs them alone:

```
laptop$ weft run atlas \
  --tag exclusive \
  -m "CUDA multistream ANS (actual size)" \
  'uv run compression-lab gpu-bench --codec ans --multistream'
```

The queue runner waits until all other jobs finish, runs the exclusive job alone,
then resumes normal scheduling.

`exclusive` and `benchmark-isolation` are part of the broader catalog of tags the
scheduler treats specially. See the
[Placement guide § Reserved tags](placement.md#reserved-tags) for the full
list and effects.

For reproducible benchmarking, the `benchmark-isolation` tag goes further — it waits for
the whole system (CPU, RAM, GPU, VRAM) to be idle before starting:

```
laptop$ weft run atlas \
  --tag benchmark-isolation \
  -m "Measure throughput at batch_size=64" \
  'uv run python benchmark.py --batch 64'
```

Use the `rental` tag when a job should skip local placement and go straight to
the rental-GPU workflow:

```bash
laptop$ weft run \
  --tag rental \
  --gpu a100 \
  -m "Run on rental GPU" \
  'uv run python train.py'
```

Use `inventory` for the opposite behavior: the job may wait unplaced, but it
will not launch on rental GPUs.

```bash
laptop$ weft run \
  --tag inventory \
  --gpu a100 \
  -m "Wait for inventory A100 capacity" \
  'uv run python train.py'
```

### Mirroring SkyPilot jobs

Use `weft sky` when SkyPilot should own cloud resource selection and cluster
lifecycle, but you still want Weft's local job ledger, project views,
`--unprocessed` filtering, logs, cancel surface, and processed bookkeeping.

```bash
laptop$ weft sky submit --gpu a100 -m "SkyPilot training" 'python train.py'
# Job wj123 submitted to SkyPilot as 42

laptop$ weft sky sync
laptop$ weft job list --unprocessed
laptop$ weft log wj123
laptop$ weft job mark-processed wj123
```

The default `weft log` call is a finite snapshot of retained output. Use
`weft log --follow wj123` to keep following. Weft passes the binding's managed
job and task IDs to SkyPilot, so a task-qualified job does not show another
task's logs.

To mirror a job that was submitted outside Weft:

```bash
laptop$ weft sky import --project calibration --command "python train.py" 42
```

Current SkyPilot queue JSON does not expose the stored task command, so a new
import requires `--command`. Weft records that command instead of inventing a
placeholder that would corrupt command history and search.

For a multi-task managed job, qualify the shared managed-job ID with the task
ID or name so Weft stores the complete identity:

```bash
laptop$ weft sky import --project calibration --task train --command "python train.py" 42
```

If `weft sky submit` timed out or could not recover the managed-job ID, it
leaves the original Weft job queued and unbound because the SkyPilot task may
already be running. Once its external ID is known, attach it to that same job:

```bash
laptop$ weft sky import --job wj123 42
```

The `--job` form does not create a second Weft job. Repeating it with the same
external identity is safe; a different identity is rejected instead of
replacing the established binding.

SkyPilot jobs are external-executor jobs, not Weft rental instances. Weft does
not create `wi...` instance rows for them, run the Weft cloud agent, collect R2
outputs, apply grace periods, or report direct rental costs unless a future
adapter imports those signals explicitly.

That external controller layer changes the cost and debugging model. SkyPilot
managed jobs may need to start or restart an AWS controller, sync the workdir to
controller storage such as S3, install cloud/provider dependencies on the
controller, provision the worker, and then run worker setup before the user
command begins. Those steps can add small controller/storage costs and create
more places to fail before Weft-relevant setup such as `uv sync` or model
startup. Failures may also require checking both controller logs and worker
logs, and the managed-job path depends on controller/AWS credentials in
addition to the target cloud provider credentials.

Artifact retrieval is also less integrated for this repository. SkyPilot can
sync a workdir and expose logs, but arbitrary result files are not tied into
Weft's `output/` / `outputs/` discovery, job metadata, and `weft artifact`
commands. Printing a small base64 tarball into logs can work for a smoke test,
but it is a workaround. For Weft-owned jobs, write files under `output/` or
`outputs/`, or declare extra outputs explicitly, then list and retrieve them
through `weft artifact`.

For Weft-owned rentals, submit with `weft run --tag rental ...` and launch via
`weft start instance`, `weft instance new`, or the autopilot. That path records
the rental as a `wi...` instance and exposes lifecycle evidence through
`weft info <job-id>` plus a read-only cleanup check through
`weft instance audit <job-id>`. Weft does not currently have a `weft run
--managed` or `--rental-isolated` flag that guarantees one dedicated rental
lifecycle per single job; `weft instance new --jobs ...` is the explicit command
when you want one new rental seeded with a chosen job set.

### Chaining jobs after rental runs

You can chain downstream jobs to rental/ephemeral producers with `--after`,
`--after-any`, and `--needs`.

For rentals, `--after` acts as a **placement gate** rather than a co-location
constraint: the downstream job is held back from rental launch until its
upstream succeeds (or, for `--after-any`, terminates). Dependent jobs may
still land on different instances with different GPU specs.

Submit a canary and its strict descendants up front when you want validation
to gate a sweep. While the canary runs, Weft treats compatible descendants as
deferred demand without assigning them or creating attempts. It may hold a
successful canary rental briefly in the visible `handoff` phase, then use the
normal placement planner to choose reuse for some descendants and fresh
parallel capacity for others. Reuse is a preference, not a co-location
promise. A terminal failed, killed, or canceled strict dependency marks its
unplaced descendants `skipped`; retryable infrastructure failures leave them
deferred for the producer retry.

```bash
# Producer on a rental instance
laptop$ weft run \
  --tag rental --gpu nvidia \
  --produces output/model.pt \
  -m "Train on rental GPU" \
  'uv run python train.py'
# Job 1046 queued

# Downstream consumer
laptop$ weft run \
  --after 1046 \
  --needs output/model.pt:1046 \
  --gpu nvidia \
  -m "Evaluate checkpoint" \
  'uv run python eval.py'
```

When the dependency succeeds and the producer rental remains reusable,
autopilot may place the consumer onto that same rental queue. The artifact
edge still controls whether the needed file is local or staged from R2.

When same-rental co-location is not available, weft waits for completion and
artifact upload, then stages needed files from cloud artifact storage before
the consumer starts. `--produces` paths are uploaded to R2 with no size cap, so
multi-GB checkpoints, representation pkls, etc. are supported as artifact
edges.

A `--needs` spec uses `path:<version>`, where the positive immutable version
may be written as a numeric ID or a public `wj`-prefixed ID (for example,
`--needs output/model.pt:1046` or `--needs output/model.pt:wj1046`). These spellings
select the same version label; the prefix does not select another attempt.
Rental and R2-pull consumers accept a file or a published, nonempty directory,
for example `--needs output/checkpoint:1046`. A directory must have ready publication
evidence for the producer attempt. With attempt-scoped publication evidence,
an individually ready declared artifact is usable before the overall drain
completes. Undeclared paths require a `ready` drain state. Weft stages a
directory's child files at their relative paths and marks the dependency
satisfied after every transfer succeeds. Legacy SSH consumer staging accepts
individual files.

Dependency paths are relative to the consumer's working directory. A leading
`/` is workdir-relative, not a filesystem-root destination. Staging follows
symlinks whose resolved targets stay within the working directory; paths
and symlinks that escape it are rejected. The destination must name a file
or subdirectory, not the working directory itself.

A confirmed failed publication, or ready publication whose bytes are
confirmed absent, fails the rental consumer with `dependency_failed`.
Repair or republish the producer artifact, then restart the consumer.
Pending publication and unsuccessful storage lookups defer admission.
These dependency rejections do not count as infrastructure failures or
trip the runaway breaker.

Rental consumers stage published producer artifacts through R2, including
artifacts produced on inventory hosts. A completed producer remains
addressable by `--needs path:<version>` (numeric or `wj`-prefixed) after its rental ends or its
runtime directory is retired, provided the published bytes remain available.
A producer on the same live rental uses a completion-gated shared-workdir
reference instead; cross-instance consumers require producer completion and
publication readiness.

Inventory consumers pinned to their inventory producer's host read its
filesystem. If those local artifacts have been cleaned up, retrieve the
recorded output with `weft artifact get` and replace the dependency with an
explicit `--input local:` snapshot rather than relying on a retired runtime.

When a job retried, each attempt publishes its outputs under its own
per-attempt keys. Unqualified `weft artifact get`/`cat` prefer the current
attempt's ready publication over older or unattributed copies of the same
path. A verified resident post-end current-run copy remains usable offline.
An individually ready artifact stays retrievable even when the attempt's
overall drain later failed. Retrieval reports provenance on stderr when it
serves a superseded attempt because the current attempt has no copy.
Pass `--attempt N` to retrieve
exactly one recorded attempt's bytes; the selection is a strict fence and
refuses rather than falling back to another attempt (attempt numbers match
`weft log <job> --attempt`; list them with `weft info <job> --all-attempts`).

## Auto-placement across hosts

When you don't specify a host, weft picks the best one. The scoring considers:

- **GPU constraints**: `--gpu-class` and `--gpu-mem` filter out hosts without
  the right hardware
- **Data locality**: HF inputs already on a host earn a bonus; missing HF data
  incurs a transfer penalty. `checkpoint:` and `corpus:` inputs require a host
  that already has the asset.
- **Current load**: hosts with lower GPU/CPU utilization and shorter queues
  score higher

```
laptop$ weft run \
  --gpu-class a100 \
  --input hf:meta-llama/Meta-Llama-3-8B \
  -m "Llama inference on A100" \
  'uv run python inference.py'
# Auto-placed on atlas (gpu_class: a100, data: local, queue: 2 jobs)
```

See what weft knows about your hosts:

```
laptop$ weft host list
laptop$ weft host data
```

## Draft jobs: plan now, run later

When iterating on a command and not ready to submit:

```
laptop$ weft run --draft titan \
  -m "WIP: trying new loss function" \
  'uv run python train.py --loss focal'
# Job 500 created as draft (not synced to host)
```

Edit, tweak, then promote:

```
laptop$ weft edit 500 --command 'uv run python train.py --loss focal --gamma 2.0'
laptop$ weft job draft 500
# Job 500 status changed: draft → queued
```

Or from the TUI: navigate to the draft job, press `g` to run it.

## Working offline

weft is designed for laptops that come and go. If the remote host is unreachable:

```
laptop$ weft run titan 'uv run python train.py'
# Job 600 created (host offline — will sync when reachable)
```

The job is saved locally and pushed to the remote queue on the next sync.
The TUI shows stale data with a visual indicator when a host is unreachable.

## TUI keyboard reference

### Jobs view

| Key | Action |
|-----|--------|
| `↑/↓` | Navigate job list |
| `Space` | Page down |
| `b` | Page up |
| `t` | Jump to top |
| `l` | Toggle log view |
| `Tab`/`Shift+Tab` | Cycle detail tabs (Details / Logs / CPU) |
| `f` | Cycle job filters (Recent / All / Active / Succeeded / Failed) |
| `H` | Cycle host filter |
| `o` | Cycle sort order |
| `n` | New job |
| `e` | Edit queued or draft job |
| `E` | Edit & restart (new job form pre-populated from selected job) |
| `r` | Refresh / sync |
| `g` | Start queued job now / resume paused |
| `p` | Pause running job |
| `k` | Kill running / cancel queued or needs-rental |
| `d` | Toggle draft / queued status |
| `c` | Cloud GPU options (queued or needs-rental jobs) |
| `F` | Move job to front of queue |
| `G` | Generate AI description |
| `R` | Restart job |
| `y` | Retry job |
| `x` | Remove job |
| `P` | Prune old jobs |
| `←/→` | Switch between Jobs and Hosts views |
| `?` | Help overlay |
| `Ctrl+Z` | Suspend (return to shell, resume with `fg`) |
| `q` | Quit |

### Hosts view

| Key | Action |
|-----|--------|
| `↑/↓` | Navigate host list |
| `i` | Info tab |
| `G` | GPU summary tab |
| `D` | Toggle AI host summaries |
| `S` | Start queue runner on selected host |
| `0`–`9` | Select GPU tab by hardware index |
| `←/→` | Switch between Jobs and Hosts views |
| `q` | Quit |
