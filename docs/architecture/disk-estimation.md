# Disk Estimation

Weft uses disk estimates in two places with different risk profiles:

- **Fresh rental launch sizing** chooses the requested container disk for a new
  instance.
- **Rental reuse admission** decides whether an already-running instance has
  enough remaining disk for one more job.

Fresh launch sizing can rely on total requested disk and safety floors. Reuse
admission must be stricter because it is working with remaining free space on a
mutable disk after previous jobs, caches, uploads, and cleanup.

## Fresh launch sizing

`internal/campaign.EstimateGroupDisk` computes a group-level disk request from:

- declared and post-mortem observed inputs, with Hugging Face cache expansion;
- cached `uv sync` manifests or lockfile-count estimates, with a full CUDA
  environment floor for each physical attempt;
- fixed base Docker/workspace overhead;
- CUDA setup overhead when project dependencies include torch, vLLM, JAX,
  TensorFlow, SGLang, or NVIDIA CUDA runtime wheels;
- explicit `--runtime-disk` / `[tool.weft] runtime-disk`;
- empirical historical peak disk, when all jobs in the group have usable
  history;
- explicit `--disk` / `[tool.weft] disk` as a hard floor;
- `DefaultMinDiskGB` as the final minimum;
- explicit `--disk-max` / `[tool.weft] disk-max` as a hard ceiling, applied
  last.

History is selected by exact project and command. A composite
`(project, command)` jobs index supports these lookups without scanning the
full jobs table.

Historical telemetry above the plausibility bound is rejected and surfaced as
an anomaly instead of being clamped silently.

## The disk ceiling (`--disk-max`)

Every other input above can only push the estimate up. `--disk-max` is the one
that can pull it down, and it is applied after all of them — including
`DefaultMinDiskGB` and an explicit `--disk` floor. Declaring both a floor and a
ceiling is contradictory; the ceiling wins, because letting the floor win would
make the ceiling unusable on exactly the jobs that set both.

This exists because disk is the only estimated quantity that acts as a *hard
placement filter*: `MinDiskGB` becomes a server-side `disk_space>=N` predicate
in the vast.ai offer search. A conservative over-estimate therefore does not
just cost money — it shrinks the offer pool before scoring runs, and can empty
it. A user who knows their real footprint (for example, one who constrains
Hugging Face downloads with `allow_patterns` so the estimator's whole-repo
`usedStorage` figure overstates what is actually fetched) needs a way to say so.

The ceiling is always explicit and never inferred. When it binds, weft emits a
`disk estimate capped by user-declared ceiling` warning recording the estimated
size, the cap, and the affected job IDs, so a later `disk_full` on that instance
is attributable to the cap rather than to the estimator.

Across a group the effective ceiling is the *minimum* of the ceilings declared
by its jobs — honoring one job's ceiling means the shared instance cannot exceed
it. Jobs that declare no ceiling do not contribute.

## Reuse admission

`internal/campaign.MatchJobToInstance` checks whether an existing rental can
accept a job. Its disk gate estimates only the incremental disk that the target
instance still needs:

- inputs not already provisioned on the instance;
- cached `uv sync` manifest bytes when available, bounded below by the full CUDA
  setup budget for CUDA projects;
- otherwise a conservative full CUDA or non-CUDA setup fallback;
- explicit runtime scratch headroom;
- explicit total disk floors that exceed the target instance's recorded disk.

The reuse gate intentionally treats uncertain PyTorch shortcut eligibility as
full CUDA setup cost. A false rejection launches or waits for another rental; a
false acceptance can terminate a shared rental with `disk_full`.

## Image-aware setup costs

PyTorch images can avoid reinstalling torch and NVIDIA runtime wheels only when
the runner can use the system-torch shortcut: create `.venv` with
`--system-site-packages`, set `UV_PYTHON` to the image Python, and run
`uv sync --no-install-package ...` for the image-provided packages the lock lists. The runtime uses one final eligibility predicate: the strict command allowlist plus compatible interpreter/environment selection, a current unambiguous lock from a supported canonical registry, matching image distributions/builds, and a conforming effective environment. Disk and reuse estimates call that same predicate, but offer metadata does not establish the image's installed distributions or effective workload environment. With that evidence unavailable, estimates reserve full CUDA setup headroom even when the command, image tag, and local lock look compatible. Runtime failures also fall back to ordinary locked `uv sync`, which needs full wheel-install headroom.

Sizing reserves the full CUDA install because image and workload conformance
can only be verified at setup. An image tag or matching Python version does
not establish that conformance. Small cached image-reuse footprints do not
reduce the full-install floor; larger observed footprints remain charged.
This can reserve more disk than an eligible shortcut actually uses, avoiding
an undersized rental when locked synchronization installs the full stack.

## The per-job breakdown view

`weft job disk-estimate JOB` reruns the shared estimator for a singleton group
holding only that job and reports the whole result, not just the requirement:

- every applicable component (HF inputs with their unresolved-ref fallback,
  uv environment sizing and its evidence source, source trees, payloads,
  needs, base/image/CUDA overhead, heavy command dependencies, runtime
  scratch), with the exact whole-GB terms the input sum uses;
- the historical peak estimate and whether it outbid the input sum, the
  default minimum, any explicit floor, and any explicit ceiling, plus which
  bound finally determined the requirement;
- provenance: scope, image, computation timestamp, evidence sources, and
  telemetry anomalies.

The calculator fills an optional `DiskEstimate` collector during the same
computation that determines the placement requirement. Ordinary placement
does not build diagnostic-only lists, notes, or formatted identifiers.
The command reads job and placement records without changing them; existing
HF metadata and uv-manifest caches may be populated. Only the inspected job's
declared and signature-matched observed inputs are resolved. Caller
cancellation reaches the HF and R2 requests, which also have finite lookup
deadlines. Unavailable evidence is labeled as an omission or fallback.

Two distinctions the view keeps explicit:

- **Current versus recorded.** A `disk_space>=N` figure in a placement reason
  is a previously recorded grouped/provider query with a different job set and
  filter set. The view surfaces those reasons verbatim as recorded evidence
  and does not recompute them or reconstruct their component values.
- **Job versus group.** A singleton estimate sizes one job's own inputs with
  the project/script-resolved image. Placement's grouped candidates can merge
  input unions across jobs and upgrade the image variant for the target GPU
  class, so their totals can legitimately differ; the view notes its image
  provenance rather than implying group equality.

## Known Gaps

Launch grouping can still merge jobs whose images are compatible but whose
setup disk economics differ, such as vLLM jobs that need a CUDA devel image and
later torch jobs that would be cheaper on a PyTorch image. The current reuse
guard prevents unsafe reuse in that situation; future work should make grouping
price or split these combinations before launch.
