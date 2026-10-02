# Verify the GPU variant on delivery

Status: planned, not started. Owner on handoff: the weft session that holds the
campaign-lifecycle and RunPod claims (they overlap steps 2, 4, and 6).

## Problem

A GPU class can name a form-factor variant (`v100-sxm2`, `h100-pcie`,
`a100-sxm4`) that a provider does not express in its offer names. Vast.ai lists
every V100 as `Tesla V100`, so `--gpu v100-sxm2` can never match an offer:
`resolveGPUFilter` (`internal/vastai/gpu_mapping.go`) finds no catalogued name
carrying the variant and passes the literal class through as a `gpu_name`
filter, which matches nothing. The job then sits behind a zero-offer blocker
that looks exactly like an empty market (wj9795, 2026-10-02).

The hardware is rentable. wj4455 rented a `Tesla V100` offer and nvidia-smi
reported `Tesla V100-SXM2-32GB`; wj9781 rented the same listing and got a
`Tesla V100-PCIE-32GB`. The variant is knowable only after delivery.

Rejecting `v100-sxm2` at submission would be wrong: it is satisfiable, and the
existing rule (`validateGPUSKUMemory`, `cmd/gpu_flag.go`) rejects only what the
catalog proves impossible.

A second defect sits on the same path. `GPUConstraint.MatchesGPUFullName`
(`internal/placement/gpugen.go`), the matcher for nvidia-smi names, returns
false for:

| class       | nvidia-smi name                    | result |
|-------------|------------------------------------|--------|
| `v100-sxm2` | `Tesla V100-SXM2-32GB`             | false  |
| `rtx5880`   | `NVIDIA RTX 5880 Ada Generation`   | false  |
| `v100`      | `Tesla V100-SXM2-32GB`             | true   |
| `h100-pcie` | `NVIDIA H100 PCIe`                 | true   |

(Probed against jj rev pmwytxvl, which added `RTX 5880Ada` to the catalog.)
`internal/runner/gpu.go` `DevicesByClass` uses this matcher, so on a correctly
delivered machine a multi-GPU `v100-sxm2` or `rtx5880` job fails the runner's
GPU preflight (`internal/runner/single.go:259`). Single-GPU jobs survive only
because the runner falls back to auto-assigning the least-loaded device.
Inventory placement (`internal/placement/target.go:560`) uses the same matcher,
so an on-prem SXM2 V100 host would not match `v100-sxm2` either.

## Design

Treat the variant as a three-valued fact at placement time — confirmed by the
offer name, contradicted by it, or unknown — and settle the unknown case on the
machine, before any billable setup, in the same way as `GPUShapePreflightBeforeSpend`
settles device count.

## Steps

1. **Variant-aware full-name matching** (`internal/placement/gpugen.go`).
   Make `MatchesGPUFullName` accept a full name when the base part matches and
   the requested variant token (`sxm2`, `pcie`, `nvl`, … — the
   `variantSuffixes` set in `internal/gpucatalog/match.go`) appears in the
   normalized full name, and reject it when a *different* variant token
   appears. A bare class whose catalogued part carries a suffix (`rtx5880` →
   `RTX 5880Ada`) must match the nvidia-smi spelling of that part. Table-test
   every row above plus the existing `h100-hbm3` special case, which this
   should subsume. This step alone fixes the runner preflight and inventory
   matching; land it first.

2. **Offer search: widen to the base part and mark the variant unverified.**
   In `resolveGPUFilter`, when the class's base part is catalogued and no
   catalogued name for it carries the requested variant, search the base names
   (`Tesla V100`) instead of passing the literal through. Return, alongside the
   names, whether the variant is verified by the offer name. Thread that flag
   to the launch record (a `launches` column such as `gpu_variant_unverified`)
   so later layers can tell "offer name proved SXM2" from "offer name could
   not say". RunPod matches against `gpuId`, which does carry variants
   (`Tesla V100-SXM2-32GB`); confirm with a live type listing whether RunPod
   needs the flag at all. `GPUClassMatchesOfferName` must stay consistent with
   the search, or reuse matching will disagree with launch matching.

3. **Agent delivery probe** (`cmd/agent/`, beside `gpu_count_probe.go`). Ship
   the job's GPU class in the manifest (`cloud.AgentJob.GPUClass` already
   exists). Before setup or prewarm, query
   `nvidia-smi --query-gpu=name --format=csv,noheader` and check every visible
   device with the step-1 matcher. On a contradiction (a device name that
   carries a different variant): upload a structured report to R2 (requested
   class, visible names, raw output), log phase
   `infra-failure:gpu-variant-mismatch`, classify through
   `db.ClassifyInfraFailure` with a new `PhaseGPUVariantPreflight`, and
   self-destruct with `termination_reason = infra_failure` so the reconciler
   requeues. Fail open when nvidia-smi is missing or its output does not parse.
   Never terminate on an *unknown* variant: a name with no variant token is
   unknown, not a mismatch (the CLAUDE.md three-state rule). Run the probe only
   for launches recorded as variant-unverified. Elsewhere, log a mismatch
   without acting on it, so the false-positive rate of the matcher is measured
   before it gains any authority.

4. **Do not re-rent the machine that just failed.** A requeue searches the same
   listing and can pick the same machine again. Record each delivered device
   name per `(provider, machine_id)` from the step-3 probe, on success as well
   as failure. Do not rely on telemetry for this: `job_telemetry_gpus` has no
   rows for wj4455 or wj9781, and the SXM2 name above was found only in the
   job's own log. When ranking offers for
   a variant-unverified search, exclude machines whose recorded delivery
   contradicts the requested variant and prefer machines whose recorded
   delivery confirms it. This makes a weft-measured observation change what
   placement matches, which decision record 0021 forbids for *host capability*
   observations. The cases differ (0021 covers operator-declared capability
   labels probed by external tools; this covers hardware identity measured by
   weft's own agent on a machine it rented), but the distinction needs a
   decision-log entry, or a full record if the reviewer judges it hard to
   reverse. Write that before the code.

5. **Keep a variant mismatch out of reliability statistics.** A delivered
   PCIe card is not an unreliable machine. Exclude the new termination phase
   from the survival model's machine stats (`internal/bidding/model.go`
   `MachinePenalty` and whatever feeds `MachineStats`) and from the
   autopilot's infra-failure tally, or one wrong listing will lower the
   predicted survival of every V100 offer.

6. **Bound the spend.** Cap variant-mismatch rejections per job (suggested: 3
   deliveries). At the cap, stop launching and set a placement blocker naming
   the cause: "requested v100-sxm2; 3 Tesla V100 rentals delivered PCIe;
   provider does not list the variant". The blocker must read differently
   from "provider search returned 0 offers".

7. **Surfaces.** `weft info`'s `Delivered:` line
   (`cmd/job.go` `printDeliveredGPU`) should say whether the variant was
   verified by offer name, verified on delivery, or rejected. `weft diagnose`
   should explain a variant-unverified placement. Add a variant section beside
   the memory-suffix section in `docs/guides/placement.md`.

8. **Spec.** Add a rule `GPUVariantPreflightBeforeSpend` next to
   `GPUShapePreflightBeforeSpend` in `specs/campaign-lifecycle.allium`, and the
   variant-matching semantics to `specs/inventory-placement.allium`.

## Verification

- Unit tests for each step; mutation-check the probe (make it skip the
  check and confirm a test fails).
- Agent code changes require `just build` and a deploy
  (`weft queue update --all`); check `weft host agent-status` reports
  `current` before testing on a rental.
- One real campaign per `docs/manual-testing-runbook.md` § "Campaign Testing
  with Testdata Projects": a `--gpu v100-sxm2` job on vast.ai. Pass: it places
  on a `Tesla V100` offer, and either runs on an SXM2 card or is rejected
  before setup, with the R2 report present and the job requeued. Cost is a few
  minutes of V100 rental per rejected delivery.

## Out of scope

- Rejecting unsatisfiable classes at submission. Covered by
  `validateGPUSKUMemory` for memory; a variant-level equivalent applies only
  when the catalog proves no provider or inventory name can ever carry the
  variant, which step 2 makes rarer.
- Image or CUDA compatibility for instance reuse.
