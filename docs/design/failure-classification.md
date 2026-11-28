# Failure classification

A failed attempt is recorded with one label (a launch's `termination_reason`,
a job attempt's `failure_reason`). Every consequence weft draws from that label
answers one of two independent questions, and this document defines both:

- **Attribution — whose fault is it?** Decides who pays: the job's retry
  budget, the runaway breaker, or the survival model.
- **Disposition — what happens next?** Decides whether weft retries, waits for
  a signal, or stops for a human.

Fusing the two is what produced the 2026-10-02 defects: `infra_failure` meant
both "the rental did it" and "retry for free", so a gated Hugging Face model
(the job's fault, never going to succeed) was retried on fresh rentals and
counted toward the global breaker, while a sold-out offer (the market, no
rental existed) was charged to the breaker and the survival model.

## Attribution

| Value | Meaning | Who pays |
|---|---|---|
| `job` | The job's code, spec or declared inputs. Fails the same way on any rental. | Job retry budget. Never the breaker or survival model. |
| `rental` | The machine or the provider's delivery of it (bootstrap, driver, disk delivered short, hardware fault, lost instance), or the provider's API failing to deliver one. | Runaway breaker (infra tally), and the survival model when a machine actually ran. Not the job. |
| `provider_account` | The operator's provider account (credit, auth). | Nobody. The jobs wait: another provider, or the same one once the account is fixed. |
| `market` | Offers, prices and availability (sold out before create, preempted/outbid, empty search). | Nobody. Not the job, not the breaker, not the survival model. |
| `policy` | The user's own limits (spend cap, price authorization, run-rate budget, cancellation). | Nobody. |
| `weft` | A weft defect or a weft estimate that was wrong (disk under-provisioned). | Nobody; it is filed or corrected. |
| `unknown` | Not enough evidence to attribute. | Counted conservatively: the breaker's orphan/chain tallies count it, so an unexplained loop still pauses. |

## Disposition

| Value | Meaning | Bound |
|---|---|---|
| `retry` | Try again, on a fresh rental where relevant, with backoff. | Per-job attempt budget for `job`; the breaker for `rental`/`unknown`. |
| `wait` | Do nothing until a signal: a fresh market observation (`market`), a user action (`policy`), a dependency (`--needs`). Uses no attempt. | None needed; it recurs on the signal, not on a clock. |
| `stop` | Terminal until a human acts: fix the job, raise the cap, fix weft. | — |

Retry-with-a-corrected-request (a `weft` estimate that was wrong, such as
`disk_full` from an under-sized disk) must change the next attempt; retrying
unchanged is a defect. `disk_full` stays `stop` for now: relaunch raises the
disk after a `disk_full`, but a user-declared disk ceiling can cap the raise,
and a `weft`-attributed failure is not charged to the job's budget, so
automatic retry could loop. It becomes `retry` once the raise is guaranteed
and the retries are bounded.

## Termination reasons

| `termination_reason` | Attribution | Disposition |
|---|---|---|
| `completed` | — (not a failure) | — |
| `job_failure` | job | stop |
| `invalid_request` | job | stop |
| `disk_full` | weft (estimate) | stop (see below) |
| `infra_failure` | rental | retry |
| `provider_failure` | rental | retry |
| `bootstrap_timeout` | rental | retry |
| `upload_stall` | rental | retry |
| `phase_stall` | unknown | retry |
| `provider_timeout` | rental (provider API) | retry |
| `preempted` | market | retry |
| `offer_unavailable` | market | wait |
| `account_credit_exhausted` | provider_account | wait |
| `spend_cap_reached` | policy | stop |
| `canceled` | policy | stop |
| `weft_bug` | weft | stop |
| `unknown`, empty | unknown | retry |

The single source of this table in code is `db.ClassifyTermination`.
`IsInfrastructureTermination`, `IsRetryableTermination`, the breaker's tallies
and `bidding.ClassifySurvivalTrainingOutcome` derive from it rather than
keeping their own lists.

## Failures recorded before the user's command runs

Weft-owned staging can still fail for a job-attributed reason, because the
job declared the input. The deciding question is whether the same failure
recurs on any rental:

- GPU-count admission: when a provider delivers fewer visible GPUs than the
  selected offer promised, `gpu_count_preflight_failed` is `rental`/`retry`.
  The controller rejects the instance before setup/prewarm spend and terminates
  with `infra_failure`; an unparseable probe remains fail-open. Other runner
  device/class rejections use `gpu_preflight_failed` and are not promoted to
  infrastructure by this count-specific classification. On rentals only, a
  memory preflight rejected for insufficient free VRAM with known use above
  the 512 MiB driver allowance on an otherwise adequately sized GPU is recorded
  as `infra_gpu_occupied`; unknown telemetry and capacity shortfalls remain
  `gpu_preflight_failed`. Inventory-host contention retains the generic reason.
- HF prewarm: an authorization, gated-repo or not-found error is `job`/`stop`
  (a misspelled or gated model fails everywhere); a transport, 5xx or timeout
  error is `rental`/`retry`.
- Torch preflight environment setup: dependency resolution and interpreter
  errors remain `job`/`stop`. Only the runner's positively observed setup
  context deadline records `infra_torch_environment_timeout` and takes the
  existing bounded infrastructure recovery path. It prevents the failed rental
  from entering grace/success handoff for new placements, but does not diagnose
  a defective GPU or physical machine. An enclosing job wall-time limit keeps
  precedence (`wall_timeout`); import/CUDA stages and user-command exit 124 keep
  their separate existing classifications.
- Pre-create resolution of the job's own declared inputs (`--needs`,
  checkpoint/resume inputs, payloads) that confirms the input does not exist
  or is malformed is `job`/`stop` (`invalid_request`); a failure to *reach*
  the store is `unknown`/`retry`; a failure to persist weft's own records is
  `weft`.

## Failure diagnosis recommendations

Recovery recommendations require a typed infrastructure failure reason or a
recorded retryable `rental` termination. Existing retry, breaker, per-job
budget, and wall-time controls remain authoritative. An exit code or missing
classification alone leaves the cause unknown and requires inspection before
an unchanged retry.

A complete recorded CUDA/CPU tensor-device mismatch routes correction to the
experiment owner. Separate fields cannot be combined to invent that error,
and typed infrastructure evidence takes precedence over residual error text.
Diagnosis preserves the attempt's recorded status and failure evidence.
CUDA/device preflight covers the conditions it probes; it cannot predict
arbitrary application tensor placement errors.

## Derived consequences

- **Breaker.** The infra tally counts failed launches attributed to `rental`.
  The orphan and no-progress-chain tallies count attempts closed `orphaned`
  on launches attributed to anything else, so an unexplained loop still
  pauses. Attempts closed `preempted` count in neither, as before;
  interruptible churn is bounded separately (`ConsecutiveInterruptibleOrphans`
  steers the next launch to on-demand).
- **Job retry budget.** An attempt that ended orphaned or canceled before the
  job's command started is free (a lost rental, a sell-out, a price hold).
  Attempts in which the command ran are charged whatever their attribution.
- **Survival model.** It predicts whether a rental stays up until its job
  ends. Survived: `completed`, `job_failure` and `disk_full` (the machine
  stayed up; the job or the disk estimate failed). Trained as failures:
  `rental` outcomes where a machine ran, `preempted` (losing a running
  interruptible is the core signal) and unexplained `unknown` deaths.
  Excluded: outcomes where no machine ran (`offer_unavailable`, pre-create
  staging failures, `provider_timeout`) and stops that say nothing about the
  machine (`policy`, `provider_account`, `weft_bug`, `invalid_request`,
  `phase_stall`).

## What this does not change

The breaker's thresholds and window, the per-job attempt limit, and the
reconciler's watchdog rules. Three reasons leave the breaker's infra tally
because they are not `rental`: `preempted` (market), `phase_stall` (unknown)
and `account_credit_exhausted` (provider account). Their attempts closed
`orphaned` count in the orphan and no-progress tallies instead, so a loop of
any of them still pauses the autopilot.
