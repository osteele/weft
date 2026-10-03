package db

// FailureAttribution answers "whose fault is it?" for a failed attempt's
// label (a launch's termination_reason or a job attempt's failure_reason).
// It decides who pays: the job's retry budget, the runaway breaker, or the
// survival model. See docs/design/failure-classification.md.
type FailureAttribution string

const (
	// FailureAttributionNone marks a non-failure (completed). It is the zero
	// value: attributions apply only to failures.
	FailureAttributionNone FailureAttribution = ""
	// FailureAttributionJob: the job's code, spec or declared inputs. Fails
	// the same way on any rental. Charged to the job's retry budget; never
	// the breaker or the survival model.
	FailureAttributionJob FailureAttribution = "job"
	// FailureAttributionRental: the machine or the provider's delivery of
	// it, or the provider's API failing to deliver one. Charged to the
	// runaway breaker (infra tally) and the survival model when a machine
	// actually ran.
	FailureAttributionRental FailureAttribution = "rental"
	// FailureAttributionProviderAccount: the operator's provider account
	// (credit, auth). Permanent until fixed.
	FailureAttributionProviderAccount FailureAttribution = "provider_account"
	// FailureAttributionMarket: offers, prices and availability (sold out
	// before create, preempted/outbid, empty search). Nobody pays.
	FailureAttributionMarket FailureAttribution = "market"
	// FailureAttributionPolicy: the user's own limits (spend cap, price
	// authorization, run-rate budget, cancellation).
	FailureAttributionPolicy FailureAttribution = "policy"
	// FailureAttributionWeft: a weft defect or a weft estimate that was
	// wrong (disk under-provisioned). Filed or corrected.
	FailureAttributionWeft FailureAttribution = "weft"
	// FailureAttributionUnknown: not enough evidence to attribute. Counted
	// conservatively: the breaker's orphan/chain tallies count it.
	FailureAttributionUnknown FailureAttribution = "unknown"
)

// FailureDisposition answers "what happens next?" for a failed attempt's
// label. It decides whether weft retries, waits for a signal, or stops for
// a human. See docs/design/failure-classification.md.
type FailureDisposition string

const (
	// FailureDispositionNone marks a non-failure (completed). It is the zero
	// value: dispositions apply only to failures.
	FailureDispositionNone FailureDisposition = ""
	// FailureDispositionRetry: try again, on a fresh rental where relevant,
	// with backoff. Bounded by the per-job attempt budget (job) or the
	// breaker (rental/unknown). A weft estimate that was wrong retries
	// with a corrected request; retrying unchanged is a defect.
	FailureDispositionRetry FailureDisposition = "retry"
	// FailureDispositionWait: do nothing until a signal (a fresh market
	// observation, a user action, a dependency). Uses no attempt.
	FailureDispositionWait FailureDisposition = "wait"
	// FailureDispositionStop: terminal until a human acts.
	FailureDispositionStop FailureDisposition = "stop"
)

// terminationClassifications is the single source of the
// termination_reason → (attribution, disposition) table in
// docs/design/failure-classification.md. The order matches the declaration
// order of the TerminationReason* constants so derived reason lists keep a
// stable order.
var terminationClassifications = []struct {
	reason      string
	attribution FailureAttribution
	disposition FailureDisposition
}{
	{TerminationReasonCompleted, FailureAttributionNone, FailureDispositionNone},
	{TerminationReasonProviderFailure, FailureAttributionRental, FailureDispositionRetry},
	{TerminationReasonJobFailure, FailureAttributionJob, FailureDispositionStop},
	{TerminationReasonDiskFull, FailureAttributionWeft, FailureDispositionStop},
	{TerminationReasonInfraFailure, FailureAttributionRental, FailureDispositionRetry},
	{TerminationReasonBootstrapTimeout, FailureAttributionRental, FailureDispositionRetry},
	{TerminationReasonCancelled, FailureAttributionPolicy, FailureDispositionStop},
	{TerminationReasonPhaseStall, FailureAttributionUnknown, FailureDispositionRetry},
	{TerminationReasonSpendCapReached, FailureAttributionPolicy, FailureDispositionStop},
	{TerminationReasonPreempted, FailureAttributionMarket, FailureDispositionRetry},
	{TerminationReasonUnknown, FailureAttributionUnknown, FailureDispositionRetry},
	{TerminationReasonWeftBug, FailureAttributionWeft, FailureDispositionStop},
	{TerminationReasonProviderTimeout, FailureAttributionRental, FailureDispositionRetry},
	{TerminationReasonOfferUnavailable, FailureAttributionMarket, FailureDispositionWait},
	{TerminationReasonUploadStall, FailureAttributionRental, FailureDispositionRetry},
	{TerminationReasonAccountCreditExhausted, FailureAttributionProviderAccount, FailureDispositionWait},
	{TerminationReasonInvalidRequest, FailureAttributionJob, FailureDispositionStop},
}

// ClassifyTermination maps a launch termination_reason to its attribution
// (whose fault) and disposition (what happens next) per
// docs/design/failure-classification.md. It is the single source of that
// table; IsInfrastructureTermination, IsRetryableTermination,
// InfrastructureTerminationReasons, the breaker's tallies and
// bidding.ClassifySurvivalTrainingOutcome all derive from it.
//
// The empty reason and any unrecognized reason classify as unknown/retry:
// not enough evidence to attribute, and retrying is the conservative
// default for an unexplained failure.
func ClassifyTermination(reason string) (FailureAttribution, FailureDisposition) {
	for _, tc := range terminationClassifications {
		if tc.reason == reason {
			return tc.attribution, tc.disposition
		}
	}
	return FailureAttributionUnknown, FailureDispositionRetry
}
