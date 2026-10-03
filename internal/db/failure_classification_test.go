package db

import (
	"slices"
	"testing"
)

// allTerminationReasonConstants lists every TerminationReason* constant
// (same set as TestTerminationReasonConstantsMatchSchema), so a new reason
// constant without a classification entry fails here.
var allTerminationReasonConstants = []string{
	TerminationReasonCompleted,
	TerminationReasonProviderFailure,
	TerminationReasonJobFailure,
	TerminationReasonDiskFull,
	TerminationReasonInfraFailure,
	TerminationReasonBootstrapTimeout,
	TerminationReasonCancelled,
	TerminationReasonPhaseStall,
	TerminationReasonPreempted,
	TerminationReasonUnknown,
	TerminationReasonWeftBug,
	TerminationReasonProviderTimeout,
	TerminationReasonUploadStall,
	TerminationReasonAccountCreditExhausted,
	TerminationReasonInvalidRequest,
	TerminationReasonOfferUnavailable,
	TerminationReasonSpendCapReached,
}

// TestClassifyTermination pins the termination-reason table in
// docs/design/failure-classification.md: attribution (whose fault) and
// disposition (what happens next) per reason.
func TestClassifyTermination(t *testing.T) {
	tests := []struct {
		reason      string
		attribution FailureAttribution
		disposition FailureDisposition
	}{
		{TerminationReasonCompleted, FailureAttributionNone, FailureDispositionNone},
		{TerminationReasonJobFailure, FailureAttributionJob, FailureDispositionStop},
		{TerminationReasonInvalidRequest, FailureAttributionJob, FailureDispositionStop},
		{TerminationReasonDiskFull, FailureAttributionWeft, FailureDispositionStop},
		{TerminationReasonInfraFailure, FailureAttributionRental, FailureDispositionRetry},
		{TerminationReasonProviderFailure, FailureAttributionRental, FailureDispositionRetry},
		{TerminationReasonBootstrapTimeout, FailureAttributionRental, FailureDispositionRetry},
		{TerminationReasonUploadStall, FailureAttributionRental, FailureDispositionRetry},
		{TerminationReasonPhaseStall, FailureAttributionUnknown, FailureDispositionRetry},
		{TerminationReasonProviderTimeout, FailureAttributionRental, FailureDispositionRetry},
		{TerminationReasonPreempted, FailureAttributionMarket, FailureDispositionRetry},
		{TerminationReasonOfferUnavailable, FailureAttributionMarket, FailureDispositionWait},
		{TerminationReasonAccountCreditExhausted, FailureAttributionProviderAccount, FailureDispositionWait},
		{TerminationReasonSpendCapReached, FailureAttributionPolicy, FailureDispositionStop},
		{TerminationReasonCancelled, FailureAttributionPolicy, FailureDispositionStop},
		{TerminationReasonWeftBug, FailureAttributionWeft, FailureDispositionStop},
		{TerminationReasonUnknown, FailureAttributionUnknown, FailureDispositionRetry},
		// Empty and unrecognized reasons: unknown/retry (not enough
		// evidence to attribute; retrying is the conservative default).
		{"", FailureAttributionUnknown, FailureDispositionRetry},
		{"definitely_not_a_reason", FailureAttributionUnknown, FailureDispositionRetry},
	}

	for _, tt := range tests {
		t.Run(tt.reason, func(t *testing.T) {
			attribution, disposition := ClassifyTermination(tt.reason)
			if attribution != tt.attribution {
				t.Errorf("ClassifyTermination(%q) attribution = %q, want %q", tt.reason, attribution, tt.attribution)
			}
			if disposition != tt.disposition {
				t.Errorf("ClassifyTermination(%q) disposition = %q, want %q", tt.reason, disposition, tt.disposition)
			}
		})
	}
}

// TestClassifyTerminationCoversEveryReasonConstant fails when a new
// TerminationReason* constant is added without a classification entry.
func TestClassifyTerminationCoversEveryReasonConstant(t *testing.T) {
	classified := make(map[string]int, len(terminationClassifications))
	for _, tc := range terminationClassifications {
		classified[tc.reason]++
	}
	var unclassified []string
	for _, reason := range allTerminationReasonConstants {
		switch classified[reason] {
		case 0:
			unclassified = append(unclassified, reason)
		case 1:
		default:
			t.Errorf("reason %q has %d classification entries, want exactly 1", reason, classified[reason])
		}
	}
	if len(unclassified) > 0 {
		t.Errorf("reason constants missing a ClassifyTermination entry: %v", unclassified)
	}
}

// TestDerivedTerminationClassification pins the derivations: infrastructure
// = attribution rental; retryable = disposition retry or wait on a failed
// launch; InfrastructureTerminationReasons = the rental-attributed reasons
// in stable (constant-declaration) order.
func TestDerivedTerminationClassification(t *testing.T) {
	infraReasons := InfrastructureTerminationReasons()

	for _, reason := range allTerminationReasonConstants {
		attribution, disposition := ClassifyTermination(reason)
		wantInfra := attribution == FailureAttributionRental
		if got := IsInfrastructureTermination(reason); got != wantInfra {
			t.Errorf("IsInfrastructureTermination(%q) = %v, want %v", reason, got, wantInfra)
		}
		if got := slices.Contains(infraReasons, reason); got != wantInfra {
			t.Errorf("InfrastructureTerminationReasons() contains %q = %v, want %v", reason, got, wantInfra)
		}

		wantRetryable := disposition == FailureDispositionRetry || disposition == FailureDispositionWait
		failed := &Launch{Status: LaunchStatusFailed, TerminationReason: reason}
		if got := IsRetryableTermination(failed); got != wantRetryable {
			t.Errorf("IsRetryableTermination(failed, %q) = %v, want %v", reason, got, wantRetryable)
		}
		// A completed launch is never retryable regardless of reason.
		if got := IsRetryableTermination(&Launch{Status: LaunchStatusCompleted, TerminationReason: reason}); got {
			t.Errorf("IsRetryableTermination(completed, %q) = true, want false", reason)
		}
	}

	// Empty and unrecognized reasons: not infrastructure, still retryable
	// on a failed launch.
	for _, reason := range []string{"", "definitely_not_a_reason"} {
		if IsInfrastructureTermination(reason) {
			t.Errorf("IsInfrastructureTermination(%q) = true, want false", reason)
		}
		if !IsRetryableTermination(&Launch{Status: LaunchStatusFailed, TerminationReason: reason}) {
			t.Errorf("IsRetryableTermination(failed, %q) = false, want true", reason)
		}
	}

	// Stable order: rental-attributed reasons in constant-declaration order.
	wantOrder := []string{
		TerminationReasonProviderFailure,
		TerminationReasonInfraFailure,
		TerminationReasonBootstrapTimeout,
		TerminationReasonProviderTimeout,
		TerminationReasonUploadStall,
	}
	if !slices.Equal(infraReasons, wantOrder) {
		t.Errorf("InfrastructureTerminationReasons() = %v, want %v", infraReasons, wantOrder)
	}
}
