package runpod

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/osteele/weft/internal/cloud"
)

func TestTypedCreateRejectionStatus(t *testing.T) {
	tests := []struct {
		name    string
		receipt string
		status  int
		ok      bool
	}{
		{"canonical v2 envelope", "runpod v2 HTTP 400: There are no longer any instances available with the requested specifications. Please refresh and try again.", 400, true},
		{"sentinel-wrapped envelope", (&cloud.CreateError{Disposition: cloud.CreateAllocationNone, Err: fmt.Errorf("%w: %v", cloud.ErrOfferUnavailable, &v2Problem{Status: 400, Detail: "There are no longer any instances available with the requested specifications."})}).Error(), 400, true},
		{"create-op-wrapped envelope", fmt.Errorf("create pod: %w", &v2Problem{Status: 402, Detail: "Insufficient balance"}).Error(), 402, true},
		{"credit-sentinel-wrapped envelope", fmt.Errorf("%w: %v", cloud.ErrAccountCreditExhausted, &v2Problem{Status: 402, Title: "Payment Required"}).Error(), 402, true},
		{"compacted spacing", "offer unavailable: runpod v2 HTTP400: There are no longer any instances available with the requested specifications.", 400, true},
		{"stacked known wraps", "create pod: offer unavailable: runpod v2 HTTP 400: gpu unavailable", 400, true},
		{"foreign wrap chain", "provider rejected request: vastai create-instance: runpod v2 HTTP 400: refused", 0, false},
		{"server error stays unknown", "runpod v2 HTTP 503: upstream unavailable", 0, false},
		{"request timeout stays unknown", "runpod v2 HTTP 408: request timeout", 0, false},
		{"timeout stays unknown", "create pod: runpod v2 POST: context deadline exceeded", 0, false},
		{"empty receipt", "", 0, false},
		{"provider prose without envelope", "There are no longer any instances available with the requested specifications. Please refresh and try again.", 0, false},
		{"buried envelope is not a wrap chain", "sampled duplicate machine m-1: runpod v2 HTTP 400: unavailable", 0, false},
		{"first envelope wins over quoted 4xx", "runpod v2 HTTP 502: upstream said runpod v2 HTTP 400: no longer available", 0, false},
		{"non-runpod envelope", "vastai create-instance: offer no longer exists", 0, false},
		{"multi-line receipt uses its first line", fmt.Errorf("%w: %v", cloud.ErrOfferUnavailable, &v2Problem{Status: 400, Detail: "gpu unavailable"}).Error() + "\nsecond joined error", 400, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			status, ok := TypedCreateRejectionStatus(tc.receipt)
			if status != tc.status || ok != tc.ok {
				t.Fatalf("TypedCreateRejectionStatus(%q) = %d, %v; want %d, %v", tc.receipt, status, ok, tc.status, tc.ok)
			}
		})
	}
}

// A typed 4xx problem from the pod-create POST is an explicit provider
// rejection: the retry sentinel stays for replacement-offer steering, and the
// create error also carries the explicit no-allocation disposition that rental
// custody recording requires. Server failures and transport errors keep the
// unknown disposition.
func TestCreateInstanceTypedRejectionPreservesAllocationEvidence(t *testing.T) {
	tests := []struct {
		name         string
		status       int
		body         string
		wantSentinel error
		wantAlloc    cloud.CreateAllocationDisposition
	}{
		{
			name:         "sold-out 400 problem",
			status:       400,
			body:         `{"title":"Bad Request","detail":"There are no longer any instances available with the requested specifications. Please refresh and try again."}`,
			wantSentinel: cloud.ErrOfferUnavailable,
			wantAlloc:    cloud.CreateAllocationNone,
		},
		{
			name:         "payment-required problem",
			status:       402,
			body:         `{"title":"Payment Required","detail":"Insufficient balance"}`,
			wantSentinel: cloud.ErrAccountCreditExhausted,
			wantAlloc:    cloud.CreateAllocationNone,
		},
		{
			name:         "generic 400 problem",
			status:       400,
			body:         `{"title":"Bad Request","detail":"template mismatch"}`,
			wantSentinel: nil,
			wantAlloc:    cloud.CreateAllocationNone,
		},
		{
			name:         "request timeout problem stays unknown",
			status:       408,
			body:         `{"title":"Request timeout"}`,
			wantSentinel: nil,
			wantAlloc:    cloud.CreateAllocationUnknown,
		},
		{
			name:         "server problem stays unknown",
			status:       500,
			body:         `{"title":"Internal","detail":"try again later"}`,
			wantSentinel: nil,
			wantAlloc:    cloud.CreateAllocationUnknown,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("RUNPOD_API_KEY", "test-key")
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/pods" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				}
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer s.Close()
			old := v2EndpointURL
			v2EndpointURL = s.URL
			t.Cleanup(func() { v2EndpointURL = old })
			_, err := NewCloudClient().CreateInstance("NVIDIA L4", cloud.CreateOpts{Image: "ubuntu:22.04"})
			if err == nil {
				t.Fatal("create unexpectedly succeeded")
			}
			if tc.wantSentinel != nil && !errors.Is(err, tc.wantSentinel) {
				t.Fatalf("err = %v, want sentinel %v", err, tc.wantSentinel)
			}
			if got := cloud.CreateAllocation(err); got != tc.wantAlloc {
				t.Fatalf("allocation disposition = %d, want %d (err=%v)", got, tc.wantAlloc, err)
			}
		})
	}
}
