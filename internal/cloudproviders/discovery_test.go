package cloudproviders

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
)

func TestDiscoveryUnavailableError_SingleProvider(t *testing.T) {
	result := discover([]providerCheck{
		{
			Provider: cloud.ProviderVastai,
			Attempt:  true,
			Load: func() (cloud.Client, error) {
				return nil, fmt.Errorf("DNS lookup failed")
			},
		},
	})

	err := result.UnavailableError()
	if err == nil {
		t.Fatal("expected unavailable error")
	}
	if got := err.Error(); got != "Vast.ai unreachable (network or provider outage); Weft will retry" {
		t.Fatalf("unexpected error: %q", got)
	}
}

func TestDiscoveryUnavailableError_CompactsConnectivityTraceback(t *testing.T) {
	traceback := "vastai CLI availability check failed: show user: Traceback (most recent call last):\n" +
		"requests.exceptions.ConnectionError: HTTPSConnectionPool(host='console.vast.ai', port=443): Max retries exceeded"
	result := discover([]providerCheck{
		{
			Provider: cloud.ProviderVastai,
			Attempt:  true,
			Load: func() (cloud.Client, error) {
				return nil, fmt.Errorf("%s", traceback)
			},
		},
	})

	err := result.UnavailableError()
	if err == nil {
		t.Fatal("expected unavailable error")
	}
	want := "Vast.ai unreachable (network or provider outage); Weft will retry"
	if got := err.Error(); got != want {
		t.Fatalf("UnavailableError() = %q, want %q", got, want)
	}
	if strings.Contains(err.Error(), "Traceback") || strings.Contains(err.Error(), "ConnectionPool") {
		t.Fatalf("UnavailableError() leaked provider traceback: %q", err)
	}
}

func TestDiscoveryUnavailableError_MultipleUnreachableProviders(t *testing.T) {
	result := discover([]providerCheck{
		{Provider: cloud.ProviderVastai, Attempt: true, Load: func() (cloud.Client, error) {
			return nil, fmt.Errorf("DNS lookup failed")
		}},
		{Provider: cloud.ProviderRunpod, Attempt: true, Load: func() (cloud.Client, error) {
			return nil, fmt.Errorf("connection timed out")
		}},
	})

	err := result.UnavailableError()
	if err == nil {
		t.Fatal("expected unavailable error")
	}
	// A connect timeout says nothing about the provider; only the DNS
	// failure is evidence of unreachability.
	want := "no cloud providers available: Vast.ai unreachable (network or provider outage); RunPod check timed out (status unknown)"
	if got := err.Error(); got != want {
		t.Fatalf("UnavailableError() = %q, want %q", got, want)
	}
}

func TestDiscoveryUnavailableError_MultipleProvidersStableOrder(t *testing.T) {
	result := discover([]providerCheck{
		{
			Provider: cloud.ProviderVastai,
			Attempt:  true,
			Load: func() (cloud.Client, error) {
				return nil, fmt.Errorf("auth failed")
			},
		},
		{
			Provider: cloud.ProviderRunpod,
			Attempt:  true,
			Load: func() (cloud.Client, error) {
				return nil, fmt.Errorf("HTTP 503")
			},
		},
	})

	err := result.UnavailableError()
	if err == nil {
		t.Fatal("expected unavailable error")
	}
	got := err.Error()
	want := "no cloud providers available: vastai: auth failed; runpod: HTTP 503"
	if got != want {
		t.Fatalf("unexpected error: %q", got)
	}
}

func TestDiscoveryUnavailableError_IgnoresFailuresWhenClientAvailable(t *testing.T) {
	result := discover([]providerCheck{
		{
			Provider: cloud.ProviderVastai,
			Attempt:  true,
			Load: func() (cloud.Client, error) {
				return nil, fmt.Errorf("auth failed")
			},
		},
		{
			Provider: cloud.ProviderRunpod,
			Attempt:  true,
			Load: func() (cloud.Client, error) {
				return &cloud.MockClient{ProviderVal: cloud.ProviderRunpod}, nil
			},
		},
	})

	if err := result.UnavailableError(); err != nil {
		t.Fatalf("unexpected unavailable error: %v", err)
	}
	if len(result.Clients) != 1 {
		t.Fatalf("expected 1 client, got %d", len(result.Clients))
	}
	if len(result.Unavailable) != 1 {
		t.Fatalf("expected 1 unavailable provider, got %d", len(result.Unavailable))
	}
	if provider := result.Clients[0].Provider(); provider != cloud.ProviderRunpod {
		t.Fatalf("expected runpod client, got %s", provider)
	}
	if !strings.Contains(result.Unavailable[0].Err.Error(), "auth failed") {
		t.Fatalf("unexpected unavailable detail: %v", result.Unavailable[0].Err)
	}
}

// The live incident: under load average ~190 both provider CLIs timed out
// while both APIs answered in about a second. That is not an outage.
func TestDiscoveryUnavailableError_TimeoutsAreStatusUnknown(t *testing.T) {
	result := discover([]providerCheck{
		{Provider: cloud.ProviderVastai, Attempt: true, Load: func() (cloud.Client, error) {
			return nil, fmt.Errorf("show instances: provider command timed out: vastai show instances timed out after 1m30s")
		}},
		{Provider: cloud.ProviderRunpod, Attempt: true, Load: func() (cloud.Client, error) {
			return nil, fmt.Errorf("HTTPSConnectionPool(host='rest.runpod.io', port=443): Read timed out. (read timeout=30)")
		}},
	})
	err := result.UnavailableError()
	want := "cloud provider checks timed out (Vast.ai, RunPod; status unknown: local load or network); Weft will retry"
	if err == nil || err.Error() != want {
		t.Fatalf("UnavailableError() = %v, want %q", err, want)
	}
	if strings.Contains(err.Error(), "outage") {
		t.Fatalf("timeout reported as an outage: %q", err)
	}
	if !errors.Is(err, ErrProvidersUnavailable) {
		t.Fatal("error does not match ErrProvidersUnavailable")
	}
	if !errors.Is(fmt.Errorf("relaunch: %w", err), ErrProvidersUnavailable) {
		t.Fatal("wrapped error does not match ErrProvidersUnavailable")
	}
}
