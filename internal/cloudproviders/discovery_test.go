package cloudproviders

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
)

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
	if strings.Contains(err.Error(), "Traceback") || strings.Contains(err.Error(), "ConnectionPool") {
		t.Fatalf("UnavailableError() leaked provider traceback: %q", err)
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
	if err == nil {
		t.Fatal("expected unavailable error")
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

func TestProviderFailureClassifiesWrappedDNS(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
		want  providerFailureKind
	}{
		{"not found", &net.DNSError{Err: "NXDOMAIN", Name: "console.vast.ai", IsNotFound: true}, providerUnreachable},
		{"resolver deadline", &net.DNSError{Err: "resolver did not complete", Name: "console.vast.ai", IsTimeout: true}, providerTimedOut},
		{"authentication", errors.New("unauthorized"), providerFailureOther},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := fmt.Errorf("account check failed: %w", &url.Error{Op: "Get", URL: "https://console.vast.ai/api/v0/users/current/", Err: tc.cause})
			if got := classifyProviderFailure(err); got != tc.want {
				t.Fatalf("classification=%v, want %v for %v", got, tc.want, err)
			}
		})
	}
}

// An unreachable provider is configured-but-unknown; only providers the
// configuration does not attempt are reported as unconfigured.
func TestDiscoveryConfiguredProvidersIncludesUnavailable(t *testing.T) {
	result := discover([]providerCheck{
		{
			Provider: cloud.ProviderVastai,
			Attempt:  true,
			Load: func() (cloud.Client, error) {
				return nil, fmt.Errorf("requests.exceptions.ConnectionError: Max retries exceeded")
			},
		},
		{
			Provider: cloud.ProviderRunpod,
			Attempt:  false,
			Load: func() (cloud.Client, error) {
				t.Fatal("unconfigured provider was loaded")
				return nil, nil
			},
		},
	})
	configured := result.ConfiguredProviders()
	if len(configured) != 1 || configured[0] != cloud.ProviderVastai {
		t.Fatalf("configured providers = %v, want only the unreachable vastai", configured)
	}
	result = discover([]providerCheck{{
		Provider: cloud.ProviderRunpod,
		Attempt:  true,
		Load: func() (cloud.Client, error) {
			return &cloud.MockClient{ProviderVal: cloud.ProviderRunpod}, nil
		},
	}})
	if configured := result.ConfiguredProviders(); len(configured) != 1 || configured[0] != cloud.ProviderRunpod {
		t.Fatalf("configured providers = %v, want runpod", configured)
	}
}
