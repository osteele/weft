package cloudproviders

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/runpod"
	"github.com/osteele/weft/internal/vastai"
)

// UnavailableProvider records a provider that was configured or attempted but
// failed its availability check.
type UnavailableProvider struct {
	Provider cloud.Provider
	Err      error
}

// Discovery holds the discovered cloud clients plus any provider availability
// failures encountered while building them.
type Discovery struct {
	Clients     []cloud.Client
	Unavailable []UnavailableProvider
}

// ConfiguredProviders lists every provider the configuration attempted in
// this discovery, whether or not it was reachable. A provider absent from this
// list is not configured; an unavailable provider is configured but unknown.
func (d Discovery) ConfiguredProviders() []cloud.Provider {
	providers := make([]cloud.Provider, 0, len(d.Clients)+len(d.Unavailable))
	for _, client := range d.Clients {
		if client != nil {
			providers = append(providers, client.Provider())
		}
	}
	for _, unavailable := range d.Unavailable {
		providers = append(providers, unavailable.Provider)
	}
	return providers
}

type providerCheck struct {
	Provider cloud.Provider
	Attempt  bool
	Load     func() (cloud.Client, error)
}

// ErrProvidersUnavailable marks the error returned when no cloud provider is
// usable (errors.Is). It lets an autopilot pass that ended this way be
// classified without matching its message.
var ErrProvidersUnavailable = errors.New("no cloud providers available")

type providersUnavailableError struct{ msg string }

func (e *providersUnavailableError) Error() string        { return e.msg }
func (e *providersUnavailableError) Is(target error) bool { return target == ErrProvidersUnavailable }

func providersUnavailable(format string, args ...any) error {
	return &providersUnavailableError{msg: fmt.Sprintf(format, args...)}
}

// UnavailableError formats provider availability failures when no providers are usable.
//
// A provider check that timed out is reported as status unknown, never as an
// outage: the check is a local CLI or HTTP call, and on a heavily loaded host
// it times out while the provider is healthy.
func (d Discovery) UnavailableError() error {
	if len(d.Clients) > 0 || len(d.Unavailable) == 0 {
		return nil
	}

	kinds := make(map[providerFailureKind]bool, 2)
	providerNames := make([]string, 0, len(d.Unavailable))
	for _, unavailable := range d.Unavailable {
		kinds[classifyProviderFailure(unavailable.Err)] = true
		providerNames = append(providerNames, providerDisplayName(unavailable.Provider))
	}
	if len(kinds) == 1 && (kinds[providerUnreachable] || kinds[providerTimedOut]) {
		names := strings.Join(providerNames, ", ")
		switch {
		case kinds[providerTimedOut] && len(providerNames) == 1:
			return providersUnavailable("%s check timed out (status unknown: local load or network); Weft will retry", names)
		case kinds[providerTimedOut]:
			return providersUnavailable("cloud provider checks timed out (%s; status unknown: local load or network); Weft will retry", names)
		case len(providerNames) == 1:
			return providersUnavailable("%s unreachable (network or provider outage); Weft will retry", names)
		default:
			return providersUnavailable("cloud providers unreachable (%s; network or provider outage); Weft will retry", names)
		}
	}

	parts := make([]string, 0, len(d.Unavailable))
	for _, unavailable := range d.Unavailable {
		switch classifyProviderFailure(unavailable.Err) {
		case providerUnreachable:
			parts = append(parts, fmt.Sprintf("%s unreachable (network or provider outage)", providerDisplayName(unavailable.Provider)))
		case providerTimedOut:
			parts = append(parts, fmt.Sprintf("%s check timed out (status unknown)", providerDisplayName(unavailable.Provider)))
		default:
			parts = append(parts, fmt.Sprintf("%s: %v", unavailable.Provider, unavailable.Err))
		}
	}
	return providersUnavailable("no cloud providers available: %s", strings.Join(parts, "; "))
}

type providerFailureKind int

const (
	providerFailureOther providerFailureKind = iota
	providerUnreachable
	providerTimedOut
)

func providerDisplayName(provider cloud.Provider) string {
	if name := provider.DisplayName(); name != "" {
		return name
	}
	return string(provider)
}

// classifyProviderFailure separates evidence that the provider could not be
// reached (DNS, refused, reset, no route) from a check that merely ran out of
// time, which says nothing about the provider.
func classifyProviderFailure(err error) providerFailureKind {
	if err == nil {
		return providerFailureOther
	}
	message := strings.ToLower(err.Error())
	// Timeouts first: a Python client's read timeout also names its
	// ConnectionPool, which alone would read as unreachable.
	if errors.Is(err, context.DeadlineExceeded) || strings.Contains(message, "timed out") || strings.Contains(message, "timeout") || strings.Contains(message, "deadline exceeded") {
		return providerTimedOut
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		if dnsErr.Timeout() {
			return providerTimedOut
		}
		return providerUnreachable
	}
	if isProviderReachabilityError(message) {
		return providerUnreachable
	}
	return providerFailureOther
}

func isProviderReachabilityError(message string) bool {
	for _, marker := range []string{
		"requests.exceptions.connectionerror",
		"connectionpool(",
		"max retries exceeded",
		"dns lookup",
		"failed to resolve",
		"name resolution",
		"network is unreachable",
		"no route to host",
		"connection refused",
		"connection reset",
	} {
		if strings.Contains(message, marker) {
			return true
		}
	}
	return false
}

// Discover creates cloud clients for enabled providers, preserving the existing
// fallback behavior of attempting Vast.ai when no providers are explicitly enabled.
func Discover(cfg *config.Config) Discovery {
	return discover([]providerCheck{
		{
			Provider: cloud.ProviderVastai,
			Attempt:  cfg == nil || cfg.ProviderEnabledForDiscovery(cloud.ProviderVastai),
			Load: func() (cloud.Client, error) {
				vc := vastai.NewClient()
				if err := vc.Available(); err != nil {
					return nil, err
				}
				return vastai.NewCloudClient(vc), nil
			},
		},
		{
			Provider: cloud.ProviderRunpod,
			Attempt:  cfg != nil && cfg.ProviderEnabledForDiscovery(cloud.ProviderRunpod),
			Load: func() (cloud.Client, error) {
				cloudType, err := cfg.RunpodCloudType()
				if err != nil {
					return nil, err
				}
				rc := runpod.NewCloudClientWithCloudType(cloudType)
				if err := rc.Available(); err != nil {
					return nil, err
				}
				return rc, nil
			},
		},
	})
}

func discover(checks []providerCheck) Discovery {
	result := Discovery{}
	type checkResult struct {
		provider cloud.Provider
		client   cloud.Client
		err      error
		elapsed  time.Duration
	}

	results := make([]checkResult, len(checks))
	var wg sync.WaitGroup
	for i, check := range checks {
		if !check.Attempt {
			continue
		}
		wg.Add(1)
		go func(idx int, p providerCheck) {
			defer wg.Done()
			start := time.Now()
			client, err := p.Load()
			results[idx] = checkResult{
				provider: p.Provider,
				client:   client,
				err:      err,
				elapsed:  time.Since(start),
			}
			if err != nil {
				oplog.Log("cloud.provider_discovery",
					oplog.WithDetailf("provider=%s status=unavailable", p.Provider),
					oplog.WithDuration(results[idx].elapsed),
					oplog.WithError(err))
				return
			}
			oplog.Log("cloud.provider_discovery",
				oplog.WithDetailf("provider=%s status=available", p.Provider),
				oplog.WithDuration(results[idx].elapsed))
		}(i, check)
	}
	wg.Wait()

	for i, check := range checks {
		if !check.Attempt {
			continue
		}
		r := results[i]
		if r.err != nil {
			result.Unavailable = append(result.Unavailable, UnavailableProvider{
				Provider: r.provider,
				Err:      r.err,
			})
			continue
		}
		if r.client != nil {
			result.Clients = append(result.Clients, r.client)
		}
	}

	return result
}
