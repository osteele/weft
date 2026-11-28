package cmd

import (
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
)

func withSubmitHookLoad(t *testing.T, load float64, cpus int) {
	t.Helper()
	oldLoad, oldCPUs := submitHookLoadAvg1, submitHookCPUCount
	submitHookLoadAvg1 = func() float64 { return load }
	submitHookCPUCount = func() int { return cpus }
	t.Cleanup(func() { submitHookLoadAvg1, submitHookCPUCount = oldLoad, oldCPUs })
}

// wb397: only the code default stretches with load. A timeout the user wrote
// in their config is an explicit budget and must not be lengthened.
func TestEffectiveSubmitHookTimeoutKeepsExplicitBudgetFixedUnderLoad(t *testing.T) {
	withSubmitHookLoad(t, 32, 4) // 8 runnable tasks per CPU

	explicit := effectiveSubmitHookTimeout(config.SubmitHookConfig{ID: "h", Timeout: 5})
	if explicit != 5*time.Second {
		t.Fatalf("explicit 5s budget under load = %s, want 5s unchanged", explicit)
	}

	defaulted := effectiveSubmitHookTimeout(config.SubmitHookConfig{ID: "h"})
	if want := 6 * time.Duration(defaultSubmitHookTimeout) * time.Second; defaulted != want {
		t.Fatalf("default budget under load = %s, want %s (capped factor 6)", defaulted, want)
	}
}

func TestEffectiveSubmitHookTimeoutDefaultUnscaledOnIdleHost(t *testing.T) {
	withSubmitHookLoad(t, 0.5, 4)

	if got, want := effectiveSubmitHookTimeout(config.SubmitHookConfig{ID: "h"}), time.Duration(defaultSubmitHookTimeout)*time.Second; got != want {
		t.Fatalf("default budget on an idle host = %s, want %s", got, want)
	}
}
