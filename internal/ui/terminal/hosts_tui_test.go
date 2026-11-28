package terminal

import (
	"strings"
	"testing"
	"time"
)

func TestHostTUIAgentDeploySummaryShowsRetry(t *testing.T) {
	row := hostsRow{
		agentDeployError:       "compile failed",
		agentDeployNextRetryAt: 1_060,
	}
	got := hostTUIAgentDeploySummary(row, time.Unix(1_000, 0))
	if !strings.Contains(got, "deploy failed") || !strings.Contains(got, "retry in 1m0s") {
		t.Fatalf("summary = %q", got)
	}
}
