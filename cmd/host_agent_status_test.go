package cmd

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/opsqueue"
)

func TestBuildHostAgentStatusRowsClassifiesFreshnessAndSkew(t *testing.T) {
	now := time.Unix(1_000, 0)
	desired := "desired123456"
	hosts := []inventory.HostSpec{{Name: "current"}, {Name: "old"}, {Name: "stale-cache"}, {Name: "unseen"}}
	observations := []db.HostAgentState{
		{
			Host: "current", DeployedVersion: desired, DeployedObservedAt: 800,
			RunningVersion: desired, QueueProtocolVersion: opsqueue.QueueProtocolVersion, RunningObservedAt: 700,
		},
		{
			Host: "old", DeployedVersion: desired, DeployedObservedAt: 800,
			RunningVersion: "old123456789", QueueProtocolVersion: opsqueue.QueueProtocolVersion, RunningObservedAt: 990,
		},
		{
			Host: "stale-cache", DeployedVersion: desired, DeployedObservedAt: 800,
			RunningVersion: "old123456789", QueueProtocolVersion: 0, RunningObservedAt: 100,
		},
	}

	rows := buildHostAgentStatusRows(hosts, observations, func(string, string) (string, error) {
		return desired, nil
	}, now)
	if len(rows) != 4 {
		t.Fatalf("rows = %#v", rows)
	}
	want := []string{"current", "stale", "stale-observation", "unknown"}
	for i := range rows {
		if rows[i].Status != want[i] {
			t.Errorf("%s status = %q, want %q (%s)", rows[i].Host, rows[i].Status, want[i], rows[i].Reason)
		}
	}
}

func TestClassifyHostAgentStatusRequiresCurrentProtocol(t *testing.T) {
	now := time.Unix(1_000, 0)
	status, reason := classifyHostAgentStatus(hostAgentStatusRow{
		DesiredVersion: "same", DeployedVersion: "same", RunningVersion: "same",
		QueueProtocolVersion: opsqueue.QueueProtocolVersion - 1,
		RunningObservedAt:    990,
	}, now)
	if status != "stale" || !strings.Contains(reason, "older than required") {
		t.Fatalf("status=%q reason=%q", status, reason)
	}
}

func TestClassifyHostAgentStatusKeepsDeploymentDiagnosticsSeparate(t *testing.T) {
	now := time.Unix(1_000, 0)
	status, _ := classifyHostAgentStatus(hostAgentStatusRow{
		DesiredVersion: "desired", DeployedVersion: "desired", DeployedObservedAt: 900,
		RunningVersion: "desired", QueueProtocolVersion: opsqueue.QueueProtocolVersion, RunningObservedAt: 990,
		DeployTargetVersion: "desired", DeployAttempts: 1, DeployLastError: "restart failed", DeployNextRetryAt: 1_030,
	}, now)
	if status != "current" {
		t.Fatalf("deployment diagnostic changed host status: %q", status)
	}
}

func TestClassifyHostAgentStatusKeepsLocalSourceSeparate(t *testing.T) {
	now := time.Unix(1_000, 0)
	row := hostAgentStatusRow{
		DesiredVersion: "new-source", DeployedVersion: "old-source", DeployedObservedAt: 900,
		RunningVersion: "old-source", QueueProtocolVersion: opsqueue.QueueProtocolVersion, RunningObservedAt: 990,
		DeployTargetVersion: "older-failed-source", DeployLastError: "old compile failed", DeployNextRetryAt: 1_030,
	}
	status, _ := classifyHostAgentStatus(row, now)
	source, _ := classifyHostLocalSource(row)
	if status != "current" || source != "differs" {
		t.Fatalf("host status=%q local source=%q", status, source)
	}
}

// Without a verified deployment, the checkout can still be compared with the
// observed runtime while the host's deployment status remains unknown.
func TestClassifyHostLocalSourceFreshRunningSkewOutweighsMissingDeploymentObservation(t *testing.T) {
	row := hostAgentStatusRow{
		DesiredVersion: "desired", RunningVersion: "old",
		QueueProtocolVersion: opsqueue.QueueProtocolVersion,
		RunningObservedAt:    990,
	}
	verdict, _ := classifyHostLocalSource(row)
	if verdict != "differs" {
		t.Fatalf("local source verdict=%q", verdict)
	}
	// The host verdict stays honest about what it could not observe.
	status, _ := classifyHostAgentStatus(row, time.Unix(1_000, 0))
	if status != "unknown" {
		t.Fatalf("status=%q", status)
	}
}

func TestClassifyHostLocalSourceRespectsIdentityKinds(t *testing.T) {
	for _, tc := range []struct {
		name, desired, deployed, running, want string
	}{
		{"fallback against verified hash", "vcs-local", "source-hash", "vcs-local", "unknown"},
		{"fallback against observed hash", "vcs-local", "", "source-hash", "unknown"},
		{"different fallback revisions", "vcs-local", "vcs-other", "", "differs"},
		{"source hash replaces fallback", "source-hash", "vcs-other", "", "differs"},
		{"matching fallback revision", "vcs-local", "vcs-local", "", "matches"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verdict, _ := classifyHostLocalSource(hostAgentStatusRow{
				DesiredVersion: tc.desired, DeployedVersion: tc.deployed, RunningVersion: tc.running,
			})
			if verdict != tc.want {
				t.Fatalf("local source = %q, want %q", verdict, tc.want)
			}
		})
	}
}

func TestWriteHostAgentStatusJSONPublishesVersionedEvidence(t *testing.T) {
	now := time.Unix(1_000, 0)
	rows := []hostAgentStatusRow{{
		Host: "host-alpha", Status: "stale", Reason: "running agent differs",
		LocalSource: "differs", LocalSourceReason: "this checkout differs",
		DesiredVersion: "checkout", DeployedVersion: "deployed", DeployedObservedAt: 900,
		RunningVersion: "running", QueueProtocolVersion: 1, RunningObservedAt: 990,
		DeployTargetVersion: "desired", DeployAttempts: 2, DeployLastError: "compile failed",
		DeployLastAttemptAt: 980, DeployFailedAt: 980, DeployNextRetryAt: 1_040,
	}}
	var output bytes.Buffer
	if err := writeHostAgentStatusJSON(&output, rows, now); err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := json.Unmarshal(output.Bytes(), &document); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if _, ok := document["desired_version"]; ok {
		t.Fatalf("document-level desired_version must not represent heterogeneous targets: %#v", document)
	}
	hosts, ok := document["hosts"].([]any)
	if !ok || len(hosts) != 1 {
		t.Fatalf("hosts = %#v", document["hosts"])
	}
	host, ok := hosts[0].(map[string]any)
	if !ok || host["deployed_observed_at"] != float64(900) || host["running_observed_at"] != float64(990) {
		t.Fatalf("host evidence = %#v", hosts[0])
	}
	if host["local_source"] != "differs" || host["local_source_reason"] != "this checkout differs" {
		t.Fatalf("checkout evidence = %#v", hosts[0])
	}
	if host["deploy_last_error"] != "compile failed" || host["deploy_next_retry_at"] != float64(1040) {
		t.Fatalf("deploy failure evidence = %#v", hosts[0])
	}
}

func TestBuildHostAgentStatusRowsResolvesDesiredVersionPerHost(t *testing.T) {
	now := time.Unix(1_000, 0)
	hosts := []inventory.HostSpec{
		{Name: "amd", OS: "linux", Arch: "amd64"},
		{Name: "arm", OS: "linux", Arch: "arm64"},
	}
	observations := []db.HostAgentState{
		{
			Host: "amd", DeployedVersion: "amd-version", DeployedObservedAt: 900,
			RunningVersion: "amd-version", QueueProtocolVersion: opsqueue.QueueProtocolVersion, RunningObservedAt: 990,
		},
		{
			Host: "arm", DeployedVersion: "arm-version", DeployedObservedAt: 900,
			RunningVersion: "arm-version", QueueProtocolVersion: opsqueue.QueueProtocolVersion, RunningObservedAt: 990,
		},
	}
	rows := buildHostAgentStatusRows(hosts, observations, func(goos, goarch string) (string, error) {
		if goos+"-"+goarch == "linux-arm64" {
			return "arm-version", nil
		}
		return "amd-version", nil
	}, now)

	if rows[0].DesiredVersion != "amd-version" || rows[0].Status != "current" {
		t.Fatalf("amd row = %#v", rows[0])
	}
	if rows[1].DesiredVersion != "arm-version" || rows[1].Status != "current" {
		t.Fatalf("arm row = %#v", rows[1])
	}
}

func TestBuildHostAgentStatusRowsResolvesEachTargetOnce(t *testing.T) {
	hosts := []inventory.HostSpec{
		{Name: "first", OS: "linux", Arch: "amd64"},
		{Name: "second", OS: "linux", Arch: "amd64"},
	}
	calls := 0
	rows := buildHostAgentStatusRows(hosts, nil, func(_, _ string) (string, error) {
		calls++
		return "desired", nil
	}, time.Unix(1_000, 0))

	if calls != 1 {
		t.Fatalf("resolver calls = %d, want 1", calls)
	}
	if len(rows) != 2 {
		t.Fatalf("rows = %#v", rows)
	}
}

func TestBuildHostAgentStatusRowsIsolatesDesiredVersionFailure(t *testing.T) {
	now := time.Unix(1_000, 0)
	hosts := []inventory.HostSpec{
		{Name: "unresolved", OS: "linux", Arch: "arm64"},
		{Name: "current", OS: "linux", Arch: "amd64"},
	}
	observations := []db.HostAgentState{
		{
			Host: "unresolved", RunningVersion: "old",
			QueueProtocolVersion: opsqueue.QueueProtocolVersion, RunningObservedAt: 990,
		},
		{
			Host: "current", DeployedVersion: "desired", DeployedObservedAt: 900,
			RunningVersion: "desired", QueueProtocolVersion: opsqueue.QueueProtocolVersion, RunningObservedAt: 990,
		},
	}
	rows := buildHostAgentStatusRows(hosts, observations, func(_, goarch string) (string, error) {
		if goarch == "arm64" {
			return "", errors.New("identity unavailable")
		}
		return "desired", nil
	}, now)

	// A desired-version failure is a fact about this checkout, not about the
	// host, so it lands in LocalSource and leaves Status to describe the host.
	if rows[0].LocalSource != "unknown" || !strings.Contains(rows[0].LocalSourceReason, "identity unavailable") {
		t.Fatalf("unresolved row local source = %#v", rows[0])
	}
	if rows[1].Status != "current" {
		t.Fatalf("current row = %#v", rows[1])
	}
	if rows[1].LocalSource != "matches" {
		t.Fatalf("current row should match this checkout: %#v", rows[1])
	}
}

// TestHostAgentStatusIsIndependentOfCheckout is the regression for the
// verification trap: with two worktrees on different revisions, the same host
// read `current` from one and `stale` from the other, because DesiredVersion is
// computed from whichever tree the command runs in. A check comparing running
// against desired could then be satisfied by desired moving rather than by the
// runner adopting anything — which reported a successful deploy for a runner
// still executing the previous build.
func TestHostAgentStatusIsIndependentOfCheckout(t *testing.T) {
	now := time.Unix(1_000, 0)
	hosts := []inventory.HostSpec{{Name: "studio", OS: "darwin", Arch: "arm64"}}
	observations := []db.HostAgentState{{
		Host: "studio", DeployedVersion: "new", DeployedObservedAt: 990,
		RunningVersion: "old", QueueProtocolVersion: opsqueue.QueueProtocolVersion, RunningObservedAt: 990,
	}}

	// The runner is executing a build other than the deployed one. That is
	// true of the host whatever tree the caller stands in.
	for _, desired := range []string{"new", "old", "unrelated"} {
		rows := buildHostAgentStatusRows(hosts, observations, func(_, _ string) (string, error) {
			return desired, nil
		}, now)
		if rows[0].Status != "stale" {
			t.Errorf("desired=%q: status = %q, want stale regardless of checkout (%#v)", desired, rows[0].Status, rows[0])
		}
	}

	// And the checkout-dependent reading is reported, separately.
	rows := buildHostAgentStatusRows(hosts, observations, func(_, _ string) (string, error) {
		return "old", nil
	}, now)
	if rows[0].LocalSource != "differs" {
		t.Errorf("a checkout that would deploy a different build should read differs: %#v", rows[0])
	}
}

func TestFormatQueueSupervisorDetailKeepsUnknownDistinct(t *testing.T) {
	now := time.Unix(1_000, 0)
	if got := formatQueueSupervisorDetail("", 0, "agent", now); got != "boot supervisor unknown (not observed)" {
		t.Fatalf("unobserved detail = %q", got)
	}
	got := formatQueueSupervisorDetail(db.HostQueueSupervisorNotInstalled, 280, "", now)
	if got != "boot supervisor not installed (observed 12m0s ago)" {
		t.Fatalf("detail = %q", got)
	}
	needsGUI := formatQueueSupervisorDetail(db.HostQueueSupervisorNeedsGUI, 280, "agent", now)
	if needsGUI != "boot supervisor needs an auto-login GUI session for agent (observed 12m0s ago)" {
		t.Fatalf("GUI detail = %q", needsGUI)
	}
	unknown := formatQueueSupervisorDetail(db.HostQueueSupervisorUnknown, 280, "agent", now)
	if strings.Contains(unknown, "not installed") || strings.Contains(unknown, "agent") {
		t.Fatalf("unknown detail implies absence/GUI state: %q", unknown)
	}
}
