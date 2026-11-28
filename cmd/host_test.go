package cmd

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/hostinfo"
	"github.com/osteele/weft/internal/inventory"
	"github.com/spf13/cobra"
)

func TestHostListIncludesInventoryHosts(t *testing.T) {
	setTestHostInventory(t, []inventory.HostSpec{
		{
			Name:     "host-alpha",
			OS:       "linux",
			Arch:     "amd64",
			CPUCores: 64,
			Memory:   "256GB",
			GPUs: []inventory.GPUSpec{
				{Name: "A100 80GB PCIe", Memory: "80GB", Indices: []int{0, 1}},
			},
		},
	})
	db.SetupTestDB(t)

	out := captureStdout(t, func() {
		if err := runHostList(nil, nil); err != nil {
			t.Fatalf("runHostList: %v", err)
		}
	})

	line := findHostListLine(t, out, "host-alpha")
	if !strings.Contains(line, "linux/amd64") {
		t.Fatalf("inventory row missing OS/arch: %q", line)
	}
	if !strings.Contains(line, "64 cores") {
		t.Fatalf("inventory row missing CPU count: %q", line)
	}
	if !strings.Contains(line, "256GB") {
		t.Fatalf("inventory row missing memory: %q", line)
	}
}

func TestHostListTableShowsAgentDeployFailureRetry(t *testing.T) {
	setTestHostInventory(t, []inventory.HostSpec{{Name: "host-alpha", OS: "linux", Arch: "amd64"}})
	database := db.SetupTestDB(t)
	if err := db.RecordHostAgentDeployFailure(database, "host-alpha", "desired-v2", "compile failed", time.Now()); err != nil {
		t.Fatal(err)
	}

	out := captureStdout(t, func() {
		if err := runHostList(nil, nil); err != nil {
			t.Fatalf("runHostList: %v", err)
		}
	})

	line := findHostListLine(t, out, "host-alpha")
	if !strings.Contains(line, "deploy failed") || !strings.Contains(line, "retry in") {
		t.Fatalf("host list row missing deploy retry diagnostic: %q", line)
	}
}

func TestHostListIncludesRecentCachedNonInventoryHosts(t *testing.T) {
	setTestHostInventory(t, []inventory.HostSpec{
		{
			Name:     "cool100",
			OS:       "linux",
			Arch:     "amd64",
			CPUCores: 8,
			Memory:   "64GB",
		},
	})
	database := db.SetupTestDB(t)
	now := time.Now()
	if err := db.SaveCachedHostInfo(database, &db.CachedHostInfo{
		Name:        "cool30",
		Arch:        "Linux x86_64",
		CPUCount:    32,
		MemTotal:    "128G",
		GPUsJSON:    `[{"Index":0,"Name":"RTX 3090","MemTotal":"24576 MiB"}]`,
		LastUpdated: now.Unix(),
	}); err != nil {
		t.Fatalf("SaveCachedHostInfo: %v", err)
	}

	out := captureStdout(t, func() {
		if err := runHostList(nil, nil); err != nil {
			t.Fatalf("runHostList: %v", err)
		}
	})

	line := findHostListLine(t, out, "cool30")
	if !strings.Contains(line, "linux/amd64") {
		t.Fatalf("cached row missing OS/arch: %q", line)
	}
	if !strings.Contains(line, "32 cores") {
		t.Fatalf("cached row missing CPU count: %q", line)
	}
	if !strings.Contains(line, "128G") {
		t.Fatalf("cached row missing memory: %q", line)
	}
	if !strings.Contains(line, "RTX 3090") {
		t.Fatalf("cached row missing GPU summary: %q", line)
	}

	cool30Idx := strings.Index(out, "cool30")
	cool100Idx := strings.Index(out, "cool100")
	if cool30Idx == -1 || cool100Idx == -1 || cool30Idx >= cool100Idx {
		t.Fatalf("expected natural sort order cool30 before cool100:\n%s", out)
	}
}

func TestHostListIncludesRecentSyncOnlyHostsWithUnknownPlaceholders(t *testing.T) {
	setTestHostInventory(t, nil)
	database := db.SetupTestDB(t)
	if err := db.RecordHostSync(database, "recent-sync-host", time.Now().Add(-time.Hour)); err != nil {
		t.Fatalf("RecordHostSync: %v", err)
	}

	out := captureStdout(t, func() {
		if err := runHostList(nil, nil); err != nil {
			t.Fatalf("runHostList: %v", err)
		}
	})

	line := findHostListLine(t, out, "recent-sync-host")
	if !strings.Contains(line, "unknown/unknown") || !strings.Contains(line, "unknown") {
		t.Fatalf("expected unknown placeholders in sync-only row: %q", line)
	}
}

func TestHostListOmitsStaleNonInventoryHosts(t *testing.T) {
	setTestHostInventory(t, nil)
	database := db.SetupTestDB(t)
	if err := db.SaveCachedHostInfo(database, &db.CachedHostInfo{
		Name:        "stale-host",
		Arch:        "Linux x86_64",
		CPUCount:    16,
		MemTotal:    "64G",
		LastUpdated: time.Now().Add(-72 * time.Hour).Unix(),
	}); err != nil {
		t.Fatalf("SaveCachedHostInfo: %v", err)
	}

	out := captureStdout(t, func() {
		if err := runHostList(nil, nil); err != nil {
			t.Fatalf("runHostList: %v", err)
		}
	})

	if hostListHasHost(out, "stale-host") {
		t.Fatalf("stale host should be omitted:\n%s", out)
	}
}

func TestHostListIncludesActiveOnPremHostsWithoutRecentSyncOrCache(t *testing.T) {
	setTestHostInventory(t, nil)
	database := db.SetupTestDB(t)
	if _, err := db.RecordQueuedWithGPU(database, "active-host", "/tmp/project", "python train.py", "train", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	out := captureStdout(t, func() {
		if err := runHostList(nil, nil); err != nil {
			t.Fatalf("runHostList: %v", err)
		}
	})

	line := findHostListLine(t, out, "active-host")
	if !strings.Contains(line, "unknown/unknown") {
		t.Fatalf("active host without cached specs should use unknown placeholders: %q", line)
	}
}

func TestHostJobsPropagatesCanceledLookup(t *testing.T) {
	database := db.SetupTestDB(t)
	if _, err := db.RecordQueued(database, "host-alpha", "/tmp/project", "true", "queued job"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cmd := &cobra.Command{}
	cmd.SetContext(ctx)
	if err := runHostJobs(cmd, []string{"host-alpha"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled active-job lookup returned %v, want context.Canceled", err)
	}
}

func TestHostListIncludesRunningRentals(t *testing.T) {
	setTestHostInventory(t, nil)
	database := db.SetupTestDB(t)

	originalFlag := hostListRentalsFlag
	t.Cleanup(func() { hostListRentalsFlag = originalFlag })

	if _, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "1x RTX 4090 24GB",
	}); err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	hostListRentalsFlag = "on"
	out := captureStdout(t, func() {
		if err := runHostList(nil, nil); err != nil {
			t.Fatalf("runHostList: %v", err)
		}
	})
	if !strings.Contains(out, "rental") || !strings.Contains(out, "wi1") {
		t.Fatalf("expected rental row for wi1 in default output:\n%s", out)
	}
	if !strings.Contains(out, "1x RTX 4090") {
		t.Fatalf("expected rental GPU spec in row:\n%s", out)
	}

	hostListRentalsFlag = "off"
	out = captureStdout(t, func() {
		if err := runHostList(nil, nil); err != nil {
			t.Fatalf("runHostList: %v", err)
		}
	})
	if strings.Contains(out, "wi1") {
		t.Fatalf("--rentals=off should omit rental rows:\n%s", out)
	}

	hostListRentalsFlag = "only"
	out = captureStdout(t, func() {
		if err := runHostList(nil, nil); err != nil {
			t.Fatalf("runHostList: %v", err)
		}
	})
	if !strings.Contains(out, "wi1") {
		t.Fatalf("--rentals=only should include rental rows:\n%s", out)
	}

	hostListRentalsFlag = "bogus"
	if err := runHostList(nil, nil); err == nil {
		t.Fatalf("expected error for invalid --rentals value")
	}
}

func TestHostListExcludesCloudHosts(t *testing.T) {
	setTestHostInventory(t, nil)
	database := db.SetupTestDB(t)
	cloudHost := db.LaunchHost(17)
	if err := db.RecordHostSync(database, cloudHost, time.Now().Add(-time.Hour)); err != nil {
		t.Fatalf("RecordHostSync: %v", err)
	}
	if err := db.SaveCachedHostInfo(database, &db.CachedHostInfo{
		Name:        cloudHost,
		Arch:        "Linux x86_64",
		CPUCount:    8,
		MemTotal:    "32G",
		LastUpdated: time.Now().Unix(),
	}); err != nil {
		t.Fatalf("SaveCachedHostInfo: %v", err)
	}

	out := captureStdout(t, func() {
		if err := runHostList(nil, nil); err != nil {
			t.Fatalf("runHostList: %v", err)
		}
	})

	if hostListHasHost(out, cloudHost) {
		t.Fatalf("cloud host should be omitted:\n%s", out)
	}
}

func TestHostListDeduplicatesInventoryAndRecentStateAndPrefersInventory(t *testing.T) {
	setTestHostInventory(t, []inventory.HostSpec{
		{
			Name:     "cool30",
			OS:       "linux",
			Arch:     "amd64",
			CPUCores: 16,
			Memory:   "64GB",
			GPUs: []inventory.GPUSpec{
				{Name: "RTX 3090", Memory: "24GB", Indices: []int{0}},
			},
		},
	})
	database := db.SetupTestDB(t)
	if err := db.SaveCachedHostInfo(database, &db.CachedHostInfo{
		Name:        "cool30",
		Arch:        "Linux x86_64",
		CPUCount:    999,
		MemTotal:    "999G",
		LastUpdated: time.Now().Unix(),
	}); err != nil {
		t.Fatalf("SaveCachedHostInfo: %v", err)
	}
	if err := db.RecordHostSync(database, "cool30", time.Now().Add(-time.Hour)); err != nil {
		t.Fatalf("RecordHostSync: %v", err)
	}
	if _, err := db.RecordQueuedWithGPU(database, "cool30", "/tmp/project", "python train.py", "train", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	out := captureStdout(t, func() {
		if err := runHostList(nil, nil); err != nil {
			t.Fatalf("runHostList: %v", err)
		}
	})

	if got := countHostListRows(out, "cool30"); got != 1 {
		t.Fatalf("cool30 row count = %d, want 1\n%s", got, out)
	}

	line := findHostListLine(t, out, "cool30")
	if !strings.Contains(line, "16 cores") || strings.Contains(line, "999 cores") {
		t.Fatalf("expected inventory specs to win over cached specs: %q", line)
	}
	if !strings.Contains(line, "64GB") || strings.Contains(line, "999G") {
		t.Fatalf("expected inventory memory to win over cached specs: %q", line)
	}
}

func setTestHostInventory(t *testing.T, hosts []inventory.HostSpec) {
	t.Helper()

	cleanup := inventory.SetHosts(hosts)
	t.Cleanup(cleanup)
}

func scanHostLines(output, host string) []string {
	var matches []string
	for _, line := range strings.Split(output, "\n") {
		fields := strings.Fields(line)
		// Rows are prefixed with a TYPE column ("host" or "rental"); the
		// name lives in fields[1]. Skip the header (TYPE NAME ...).
		if len(fields) >= 2 && (fields[0] == "host" || fields[0] == "rental") && fields[1] == host {
			matches = append(matches, line)
		}
	}
	return matches
}

func findHostListLine(t *testing.T, output, host string) string {
	t.Helper()
	if lines := scanHostLines(output, host); len(lines) > 0 {
		return lines[0]
	}
	t.Fatalf("host %q not found in output:\n%s", host, output)
	return ""
}

func hostListHasHost(output, host string) bool {
	return len(scanHostLines(output, host)) > 0
}

func countHostListRows(output, host string) int {
	return len(scanHostLines(output, host))
}

func TestDisplayHostInfoFormatsGPUStatsTable(t *testing.T) {
	info := &db.CachedHostInfo{
		Arch:      "Linux x86_64",
		OSVersion: "5.8.0-49-generic",
		CPUCount:  96,
		CPUModel:  "AMD EPYC 7402 24-Core Processor",
		MemTotal:  "503Gi",
		GPUsJSON: `[{"Index":1,"Name":"NVIDIA GeForce","Temperature":45,"Utilization":0,"MemUsed":"6MiB","MemTotal":"24576MiB"},` +
			`{"Index":0,"Name":"NVIDIA GeForce","Temperature":41,"Utilization":7,"MemUsed":"1024MiB","MemTotal":"24576MiB"}]`,
	}

	out := captureStdout(t, func() {
		displayHostInfo("cool30", info, nil)
	})

	if !strings.Contains(out, "Host: cool30") {
		t.Fatalf("missing host line, got:\n%s", out)
	}
	if !strings.Contains(out, "CPUs: 96 (AMD EPYC 7402 24-Core Processor)") {
		t.Fatalf("missing CPU line, got:\n%s", out)
	}
	if !strings.Contains(out, "GPUs:") || !strings.Contains(out, "GPU") || !strings.Contains(out, "Memory") {
		t.Fatalf("missing GPU table header, got:\n%s", out)
	}
	if !strings.Contains(out, "0   41°C") || !strings.Contains(out, "1.0GiB/24.0GiB(4%)") {
		t.Fatalf("missing formatted first GPU stats, got:\n%s", out)
	}
	if !strings.Contains(out, "1   45°C") || !strings.Contains(out, "6MiB/24.0GiB(0%)") {
		t.Fatalf("missing formatted second GPU stats, got:\n%s", out)
	}
}

func TestDisplayHostInfoShowsLiveCPUUtilization(t *testing.T) {
	info := &db.CachedHostInfo{
		CPUCount: 16,
		MemTotal: "64Gi",
	}
	live := &hostinfo.Host{
		CPUs:    16,
		LoadAvg: "8.0, 4.0, 2.0",
	}

	out := captureStdout(t, func() {
		displayHostInfo("cool30", info, live)
	})
	if !strings.Contains(out, "CPU Utilization: 50%") {
		t.Fatalf("missing CPU utilization line, got:\n%s", out)
	}
	if !strings.Contains(out, "load1 8.0 on 16 cores") {
		t.Fatalf("missing CPU load details, got:\n%s", out)
	}
}
