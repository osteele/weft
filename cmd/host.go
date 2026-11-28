package cmd

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/edgeview"
	"github.com/osteele/weft/internal/hostinfo"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/orchestration"
	"github.com/osteele/weft/internal/ssh"
	"github.com/osteele/weft/internal/ui/terminal"
	"github.com/osteele/weft/internal/util"
	"github.com/spf13/cobra"
)

const (
	hostInfoLiveProbeTimeout = 2 * time.Second
	hostDataScanTimeout      = 10 * time.Minute
)

var hostCmd = &cobra.Command{
	Use:     "host",
	Aliases: []string{"hosts"},
	Short:   "Show information about remote hosts",
	Long:    `Show information about remote hosts including system info, active jobs, and load.`,
}

var hostInfoCmd = &cobra.Command{
	Use:   "info <host>",
	Short: "Show system information for a host",
	Long: `Show system information including CPU, memory, and GPU details.

Example:
  weft host info cool30`,
	Args: usageArgs(cobra.ExactArgs(1)),
	RunE: runHostInfo,
}

var hostJobsCmd = &cobra.Command{
	Use:   "jobs <host>",
	Short: "List active jobs on a host",
	Long: `List all active (running and queued) jobs on the specified host.

Example:
  weft host jobs cool30`,
	Args: usageArgs(cobra.ExactArgs(1)),
	RunE: runHostJobs,
}

var hostDataCmd = &cobra.Command{
	Use:   "data [host]",
	Short: "Show data assets on hosts",
	Long: `Show HuggingFace models, datasets, and other data assets known to exist on hosts.

Without a host argument, shows a cross-host map of all known assets.
With a host argument, shows assets on that specific host.

Use --scan with a host to scan the remote host's HF cache and update the local database.

Examples:
  weft host data                  # Show cross-host asset map
  weft host data cool100          # Show cached data inventory for cool100
  weft host data cool100 --scan   # Scan remote HF cache and update`,
	Args: usageArgs(cobra.MaximumNArgs(1)),
	RunE: runHostData,
}

var hostDataScan bool

var hostListCmd = &cobra.Command{
	Use:   "list",
	Short: "List all known hosts and their capabilities",
	Long: `List on-prem inventory hosts and currently-running cloud rental instances,
with OS, architecture, and GPU specs.

Examples:
  weft host list
  weft host list --rentals=only
  weft host list --rentals=off`,
	Args: cobra.NoArgs,
	RunE: runHostList,
}

// hostListRentalsFlag controls whether cloud rentals appear in `host list`.
// Accepted values: "on" (default), "off", "only".
var hostListRentalsFlag = "on"

// hostListTUIFlag, when set, opens an interactive hosts panel instead of
// printing the text table. Routes through the same watch-router used by
// `weft uj` so the same key bindings (J jobs, i instances, q quit) work.
var hostListTUIFlag bool

// hostListJSONFlag selects the machine-readable surface described by
// HostListMachineSurface in specs/inventory-placement.allium.
var hostListJSONFlag bool

var hostLoadCmd = &cobra.Command{
	Use:   "load <host>",
	Short: "Show current load and resource usage",
	Long: `Show current CPU, memory, and GPU usage for a host.

Example:
  weft host load cool30`,
	Args: usageArgs(cobra.ExactArgs(1)),
	RunE: runHostLoad,
}

var hostDiscoverCmd = &cobra.Command{
	Use:   "discover <hostname>",
	Short: "Probe a host via SSH and generate a host inventory file",
	Long: `SSH into the specified host, probe its hardware (CPU, memory, GPUs),
and write a YAML inventory file to ~/.config/weft/hosts/<hostname>.yaml.

Example:
  weft host discover cool30`,
	Args: usageArgs(cobra.ExactArgs(1)),
	RunE: runHostDiscover,
}

func init() {
	rootCmd.AddCommand(hostCmd)
	hostCmd.AddCommand(hostDataCmd)
	hostCmd.AddCommand(hostInfoCmd)
	hostCmd.AddCommand(hostJobsCmd)
	hostCmd.AddCommand(hostListCmd)
	hostListCmd.Flags().BoolVar(&hostListJSONFlag, "json", false, "Print hosts as JSON for machine consumers")
	hostCmd.AddCommand(hostLoadCmd)
	hostCmd.AddCommand(hostDiscoverCmd)
	hostCmd.AddCommand(hostCapabilityCmd)
	hostCmd.AddCommand(hostDoctorCmd)
	hostCmd.AddCommand(hostSetupCmd)

	hostDataCmd.Flags().BoolVar(&hostDataScan, "scan", false, "Scan remote HF cache and update local database")
	hostListCmd.Flags().StringVar(&hostListRentalsFlag, "rentals", "on",
		"Whether to include cloud rentals in the list: on (default), off, only")
	hostListCmd.Flags().BoolVar(&hostListTUIFlag, "tui", false,
		"Open an interactive hosts panel with live CPU/MEM/GPU bars")
}

func runHostInfo(cmd *cobra.Command, args []string) error {
	host := args[0]

	// Cloud instances are managed via `weft instance status`; accept both
	// `rental:NN` (legacy) and the canonical `wiNNN` form here and delegate.
	if instanceID, ok := strings.CutPrefix(host, "rental:"); ok {
		return runInstanceStatus(cmd, []string{instanceID})
	}
	if isInstanceIDArg(host) {
		return runInstanceStatus(cmd, []string{host})
	}

	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	// Try to get cached host info first
	cachedInfo, err := db.LoadCachedHostInfo(database, host)
	if err != nil && err != sql.ErrNoRows {
		return fmt.Errorf("load cached info: %w", err)
	}

	// Best-effort live probe for dynamic utilization data.
	// Fail fast and quietly when the host is unavailable.
	var liveHost *hostinfo.Host
	if _, probedHost, probeErr := ops.TryFetchAndCacheHostInfo(database, host, hostInfoLiveProbeTimeout); probeErr == nil && probedHost != nil {
		liveHost = probedHost
		if cachedInfo == nil {
			cachedInfo = hostinfo.CachedInfoFromHost(probedHost)
		}
	}

	// Display cached info if available
	if cachedInfo != nil {
		displayHostInfo(host, cachedInfo, liveHost)
		cacheAge := time.Now().Unix() - cachedInfo.LastUpdated
		fmt.Printf("\n(cached %s ago)\n", db.FormatDuration(cacheAge))
	} else {
		fmt.Printf("No cached information for %s\n", host)
		fmt.Printf("Run 'weft host discover %s' to probe and cache host information\n", host)
	}

	return nil
}

func displayHostInfo(host string, info *db.CachedHostInfo, liveHost *hostinfo.Host) {
	cachedHost := hostinfo.HostFromCachedInfo(info)
	if cachedHost == nil {
		cachedHost = &hostinfo.Host{}
	}

	fmt.Printf("Host: %s\n", host)
	if cachedHost.Arch != "" {
		fmt.Printf("Architecture: %s\n", cachedHost.Arch)
	}
	if cachedHost.Model != "" {
		fmt.Printf("Model: %s\n", cachedHost.Model)
	}
	if cachedHost.OS != "" {
		fmt.Printf("OS: %s\n", cachedHost.OS)
	}
	if cachedHost.CPUs > 0 {
		fmt.Printf("CPUs: %d", cachedHost.CPUs)
		if cachedHost.CPUModel != "" {
			fmt.Printf(" (%s", cachedHost.CPUModel)
			if cachedHost.CPUFreq != "" {
				fmt.Printf(" @ %s", cachedHost.CPUFreq)
			}
			fmt.Printf(")")
		}
		fmt.Println()
	}
	if cachedHost.MemTotal != "" {
		fmt.Printf("Memory: %s\n", cachedHost.MemTotal)
	}
	if liveHost != nil {
		if pct := liveHost.CPUUtilizationPct(); pct >= 0 {
			load := strings.TrimSpace(liveHost.LoadAvgShort())
			if load != "" && load != "-" && liveHost.CPUs > 0 {
				fmt.Printf("CPU Utilization: %d%% (load1 %s on %d cores)\n", pct, load, liveHost.CPUs)
			} else {
				fmt.Printf("CPU Utilization: %d%%\n", pct)
			}
		}
	}

	if len(cachedHost.GPUs) > 0 {
		displayHostGPUStats(cachedHost.GPUs)
		return
	}

	gpusJSON := strings.TrimSpace(info.GPUsJSON)
	if gpusJSON != "" && gpusJSON != "[]" {
		fmt.Printf("\nGPUs: %s\n", gpusJSON)
	}
}

func displayHostGPUStats(gpus []hostinfo.GPUInfo) {
	sorted := append([]hostinfo.GPUInfo(nil), gpus...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Index < sorted[j].Index
	})

	fmt.Printf("\nGPUs:\n")
	const rowFmt = "  %-3s %-6s %-6s %-22s %s\n"
	fmt.Printf(rowFmt, "GPU", "Temp", "Util", "Memory", "Name")
	fmt.Printf(rowFmt, "───", "────", "────", "──────────────────────", "────")
	for _, gpu := range sorted {
		temp := "-"
		if gpu.Temperature > 0 {
			temp = fmt.Sprintf("%d°C", gpu.Temperature)
		}
		util := "-"
		if gpu.Utilization > 0 || gpu.MemUsed != "" || gpu.MemTotal != "" {
			util = fmt.Sprintf("%d%%", gpu.Utilization)
		}
		mem := formatGPUMemoryUsage(gpu.MemUsed, gpu.MemTotal)
		name := strings.TrimSpace(gpu.Name)
		if name == "" {
			name = "(unknown)"
		}
		fmt.Printf(rowFmt, strconv.Itoa(gpu.Index), temp, util, mem, name)
	}
}

func formatGPUMemoryUsage(used, total string) string {
	used = strings.TrimSpace(used)
	total = strings.TrimSpace(total)
	if used == "" && total == "" {
		return "-"
	}
	if used == "" {
		return formatGPUMemory(total)
	}
	if total == "" {
		return formatGPUMemory(used)
	}
	usedFmt := formatGPUMemory(used)
	totalFmt := formatGPUMemory(total)
	usedMiB, usedOK := parseMemMiB(used)
	totalMiB, totalOK := parseMemMiB(total)
	if usedOK && totalOK && totalMiB > 0 {
		pct := (usedMiB * 100) / totalMiB
		return fmt.Sprintf("%s/%s(%d%%)", usedFmt, totalFmt, pct)
	}
	return fmt.Sprintf("%s/%s", usedFmt, totalFmt)
}

func formatGPUMemory(mem string) string {
	mem = strings.TrimSpace(mem)
	mib, ok := parseMemMiB(mem)
	if !ok {
		return mem
	}
	if mib >= 1024 {
		return fmt.Sprintf("%.1fGiB", float64(mib)/1024.0)
	}
	return fmt.Sprintf("%dMiB", mib)
}

func parseMemMiB(mem string) (int, bool) {
	mem = strings.ReplaceAll(strings.TrimSpace(mem), " ", "")
	if mem == "" {
		return 0, false
	}
	i := 0
	for i < len(mem) && (mem[i] == '.' || (mem[i] >= '0' && mem[i] <= '9')) {
		i++
	}
	if i == 0 {
		return 0, false
	}
	n, err := strconv.ParseFloat(mem[:i], 64)
	if err != nil {
		return 0, false
	}
	unit := strings.ToLower(mem[i:])
	switch unit {
	case "", "m", "mb", "mib":
		return int(n + 0.5), true
	case "g", "gb", "gib":
		return int(n*1024.0 + 0.5), true
	default:
		return 0, false
	}
}

func runHostJobs(cmd *cobra.Command, args []string) error {
	host := args[0]

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	// Cloud instance: list jobs associated with the launch instead of jobs
	// keyed by hostname (cloud jobs don't carry a real host string).
	var jobs []*db.Job
	if isInstanceIDArg(host) {
		id, perr := ids.ParseInstanceID(host)
		if perr != nil {
			return fmt.Errorf("parse instance ID %q: %w", host, perr)
		}
		jobs, err = db.GetLaunchJobs(database, id)
	} else {
		jobs, err = db.ListActiveJobs(cmd.Context(), database, host)
	}
	if err != nil {
		return fmt.Errorf("list active jobs on %s: %w", host, err)
	}

	if len(jobs) == 0 {
		fmt.Printf("No active jobs on %s\n", host)
		return nil
	}

	// Display jobs in a table
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintf(w, "ID\tSTATUS\tSTARTED\tCOMMAND / DESCRIPTION\n")

	for _, job := range jobs {
		started := formatHostJobStarted(job.StartTime)

		display := job.Description
		if display == "" {
			display = job.EffectiveCommand()
		}
		if len(display) > 50 {
			display = display[:47] + "..."
		}

		fmt.Fprintf(w, "%s\t%s\t%s\t%s\n",
			ids.FormatJobID(job.ID), job.Status, started, display)
	}

	w.Flush()
	fmt.Printf("\nTotal: %d active job(s) on %s\n", len(jobs), host)

	return nil
}

func formatHostJobStarted(startTime int64) string {
	return util.FormatCLIUnixTimeOr(startTime, "01/02 15:04", util.EmptyCellCLI)
}

func runHostLoad(cmd *cobra.Command, args []string) error {
	target := args[0]

	fmt.Printf("Fetching current load for %s...\n", target)

	run, label, err := loadTargetRunner(target)
	if err != nil {
		return err
	}

	// Get uptime and load average
	stdout, err := run("uptime")
	if err != nil {
		return fmt.Errorf("get uptime: %w", err)
	}

	fmt.Printf("\n%s\n", label)
	fmt.Printf("Uptime: %s\n", strings.TrimSpace(stdout))

	// Get memory info
	if stdout, err := run("free -h | grep Mem"); err == nil {
		parts := strings.Fields(stdout)
		if len(parts) >= 3 {
			fmt.Printf("\nMemory:\n")
			fmt.Printf("  Total: %s\n", parts[1])
			fmt.Printf("  Used: %s\n", parts[2])
			if len(parts) >= 4 {
				fmt.Printf("  Free: %s\n", parts[3])
			}
		}
	}

	// Get GPU info if nvidia-smi is available
	gpuCmd := "nvidia-smi --query-gpu=index,name,utilization.gpu,memory.used,memory.total,temperature.gpu --format=csv,noheader,nounits 2>/dev/null || echo ''"
	if stdout, err := run(gpuCmd); err == nil && strings.TrimSpace(stdout) != "" {
		fmt.Printf("\nGPUs:\n")
		for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
			parts := strings.Split(line, ", ")
			if len(parts) >= 6 {
				fmt.Printf("  GPU %s: %s\n", parts[0], parts[1])
				fmt.Printf("    Utilization: %s%%\n", parts[2])
				fmt.Printf("    Memory: %s MiB / %s MiB\n", parts[3], parts[4])
				fmt.Printf("    Temperature: %s°C\n", parts[5])
			}
		}
	}

	return nil
}

// isInstanceIDArg reports whether s looks like a CLI instance ID token (wiNNN).
// A bare numeric value is ambiguous (could be a hostname) and is treated as a
// host name.
func isInstanceIDArg(s string) bool {
	return len(s) > 2 && strings.EqualFold(s[:2], "wi") && s[2] >= '0' && s[2] <= '9'
}

// runOnTarget runs a shell command against an on-prem host or a cloud
// instance (when target is wiNNN). Callers receive only stdout; stderr is
// folded into the returned error on failure. Use loadTargetRunner when
// dispatching several commands in a row to avoid repeated DB/provider lookups.
func runOnTarget(target string, command string) (string, error) {
	run, _, err := loadTargetRunner(target)
	if err != nil {
		return "", err
	}
	return run(command)
}

// loadTargetRunner returns a function that runs a shell command on the named
// target, which may be an on-prem host (from the inventory) or a cloud
// instance ID (wiNNN). The returned label is the heading to display in CLI
// output (e.g. "Host: cool30" or "Instance: wi3122 (vastai 12345678)").
//
// For cloud instances the function holds a resolved *cloud.Instance, so
// subsequent calls reuse the same SSH coordinates without re-querying the
// provider.
func loadTargetRunner(target string) (func(string) (string, error), string, error) {
	if !isInstanceIDArg(target) {
		run := func(c string) (string, error) {
			stdout, _, err := ssh.Run(target, c)
			return stdout, err
		}
		return run, "Host: " + target, nil
	}

	id, err := ids.ParseInstanceID(target)
	if err != nil {
		return nil, "", fmt.Errorf("parse instance ID %q: %w", target, err)
	}
	database, err := db.OpenForReading()
	if err != nil {
		return nil, "", fmt.Errorf("open database: %w", err)
	}
	defer database.Close()
	ci, err := db.GetLaunch(database, id)
	if err != nil {
		return nil, "", fmt.Errorf("get instance: %w", err)
	}
	if ci == nil {
		return nil, "", fmt.Errorf("instance %s not found", ids.FormatInstanceID(id))
	}
	providerID := ci.EffectiveProviderID()
	if providerID == "" {
		return nil, "", fmt.Errorf("instance %s has no provider ID yet (status=%s)", ids.FormatInstanceID(id), ci.Status)
	}
	client := cloudClientForDBInstance(ci.Provider)
	if client == nil {
		return nil, "", fmt.Errorf("unsupported cloud provider %q for instance %s", ci.Provider, ids.FormatInstanceID(id))
	}
	inst, err := client.ShowInstance(providerID)
	if err != nil {
		return nil, "", fmt.Errorf("show instance: %w", err)
	}
	label := fmt.Sprintf("Instance: %s (%s %s)", ids.FormatInstanceID(id), ci.Provider, providerID)
	run := func(c string) (string, error) {
		return cloud.RunOnInstance(inst, c, 30*time.Second)
	}
	return run, label, nil
}

func runHostData(cmd *cobra.Command, args []string) error {
	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	// Cross-host map when no host specified
	if len(args) == 0 {
		return runHostDataMap(database)
	}

	host := args[0]

	if isInstanceIDArg(host) {
		return fmt.Errorf("weft host data is for inventory hosts; cloud instance data is ephemeral. "+
			"To list HF/corpus assets on a cloud instance, SSH in with 'weft instance ssh %s' and run 'ls ~/.cache/huggingface/hub' or 'huggingface-cli scan-cache'", host)
	}

	if hostDataScan {
		now := time.Now()

		fmt.Printf("Scanning HuggingFace cache on %s...\n", host)
		ctx, cancel := context.WithTimeout(context.Background(), hostDataScanTimeout)
		defer cancel()
		entries, err := dataloc.ScanHFCacheDetailedContext(ctx, host)
		switch {
		case errors.Is(err, dataloc.ErrScanBaseDirUnavailable):
			// The scan could not enumerate the HF cache base dir (missing or
			// unreadable). An empty result here is "unknown", not "absent":
			// skip the prune so existing rows for assets on a possibly
			// unmounted volume survive.
			fmt.Printf("HuggingFace cache directory unavailable on %s; skipping HF prune (existing rows preserved)\n", host)
		case err != nil:
			return fmt.Errorf("scan HF cache: %w", err)
		default:
			for _, entry := range entries {
				entry.LastSeen = now
				if err := dataloc.RecordAsset(database, entry); err != nil {
					return fmt.Errorf("record asset: %w", err)
				}
			}
			fmt.Printf("Found %d HF asset(s)\n", len(entries))
			// The scan positively enumerated the base dir, so any HF row it did
			// not refresh names an asset the scan confirmed absent — prune safely.
			if err := pruneStaleAssets(database, host, now, "HF",
				dataloc.AssetHFModel, dataloc.AssetHFDataset); err != nil {
				return err
			}
		}

		fmt.Printf("Scanning corpus directory on %s...\n", host)
		corpusEntries, err := dataloc.ScanCorpusDir(host)
		switch {
		case errors.Is(err, dataloc.ErrScanBaseDirUnavailable):
			fmt.Printf("Corpus directory unavailable on %s; skipping corpus prune (existing rows preserved)\n", host)
		case err != nil:
			return fmt.Errorf("scan corpus dir: %w", err)
		default:
			for _, entry := range corpusEntries {
				entry.LastSeen = now
				if err := dataloc.RecordAsset(database, entry); err != nil {
					return fmt.Errorf("record asset: %w", err)
				}
			}
			if len(corpusEntries) > 0 {
				fmt.Printf("Found %d corpus asset(s)\n", len(corpusEntries))
			}
			if err := pruneStaleAssets(database, host, now, "corpus", dataloc.AssetCorpus); err != nil {
				return err
			}
		}
	}

	entries, err := dataloc.ListHostAssets(database, host)
	if err != nil {
		return fmt.Errorf("list assets: %w", err)
	}

	if len(entries) == 0 {
		fmt.Printf("No data assets known on %s\n", host)
		if !hostDataScan {
			fmt.Printf("Run with --scan to discover HuggingFace models and datasets\n")
		}
		return nil
	}

	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintf(w, "KIND\tID\tLAST SEEN\n")
	for _, e := range entries {
		age := time.Since(e.LastSeen)
		fmt.Fprintf(w, "%s\t%s\t%s ago\n", e.Asset.Kind, e.Asset.ID, db.FormatDuration(int64(age.Seconds())))
	}
	w.Flush()

	return nil
}

// pruneStaleAssets removes host_data entries on host whose kind is in kinds
// and whose last_seen is older than now, then prints a one-line summary.
// label appears in error messages and the summary ("HF", "corpus", ...).
func pruneStaleAssets(database *sql.DB, host string, now time.Time, label string, kinds ...dataloc.AssetKind) error {
	removed, err := dataloc.RemoveStaleEntriesForKinds(database, host, now, kinds)
	if err != nil {
		return fmt.Errorf("prune stale %s entries: %w", label, err)
	}
	if removed > 0 {
		noun := "entries"
		if removed == 1 {
			noun = "entry"
		}
		fmt.Printf("Removed %d stale %s %s no longer present on %s\n", removed, label, noun, host)
	}
	return nil
}

func runHostDataMap(database *sql.DB) error {
	entries, err := dataloc.ListAllAssets(database)
	if err != nil {
		return fmt.Errorf("list assets: %w", err)
	}

	if len(entries) == 0 {
		fmt.Println("No data assets known on any host")
		fmt.Println("Run 'weft host data <host> --scan' to discover assets, or sync will auto-scan")
		return nil
	}

	// Group by asset
	type assetKey struct {
		Kind dataloc.AssetKind
		ID   string
	}
	type assetInfo struct {
		key   assetKey
		hosts []string
	}

	seen := make(map[assetKey]*assetInfo)
	var order []assetKey
	for _, e := range entries {
		k := assetKey{e.Asset.Kind, e.Asset.ID}
		if info, ok := seen[k]; ok {
			info.hosts = append(info.hosts, e.Host)
		} else {
			seen[k] = &assetInfo{key: k, hosts: []string{e.Host}}
			order = append(order, k)
		}
	}

	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintf(w, "KIND\tID\tHOSTS\n")
	for _, k := range order {
		info := seen[k]
		fmt.Fprintf(w, "%s\t%s\t%s\n", k.Kind, k.ID, strings.Join(info.hosts, ", "))
	}
	w.Flush()

	return nil
}

func runHostList(cmd *cobra.Command, args []string) error {
	mode, err := parseHostListRentalsMode(hostListRentalsFlag)
	if err != nil {
		return err
	}

	if activeEdgeMirror != nil {
		return runHostListEdge(cmd, args, activeEdgeMirror, mode)
	}

	if hostListTUIFlag {
		return runHostListTUI(cmd)
	}

	// The database is optional for the table surface (a hub with an
	// unopened ledger still lists its inventory), but --json makes capability
	// observations part of the contract, so there it is required.
	database, databaseErr := db.Open()
	if databaseErr != nil && hostListJSONFlag {
		return fmt.Errorf("open database for host observations: %w", databaseErr)
	}
	if database != nil {
		defer database.Close()
	}
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	rows, err := loadHostListRows(time.Now(), database, cfg)
	if err != nil {
		return err
	}
	view := hostListView{Hosts: filterHostListRows(rows, mode)}

	if hostListJSONFlag {
		return writeHostListJSON(cmd.OutOrStdout(), view)
	}
	return writeHostListTable(os.Stdout, view.Hosts)
}

// hostListView is the host-list model: the serializable projection the hub
// renders and publishes, and the edge decodes and renders. Source is set only
// on the edge, where every rendered fact carries its provenance.
type hostListView struct {
	Hosts  []hostListRow        `json:"hosts"`
	Source *edgeview.Provenance `json:"source,omitempty"`
}

// filterHostListRows applies the --rentals mode to a fully loaded row set.
// The publisher always carries the full set; the filter is a render-time
// choice, so the edge applies it locally.
func filterHostListRows(rows []hostListRow, mode hostListRentalsMode) []hostListRow {
	out := make([]hostListRow, 0, len(rows))
	for _, row := range rows {
		switch mode {
		case rentalsOnly:
			if row.Type != "rental" {
				continue
			}
		case rentalsOff:
			if row.Type == "rental" {
				continue
			}
		}
		out = append(out, row)
	}
	return out
}

// writeHostListTable renders the host rows as the tabular listing.
func writeHostListTable(w io.Writer, rows []hostListRow) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	now := time.Now()
	fmt.Fprintf(tw, "TYPE\tNAME\tOS/ARCH\tCPU\tMEMORY\tGPUs\tCORDON\tSCHEDULE\tNEXT TRANSITION\tAGENT\n")
	for _, row := range rows {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			row.Type, row.Name, row.OSArch, row.CPU, row.Memory, row.GPUs, row.cordonCell(), row.CordonSchedule, row.NextCordonTransition, row.agentDeploySummary(now))
	}
	return tw.Flush()
}

// cordonCell renders placement cordon state together with the separately
// observed remote drain enforcement, so a DB cordon is never read as proof
// that the host's runner stopped admitting work.
func (row hostListRow) cordonCell() string {
	switch {
	case row.CordonEnforcement == "":
		return row.CordonStatus
	case row.CordonStatus == "":
		return row.CordonEnforcement
	default:
		return row.CordonStatus + " [" + row.CordonEnforcement + "]"
	}
}

// hostAdmissionEnforcement describes what the controller has observed about
// the host runner's admission policy. Only an exact fresh acknowledgment is
// reported as an enforced drain; published, pending, unknown and unsupported
// states say so. An acknowledged open policy needs no annotation.
func hostAdmissionEnforcement(admission *db.InventoryHostAdmission, cordoned bool) string {
	if admission == nil {
		if cordoned {
			return "remote drain unknown: no admission policy recorded"
		}
		return ""
	}
	policy := "drain"
	if !admission.Cordoned {
		policy = "open"
	}
	if admission.Cordoned != cordoned {
		return fmt.Sprintf("remote %s g%d disagrees with placement cordon", policy, admission.Generation)
	}
	detail := ""
	if admission.ObservationDetail != "" {
		detail = ": " + admission.ObservationDetail
	}
	switch admission.Delivery() {
	case db.HostAdmissionDeliveryAcknowledged:
		if !admission.Cordoned {
			return ""
		}
		if admission.Observation == db.HostAdmissionObservationUnknown {
			// An earlier acknowledgment is not current enforcement: the same
			// row reports state unknown in JSON and in db.Classify.
			return fmt.Sprintf("remote drain g%d unknown: acknowledged earlier, latest observation unknown%s", admission.Generation, detail)
		}
		return fmt.Sprintf("remote drain acknowledged g%d", admission.Generation)
	case db.HostAdmissionDeliveryPublished:
		return fmt.Sprintf("remote %s g%d published, awaiting runner acknowledgment", policy, admission.Generation)
	case db.HostAdmissionDeliveryUnknown:
		return fmt.Sprintf("remote %s g%d unknown%s", policy, admission.Generation, detail)
	case db.HostAdmissionDeliveryUnsupported:
		return fmt.Sprintf("remote %s g%d not enforced%s", policy, admission.Generation, detail)
	default:
		return fmt.Sprintf("remote %s g%d pending delivery", policy, admission.Generation)
	}
}

// hostListJSONEnvelope is the machine-readable host surface. Add fields
// additively; bump Version only for a change that breaks a reader which
// refuses unrecognized shapes. See HostListMachineSurface in
// specs/inventory-placement.allium.
type hostListJSONEnvelope struct {
	Kind    string            `json:"kind"`
	Version int               `json:"version"`
	Hosts   []hostListJSONRow `json:"hosts"`
	// Source is set only on an edge, where the view carries its provenance.
	Source *edgeview.Provenance `json:"source,omitempty"`
}

// hostListJSONRow omits the table's OS/CPU/memory/GPU columns, and pairs
// ssh_target with ssh_identity_file because the target alone does not identify
// a working connection. Both constraints and their reasons are recorded in
// HostListMachineSurface in specs/inventory-placement.allium.
type hostListJSONRow struct {
	Type                   string                             `json:"type"`
	Name                   string                             `json:"name"`
	CordonSchedule         string                             `json:"cordon_schedule,omitempty"`
	CordonScheduleOwned    bool                               `json:"cordon_schedule_owned"`
	CordonStatus           string                             `json:"cordon_status"`
	NextCordonTransition   string                             `json:"next_cordon_transition,omitempty"`
	SSHTarget              string                             `json:"ssh_target,omitempty"`
	SSHIdentityFile        string                             `json:"ssh_identity_file,omitempty"`
	Capabilities           []string                           `json:"capabilities,omitempty"`
	CapabilityObservations []hostCapabilityObservationJSONRow `json:"capability_observations,omitempty"`
	// CordonEnforcement is the runner's observed enforcement of the host's
	// admission policy, separate from cordon_status (placement eligibility).
	// It is absent for rentals and for an open host that never had a policy.
	CordonEnforcement *hostCordonEnforcementJSONRow `json:"cordon_enforcement,omitempty"`

	// CordonReason, CordonedAt, CordonSource and CordonUntil describe the
	// cordon the host is under and are null when it is not cordoned.
	// cordon_source is manual, schedule, connectivity or source_sync_wedge.
	// cordon_until is the end of the current window for a schedule-owned
	// cordon and null (open-ended) for every other cordon. Times are RFC 3339
	// UTC. These fields and the blackout fields are additive in version 1.
	CordonReason *string `json:"cordon_reason"`
	CordonedAt   *string `json:"cordoned_at"`
	CordonSource *string `json:"cordon_source"`
	CordonUntil  *string `json:"cordon_until"`
	// BlackoutWindows is the host's blackout schedule as rules, empty when it
	// has none; BlackoutActive is whether now falls inside one of them,
	// whether or not the evaluator has applied the cordon yet.
	BlackoutWindows []hostBlackoutWindowJSONRow `json:"blackout_windows"`
	BlackoutActive  bool                        `json:"blackout_active"`
}

// hostCordonEnforcementJSONRow publishes db.HostAdmissionEnforcement. state is
// one of acknowledged, published, pending, unknown or not_enforced. Timestamps
// are Unix seconds and absent when the event did not happen for the current
// generation; observed_generation is present only when the latest runner read
// (at checked_at) was fresh and well formed. Unknown is never reported as an
// absent field.
type hostCordonEnforcementJSONRow struct {
	State              string `json:"state"`
	Cordoned           bool   `json:"cordoned"`
	Generation         int64  `json:"generation"`
	ObservedGeneration *int64 `json:"observed_generation,omitempty"`
	CheckedAt          *int64 `json:"checked_at,omitempty"`
	PublishedAt        *int64 `json:"published_at,omitempty"`
	AcknowledgedAt     *int64 `json:"acknowledged_at,omitempty"`
	Reason             string `json:"reason,omitempty"`
}

// hostBlackoutWindowJSONRow is one recurring blackout window: weekdays
// (mon..sun) with a local start and end (HH:MM) in timezone. An end at or
// before the start means the window ends the next day.
type hostBlackoutWindowJSONRow struct {
	Days     []string `json:"days"`
	Start    string   `json:"start"`
	End      string   `json:"end"`
	Timezone string   `json:"timezone"`
}

type hostCapabilityObservationJSONRow struct {
	Label      string `json:"label"`
	Observed   bool   `json:"observed"`
	Source     string `json:"source"`
	ObservedAt int64  `json:"observed_at"`
	Detail     string `json:"detail,omitempty"`
}

func writeHostListJSON(w io.Writer, view hostListView) error {
	envelope := hostListJSONEnvelope{
		Kind:    "host_list",
		Version: 1,
		Hosts:   make([]hostListJSONRow, 0, len(view.Hosts)),
		Source:  view.Source,
	}
	for _, row := range view.Hosts {
		jsonRow := hostListJSONRow{
			Type:                 row.Type,
			Name:                 row.Name,
			CordonSchedule:       row.CordonSchedule,
			CordonScheduleOwned:  row.CordonScheduleOwned,
			CordonStatus:         row.CordonStatus,
			NextCordonTransition: row.NextCordonTransition,
			SSHTarget:            row.SSHTarget,
			SSHIdentityFile:      row.SSHIdentityFile,
			Capabilities:         row.Capabilities,
		}
		for _, observation := range row.CapabilityObservations {
			jsonRow.CapabilityObservations = append(jsonRow.CapabilityObservations, hostCapabilityObservationJSONRow{
				Label:      observation.Label,
				Observed:   observation.Observed,
				Source:     observation.Source,
				ObservedAt: observation.ObservedAt.Unix(),
				Detail:     observation.Detail,
			})
		}
		if enforcement := row.AdmissionEnforcement; enforcement != nil {
			jsonRow.CordonEnforcement = &hostCordonEnforcementJSONRow{
				State:              string(enforcement.State),
				Cordoned:           enforcement.Cordoned,
				Generation:         enforcement.Generation,
				ObservedGeneration: enforcement.ObservedGeneration,
				CheckedAt:          enforcement.CheckedAt,
				PublishedAt:        enforcement.PublishedAt,
				AcknowledgedAt:     enforcement.AcknowledgedAt,
				Reason:             enforcement.Reason,
			}
		}
		jsonRow.CordonReason = row.CordonReason
		jsonRow.CordonedAt = unixToRFC3339UTC(row.CordonedAt)
		if row.CordonSource != "" {
			source := row.CordonSource
			jsonRow.CordonSource = &source
		}
		jsonRow.CordonUntil = unixToRFC3339UTC(row.CordonUntil)
		jsonRow.BlackoutWindows = row.BlackoutWindows
		if jsonRow.BlackoutWindows == nil {
			jsonRow.BlackoutWindows = []hostBlackoutWindowJSONRow{}
		}
		jsonRow.BlackoutActive = row.BlackoutActive
		envelope.Hosts = append(envelope.Hosts, jsonRow)
	}
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(envelope)
}

// applyHostConfigFields fills the SSH fields on configured inventory rows,
// leaving rentals and unconfigured hosts empty. Effective capabilities already
// come from inventory.LoadHosts. See HostListMachineSurface in
// specs/inventory-placement.allium.
func applyHostConfigFields(rows []hostListRow, cfg *config.Config) {
	for i := range rows {
		if rows[i].Type != "host" {
			continue
		}
		_, ok := cfg.Hosts[rows[i].Name]
		if !ok {
			continue
		}
		rows[i].SSHTarget = ssh.HostTarget(rows[i].Name)
		rows[i].SSHIdentityFile = ssh.HostIdentityFile(rows[i].Name)
	}
}

// runHostListTUI opens the interactive hosts panel.
func runHostListTUI(cmd *cobra.Command) error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()
	return terminal.RunHostsTUI(cmd.Context(), database, cfg)
}

type hostListRentalsMode int

const (
	rentalsOn hostListRentalsMode = iota
	rentalsOff
	rentalsOnly
)

func parseHostListRentalsMode(s string) (hostListRentalsMode, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "on":
		return rentalsOn, nil
	case "off":
		return rentalsOff, nil
	case "only":
		return rentalsOnly, nil
	default:
		return 0, fmt.Errorf("invalid --rentals value %q: want on, off, or only", s)
	}
}

type hostListRow struct {
	Type                 string // "host" or "rental"
	Name                 string
	OSArch               string
	CPU                  string
	Memory               string
	GPUs                 string
	CordonSchedule       string
	CordonScheduleOwned  bool
	NextCordonTransition string
	CordonStatus         string
	// CordonEnforcement is the observed remote drain state, kept separate
	// from CordonStatus (database placement eligibility).
	CordonEnforcement string
	// AdmissionEnforcement is the typed enforcement state behind the JSON
	// cordon_enforcement field; nil when there is nothing to enforce.
	AdmissionEnforcement *db.HostAdmissionEnforcement

	// The standing cordon, from the execution target and the schedule state.
	// CordonReason is nil when the host is not cordoned; CordonedAt and
	// CordonUntil are Unix seconds, nil when unknown or open-ended.
	CordonReason    *string
	CordonedAt      *int64
	CordonSource    string
	CordonUntil     *int64
	BlackoutWindows []hostBlackoutWindowJSONRow
	BlackoutActive  bool

	// Declared capabilities and advisory observations remain separate. See
	// HostCapabilityObservation and HostListMachineSurface in
	// specs/inventory-placement.allium.
	Capabilities           []string
	CapabilityObservations []db.HostCapabilityObservation
	SSHTarget              string
	SSHIdentityFile        string

	AgentDeployTargetVersion string
	AgentDeployAttempts      int
	AgentDeployLastAttemptAt int64
	AgentDeployError         string
	AgentDeployFailedAt      int64
	AgentDeployNextRetryAt   int64
}

// loadHostListRows is the host-list model step: inventory files, the cached
// and live ledger state, and capability observations, assembled into one
// fully populated row set. database may be nil when the ledger cannot be
// opened — the table surface tolerates that; the caller decides whether its
// render contract requires the ledger.
func loadHostListRows(now time.Time, database *sql.DB, cfg *config.Config) ([]hostListRow, error) {
	hosts, err := inventory.LoadHosts()
	if err != nil {
		return nil, fmt.Errorf("load inventory: %w", err)
	}

	specByName := make(map[string]inventory.HostSpec, len(hosts))
	for _, host := range hosts {
		if host.Name == "" || db.IsLaunchHost(host.Name) {
			continue
		}
		specByName[host.Name] = host
	}

	cachedByName := map[string]*db.CachedHostInfo{}
	recentHosts := map[string]struct{}{}
	observationsByHost := map[string][]db.HostCapabilityObservation{}
	agentStateByHost := map[string]db.HostAgentState{}
	if database != nil {
		observationsByHost, err = db.ListAllHostCapabilityObservations(database)
		if err != nil {
			return nil, fmt.Errorf("load host capability observations: %w", err)
		}
		agentStates, err := db.ListHostAgentStates(database)
		if err != nil {
			return nil, fmt.Errorf("load host agent observations: %w", err)
		}
		for _, state := range agentStates {
			agentStateByHost[state.Host] = state
		}

		for _, name := range listRecentHostNames(database, now.Add(-defaultHostSyncWindow)) {
			if name != "" && !db.IsLaunchHost(name) {
				recentHosts[name] = struct{}{}
			}
		}

		cachedHosts, cacheErr := db.LoadAllCachedHosts(database)
		if cacheErr == nil {
			for _, cached := range cachedHosts {
				if cached == nil || cached.Name == "" || db.IsLaunchHost(cached.Name) {
					continue
				}
				cachedByName[cached.Name] = cached
				if cached.LastUpdated >= now.Add(-defaultHostSyncWindow).Unix() {
					recentHosts[cached.Name] = struct{}{}
				}
			}
		}

		activeJobs, activeErr := db.ListActiveOnPremJobs(database)
		if activeErr == nil {
			for _, job := range activeJobs {
				if job == nil || !job.HasInventoryHost() {
					continue
				}
				recentHosts[job.Host] = struct{}{}
			}
		}
	}

	names := make([]string, 0, len(specByName)+len(recentHosts))
	for name := range specByName {
		names = append(names, name)
	}
	for name := range recentHosts {
		if _, ok := specByName[name]; !ok {
			names = append(names, name)
		}
	}
	util.NaturalSortStrings(names)

	rows := make([]hostListRow, 0, len(names))
	for _, name := range names {
		if spec, ok := specByName[name]; ok {
			rows = append(rows, hostListRowFromSpec(spec))
			continue
		}
		if cached := cachedByName[name]; cached != nil {
			host := hostinfo.HostFromCachedInfo(cached)
			if host != nil {
				host.Name = name
				rows = append(rows, hostListRowFromSpec(inventory.HostSpecFromHostInfo(name, host, "")))
				continue
			}
		}
		rows = append(rows, hostListUnknownRow(name))
	}

	if database != nil {
		launches, lerr := db.ListRunningLaunches(database)
		if lerr == nil {
			rentalRows := make([]hostListRow, 0, len(launches))
			for _, launch := range launches {
				if launch == nil || launch.ID <= 0 {
					continue
				}
				rentalRows = append(rentalRows, hostListRowFromLaunch(launch))
			}
			sort.SliceStable(rentalRows, func(i, j int) bool {
				return util.NaturalLess(rentalRows[i].Name, rentalRows[j].Name)
			})
			rows = append(rows, rentalRows...)
		}
	}

	applyHostConfigFields(rows, cfg)
	var admissions map[string]*db.InventoryHostAdmission
	if database != nil {
		admissions, err = db.ListInventoryHostAdmissions(context.Background(), database)
		if err != nil {
			return nil, fmt.Errorf("load host admission policies: %w", err)
		}
	}
	cordonTargets := map[string]*db.ExecutionTarget{}
	if database != nil {
		targets, err := db.ListExecutionTargetsCached(database)
		if err != nil {
			return nil, fmt.Errorf("load execution targets: %w", err)
		}
		for _, target := range targets {
			if target != nil && target.Kind == db.ExecutionTargetInventoryHost {
				cordonTargets[target.Host] = target
			}
		}
	}
	for i := range rows {
		if rows[i].Type == "host" {
			rows[i].CapabilityObservations = observationsByHost[rows[i].Name]
			if state, ok := agentStateByHost[rows[i].Name]; ok {
				rows[i].applyAgentState(state)
			}
			if spec, ok := specByName[rows[i].Name]; ok && spec.CordonSchedule != nil {
				rows[i].CordonSchedule = formatCordonSchedule(spec.CordonSchedule)
				rows[i].NextCordonTransition = nextCordonTransition(spec.CordonSchedule, now)
				rows[i].BlackoutWindows = blackoutWindows(spec.CordonSchedule)
				_, _, rows[i].BlackoutActive = orchestration.ActiveCordonWindow(spec.CordonSchedule, now)
			}
			if database != nil {
				cordoned, reason, err := db.IsInventoryExecutionTargetCordoned(context.Background(), database, rows[i].Name)
				if err != nil {
					return nil, fmt.Errorf("load cordon state for %s: %w", rows[i].Name, err)
				}
				if cordoned {
					rows[i].CordonStatus = "cordoned"
				} else {
					rows[i].CordonStatus = "uncordoned"
				}
				rows[i].CordonEnforcement = hostAdmissionEnforcement(admissions[rows[i].Name], cordoned)
				rows[i].AdmissionEnforcement = db.ClassifyHostAdmissionEnforcement(admissions[rows[i].Name], cordoned)
				state, err := db.GetInventoryCordonScheduleState(context.Background(), database, rows[i].Name)
				if err != nil {
					return nil, fmt.Errorf("load cordon schedule state for %s: %w", rows[i].Name, err)
				}
				if state != nil && state.Restore && cordoned && reason == state.Reason {
					rows[i].CordonScheduleOwned = true
					rows[i].CordonStatus = "cordoned (scheduled)"
					rows[i].NextCordonTransition = time.Unix(state.End, 0).Format(time.RFC3339)
				}
				if cordoned {
					standing := reason
					rows[i].CordonReason = &standing
					if target := cordonTargets[rows[i].Name]; target != nil && target.CordonedAt != nil {
						at := *target.CordonedAt
						rows[i].CordonedAt = &at
					}
					if rows[i].CordonScheduleOwned {
						rows[i].CordonSource = ops.CordonSourceSchedule
						until := state.End
						rows[i].CordonUntil = &until
					} else {
						rows[i].CordonSource = ops.CordonSourceForReason(reason)
					}
				}
			}
		}
	}
	return rows, nil
}

func formatCordonSchedule(schedule *inventory.CordonSchedule) string {
	if schedule == nil {
		return ""
	}
	zone := schedule.Timezone
	if zone == "" {
		zone = time.Local.String()
	}
	parts := make([]string, 0, len(schedule.Windows))
	for _, w := range schedule.Windows {
		parts = append(parts, fmt.Sprintf("%s %s-%s %s", strings.Join(w.Days, ","), w.Start, w.End, zone))
	}
	return strings.Join(parts, "; ")
}

// blackoutWindows publishes a host's schedule as structured rules.
func blackoutWindows(schedule *inventory.CordonSchedule) []hostBlackoutWindowJSONRow {
	if schedule == nil {
		return nil
	}
	zone := schedule.Timezone
	if zone == "" {
		zone = time.Local.String()
	}
	windows := make([]hostBlackoutWindowJSONRow, 0, len(schedule.Windows))
	for _, w := range schedule.Windows {
		windows = append(windows, hostBlackoutWindowJSONRow{
			Days:     append([]string(nil), w.Days...),
			Start:    w.Start,
			End:      w.End,
			Timezone: zone,
		})
	}
	return windows
}

// unixToRFC3339UTC renders a Unix-seconds pointer as an RFC 3339 UTC string,
// nil when absent.
func unixToRFC3339UTC(seconds *int64) *string {
	if seconds == nil {
		return nil
	}
	text := time.Unix(*seconds, 0).UTC().Format(time.RFC3339)
	return &text
}

func nextCordonTransition(schedule *inventory.CordonSchedule, now time.Time) string {
	next, ok := orchestration.NextCordonTransition(schedule, now)
	if !ok {
		return ""
	}
	return next.Format(time.RFC3339)
}

func (row *hostListRow) applyAgentState(state db.HostAgentState) {
	row.AgentDeployTargetVersion = state.DeployTargetVersion
	row.AgentDeployAttempts = state.DeployAttempts
	row.AgentDeployLastAttemptAt = state.DeployLastAttemptAt
	row.AgentDeployError = state.DeployLastError
	row.AgentDeployFailedAt = state.DeployFailedAt
	row.AgentDeployNextRetryAt = state.DeployNextRetryAt
}

func (row hostListRow) agentDeploySummary(now time.Time) string {
	if row.AgentDeployError == "" {
		return "-"
	}
	if row.AgentDeployNextRetryAt == 0 || row.AgentDeployNextRetryAt <= now.Unix() {
		return "deploy failed; retry due"
	}
	return "deploy failed; retry in " + formatAgentObservationAge(time.Unix(row.AgentDeployNextRetryAt, 0).Sub(now))
}

func hostListRowFromLaunch(launch *db.Launch) hostListRow {
	provider := strings.TrimSpace(launch.Provider)
	if provider == "" {
		provider = "rental"
	}
	gpus := strings.TrimSpace(launch.DisplayGPUSpec())
	if gpus == "" {
		gpus = "unknown"
	}
	return hostListRow{
		Type:   "rental",
		Name:   ids.FormatInstanceID(launch.ID),
		OSArch: provider,
		CPU:    "—",
		Memory: "—",
		GPUs:   gpus,
	}
}

func listRecentHostNames(database *sql.DB, since time.Time) []string {
	names, err := db.ListHostsSyncedSince(database, since)
	if err != nil {
		return nil
	}
	return names
}

func hostListRowFromSpec(spec inventory.HostSpec) hostListRow {
	osArch := "unknown/unknown"
	if spec.OS != "" || spec.Arch != "" {
		osPart := spec.OS
		if osPart == "" {
			osPart = "unknown"
		}
		archPart := spec.Arch
		if archPart == "" {
			archPart = "unknown"
		}
		osArch = osPart + "/" + archPart
	}

	cpu := "unknown"
	if spec.CPUCores > 0 {
		cpu = fmt.Sprintf("%d cores", spec.CPUCores)
	}

	memory := spec.Memory
	if strings.TrimSpace(memory) == "" {
		memory = "unknown"
	}

	gpus := formatGPUSummary(spec.GPUs)
	if strings.TrimSpace(gpus) == "" {
		gpus = "unknown"
	}

	return hostListRow{
		Type:         "host",
		Name:         spec.Name,
		OSArch:       osArch,
		CPU:          cpu,
		Memory:       memory,
		GPUs:         gpus,
		Capabilities: append([]string(nil), spec.Capabilities...),
	}
}

func hostListUnknownRow(name string) hostListRow {
	return hostListRow{
		Type:   "host",
		Name:   name,
		OSArch: "unknown/unknown",
		CPU:    "unknown",
		Memory: "unknown",
		GPUs:   "unknown",
	}
}

func runHostDiscover(cmd *cobra.Command, args []string) error {
	host := args[0]

	if isInstanceIDArg(host) {
		return fmt.Errorf("weft host discover writes inventory YAMLs for on-prem hosts; cloud instances are ephemeral and not persisted to the inventory")
	}

	fmt.Fprintf(os.Stderr, "Probing %s via SSH...\n", host)
	_, yamlPath, err := discoverHost(host)
	if err != nil {
		return err
	}

	fmt.Fprintf(os.Stderr, "Wrote %s\n", yamlPath)
	return nil
}

func formatGPUSummary(gpus []inventory.GPUSpec) string {
	if len(gpus) == 0 {
		return "none"
	}
	var parts []string
	for _, g := range gpus {
		parts = append(parts, fmt.Sprintf("%dx %s (%s)", len(g.Indices), g.Name, g.Memory))
	}
	return strings.Join(parts, ", ")
}
