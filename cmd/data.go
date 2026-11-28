package cmd

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/runner"
	"github.com/osteele/weft/internal/ssh"
	srcsync "github.com/osteele/weft/internal/sync"
	"github.com/osteele/weft/internal/workdir"
	"github.com/spf13/cobra"
)

var (
	dataJSON         bool
	dataFetchHost    string
	dataFetchRev     string
	dataRequestsHost string

	dataAddHost string
	dataAddName string

	dataPublishName       string
	dataPublishTargetPath string
	dataPublishHost       string

	dataEvictHost     string
	dataEvictLastUsed string
	dataEvictDryRun   bool
	dataEvictYes      bool
)

var dataCmd = &cobra.Command{
	Use:   "data",
	Short: "Query and manage shared data assets on hosts",
	Long: `Query which hosts have HuggingFace models and datasets cached, and
request a download onto a specific on-prem host.

Examples:
  weft data where hf:EleutherAI/pythia-160m
  weft data fetch hf:EleutherAI/pythia-160m --host cool100
  weft data fetch hf-dataset:HuggingFaceFW/fineweb --host cool30 --revision main
  weft data requests --host cool100`,
}

var dataWhereCmd = &cobra.Command{
	Use:   "where <asset-ref>",
	Short: "Show which hosts have a given asset",
	Args:  usageArgs(cobra.ExactArgs(1)),
	RunE:  runDataWhere,
}

var dataFetchCmd = &cobra.Command{
	Use:   "fetch <asset-ref>",
	Short: "Request and execute a download onto a host",
	Long: `Download a HuggingFace model or dataset onto a specific host, record the
request, and refresh the local asset inventory on success.`,
	Args: usageArgs(cobra.ExactArgs(1)),
	RunE: runDataFetch,
}

var dataRequestsCmd = &cobra.Command{
	Use:   "requests",
	Short: "List recorded data download requests",
	Args:  cobra.NoArgs,
	RunE:  runDataRequests,
}

var dataRequestsReconcileCmd = &cobra.Command{
	Use:   "reconcile <id>",
	Short: "Observe a request's recorded remote run and settle it from evidence",
	Long: `Observe the exact remote run recorded for a data download request and
settle the request from what its own host actually reports.

Reconciliation observes only the host and run directory recorded when the
request started running — never a timestamp, pid, or directory-shape guess.
A positively recorded nonzero run status fails the request; a zero status
completes it only when the downloader's own readiness probe verifies the
asset on disk. A live process reports running. Missing status files,
unreachable hosts, malformed evidence, and requests created before run
custody was recorded all stay unknown with custody preserved: reconciliation
never spawns, restarts, or kills work, never overwrites a settled request,
and repeats safely.

Examples:
  weft data requests reconcile 31
  weft data requests reconcile 31 --json`,
	Args: usageArgs(cobra.ExactArgs(1)),
	RunE: runDataRequestsReconcile,
}

var dataAddCmd = &cobra.Command{
	Use:   "add <path>",
	Short: "Register a checkpoint or dataset in the asset inventory",
	Long: `Register a local directory as a checkpoint asset so that it is visible to
placement scoring (--input checkpoint:<name>) and data locality queries
(weft data where checkpoint:<name>).

The asset name defaults to <repo-name>/<relative-path> when the path is inside
a repository, or the directory basename otherwise. Use --name to override.

The host defaults to the local machine's hostname. Use --host to register data
on a remote host.

Examples:
  weft data add ~/code/research/LM2/runs/gpt2-ft-v1
  weft data add ~/code/research/LM2/runs/gpt2-ft-v1 --host cool100
  weft data add ~/research/data/grads --host studio --name gpt2-grads-wikitext`,
	Args: usageArgs(cobra.ExactArgs(1)),
	RunE: runDataAdd,
}

var dataPublishCmd = &cobra.Command{
	Use:   "publish [--host <host>] <path>",
	Short: "Publish a file as a named asset usable from any host",
	Long: `Upload a local or remote file to R2 under a stable name and register it in the
named_assets table. Jobs can then declare ` + "`--input asset:<name>`" + ` to consume
the file from any host (cloud rental or on-prem with R2 access), without
pinning placement to a particular host the way ` + "`checkpoint:`" + ` does.

The asset is content-addressed (assets/<sha256>) so republishing identical
bytes is a no-op upload. Republishing under the same name with different
bytes overwrites the name → hash mapping; the previous blob is left in R2.

At consumer-job launch time the file is staged into the working dir at the
relative path the local file lived at (or the path given by --target-path),
so the consumer script reads it the same way it would in the producer's
workspace.

Examples:
  weft data publish output/exp207_eval_texts.pkl --name exp207-eval-llama8b
  weft data publish ~/data/grads.bin --name lm2-grads-v3 --target-path data/grads.bin
  weft data publish --host cool30 /data/traces/toolagent.jsonl --name toolagent-trace --target-path data/toolagent.jsonl
  weft data publish cool30:/data/traces/toolagent.jsonl --name toolagent-trace --target-path data/toolagent.jsonl
`,
	Args: usageArgs(cobra.ExactArgs(1)),
	RunE: runDataPublish,
}

var dataEvictCmd = &cobra.Command{
	Use:   "evict",
	Short: "Evict HuggingFace cache items not accessed recently",
	Long: `Evict HuggingFace cache directories from remote hosts based on last filesystem
access time, and remove them from the local asset inventory.

Respects HF_HUB_CACHE and HF_HOME on the remote host.

Examples:
  weft data evict --last-used 90d --dry-run
  weft data evict --host cool100 --last-used 30d
  weft data evict --last-used 60d --yes`,
	Args: cobra.NoArgs,
	RunE: runDataEvict,
}

var (
	dataPublishOpenDB        = db.Open
	dataPublishBuildR2Client = func(cfg *config.Config) (dataPublishR2Client, error) {
		client, err := buildR2Client(cfg)
		if err != nil || client == nil {
			// Return an untyped nil: a nil *r2.Client wrapped in the
			// interface is non-nil, so the caller's "R2 is not configured"
			// guard would pass and the upload would dereference it (wb172).
			return nil, err
		}
		return client, nil
	}
	dataPublishCopyFrom       = ssh.CopyFromWithRetry
	dataPublishDigestFromHost = dataloc.DigestPathOnHost
	dataPublishPutFromHost    = dataloc.R2PutFromHost
)

func init() {
	rootCmd.AddCommand(dataCmd)
	dataCmd.PersistentFlags().BoolVar(&dataJSON, "json", false, "Print machine-readable JSON output")
	dataCmd.AddCommand(dataWhereCmd)
	dataCmd.AddCommand(dataFetchCmd)
	dataCmd.AddCommand(dataRequestsCmd)
	dataRequestsCmd.AddCommand(dataRequestsReconcileCmd)
	dataCmd.AddCommand(dataAddCmd)
	dataCmd.AddCommand(dataPublishCmd)
	dataCmd.AddCommand(dataEvictCmd)

	dataAddCmd.Flags().StringVar(&dataAddHost, "host", "", "Host where the data lives (default: local hostname)")
	dataAddCmd.Flags().StringVar(&dataAddName, "name", "", "Asset name (default: derived from repo-relative path)")

	dataPublishCmd.Flags().StringVar(&dataPublishName, "name", "", "Stable name to publish under (required)")
	dataPublishCmd.Flags().StringVar(&dataPublishTargetPath, "target-path", "", "Workspace-relative path to stage into at consumer launch time (default: derived from local path)")
	dataPublishCmd.Flags().StringVar(&dataPublishHost, "host", "", "Remote host where the source file lives")
	_ = dataPublishCmd.MarkFlagRequired("name")

	dataFetchCmd.Flags().StringVar(&dataFetchHost, "host", "", "On-prem host that should cache the asset")
	dataFetchCmd.Flags().StringVar(&dataFetchRev, "revision", "main", "HF revision to download")
	dataFetchCmd.MarkFlagRequired("host")

	dataRequestsCmd.Flags().StringVar(&dataRequestsHost, "host", "", "Filter recorded requests by host")

	dataEvictCmd.Flags().StringVar(&dataEvictHost, "host", "", "Restrict to a specific host (default: all inventory hosts)")
	dataEvictCmd.Flags().StringVar(&dataEvictLastUsed, "last-used", "", "Evict items not seen in the inventory for longer than this duration (e.g. 90d, 720h)")
	dataEvictCmd.Flags().BoolVar(&dataEvictDryRun, "dry-run", false, "Preview what would be evicted without making changes")
	dataEvictCmd.Flags().BoolVar(&dataEvictYes, "yes", false, "Skip confirmation prompt")
	_ = dataEvictCmd.MarkFlagRequired("last-used")
}

func runDataWhere(_ *cobra.Command, args []string) error {
	asset, err := parseDataAssetArg(args[0])
	if err != nil {
		return err
	}

	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	entries, err := dataloc.FindAssetHosts(context.Background(), database, asset)
	if err != nil {
		return fmt.Errorf("find asset hosts: %w", err)
	}

	if dataJSON {
		return json.NewEncoder(os.Stdout).Encode(entries)
	}

	if len(entries) == 0 {
		fmt.Printf("No hosts are known to have %s\n", asset)
		fmt.Println("Run `weft host data <host> --scan` or `weft data fetch` to populate the inventory.")
		return nil
	}

	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintf(w, "HOST\tSIZE\tLAST SEEN\tPATH\n")
	for _, entry := range entries {
		path := entry.Path
		if path == "" {
			path = "-"
		}
		fmt.Fprintf(w, "%s\t%s\t%s ago\t%s\n",
			entry.Host,
			formatBytes(entry.SizeBytes),
			db.FormatDuration(int64(time.Since(entry.LastSeen).Seconds())),
			path,
		)
	}
	return w.Flush()
}

func runDataFetch(cmd *cobra.Command, args []string) error {
	asset, err := parseDataAssetArg(args[0])
	if err != nil {
		return err
	}
	revision := dataFetchRev
	if asset.Kind == dataloc.AssetHFFile {
		if cmd.Flags().Changed("revision") {
			return usageErrorf("--revision cannot be combined with a pinned hf-file ref; the ref already names a full commit")
		}
		ref, err := dataloc.ParseHFFileRef(asset.ID)
		if err != nil {
			return usageErrorf("invalid hf-file ref: %v", err)
		}
		revision = ref.Revision
	}
	if !isValidDataFetchHost(dataFetchHost) {
		return fmt.Errorf("host %q not found in inventory", dataFetchHost)
	}

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	request, err := dataloc.CreateDataRequest(database, dataloc.CreateRequestParams{
		Host:     dataFetchHost,
		Asset:    asset,
		Revision: revision,
	})
	if err != nil {
		return fmt.Errorf("create data request: %w", err)
	}

	// Allocate and persist the exact remote run identity BEFORE spawning, so
	// an observer that dies mid-download leaves a durable request↔run
	// binding a later `weft data requests reconcile` can settle from.
	execution, err := dataloc.NewRemoteExecution(dataFetchHost)
	if err != nil {
		dataFetchSettleNotStarted(database, request.ID, err)
		return fmt.Errorf("allocate remote run id: %w", err)
	}
	runID := execution.RunID
	if err := dataloc.MarkDataRequestRunning(database, request.ID, execution); err != nil {
		dataFetchSettleNotStarted(database, request.ID, err)
		return fmt.Errorf("mark request running: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()

	entry, err := dataloc.DownloadAssetToHost(ctx, dataFetchHost, asset, revision, runID)
	if err != nil {
		// Two error classes must never settle the request from a guess:
		//   - observer loss — the context cancel path only sends a best-effort
		//     SIGTERM whose effect was never confirmed; and
		//   - missing start, terminal-status, or verified-delivery evidence.
		// Both preserve the recorded run for later reconciliation.
		if dataFetchObserverLost(err, ctx) {
			fmt.Fprintf(os.Stderr, "data request %d: observer stopped before terminal evidence (%v); run %s on %s keeps custody — settle it with: weft data requests reconcile %d\n",
				request.ID, err, runID, dataFetchHost, request.ID)
			return err
		}
		if dataloc.IsRemoteRunUnconfirmed(err) {
			fmt.Fprintf(os.Stderr, "data request %d: download outcome unconfirmed (%v); run %s on %s keeps custody — settle it with: weft data requests reconcile %d\n",
				request.ID, err, runID, dataFetchHost, request.ID)
			return err
		}
		if ferr := dataFetchSettleFailed(database, request.ID, err); ferr != nil {
			slog.Warn("failed to mark data request as failed", "request_id", request.ID, "error", ferr)
		}
		return err
	}

	entry.LastSeen = time.Now().UTC().Truncate(time.Second)
	if err := dataloc.RecordAsset(database, entry); err != nil {
		if ferr := dataFetchSettleFailed(database, request.ID, err); ferr != nil {
			slog.Warn("failed to mark data request as failed", "request_id", request.ID, "error", ferr)
		}
		return fmt.Errorf("record downloaded asset: %w", err)
	}
	settled, err := dataloc.SettleDataRequestCompleted(database, request.ID, entry)
	if err != nil {
		return fmt.Errorf("mark request completed: %w", err)
	}
	if !settled {
		slog.Debug("data request settled by another observer before the fetch completed", "request_id", request.ID)
	}

	requestID := request.ID
	request, err = dataloc.GetDataRequest(database, requestID)
	if err != nil {
		return fmt.Errorf("reload request: %w", err)
	}
	if request == nil {
		return fmt.Errorf("data request %d disappeared after completion", requestID)
	}

	if dataJSON {
		return json.NewEncoder(os.Stdout).Encode(request)
	}

	// Print the reloaded request's actual settled status: if another observer
	// settled it concurrently, this observer reports what the ledger holds.
	fmt.Printf("Request %d %s\n", request.ID, request.Status)
	fmt.Printf("Host: %s\n", request.Host)
	fmt.Printf("Asset: %s\n", request.Asset)
	fmt.Printf("Revision: %s\n", request.Revision)
	if request.RemotePath != "" {
		fmt.Printf("Path: %s\n", request.RemotePath)
	}
	fmt.Printf("Size: %s\n", formatBytes(request.SizeBytes))
	return nil
}

// dataFetchObserverLost reports whether err came from the observing CLI
// losing its own context rather than from the remote run. A cancelled or
// expired context ends the poll loop and triggers only a best-effort SIGTERM
// whose effect was never confirmed — the remote run may still be alive and
// writing its status file. That must keep the request running with its
// recorded custody, never settle it.
func dataFetchObserverLost(err error, ctx context.Context) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		ctx.Err() != nil
}

// dataFetchSettleNotStarted applies the pending-only failure settlement for
// errors before remote execution custody was bound. If the binding transition
// did succeed despite an observer error, the request remains running.
func dataFetchSettleNotStarted(database *sql.DB, requestID int64, runErr error) {
	if runErr == nil {
		return
	}
	if _, err := dataloc.SettlePendingDataRequestFailed(database, requestID, runErr.Error()); err != nil {
		slog.Warn("failed to settle data request before remote run", "request_id", requestID, "error", err)
	}
}

// dataFetchSettleFailed applies the guarded failure settlement; a request a
// concurrent observer already settled is left untouched.
func dataFetchSettleFailed(database *sql.DB, requestID int64, runErr error) error {
	if runErr == nil {
		return nil
	}
	_, err := dataloc.SettleDataRequestFailed(database, requestID, runErr.Error())
	return err
}

func runDataRequests(_ *cobra.Command, _ []string) error {
	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	requests, err := dataloc.ListDataRequests(database, dataRequestsHost)
	if err != nil {
		return fmt.Errorf("list data requests: %w", err)
	}

	if dataJSON {
		return json.NewEncoder(os.Stdout).Encode(requests)
	}

	if len(requests) == 0 {
		if dataRequestsHost == "" {
			fmt.Println("No recorded data requests")
		} else {
			fmt.Printf("No recorded data requests for %s\n", dataRequestsHost)
		}
		return nil
	}

	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintf(w, "ID\tHOST\tASSET\tREVISION\tSTATUS\tREQUESTED\tSIZE\n")
	for _, request := range requests {
		fmt.Fprintf(w, "%d\t%s\t%s\t%s\t%s\t%s ago\t%s\n",
			request.ID,
			request.Host,
			request.Asset,
			request.Revision,
			request.Status,
			db.FormatDuration(int64(time.Since(request.RequestedAt).Seconds())),
			formatBytes(request.SizeBytes),
		)
	}
	return w.Flush()
}

// dataRequestsReconcileReceiptAPIVersion versions the machine-readable
// reconciliation receipt emitted by `weft data requests reconcile --json`.
const dataRequestsReconcileReceiptAPIVersion = "weft.data.requests.reconcile.v1"

// dataRequestsReconcileRunReceipt is the exact remote execution a receipt
// observed. It is present only when the request carries a valid binding;
// legacy/unbound requests report the missing binding in detail instead.
// BoundAt is when the identity was bound to the request at its running
// transition — always at or before the actual spawn, never evidence of one.
type dataRequestsReconcileRunReceipt struct {
	Host    string     `json:"host"`
	RunID   string     `json:"run_id"`
	BoundAt *time.Time `json:"bound_at,omitempty"`
}

// dataRequestsReconcileReceipt separates the outcomes a reconciliation pass
// can reach: completed and failed are settled from the recorded exact run's
// own terminal evidence; running means the recorded run is alive; unknown
// means custody is preserved unsettled (missing/legacy binding, unreachable
// host, missing status, malformed evidence, or exit 0 without verified
// readiness); settled reports a request that was already terminal before
// this pass.
type dataRequestsReconcileReceipt struct {
	APIVersion    string                           `json:"api_version"`
	RequestID     int64                            `json:"request_id"`
	Host          string                           `json:"host"`
	Asset         string                           `json:"asset"`
	Revision      string                           `json:"revision"`
	Outcome       string                           `json:"outcome"`
	RequestStatus string                           `json:"request_status"`
	SettledStatus string                           `json:"settled_status,omitempty"`
	Run           *dataRequestsReconcileRunReceipt `json:"run,omitempty"`
	ExitCode      *int                             `json:"exit_code,omitempty"`
	Detail        string                           `json:"detail"`
}

func reconcileReceiptFrom(result *dataloc.ReconcileResult) dataRequestsReconcileReceipt {
	receipt := dataRequestsReconcileReceipt{
		RequestID:     result.RequestID,
		Host:          result.Host,
		Asset:         result.Asset.Ref(),
		Revision:      result.Revision,
		Outcome:       string(result.Outcome),
		RequestStatus: string(result.Status),
		SettledStatus: string(result.SettledStatus),
		Detail:        result.Detail,
	}
	if result.Run != nil {
		receipt.Run = &dataRequestsReconcileRunReceipt{
			Host:    result.Run.Host,
			RunID:   result.Run.RunID,
			BoundAt: result.BoundAt,
		}
	}
	if result.HasExitCode {
		exitCode := result.ExitCode
		receipt.ExitCode = &exitCode
	}
	return receipt
}

func emitDataRequestsReconcileReceipt(cmd *cobra.Command, receipt dataRequestsReconcileReceipt) error {
	receipt.APIVersion = dataRequestsReconcileReceiptAPIVersion
	out := io.Writer(os.Stdout)
	if cmd != nil {
		out = cmd.OutOrStdout()
	}
	return json.NewEncoder(out).Encode(receipt)
}

func runDataRequestsReconcile(cmd *cobra.Command, args []string) error {
	id, err := strconv.ParseInt(strings.TrimSpace(args[0]), 10, 64)
	if err != nil || id <= 0 {
		return usageErrorf("invalid request id %q (expected a positive integer)", args[0])
	}

	ctx := cmd.Context()

	// Reconciliation settles the request, so this opens the database for
	// writing; the readonly `weft data requests` listing stays readonly.
	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	result, err := dataloc.ReconcileDataRequest(ctx, database, id)
	if err != nil {
		return err
	}

	if dataJSON {
		return emitDataRequestsReconcileReceipt(cmd, reconcileReceiptFrom(result))
	}

	out := io.Writer(os.Stdout)
	if cmd != nil {
		out = cmd.OutOrStdout()
	}
	fmt.Fprintf(out, "Request %d reconcile: %s (status %s)\n", result.RequestID, result.Outcome, result.Status)
	if result.Run != nil {
		fmt.Fprintf(out, "Run: %s on %s\n", result.Run.RunID, result.Run.Host)
	}
	if result.HasExitCode {
		fmt.Fprintf(out, "Exit: %d\n", result.ExitCode)
	}
	fmt.Fprintf(out, "%s\n", result.Detail)
	return nil
}

func runDataAdd(_ *cobra.Command, args []string) error {
	path := filepath.Clean(runner.ExpandTilde(args[0]))
	content, err := dataloc.DigestPath(path)
	if err != nil {
		return fmt.Errorf("digest %s: %w", path, err)
	}

	host := dataAddHost
	if host == "" {
		h, err := os.Hostname()
		if err != nil {
			return fmt.Errorf("detect hostname: %w", err)
		}
		host = h
	}

	name := dataAddName
	if name == "" {
		name = deriveCheckpointName(path)
	}

	asset := dataloc.DataAsset{Kind: dataloc.AssetCheckpoint, ID: name}
	entry := dataloc.HostDataEntry{
		Host:        host,
		Asset:       asset,
		Path:        workdir.ToTildeRelative(path),
		SizeBytes:   content.SizeBytes,
		ContentHash: content.Hash,
		ContentType: content.ContentType,
		LastSeen:    time.Now().UTC().Truncate(time.Second),
	}

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	if err := dataloc.RecordAsset(database, entry); err != nil {
		return fmt.Errorf("record asset: %w", err)
	}

	fmt.Printf("Registered checkpoint:%s on %s (%s)\n", name, host, entry.Path)
	return nil
}

// deriveCheckpointName derives an asset ID from a filesystem path.
// If the path is inside a repository, returns "<repo-basename>/<relative-path>".
// Otherwise returns the path's basename.
func deriveCheckpointName(path string) string {
	// DetectRepoRoot needs a directory; try path first, then its parent
	// in case path is a regular file.
	root := workdir.DetectRepoRoot(path)
	if root == "" {
		root = workdir.DetectRepoRoot(filepath.Dir(path))
	}
	if root != "" {
		rel, err := filepath.Rel(root, path)
		if err == nil && !strings.HasPrefix(rel, "..") {
			return filepath.Base(root) + "/" + rel
		}
	}
	return filepath.Base(path)
}

func parseDataAssetArg(arg string) (dataloc.DataAsset, error) {
	asset, ok := dataloc.ParseAssetRef(arg)
	if !ok {
		return dataloc.DataAsset{}, usageErrorf("invalid asset ref %q (expected hf:<repo>, hf-dataset:<repo>, hf-file:ORG/REPO@<40-hex-commit>/path, checkpoint:<name>, or job-output:<name>)", arg)
	}
	return asset, nil
}

func isValidDataFetchHost(host string) bool {
	return inventory.FindHost(host) != nil || srcsync.IsLocalHost(host)
}

func runDataEvict(_ *cobra.Command, _ []string) error {
	duration, err := parseDuration(dataEvictLastUsed)
	if err != nil {
		return usageErrorf("invalid --last-used value %q: %v", dataEvictLastUsed, err)
	}
	cutoff := time.Now().Add(-duration)

	if dataEvictHost != "" && !isValidDataFetchHost(dataEvictHost) {
		return fmt.Errorf("host %q not found in inventory", dataEvictHost)
	}

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	candidates, err := dataloc.FindAssetsNotUsedSince(database, dataEvictHost, cutoff)
	if err != nil {
		return fmt.Errorf("query unused assets: %w", err)
	}

	// Fill in missing sizes with a live scan, grouped by host.
	needScan := map[string]bool{}
	for _, e := range candidates {
		if e.SizeBytes == 0 && e.Path != "" {
			needScan[e.Host] = true
		}
	}
	if len(needScan) > 0 {
		liveSizes := map[string]int64{} // path -> bytes
		for host := range needScan {
			entries, err := dataloc.ScanHFCacheDetailed(host)
			if err != nil {
				fmt.Fprintf(os.Stderr, "warning: size scan %s: %v\n", host, err)
				continue
			}
			for _, e := range entries {
				liveSizes[e.Path] = e.SizeBytes
			}
		}
		for i := range candidates {
			if candidates[i].SizeBytes == 0 && candidates[i].Path != "" {
				candidates[i].SizeBytes = liveSizes[candidates[i].Path]
			}
		}
	}

	if len(candidates) == 0 {
		fmt.Println("Nothing to evict.")
		return nil
	}

	cfg, cfgErr := config.Load()
	if cfgErr != nil {
		fmt.Fprintf(os.Stderr, "warning: load config: %v\n", cfgErr)
	}
	policy := config.CacheEvictionPolicyLRU
	reuseWindow := 30 * 24 * time.Hour
	if cfg != nil {
		policy = cfg.CacheEvictionPolicy()
		reuseWindow = cfg.CacheReuseWindow()
	}
	recentCounts := map[string]int{}
	if policy == config.CacheEvictionPolicyReusePerGB {
		counts, err := dataloc.RecentAssetUseCounts(database, candidates, time.Now().Add(-reuseWindow))
		if err != nil {
			fmt.Fprintf(os.Stderr, "warning: reuse-per-GB counts unavailable; using zero counts: %v\n", err)
		} else {
			recentCounts = counts
		}
	}
	dataloc.SortEvictionCandidates(candidates, policy, recentCounts)

	// Build map of asset -> other on-prem hosts that have it.
	inventoryHosts, err := inventory.LoadHosts()
	if err != nil {
		return fmt.Errorf("load inventory: %w", err)
	}
	inventoryHostSet := map[string]bool{}
	for _, h := range inventoryHosts {
		inventoryHostSet[h.Name] = true
	}
	allEntries, err := dataloc.ListAllAssets(database)
	if err != nil {
		return fmt.Errorf("list assets: %w", err)
	}
	type assetKey struct{ kind, id string }
	assetToHosts := map[assetKey][]string{} // asset -> all on-prem hosts with it
	for _, e := range allEntries {
		if !inventoryHostSet[e.Host] {
			continue
		}
		k := assetKey{string(e.Asset.Kind), e.Asset.ID}
		assetToHosts[k] = append(assetToHosts[k], e.Host)
	}
	// For each candidate, find other on-prem hosts (excluding the candidate's own host).
	elsewhere := make([][]string, len(candidates))
	for i, c := range candidates {
		k := assetKey{string(c.Asset.Kind), c.Asset.ID}
		for _, h := range assetToHosts[k] {
			if h != c.Host {
				elsewhere[i] = append(elsewhere[i], h)
			}
		}
	}

	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintf(w, "HOST\tASSET\tSIZE\tLAST USED\tELSEWHERE\n")
	var totalBytes, safeBytes int64
	var safeCount int
	for i, e := range candidates {
		lastUsed := "never"
		if !e.LastUsedAt.IsZero() {
			lastUsed = db.FormatDuration(int64(time.Since(e.LastUsedAt).Seconds())) + " ago"
		}
		elsewhereCol := "—"
		if len(elsewhere[i]) > 0 {
			elsewhereCol = strings.Join(elsewhere[i], ", ")
			safeBytes += e.SizeBytes
			safeCount++
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n",
			e.Host, e.Asset,
			formatBytes(e.SizeBytes),
			lastUsed,
			elsewhereCol,
		)
		totalBytes += e.SizeBytes
	}
	w.Flush()
	fmt.Printf("\nTotal: %d item(s), %s", len(candidates), formatBytes(totalBytes))
	if safeCount > 0 && safeCount < len(candidates) {
		fmt.Printf(" (%d available elsewhere: %s)", safeCount, formatBytes(safeBytes))
	}
	fmt.Println()

	if dataEvictDryRun {
		fmt.Println("(dry run — no changes made)")
		return nil
	}

	// Determine which candidates to evict based on user choice.
	var toEvict []dataloc.HostDataEntryWithUsage
	if dataEvictYes {
		toEvict = candidates
	} else {
		choice := evictPrompt(len(candidates), safeCount)
		switch choice {
		case "a":
			toEvict = candidates
		case "s":
			for i, e := range candidates {
				if len(elsewhere[i]) > 0 {
					toEvict = append(toEvict, e)
				}
			}
		default:
			fmt.Println("Aborted.")
			return nil
		}
	}

	var evicted, failed int
	var freedBytes int64
	for _, e := range toEvict {
		if e.Asset.Kind == dataloc.AssetHFFile {
			// A pinned file lives inside a shared repo cache (blobs may serve
			// other revisions); weft never deletes individual files from it.
			fmt.Fprintf(os.Stderr, "warning: %s on %s is an exact-file HF cache entry; weft does not delete individual pinned files from a shared repository cache — evict the repository's cache entry instead\n", e.Asset, e.Host)
			failed++
			continue
		}
		if e.Path == "" {
			fmt.Fprintf(os.Stderr, "warning: no path for %s on %s; skipping remote deletion\n", e.Asset, e.Host)
		} else if err := dataloc.EvictAsset(e.Host, e.Path); err != nil {
			fmt.Fprintf(os.Stderr, "error: evict %s on %s: %v\n", e.Asset, e.Host, err)
			failed++
			continue
		}
		if err := dataloc.DeleteHostDataEntry(database, e.Host, e.Asset); err != nil {
			fmt.Fprintf(os.Stderr, "warning: remove DB entry for %s on %s: %v\n", e.Asset, e.Host, err)
		}
		evicted++
		freedBytes += e.SizeBytes
	}
	freed := formatBytes(freedBytes)
	if failed > 0 {
		freed = "~" + freed
	}
	fmt.Printf("Evicted %d item(s), freed %s\n", evicted, freed)
	if failed > 0 {
		return fmt.Errorf("%d eviction(s) failed", failed)
	}
	return nil
}

// evictPrompt asks the user what to evict and returns "a" (all), "s" (safe/elsewhere only), or "".
func evictPrompt(total, safeCount int) string {
	var r string
	if safeCount < total && safeCount > 0 {
		// Mixed: some available elsewhere, some not — offer all, safe-only, or cancel.
		fmt.Printf("Evict: [a]ll %d item(s), [s]afe %d (available elsewhere), [N]o cancel? ",
			total, safeCount)
		fmt.Scanln(&r)
		switch strings.ToLower(strings.TrimSpace(r)) {
		case "a":
			return "a"
		case "s":
			return "s"
		default:
			return ""
		}
	}
	// All items are in the same category (none or all available elsewhere).
	if safeCount == total {
		fmt.Printf("Evict all %d item(s) (all available elsewhere)? [y/N] ", total)
	} else {
		fmt.Printf("Evict all %d item(s)? [y/N] ", total)
	}
	fmt.Scanln(&r)
	if strings.ToLower(strings.TrimSpace(r)) == "y" {
		return "a"
	}
	return ""
}

func formatBytes(size int64) string {
	if size <= 0 {
		return "-"
	}
	units := []string{"B", "KB", "MB", "GB", "TB"}
	value := float64(size)
	unit := units[0]
	for i := 1; i < len(units) && value >= 1024; i++ {
		value /= 1024
		unit = units[i]
	}
	if unit == "B" {
		return fmt.Sprintf("%d%s", size, unit)
	}
	formatted := fmt.Sprintf("%.1f", value)
	formatted = strings.TrimSuffix(formatted, ".0")
	return formatted + unit
}

// dataPublishReceiptAPIVersion versions the machine-readable publication
// receipt emitted by `weft data publish --json`.
const dataPublishReceiptAPIVersion = "weft.data.publish.v1"

// dataPublishReceipt is the machine-readable receipt for a successful
// `weft data publish`. It reports the stable asset identity the caller asked
// for (name and its asset:<name> consumer ref), the content the name now
// resolves to (content-addressed sha256, measured byte size, detected type),
// where consumers will find the bytes (R2 object key and the workspace-
// relative target path staged at consumer launch), and whether this
// invocation uploaded the bytes or reused an object that was already
// content-addressed in R2.
type dataPublishReceipt struct {
	APIVersion  string `json:"api_version"`
	Name        string `json:"name"`
	AssetRef    string `json:"asset_ref"`
	R2Key       string `json:"r2_key"`
	ContentHash string `json:"sha256"`
	SizeBytes   int64  `json:"size_bytes"`
	ContentType string `json:"content_type"`
	TargetPath  string `json:"target_path"`
	Uploaded    bool   `json:"uploaded"`
}

// emitDataPublishReceipt writes the publication receipt as a single JSON
// object to the command's stdout (or the process stdout when cmd is nil).
// Encoder failures are propagated so a caller never mistakes a truncated
// receipt for a successful publication.
func emitDataPublishReceipt(cmd *cobra.Command, receipt dataPublishReceipt) error {
	receipt.APIVersion = dataPublishReceiptAPIVersion
	out := io.Writer(os.Stdout)
	if cmd != nil {
		out = cmd.OutOrStdout()
	}
	return json.NewEncoder(out).Encode(receipt)
}

func runDataPublish(cmd *cobra.Command, args []string) error {
	ctx := context.Background()
	if cmd != nil && cmd.Context() != nil {
		ctx = cmd.Context()
	}
	if ctx == nil {
		ctx = context.Background()
	}

	name := strings.TrimSpace(dataPublishName)
	if name == "" {
		return fmt.Errorf("--name is required")
	}
	if strings.ContainsAny(name, " \t\n/") {
		return fmt.Errorf("--name %q: must not contain whitespace or slashes", name)
	}

	source, err := resolvePublishSource(ctx, args[0])
	if err != nil {
		return err
	}
	srcPath := source.LocalPath
	if source.Cleanup != nil {
		defer source.Cleanup()
	}

	content := source.Content
	if content.Hash == "" {
		content, err = dataloc.DigestPath(srcPath)
		if err != nil {
			return fmt.Errorf("digest %s: %w", srcPath, err)
		}
	}

	targetPath := strings.TrimSpace(dataPublishTargetPath)
	if targetPath == "" {
		if source.Remote {
			return fmt.Errorf("remote publish requires --target-path")
		}
		if srcPath == "" {
			return fmt.Errorf("checkpoint publish without a local source path requires --target-path")
		}
		targetPath = derivePublishTargetPath(srcPath)
	}
	targetPath = strings.TrimPrefix(targetPath, "/")
	if targetPath == "" {
		return fmt.Errorf("could not derive a workspace-relative target path; pass --target-path")
	}

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	r2Client, err := dataPublishBuildR2Client(cfg)
	if err != nil {
		return fmt.Errorf("build R2 client: %w", err)
	}
	if r2Client == nil {
		return fmt.Errorf("R2 is not configured; named assets require R2 to stage onto consumer hosts")
	}

	key := r2keys.NamedAsset(content.Hash)

	// Skip the upload if the content is already in R2 (content-addressed).
	exists, err := r2Client.ObjectExists(ctx, key)
	if err != nil {
		return fmt.Errorf("probe R2 for existing %s: %w", key, err)
	}
	if !exists {
		switch {
		case source.RemoteHost != "":
			r2Cfg, err := cfg.R2Settings().ToCloudR2Config()
			if err != nil {
				return fmt.Errorf("resolve R2 credentials: %w", err)
			}
			if err := dataPublishPutFromHost(ctx, source.RemoteHost, dataloc.R2PutFromHostRequest{
				Path:        source.RemotePath,
				Key:         key,
				ContentType: content.ContentType,
				R2:          r2Cfg,
			}); err != nil {
				return fmt.Errorf("upload %s:%s to R2: %w", source.RemoteHost, source.RemotePath, err)
			}
		case srcPath != "":
			if err := uploadContentToR2(ctx, r2Client, srcPath, content.ContentType, key); err != nil {
				return fmt.Errorf("upload %s to R2: %w", srcPath, err)
			}
		default:
			return fmt.Errorf("registered checkpoint:%s has content hash %s, but %s is not in R2 and no source path is available to upload", source.AssetID, content.Hash, key)
		}
	}

	database, err := dataPublishOpenDB()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()
	if err := db.RetryOnDatabaseLocked(ctx, "register named asset", func() error {
		return db.UpsertNamedAsset(database, db.NamedAsset{
			Name:        name,
			ContentHash: content.Hash,
			SizeBytes:   content.SizeBytes,
			ContentType: string(content.ContentType),
			TargetPath:  targetPath,
		})
	}); err != nil {
		return err
	}

	action := "uploaded"
	if exists {
		action = "registered (bytes already in R2)"
	}
	if dataJSON {
		return emitDataPublishReceipt(cmd, dataPublishReceipt{
			Name:        name,
			AssetRef:    dataloc.DataAsset{Kind: dataloc.AssetNamed, ID: name}.Ref(),
			R2Key:       key,
			ContentHash: content.Hash,
			SizeBytes:   content.SizeBytes,
			ContentType: string(content.ContentType),
			TargetPath:  targetPath,
			Uploaded:    !exists,
		})
	}
	out := io.Writer(os.Stdout)
	if cmd != nil {
		out = cmd.OutOrStdout()
	}
	fmt.Fprintf(out, "Published asset:%s — %s, %s (target path %s)\n",
		name, action, formatBytes(content.SizeBytes), targetPath)
	fmt.Fprintf(out, "Consumers: weft run --input asset:%s ...\n", name)
	return nil
}

type publishSource struct {
	LocalPath  string
	Remote     bool
	RemoteHost string
	RemotePath string
	Cleanup    func()
	Content    dataloc.ContentInfo
	AssetID    string
}

func resolvePublishSource(ctx context.Context, raw string) (publishSource, error) {
	flagHost := strings.TrimSpace(dataPublishHost)
	if asset, ok := dataloc.ParseAssetRef(raw); ok && asset.Kind == dataloc.AssetCheckpoint {
		if flagHost != "" {
			return publishSource{}, fmt.Errorf("cannot combine --host with checkpoint asset source")
		}
		return resolveCheckpointPublishSource(asset)
	}
	if host, path, ok := parseRemotePublishArg(raw); ok {
		if flagHost != "" {
			return publishSource{}, fmt.Errorf("cannot combine --host with host:path source")
		}
		return remotePublishSource(ctx, host, path)
	}
	if flagHost != "" {
		return remotePublishSource(ctx, flagHost, raw)
	}
	return publishSource{LocalPath: filepath.Clean(runner.ExpandTilde(raw))}, nil
}

func resolveCheckpointPublishSource(asset dataloc.DataAsset) (publishSource, error) {
	database, err := db.OpenForReading()
	if err != nil {
		return publishSource{}, fmt.Errorf("open database: %w", err)
	}
	defer database.Close()
	entries, err := dataloc.FindAssetHosts(context.Background(), database, asset)
	if err != nil {
		return publishSource{}, fmt.Errorf("find checkpoint hosts: %w", err)
	}
	if len(entries) == 0 {
		return publishSource{}, fmt.Errorf("%s is not registered; run `weft data add` first", asset.Ref())
	}
	for _, entry := range entries {
		source := publishSourceFromCheckpointEntry(asset, entry)
		if source.LocalPath != "" {
			return source, nil
		}
	}
	entry := entries[0]
	if entry.ContentHash == "" || entry.SizeBytes <= 0 {
		return publishSource{}, fmt.Errorf("%s is registered on %s but lacks content hash/size; rerun `weft data add %s --name %s`", asset.Ref(), entry.Host, entry.Path, asset.ID)
	}
	if entry.ContentType == "" {
		entry.ContentType = dataloc.ContentTypeDirectory
	}
	return publishSource{
		Remote:     true,
		RemoteHost: entry.Host,
		RemotePath: entry.Path,
		Content: dataloc.ContentInfo{
			Hash:        entry.ContentHash,
			SizeBytes:   entry.SizeBytes,
			ContentType: entry.ContentType,
		},
		AssetID: asset.ID,
	}, nil
}

func publishSourceFromCheckpointEntry(asset dataloc.DataAsset, entry dataloc.HostDataEntry) publishSource {
	path := filepath.Clean(runner.ExpandTilde(entry.Path))
	if entry.Path == "" {
		return publishSource{}
	}
	if _, err := os.Stat(path); err != nil {
		return publishSource{}
	}
	contentType := entry.ContentType
	if contentType == "" {
		contentType = dataloc.ContentTypeDirectory
	}
	return publishSource{
		LocalPath: path,
		Content: dataloc.ContentInfo{
			Hash:        entry.ContentHash,
			SizeBytes:   entry.SizeBytes,
			ContentType: contentType,
		},
		AssetID: asset.ID,
	}
}

func parseRemotePublishArg(raw string) (host, path string, ok bool) {
	before, after, found := strings.Cut(raw, ":")
	if !found || before == "" || after == "" {
		return "", "", false
	}
	if strings.Contains(before, "/") || strings.HasPrefix(before, ".") {
		return "", "", false
	}
	return before, after, true
}

func remotePublishSource(ctx context.Context, host, remotePath string) (publishSource, error) {
	host = strings.TrimSpace(host)
	remotePath = strings.TrimSpace(remotePath)
	if host == "" {
		return publishSource{}, fmt.Errorf("--host is required for remote publish")
	}
	if remotePath == "" {
		return publishSource{}, fmt.Errorf("remote path is required")
	}
	content, err := dataPublishDigestFromHost(ctx, host, remotePath)
	if err != nil {
		return publishSource{}, fmt.Errorf("digest %s:%s: %w", host, remotePath, err)
	}
	return publishSource{
		Remote:     true,
		RemoteHost: host,
		RemotePath: remotePath,
		Content:    content,
	}, nil
}

func uploadContentToR2(ctx context.Context, client dataPublishR2Client, path string, contentType dataloc.ContentType, key string) error {
	if contentType == dataloc.ContentTypeDirectory {
		tmp, err := os.CreateTemp("", "weft-data-publish-*.tar.gz")
		if err != nil {
			return fmt.Errorf("create archive temp file: %w", err)
		}
		tmpPath := tmp.Name()
		defer func() {
			os.Remove(tmpPath)
		}()
		if err := dataloc.WriteDirectoryArchive(path, tmp); err != nil {
			tmp.Close()
			return fmt.Errorf("archive directory: %w", err)
		}
		if _, err := tmp.Seek(0, io.SeekStart); err != nil {
			tmp.Close()
			return err
		}
		err = client.PutObject(ctx, key, tmp, "application/gzip")
		if closeErr := tmp.Close(); err == nil && closeErr != nil {
			err = closeErr
		}
		return err
	}
	return uploadFileToR2(ctx, client, path, key)
}

func uploadFileToR2(ctx context.Context, client dataPublishR2Client, path, key string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return client.PutObject(ctx, key, f, "application/octet-stream")
}

// dataPublishR2Client is the minimal R2 surface data publishing needs (allows
// tests to substitute without dragging in the real S3 client).
type dataPublishR2Client interface {
	ObjectExists(ctx context.Context, key string) (bool, error)
	PutObject(ctx context.Context, key string, body io.Reader, contentType string) error
}

// derivePublishTargetPath chooses where the asset stages into a consumer's
// workdir when --target-path is not given. Inside a repo: the path relative
// to the repo root, so a file at <repo>/output/X.pkl stages back to
// output/X.pkl on the consumer. Outside a repo: just the basename.
func derivePublishTargetPath(srcPath string) string {
	absPath, err := filepath.Abs(srcPath)
	if err != nil {
		return filepath.Base(srcPath)
	}
	if canonicalPath, err := workdir.CanonicalPath(absPath); err == nil {
		absPath = canonicalPath
	}
	root := workdir.DetectRepoRoot(absPath)
	if root == "" {
		root = workdir.DetectRepoRoot(filepath.Dir(absPath))
	}
	if root != "" {
		rel, err := filepath.Rel(root, absPath)
		if err == nil && !strings.HasPrefix(rel, "..") {
			return filepath.ToSlash(rel)
		}
	}
	return filepath.Base(srcPath)
}
