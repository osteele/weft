package cmd

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

var (
	artifactCacheApply          bool
	artifactCacheMaxBytes       int64
	artifactCacheJSON           bool
	artifactCacheAvailableBytes = artifacts.AvailableBytes

	artifactCacheCmd       = &cobra.Command{Use: "cache", Short: "Inspect and trim the disposable central job-output cache"}
	artifactCacheStatusCmd = &cobra.Command{Use: "status", Args: cobra.NoArgs, RunE: runArtifactCacheStatus}
	artifactCachePruneCmd  = &cobra.Command{Use: "prune", Short: "Evict cached job-output bodies (outputs stay recoverable from R2)", Args: cobra.NoArgs, RunE: runArtifactCachePrune}
)

func init() {
	artifactCmd.AddCommand(artifactCacheCmd)
	artifactCacheCmd.AddCommand(artifactCacheStatusCmd, artifactCachePruneCmd)
	artifactCacheStatusCmd.Flags().BoolVar(&artifactCacheJSON, "json", false, "Versioned JSON status")
	artifactCachePruneCmd.Flags().BoolVar(&artifactCacheJSON, "json", false, "Versioned JSON plan or result")
	artifactCachePruneCmd.Flags().BoolVar(&artifactCacheApply, "apply", false, "Evict bodies, discard the legacy numbered cache, and clear stale residency (default is dry-run)")
	artifactCachePruneCmd.Flags().Int64Var(&artifactCacheMaxBytes, "max-bytes", 0, "Manual target cache size in bytes (0 evicts every evictable body)")
}

// Automatic maintenance bounds. Eviction is an unlink with no remote or local
// content read, so the bounds limit metadata and directory work per pass.
const (
	automaticLegacyDiscardEntries = 32
	automaticResidencyChecks      = 256
)

// artifactCacheFile is one content-identity group of the central output cache:
// every lineage row describing bytes with the same recorded digest, and every
// resident file those rows point at. reason is nonempty when local layout
// makes removal unsafe (directory bodies, foreign hardlinks, ambiguous inodes,
// orphaned files); it never encodes remote state, because cached client bytes
// are disposable whether or not a remote locator was recorded.
type artifactCacheFile struct {
	key        string
	paths      []string
	infos      map[string]os.FileInfo
	size       int64
	sha        string
	rows       []db.Artifact
	lastAccess int64
	reason     string
}

func runArtifactCacheStatus(cmd *cobra.Command, _ []string) error {
	database, err := db.OpenForReading()
	if err != nil {
		return err
	}
	defer database.Close()
	files, inventoryErr := artifactCacheInventory(database)
	cacheBytes := artifactCachePhysicalSize(files)
	rows, err := db.ListAllArtifacts(database)
	if err != nil {
		return err
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	budget, err := cfg.ArtifactCacheMaxBytes()
	if err != nil {
		return err
	}
	entryLimit, err := cfg.ArtifactCacheMaxEntryBytes()
	if err != nil {
		return err
	}
	minFree, err := cfg.ArtifactCacheMinFreeBytes()
	if err != nil {
		return err
	}
	cacheRoot, err := artifacts.ArtifactCacheDir()
	if err != nil {
		return err
	}
	legacy, legacyErr := artifacts.LegacyOutputCacheEntries()
	inventoryErr = errors.Join(inventoryErr, legacyErr)
	previousRoot, previousState := observePreviousArtifactCacheRoot()
	available, spaceErr := artifactCacheAvailableBytes(cacheRoot)
	spaceKnown := spaceErr == nil && available >= 0
	var excess int64
	if budget > 0 {
		excess = max(int64(0), cacheBytes-budget)
	}
	if artifactCacheJSON {
		encodeErr := json.NewEncoder(cmd.OutOrStdout()).Encode(struct {
			Version            int    `json:"version"`
			Kind               string `json:"kind"`
			CacheRoot          string `json:"cache_root"`
			ResidentBytes      int64  `json:"resident_bytes"`
			LineageRows        int    `json:"lineage_rows"`
			TargetBytes        int64  `json:"target_bytes"`
			BudgetEnabled      bool   `json:"budget_enabled"`
			MinFreeBytes       int64  `json:"min_free_bytes"`
			AvailableBytes     *int64 `json:"available_bytes,omitempty"`
			AvailabilityReason string `json:"availability_reason,omitempty"`
			ExcessBytes        int64  `json:"excess_bytes"`
			LegacyRoot         string `json:"legacy_root"`
			LegacyEntries      int    `json:"legacy_entries"`
			LegacyPreserved    string `json:"legacy_preserved,omitempty"`
			PreviousCacheRoot  string `json:"previous_cache_root,omitempty"`
			PreviousCacheState string `json:"previous_cache_root_state,omitempty"`
			InventoryError     string `json:"inventory_error,omitempty"`
		}{
			Version: 1, Kind: "status", CacheRoot: cacheRoot, ResidentBytes: cacheBytes,
			LineageRows: len(rows), TargetBytes: budget, BudgetEnabled: budget > 0,
			MinFreeBytes: minFree, AvailableBytes: func() *int64 {
				if spaceKnown {
					return &available
				}
				return nil
			}(),
			AvailabilityReason: func() string {
				if spaceErr != nil {
					return spaceErr.Error()
				}
				if !spaceKnown {
					return "free-space availability unknown"
				}
				return ""
			}(),
			ExcessBytes: excess, LegacyRoot: legacy.Root, LegacyEntries: len(legacy.Entries),
			LegacyPreserved: legacy.Preserved, PreviousCacheRoot: previousRoot, PreviousCacheState: previousState,
			InventoryError: cacheErrorString(inventoryErr),
		})
		return errors.Join(encodeErr, inventoryErr)
	}
	out := cmd.OutOrStdout()
	fmt.Fprintf(out, "artifact cache: %d bytes in %d lineage rows\n", cacheBytes, len(rows))
	fmt.Fprintf(out, "cache root: %s (disposable; missing bodies are re-fetched from R2 for the recorded attempt)\n", cacheRoot)
	if previousState != "" && previousState != "absent" {
		fmt.Fprintf(out, "previous cache root: %s (%s); never cleaned by weft because it can be producer snapshot storage; bodies there are cache misses\n", previousRoot, previousState)
	}
	if legacy.Preserved != "" {
		fmt.Fprintf(out, "legacy data root %s preserved: %s\n", legacy.Root, legacy.Preserved)
	}
	if budget == 0 {
		fmt.Fprintln(out, "budget: disabled (automatic eviction off)")
	} else {
		fmt.Fprintf(out, "budget: %d bytes; excess retained: %d bytes (directory bodies, hardlinked, orphaned, or changed copies are kept)\n", budget, excess)
	}
	fmt.Fprintf(out, "automatic entry limit: %d bytes\n", entryLimit)
	if minFree == 0 {
		fmt.Fprintln(out, "free-space reserve: disabled")
	} else if spaceKnown {
		fmt.Fprintf(out, "free-space reserve: %d bytes; available: %d bytes\n", minFree, available)
	} else {
		fmt.Fprintf(out, "free-space reserve: %d bytes; availability unknown: %v\n", minFree, spaceErr)
	}
	if n := len(legacy.Entries); n > 0 {
		fmt.Fprintf(out, "legacy numbered cache: %d unreachable entries under %s; `weft artifact cache prune --apply` discards them\n", n, legacy.Root)
	}
	fmt.Fprintln(out, "scope: numbered job-output bodies only; submission payloads and system telemetry stay in the data directory")
	return inventoryErr
}

func cacheErrorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func runArtifactCachePrune(cmd *cobra.Command, _ []string) error {
	database, err := db.Open()
	if err != nil {
		return err
	}
	defer database.Close()
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	budget, err := cfg.ArtifactCacheMaxBytes()
	if err != nil {
		return err
	}
	manualTarget := cmd.Flags().Changed("max-bytes")
	if manualTarget {
		if artifactCacheMaxBytes < 0 {
			return fmt.Errorf("--max-bytes must not be negative")
		}
		budget = artifactCacheMaxBytes
	}
	if budget == 0 && !manualTarget {
		cutover, cutoverErr := artifactCacheCutover(database, artifactCacheApply, false)
		reportArtifactCacheCutover(cmd, cutover, artifactCacheApply)
		fmt.Fprintln(cmd.OutOrStdout(), "automatic budget eviction is disabled; pass --max-bytes to set a manual target")
		return cutoverErr
	}
	return pruneArtifactCache(cmd, database, budget, artifactCacheApply, 0)
}

// artifactCacheCutoverResult reports the legacy numbered-cache discard and the
// residency reconciliation that precede budget eviction.
type artifactCacheCutoverResult struct {
	LegacyRoot      string   `json:"legacy_root,omitempty"`
	LegacyEntries   int      `json:"legacy_entries"`
	LegacyRemaining int      `json:"legacy_remaining"`
	LegacySkipped   []string `json:"legacy_skipped,omitempty"`
	LegacyPreserved string   `json:"legacy_preserved,omitempty"`
	StaleBindings   int      `json:"stale_bindings"`
	// Residency coverage: a bounded pass checks a window of bindings and
	// says so; only residency_complete means every binding was observed.
	ResidencyTotal    int  `json:"residency_bindings"`
	ResidencyChecked  int  `json:"residency_checked"`
	ResidencyUnknown  int  `json:"residency_unknown"`
	ResidencyComplete bool `json:"residency_complete"`
	// Explicit maintenance reports abandoned staging separately from
	// retained live and unrecognized entries. Byte totals exclude unknown
	// directory contents unless staging_bytes_complete is true.
	StagingRoot           string `json:"staging_root,omitempty"`
	StagingStages         int    `json:"staging_stages"`
	StagingLive           int    `json:"staging_live_stages"`
	StagingAbandoned      int    `json:"staging_abandoned_stages"`
	StagingAbandonedBytes int64  `json:"staging_abandoned_bytes,omitempty"`
	StagingRemoved        int    `json:"staging_removed_stages"`
	StagingUnknown        int    `json:"staging_unknown_entries"`
	StagingComplete       bool   `json:"staging_complete"`
	StagingBytesComplete  bool   `json:"staging_bytes_complete"`
}

// observePreviousArtifactCacheRoot reports, without reading inside it,
// whether the OS-cache root earlier clients used still exists. It is never
// cleaned: on Linux it is the producer snapshot namespace. A failed
// observation is reported as unknown, never as absent.
func observePreviousArtifactCacheRoot() (string, string) {
	root, err := artifacts.PreviousArtifactCacheDir()
	if err != nil {
		return "", "unknown: " + err.Error()
	}
	_, err = os.Lstat(root)
	switch {
	case err == nil:
		return root, "present"
	case errors.Is(err, os.ErrNotExist):
		return root, "absent"
	default:
		return root, "unknown: " + err.Error()
	}
}

// artifactCacheCutover discards legacy cache entries and clears absent-body
// bindings. Explicit maintenance also collects abandoned capture staging;
// automatic delivery-time passes do not enumerate its registry.
func artifactCacheCutover(database *sql.DB, apply, automatic bool) (artifactCacheCutoverResult, error) {
	var result artifactCacheCutoverResult
	legacyLimit, bindingLimit := 0, 0
	if automatic {
		legacyLimit, bindingLimit = automaticLegacyDiscardEntries, automaticResidencyChecks
	}
	run := func(string) error {
		legacy, legacyErr := artifacts.DiscardLegacyOutputCache(apply, legacyLimit)
		result.LegacyRoot = legacy.Root
		result.LegacyEntries = len(legacy.Entries)
		result.LegacyRemaining = legacy.Remaining
		result.LegacySkipped = legacy.Skipped
		result.LegacyPreserved = legacy.Preserved
		residency, staleErr := artifacts.ReconcileCacheResidency(database, apply, bindingLimit)
		result.StaleBindings = residency.Stale
		if apply {
			result.StaleBindings = residency.Cleared
		}
		result.ResidencyTotal = residency.Total
		result.ResidencyChecked = residency.Checked
		result.ResidencyUnknown = residency.Unknown
		result.ResidencyComplete = staleErr == nil && residency.Complete()
		if automatic {
			return errors.Join(legacyErr, staleErr)
		}
		staging, stagingErr := artifacts.CollectCacheCaptureStaging(artifacts.CacheStagingOptions{Apply: apply})
		result.StagingRoot = staging.Root
		result.StagingStages = staging.Stages
		result.StagingLive = staging.LiveStages
		result.StagingAbandoned = staging.AbandonedStages
		result.StagingAbandonedBytes = staging.AbandonedBytes
		result.StagingRemoved = staging.RemovedStages
		result.StagingUnknown = staging.UnknownEntries
		result.StagingComplete = stagingErr == nil && staging.Complete
		result.StagingBytesComplete = staging.BytesComplete
		return errors.Join(legacyErr, staleErr, stagingErr)
	}
	if automatic {
		acquired, err := artifacts.WithCacheTryLock(apply, run)
		if err == nil && !acquired {
			err = errors.New("cache is in use; maintenance deferred")
		}
		return result, err
	}
	return result, artifacts.WithCacheLock(apply, run)
}

func reportArtifactCacheCutover(cmd *cobra.Command, result artifactCacheCutoverResult, apply bool) {
	if artifactCacheJSON {
		return
	}
	out := cmd.OutOrStdout()
	if result.LegacyEntries > 0 {
		verb := "would discard"
		if apply {
			verb = "discarded"
		}
		fmt.Fprintf(out, "%s %d legacy numbered cache entries under %s (payloads/ and system/ are kept)\n", verb, result.LegacyEntries, result.LegacyRoot)
	}
	if result.LegacyRemaining > 0 {
		fmt.Fprintf(out, "%d legacy numbered cache entries remain for a later pass\n", result.LegacyRemaining)
	}
	for _, name := range result.LegacySkipped {
		fmt.Fprintf(cmd.ErrOrStderr(), "kept legacy entry %s: not a plain cache directory, contains another store, or could not be inspected\n", filepath.Join(result.LegacyRoot, name))
	}
	if result.LegacyPreserved != "" {
		fmt.Fprintf(cmd.ErrOrStderr(), "kept legacy data root %s untouched: %s\n", result.LegacyRoot, result.LegacyPreserved)
	}
	if result.StaleBindings > 0 {
		verb := "would clear"
		if apply {
			verb = "cleared"
		}
		fmt.Fprintf(out, "%s %d cache bindings whose bodies are already gone (lineage and remote locators kept)\n", verb, result.StaleBindings)
	}
	if result.ResidencyUnknown > 0 {
		fmt.Fprintf(cmd.ErrOrStderr(), "kept %d cache bindings whose bodies could not be observed\n", result.ResidencyUnknown)
	}
	if result.ResidencyTotal > 0 && !result.ResidencyComplete {
		fmt.Fprintf(out, "residency checked for %d of %d cache bindings; not a complete reconciliation\n", result.ResidencyChecked, result.ResidencyTotal)
	}
	if result.StagingAbandoned > 0 {
		verb := "would reclaim"
		if apply {
			verb = "reclaimed"
		}
		if result.StagingBytesComplete {
			fmt.Fprintf(out, "%s %d abandoned cache capture stage(s) (%d body bytes) under %s\n", verb, result.StagingAbandoned, result.StagingAbandonedBytes, result.StagingRoot)
		} else {
			fmt.Fprintf(out, "%s %d abandoned cache capture stage(s) (at least %d file-body bytes; some sizes unknown) under %s\n", verb, result.StagingAbandoned, result.StagingAbandonedBytes, result.StagingRoot)
		}
	}
	if apply && result.StagingRemoved > 0 && result.StagingRemoved < result.StagingAbandoned {
		fmt.Fprintf(out, "%d abandoned cache capture stage(s) remain for a later pass\n", result.StagingAbandoned-result.StagingRemoved)
	}
	if result.StagingUnknown > 0 {
		fmt.Fprintf(cmd.ErrOrStderr(), "kept %d unrecognized cache capture staging entries\n", result.StagingUnknown)
	}
}

// pruneArtifactCache plans (and, with apply, performs) eviction of central
// job-output cache bodies down to budget. Cached client bytes are disposable:
// eviction requires no remote read, no remote existence proof, no recorded
// locator, and no local rehash. It only refuses local layouts it cannot
// remove safely. maxCandidates bounds the automatic maintenance pass; zero
// means an unbounded manual pass.
func pruneArtifactCache(cmd *cobra.Command, database *sql.DB, budget int64, apply bool, maxCandidates int) error {
	return pruneArtifactCacheWithReserve(cmd, database, budget, apply, maxCandidates, 0)
}

func pruneArtifactCacheWithReserve(cmd *cobra.Command, database *sql.DB, budget int64, apply bool, maxCandidates int, minFree int64) error {
	automatic := maxCandidates > 0
	cutover, cutoverErr := artifactCacheCutover(database, apply, automatic)
	reportArtifactCacheCutover(cmd, cutover, apply)
	var failures []error
	if cutoverErr != nil {
		failures = append(failures, cutoverErr)
	}
	var files []artifactCacheFile
	var err error
	if automatic {
		files, err = artifactCacheBoundedInventory(database, maxCandidates)
	} else {
		files, err = artifactCacheInventory(database)
	}
	if err != nil {
		return errors.Join(fmt.Errorf("cache inventory incomplete; no eviction attempted: %w", err), cutoverErr)
	}
	total := artifactCachePhysicalSize(files)
	if automatic {
		total, err = db.ArtifactCacheResidentBytes(database)
		if err != nil {
			return errors.Join(err, cutoverErr)
		}
	}
	target := budget
	cacheRoot, rootErr := artifacts.ArtifactCacheDir()
	available, spaceErr := int64(0), rootErr
	if spaceErr == nil {
		available, spaceErr = artifactCacheAvailableBytes(cacheRoot)
	}
	if spaceErr == nil && available < 0 {
		spaceErr = errors.New("free-space availability is negative")
	}
	pressure := minFree > 0 && spaceErr == nil && available < minFree
	if pressure {
		need := minFree - available
		target = min(budget, max(int64(0), total-need))
	}
	if !artifactCacheJSON && minFree > 0 {
		if spaceErr != nil {
			fmt.Fprintf(cmd.OutOrStdout(), "free-space reserve: %d bytes; availability unknown (%v); pressure eviction not authorized\n", minFree, spaceErr)
		} else {
			fmt.Fprintf(cmd.OutOrStdout(), "free-space reserve: %d bytes; available: %d bytes; pressure eviction: %t\n", minFree, available, pressure)
		}
	}
	if total <= target {
		if artifactCacheJSON {
			if err := json.NewEncoder(cmd.OutOrStdout()).Encode(map[string]any{"version": 1, "kind": "prune", "applied": apply, "resident_bytes": total, "target_bytes": target, "planned_bytes": int64(0), "reclaimed_bytes": int64(0), "excess_bytes": int64(0), "min_free_bytes": minFree, "available_bytes": func() any {
				if spaceErr == nil {
					return available
				}
				return nil
			}(), "availability_reason": func() string {
				if spaceErr != nil {
					return spaceErr.Error()
				}
				return ""
			}(), "pressure_active": pressure, "cutover": cutover}); err != nil {
				return err
			}
		} else {
			fmt.Fprintf(cmd.OutOrStdout(), "cache uses %d of %d bytes; no eviction needed\n", total, budget)
		}
		return errors.Join(failures...)
	}
	for i := range files {
		if files[i].sha == "" {
			continue
		}
		files[i].lastAccess, err = db.ArtifactCacheAccess(database, files[i].sha)
		if err != nil {
			return err
		}
	}
	sort.Slice(files, func(i, j int) bool {
		if files[i].lastAccess != files[j].lastAccess {
			return files[i].lastAccess < files[j].lastAccess
		}
		return files[i].key < files[j].key
	})
	var targets []artifactCacheFile
	var planned int64
	retain := func(f artifactCacheFile, err error) {
		label := f.sha
		if label == "" && len(f.paths) > 0 {
			label = f.paths[0]
		}
		if !artifactCacheJSON {
			fmt.Fprintf(cmd.ErrOrStderr(), "keep %s (%d bytes): %v\n", label, f.size, err)
		}
		if len(failures) < 20 {
			failures = append(failures, fmt.Errorf("%s: %w", label, err))
		}
	}
	candidates := 0
	for _, f := range files {
		if total-planned <= target {
			break
		}
		if f.size == 0 {
			continue
		}
		if err := cmd.Context().Err(); err != nil {
			failures = append(failures, err)
			break
		}
		if f.reason != "" {
			retain(f, errors.New(f.reason))
			continue
		}
		if automatic {
			if candidates >= maxCandidates {
				break
			}
			candidates++
		}
		targets = append(targets, f)
		planned += f.size
	}
	for _, f := range targets {
		if !artifactCacheJSON {
			fmt.Fprintf(cmd.OutOrStdout(), "%s %d bytes (%d run references)\n", artifactCacheLabel(f), f.size, len(f.rows))
		}
	}
	reclaimed := int64(0)
	if apply && len(targets) > 0 {
		evict := func(root string) error {
			var current []artifactCacheFile
			var err error
			if automatic {
				current, err = artifactCacheBoundedInventoryForHashes(database, targets)
			} else {
				current, err = artifactCacheInventory(database)
			}
			if err != nil {
				return fmt.Errorf("cache changed or inventory became unknown: %w", err)
			}
			byKey := make(map[string]artifactCacheFile, len(current))
			for _, f := range current {
				byKey[f.key] = f
			}
			lastObserved := available
			removedOne, pressureStopped := false, false
			for _, f := range targets {
				budgetExceeded := total-reclaimed > budget
				if pressure && !pressureStopped {
					observed, observeErr := artifactCacheAvailableBytes(root)
					if observeErr != nil || observed < 0 {
						failures = append(failures, fmt.Errorf("free-space availability became unknown; pressure eviction stopped: %v", observeErr))
						pressureStopped = true
					} else {
						available = observed
						pressureStopped = observed >= minFree || (removedOne && observed <= lastObserved)
						lastObserved = observed
					}
				}
				if !budgetExceeded && (!pressure || pressureStopped) {
					break
				}
				if err := cmd.Context().Err(); err != nil {
					return err
				}
				removed, err := evictArtifactCacheFile(root, database, f, byKey[f.key])
				reclaimed += removed
				if pressure && err == nil {
					removedOne = true
				}
				if err != nil {
					retain(f, err)
				}
			}
			return nil
		}
		if automatic {
			acquired, err := artifacts.WithCacheTryLock(true, evict)
			if err != nil {
				failures = append(failures, err)
			} else if !acquired {
				failures = append(failures, errors.New("cache is in use; eviction deferred"))
			}
		} else if err := artifacts.WithCacheLock(true, evict); err != nil {
			failures = append(failures, err)
		}
	}
	if !artifactCacheJSON && total-reclaimed > budget {
		fmt.Fprintf(cmd.OutOrStdout(), "budget remains exceeded by %d bytes (directory bodies, hardlinked, orphaned, or changed copies are kept)\n", total-reclaimed-budget)
	}
	if !apply && !artifactCacheJSON {
		fmt.Fprintf(cmd.OutOrStdout(), "dry-run: would reclaim up to %d bytes; pass --apply to evict\n", planned)
	}
	if artifactCacheJSON {
		result := struct {
			Version            int                        `json:"version"`
			Kind               string                     `json:"kind"`
			Applied            bool                       `json:"applied"`
			ResidentBytes      int64                      `json:"resident_bytes"`
			TargetBytes        int64                      `json:"target_bytes"`
			PlannedBytes       int64                      `json:"planned_bytes"`
			ReclaimedBytes     int64                      `json:"reclaimed_bytes"`
			ExcessBytes        int64                      `json:"excess_bytes"`
			MinFreeBytes       int64                      `json:"min_free_bytes"`
			AvailableBytes     *int64                     `json:"available_bytes,omitempty"`
			AvailabilityReason string                     `json:"availability_reason,omitempty"`
			PressureActive     bool                       `json:"pressure_active"`
			Cutover            artifactCacheCutoverResult `json:"cutover"`
			Retained           []string                   `json:"retained,omitempty"`
		}{Version: 1, Kind: "prune", Applied: apply, ResidentBytes: total, TargetBytes: target, PlannedBytes: planned, ReclaimedBytes: reclaimed, ExcessBytes: max(int64(0), total-reclaimed-target), MinFreeBytes: minFree, AvailableBytes: func() *int64 {
			if spaceErr == nil {
				return &available
			}
			return nil
		}(), AvailabilityReason: func() string {
			if spaceErr != nil {
				return spaceErr.Error()
			}
			return ""
		}(), PressureActive: pressure, Cutover: cutover}
		for _, failure := range failures {
			result.Retained = append(result.Retained, failure.Error())
		}
		if err := json.NewEncoder(cmd.OutOrStdout()).Encode(result); err != nil {
			return err
		}
	}
	if len(failures) > 0 {
		return fmt.Errorf("artifact cache retained some content: %w", errors.Join(failures...))
	}
	return nil
}

func artifactCacheLabel(f artifactCacheFile) string {
	if f.sha != "" {
		return f.sha
	}
	if len(f.paths) > 0 {
		return f.paths[0]
	}
	return f.key
}

// enforceArtifactCacheBudget is the bounded automatic maintenance pass. It
// runs at most once a minute, defers while any reader or capture holds the
// cache, discards a bounded slice of the legacy numbered cache, reconciles a
// bounded batch of stale bindings, and evicts at most a few groups. No pass
// reads remote or local bodies.
func enforceArtifactCacheBudget(database *sql.DB) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	budget, err := cfg.ArtifactCacheMaxBytes()
	if err != nil {
		return err
	}
	minFree, err := cfg.ArtifactCacheMinFreeBytes()
	if err != nil {
		return err
	}
	if budget == 0 && minFree == 0 {
		return nil
	}
	if budget == 0 {
		budget = math.MaxInt64
	}
	lockPath, err := artifacts.CacheMaintenanceLockPath()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o755); err != nil {
		return err
	}
	lock, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil
		}
		return err
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	info, err := lock.Stat()
	if err != nil {
		return err
	}
	if info.Size() > 0 && time.Since(info.ModTime()) < time.Minute {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	maintenance := &cobra.Command{}
	maintenance.SetContext(ctx)
	maintenance.SetOut(io.Discard)
	maintenance.SetErr(io.Discard)
	retentionErr := pruneArtifactCacheWithReserve(maintenance, database, budget, true, 4, minFree)
	if err := lock.Truncate(1); err != nil {
		return errors.Join(retentionErr, err)
	}
	now := time.Now()
	if err := os.Chtimes(lock.Name(), now, now); err != nil {
		return errors.Join(retentionErr, err)
	}
	return retentionErr
}

// artifactCacheBoundedInventory looks only at indexed registered groups. It
// never traverses the store; inconsistent aliases are retained.
func artifactCacheBoundedInventory(database *sql.DB, limit int) ([]artifactCacheFile, error) {
	hashes, err := db.ArtifactCacheCandidateHashes(database, limit, math.MaxInt64)
	if err != nil {
		return nil, err
	}
	var targets []artifactCacheFile
	for _, hash := range hashes {
		rows, err := db.ArtifactCacheRowsForHash(database, hash, 8)
		if errors.Is(err, db.ErrArtifactCacheReferenceLimit) {
			continue
		}
		if err != nil {
			return nil, err
		}
		files, err := groupArtifactCacheRegistered(database, rows)
		if err != nil {
			return nil, err
		}
		for _, f := range files {
			if f.sha == hash && len(f.paths) > 0 {
				targets = append(targets, f)
			}
		}
	}
	return targets, nil
}

func artifactCacheBoundedInventoryForHashes(database *sql.DB, targets []artifactCacheFile) ([]artifactCacheFile, error) {
	var out []artifactCacheFile
	for _, target := range targets {
		rows, err := db.ArtifactCacheRowsForHash(database, target.sha, len(target.rows))
		if errors.Is(err, db.ErrArtifactCacheReferenceLimit) {
			out = append(out, artifactCacheFile{key: target.key, sha: target.sha, reason: err.Error()})
			continue
		}
		if err != nil {
			return nil, err
		}
		files, err := groupArtifactCacheRegistered(database, rows)
		if err != nil {
			return nil, err
		}
		out = append(out, files...)
	}
	return out, nil
}

func groupArtifactCacheRegistered(database *sql.DB, rows []db.Artifact) ([]artifactCacheFile, error) {
	files, err := groupArtifactCacheFilesMode(rows, false)
	if err != nil {
		return nil, err
	}
	for index, row := range rows {
		if row.StoredPath == "" {
			continue
		}
		duplicate := false
		for _, prior := range rows[:index] {
			if prior.StoredPath == row.StoredPath {
				duplicate = true
				break
			}
		}
		if duplicate {
			continue
		}
		covered, err := db.ArtifactCacheHasStoredAncestor(database, row.StoredPath)
		if err != nil {
			return nil, err
		}
		if covered {
			for i := range files {
				files[i].reason = "member of a resident directory body; directory retained"
			}
			break
		}
	}
	return files, nil
}

func artifactCacheInventory(database *sql.DB) ([]artifactCacheFile, error) {
	rows, err := db.ListAllArtifacts(database)
	if err != nil {
		return nil, err
	}
	return groupArtifactCacheFiles(rows)
}

type artifactCacheInode struct{ device, inode uint64 }

func cacheInode(info os.FileInfo) artifactCacheInode {
	stat := info.Sys().(*syscall.Stat_t)
	return artifactCacheInode{uint64(stat.Dev), uint64(stat.Ino)}
}

// groupArtifactCacheFiles builds the eviction inventory of the client cache
// root. It stats recorded stored paths, counts unregistered files too (they
// have no recorded client lineage, so they are retained, never removed), and
// marks shared-inode ambiguity so no target can remove bytes another lineage
// may still describe. A missing body is simply absent from the inventory. A
// client root that is not provably separate from producer snapshot storage
// yields an error, so no eviction is planned against it.
func groupArtifactCacheFiles(rows []db.Artifact) ([]artifactCacheFile, error) {
	return groupArtifactCacheFilesMode(rows, true)
}

func groupArtifactCacheFilesMode(rows []db.Artifact, walk bool) ([]artifactCacheFile, error) {
	root, err := artifacts.ArtifactCacheDir()
	if err != nil {
		return nil, err
	}
	if err := artifacts.ClientCacheIsolation(); err != nil {
		return nil, err
	}
	rootPrefix := root + string(filepath.Separator)
	cache, err := os.OpenRoot(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer cache.Close()
	byKey := make(map[string]*artifactCacheFile)
	byPath := make(map[string]*artifactCacheFile)
	var inventoryErrors []error
	storedOwners := make(map[string]struct{}, len(rows))
	for _, row := range rows {
		if row.StoredPath != "" {
			if stored, err := artifacts.CacheStoredName(row.StoredPath); err == nil {
				storedOwners[stored] = struct{}{}
			}
		}
	}
	group := func(key, sha string) *artifactCacheFile {
		f := byKey[key]
		if f == nil {
			f = &artifactCacheFile{key: key, sha: sha, infos: make(map[string]os.FileInfo)}
			byKey[key] = f
		}
		return f
	}
	addPath := func(f *artifactCacheFile, stored string) {
		if stored == "" {
			return
		}
		rel, err := artifacts.CacheStoredName(stored)
		if err != nil {
			inventoryErrors = append(inventoryErrors, err)
			return
		}
		info, err := cache.Lstat(rel)
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		if err != nil {
			inventoryErrors = append(inventoryErrors, fmt.Errorf("inspect %s: %w", rel, err))
			return
		}
		if info.IsDir() {
			f.reason = "resident directory body requires manual handling"
			return
		}
		if !info.Mode().IsRegular() {
			inventoryErrors = append(inventoryErrors, fmt.Errorf("cache entry %s is not a regular file", rel))
			return
		}
		p := filepath.Join(root, rel)
		if prior := byPath[p]; prior != nil && prior != f {
			prior.reason = "one cache path has inconsistent lineage"
			f.reason = prior.reason
		}
		byPath[p] = f
		if _, present := f.infos[p]; !present {
			f.paths = append(f.paths, p)
			f.infos[p] = info
		}
	}
	for _, row := range rows {
		key := row.SHA256
		if key == "" {
			key = "\x00unknown:" + row.StoredPath
		}
		f := group(key, row.SHA256)
		f.rows = append(f.rows, row)
		addPath(f, row.StoredPath)
	}
	var entries []fs.DirEntry
	if walk {
		entries, err = fs.ReadDir(cache.FS(), ".")
	}
	if err != nil {
		inventoryErrors = append(inventoryErrors, err)
	}
	for _, entry := range entries {
		id, parseErr := strconv.ParseInt(entry.Name(), 10, 64)
		if parseErr != nil || id <= 0 {
			continue
		}
		err := fs.WalkDir(cache.FS(), entry.Name(), func(rel string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() {
				return nil
			}
			p := filepath.Join(root, filepath.FromSlash(rel))
			if byPath[p] == nil {
				addPath(group("\x00orphan:"+rel, ""), filepath.FromSlash(rel))
			}
			return nil
		})
		if err != nil {
			inventoryErrors = append(inventoryErrors, err)
		}
	}
	owners := make(map[artifactCacheInode]*artifactCacheFile)
	for _, f := range byKey {
		seen := make(map[artifactCacheInode]bool)
		links := make(map[artifactCacheInode]uint64)
		for _, p := range f.paths {
			info := f.infos[p]
			inode := cacheInode(info)
			links[inode]++
			if prior := owners[inode]; prior != nil && prior != f {
				prior.reason = "shared inode has ambiguous or unknown lineage"
				f.reason = prior.reason
			}
			owners[inode] = f
			if !seen[inode] {
				f.size += info.Size()
				seen[inode] = true
			}
		}
		for _, info := range f.infos {
			if uint64(info.Sys().(*syscall.Stat_t).Nlink) > links[cacheInode(info)] {
				f.reason = "unindexed hardlink references remain"
			}
		}
		if len(f.rows) == 0 {
			f.reason = "unregistered file in the cache root; retained"
		}
		for _, path := range f.paths {
			stored := strings.TrimPrefix(path, rootPrefix)
			for parent := filepath.Dir(stored); parent != "."; parent = filepath.Dir(parent) {
				if _, covered := storedOwners[parent]; covered {
					f.reason = "member of a resident directory body; directory retained"
					break
				}
			}
		}
		sort.Strings(f.paths)
	}
	out := make([]artifactCacheFile, 0, len(byKey))
	for _, f := range byKey {
		out = append(out, *f)
	}
	return out, errors.Join(inventoryErrors...)
}

func artifactCachePhysicalSize(files []artifactCacheFile) int64 {
	var total int64
	seen := make(map[artifactCacheInode]bool)
	for _, f := range files {
		for _, info := range f.infos {
			inode := cacheInode(info)
			if !seen[inode] {
				seen[inode] = true
				total += info.Size()
			}
		}
	}
	return total
}

func sameArtifactCacheLineage(a, b []db.Artifact) bool {
	if len(a) != len(b) {
		return false
	}
	for i, row := range a {
		other := b[i]
		if row.ID != other.ID || row.JobID != other.JobID || !sameArtifactRunID(row.JobRunID, other.JobRunID) ||
			row.Name != other.Name || row.Path != other.Path || row.StoredPath != other.StoredPath ||
			row.SHA256 != other.SHA256 || row.SizeBytes != other.SizeBytes || row.CreatedAt != other.CreatedAt {
			return false
		}
	}
	return true
}

// evictArtifactCacheFile removes one planned group under the exclusive cache
// lock. The group must still have the same lineage and the same file
// snapshots (inode, size, mode, mtime, single link) it had when planned; any
// change means a capture republished in between, so the newer bytes stay.
// Removal is a metadata-only unlink: no remote or local body is read. Only
// stored_path residency is cleared; lineage, attempt identity, digest, size,
// and remote locators survive, so a later read recovers the exact attempt.
func evictArtifactCacheFile(root string, database *sql.DB, planned, current artifactCacheFile) (int64, error) {
	if current.reason != "" {
		return 0, errors.New(current.reason)
	}
	if !sameArtifactCacheLineage(planned.rows, current.rows) || len(planned.paths) != len(current.paths) {
		return 0, errors.New("cache references changed before eviction")
	}
	for i, local := range planned.paths {
		if local != current.paths[i] || !sameCacheFileSnapshot(planned.infos[local], current.infos[local]) {
			return 0, errors.New("local cache copy changed before eviction")
		}
	}
	cache, err := os.OpenRoot(root)
	if err != nil {
		return 0, err
	}
	defer cache.Close()
	var removed []string
	var reclaimed int64
	var failures []error
	for _, local := range planned.paths {
		rel, err := filepath.Rel(root, local)
		if err != nil {
			failures = append(failures, err)
			continue
		}
		info, err := cache.Lstat(rel)
		if errors.Is(err, os.ErrNotExist) {
			removed = append(removed, rel) // already evicted by the OS
			continue
		}
		if err != nil || !sameCacheFileSnapshot(planned.infos[local], info) {
			failures = append(failures, fmt.Errorf("cache path changed before removal %s: %v", rel, err))
			continue
		}
		if err := cache.Remove(rel); err != nil && !errors.Is(err, os.ErrNotExist) {
			failures = append(failures, fmt.Errorf("remove cache copy %s: %w", rel, err))
			continue
		}
		removed = append(removed, rel)
		reclaimed += info.Size()
	}
	// Bindings of this group whose bodies were already gone when the group
	// was re-inventoried under the lock are stale residency, not retention.
	for _, row := range current.rows {
		rel, err := artifacts.CacheStoredName(row.StoredPath)
		if err != nil {
			continue
		}
		if _, resident := current.infos[filepath.Join(root, rel)]; resident {
			continue
		}
		if _, err := cache.Lstat(rel); errors.Is(err, os.ErrNotExist) {
			removed = append(removed, rel)
		}
	}
	residencyErr := db.ClearArtifactCacheBindings(database, removed)
	if len(failures) == 0 && residencyErr == nil && planned.sha != "" {
		residencyErr = db.DeleteArtifactCacheAccess(database, planned.sha)
	}
	return reclaimed, errors.Join(append(failures, residencyErr)...)
}

func sameCacheFileSnapshot(expected, actual os.FileInfo) bool {
	if expected == nil || actual == nil || !expected.Mode().IsRegular() || !actual.Mode().IsRegular() {
		return false
	}
	before, beforeOK := expected.Sys().(*syscall.Stat_t)
	after, afterOK := actual.Sys().(*syscall.Stat_t)
	return beforeOK && afterOK && before.Nlink == 1 && after.Nlink == 1 &&
		os.SameFile(expected, actual) && expected.Size() == actual.Size() &&
		expected.Mode() == actual.Mode() && expected.ModTime().Equal(actual.ModTime())
}

// hashArtifactFile digests a body that a read or capture path is about to
// rely on. Eviction never calls it.
func hashArtifactFile(path string) (int64, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return 0, "", err
	}
	return n, fmt.Sprintf("%x", h.Sum(nil)), nil
}

func runIDValue(id *int64) int64 {
	if id == nil {
		return 0
	}
	return *id
}
