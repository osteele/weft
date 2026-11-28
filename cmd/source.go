package cmd

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/r2keys"
	srcsync "github.com/osteele/weft/internal/sync"
	"github.com/spf13/cobra"
)

var sourceCmd = &cobra.Command{
	Use:   "source",
	Short: "Inspect job source snapshots and execution provenance",
	Long: `Inspect the immutable source closure submitted for a job attempt.

Examples:
	weft source inspect wj1443
	weft source inspect wj1443 --json
  weft source ls wj1443
  weft source ls wj1443 scripts/
  weft source cat wj1443
  weft source cat wj1443 scripts/train.py
  weft source cat wj1443 --attempt 4 scripts/train.py`,
}

var sourceLsCmd = &cobra.Command{
	Use:     "ls <job-id> [prefix]",
	Aliases: []string{"list"},
	Short:   "List files in a job source snapshot",
	Args:    usageArgs(cobra.RangeArgs(1, 2)),
	RunE:    runSourceLs,
}

var sourceCatCmd = &cobra.Command{
	Use:   "cat <job-id> [path]",
	Short: "Print a file from a job source snapshot",
	Args:  usageArgs(cobra.RangeArgs(1, 2)),
	RunE:  runSourceCat,
}

var sourceDiffCmd = &cobra.Command{
	Use:   "diff <job-a> <job-b> [path]",
	Short: "Diff two job source snapshots",
	Args:  usageArgs(cobra.RangeArgs(2, 3)),
	RunE:  runSourceDiff,
}

var sourceInspectCmd = &cobra.Command{
	Use:   "inspect <job-id>",
	Short: "Inspect submitted and executed source identities",
	Args:  usageArgs(cobra.ExactArgs(1)),
	RunE:  runSourceInspect,
}

var (
	sourceAttempt  int
	sourceAttemptA int
	sourceAttemptB int
	sourceJSON     bool
	sourceReceiver bool
)

const sourceIOTimeout = 2 * time.Minute

func init() {
	rootCmd.AddCommand(sourceCmd)
	sourceCmd.AddCommand(sourceLsCmd)
	sourceCmd.AddCommand(sourceCatCmd)
	sourceCmd.AddCommand(sourceDiffCmd)
	sourceCmd.AddCommand(sourceInspectCmd)
	addSourceAttemptFlag(sourceLsCmd)
	addSourceAttemptFlag(sourceCatCmd)
	addSourceAttemptFlag(sourceInspectCmd)
	sourceInspectCmd.Flags().BoolVar(&sourceJSON, "json", false, "Emit versioned JSON")
	sourceInspectCmd.Flags().BoolVar(&sourceReceiver, "receiver", false, "Observe the latest attempt's stored inventory queue descriptor without syncing or staging")
	sourceDiffCmd.Flags().IntVar(&sourceAttemptA, "attempt-a", 0, "Use a specific attempt number for the first job (default: latest)")
	sourceDiffCmd.Flags().IntVar(&sourceAttemptB, "attempt-b", 0, "Use a specific attempt number for the second job (default: latest)")
}

func addSourceAttemptFlag(cmd *cobra.Command) {
	cmd.Flags().IntVar(&sourceAttempt, "attempt", 0, "Use a specific attempt number (default: latest)")
}

type sourceObjectStore interface {
	GetObject(context.Context, string) ([]byte, error)
	GetObjectReader(context.Context, string) (io.ReadCloser, error)
}

var newSourceStore = func() (sourceObjectStore, error) {
	client, err := newR2Client()
	if err != nil {
		return nil, err
	}
	return sourceTimeoutStore{sourceObjectStore: client, timeout: sourceIOTimeout}, nil
}

type sourceMapping struct {
	R2Key     string
	RemoteDir string
}

type resolvedJobSource struct {
	Job      *db.Job
	Attempt  db.JobAttempt
	Pin      *db.JobSourcePinMetadata
	Mapping  sourceMapping
	Manifest *cloud.AgentJob
}

func runSourceLs(cmd *cobra.Command, args []string) error {
	jobID, err := parseSingleJobID(args[0])
	if err != nil {
		return err
	}
	prefix := ""
	if len(args) == 2 {
		prefix = args[1]
	}

	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	job, attempt, pin, err := lookupJobSourcePin(database, jobID, sourceAttempt)
	if err != nil {
		return err
	}
	if pin != nil {
		client, err := newSourceStore()
		if err != nil {
			return err
		}
		return listPinnedSource(cmd.Context(), client, pin, prefix, cmd.OutOrStdout())
	}
	if attempt.LaunchID == nil {
		return fmt.Errorf("job %s attempt #%d has no immutable source inventory; legacy rsync attempts cannot be listed", ids.FormatJobID(jobID), attempt.AttemptNumber)
	}

	client, err := newSourceStore()
	if err != nil {
		return err
	}
	ctx := cmd.Context()

	source, err := resolveLegacyJobSource(ctx, client, job, attempt)
	if err != nil {
		return err
	}
	body, err := client.GetObjectReader(ctx, source.Mapping.R2Key)
	if err != nil {
		return fmt.Errorf("fetch source tarball from R2 key %s: %w", source.Mapping.R2Key, err)
	}
	defer body.Close()
	return listSourceTarball(body, prefix, cmd.OutOrStdout())
}

type sourceIdentityView struct {
	Kind   string `json:"identity_kind"`
	SHA256 string `json:"sha256"`
}

type sourceRootView struct {
	MountRel      string `json:"mount_rel"`
	MountBasename string `json:"mount_basename"`
	SHA256        string `json:"sha256"`
	R2Key         string `json:"r2_key"`
	SizeBytes     int64  `json:"size_bytes,omitempty"`
	BlobCount     int    `json:"blob_count,omitempty"`
}

// sourceReuseView is the inspect form of db.JobSourceReuseMetadata: the
// immediate origin of a closure adopted by `weft run --source-of`. Attempt
// and AttemptID are omitted when the origin was an unplaced job's
// submission-time record rather than an attempt's own record.
type sourceReuseView struct {
	JobID     string `json:"job_id"`
	Attempt   int    `json:"attempt,omitempty"`
	AttemptID int64  `json:"attempt_id,omitempty"`
}

type sourceInspection struct {
	APIVersion string                            `json:"api_version"`
	JobID      string                            `json:"job_id"`
	Attempt    int                               `json:"attempt"`
	Verdict    string                            `json:"verdict"`
	Submitted  *sourceIdentityView               `json:"submitted_source,omitempty"`
	ReusedFrom *sourceReuseView                  `json:"reused_from,omitempty"`
	Execution  *db.JobSourceExecutionMetadata    `json:"execution_source,omitempty"`
	Roots      []sourceRootView                  `json:"roots,omitempty"`
	Receiver   *opsqueue.QueuedSourceObservation `json:"queue_receiver,omitempty"`
}

func runSourceInspect(cmd *cobra.Command, args []string) error {
	jobID, err := parseSingleJobID(args[0])
	if err != nil {
		return err
	}
	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	job, attempt, source, err := lookupJobSourceMetadata(database, jobID, sourceAttempt)
	if err != nil {
		return err
	}
	view := inspectSourceMetadata(jobID, attempt, source)
	var receiverErr error
	if sourceReceiver {
		if job.LatestRunID == nil || *job.LatestRunID != attempt.ID {
			return fmt.Errorf("receiver inspection requires the current physical attempt")
		}
		view.Receiver, receiverErr = ops.InspectQueuedSource(job.Host, jobID, ops.TimeoutNormal.Duration())
		if view.Receiver == nil {
			view.Receiver = &opsqueue.QueuedSourceObservation{
				APIVersion: opsqueue.QueuedSourceObservationVersion,
				Host:       job.Host, JobID: jobID,
				Payload: opsqueue.RunnerPayloadState{Observation: opsqueue.ObservationUnknown, Detail: receiverErr.Error()},
			}
		}
		if view.Receiver.Payload.RunID != 0 && view.Receiver.Payload.RunID != attempt.ID {
			receiverErr = fmt.Errorf("receiver descriptor names physical attempt %d, not selected attempt %d", view.Receiver.Payload.RunID, attempt.ID)
		}
	}
	if sourceJSON {
		if err := json.NewEncoder(cmd.OutOrStdout()).Encode(view); err != nil {
			return err
		}
		return receiverErr
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Job:                %s attempt #%d\n", view.JobID, view.Attempt)
	fmt.Fprintf(cmd.OutOrStdout(), "Verdict:            %s\n", view.Verdict)
	if view.Submitted != nil {
		fmt.Fprintf(cmd.OutOrStdout(), "Submitted closure:  %s %s\n", view.Submitted.Kind, view.Submitted.SHA256)
	}
	if view.ReusedFrom != nil {
		if view.ReusedFrom.Attempt > 0 {
			fmt.Fprintf(cmd.OutOrStdout(), "Reused from:        %s attempt #%d\n", view.ReusedFrom.JobID, view.ReusedFrom.Attempt)
		} else {
			fmt.Fprintf(cmd.OutOrStdout(), "Reused from:        %s (submitted record)\n", view.ReusedFrom.JobID)
		}
	}
	if view.Execution != nil {
		fmt.Fprintf(cmd.OutOrStdout(), "Dispatch mode:      %s\n", view.Execution.DispatchMode)
		fmt.Fprintf(cmd.OutOrStdout(), "Executed identity:  %s %s\n", view.Execution.IdentityKind, view.Execution.DispatchedSHA256)
		fmt.Fprintf(cmd.OutOrStdout(), "Agent verification: %s", view.Execution.Verification)
		if view.Execution.VerifiedSHA256 != "" {
			fmt.Fprintf(cmd.OutOrStdout(), " %s", view.Execution.VerifiedSHA256)
		}
		if view.Execution.AgentVersion != "" {
			fmt.Fprintf(cmd.OutOrStdout(), " (agent %s)", view.Execution.AgentVersion)
		}
		fmt.Fprintln(cmd.OutOrStdout())
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Roots:              %d\n", len(view.Roots))
	for _, root := range view.Roots {
		fmt.Fprintf(cmd.OutOrStdout(), "  %s  %s  %s\n", root.MountRel, root.SHA256, root.R2Key)
	}
	if view.Receiver != nil {
		r := view.Receiver
		fmt.Fprintf(cmd.OutOrStdout(), "Queue receiver:     %s on %s, run %d, update %d, held=%t\n",
			r.Payload.Observation, r.Host, r.Payload.RunID, r.Payload.UpdateID, r.Payload.QueuedUpdateHeld)
		fmt.Fprintf(cmd.OutOrStdout(), "Receiver manifest:  %s\n", r.Payload.SourceManifestSHA256)
		fmt.Fprintf(cmd.OutOrStdout(), "Receiver command:   %s (submitted-command SHA-256)\n", r.Payload.CommandSHA256)
		fmt.Fprintf(cmd.OutOrStdout(), "Receiver observed:  %d, agent %s, protocol %d\n", r.ObservedAt, r.AgentVersion, r.QueueProtocolVersion)
	}
	return receiverErr
}

func lookupJobSourceMetadata(database *sql.DB, jobID int64, attemptNumber int) (*db.Job, db.JobAttempt, *db.JobSourceMetadata, error) {
	selection, err := lookupJobSourceSelection(database, jobID, attemptNumber)
	if err != nil {
		return nil, db.JobAttempt{}, nil, err
	}
	return selection.Job, selection.Attempt, selection.Source, nil
}

// jobSourceSelection is one resolved source record plus where it came from.
// FromAttempt is true only when Source is the selected attempt's own record;
// a job-row fallback (unplaced job, or a default-latest attempt that carries
// no source record) leaves it false so callers can report provenance
// honestly instead of attributing job-row intent to an attempt.
type jobSourceSelection struct {
	Job         *db.Job
	Attempt     db.JobAttempt
	Source      *db.JobSourceMetadata
	FromAttempt bool
}

// lookupJobSourceSelection applies the shared attempt-selection convention:
// attemptNumber 0 selects the latest non-abandoned attempt and may fall back
// to the job row's submission-time record; a positive attemptNumber selects
// exactly that attempt and never falls back to the job row.
func lookupJobSourceSelection(database *sql.DB, jobID int64, attemptNumber int) (jobSourceSelection, error) {
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return jobSourceSelection{}, fmt.Errorf("get job %s: %w", ids.FormatJobID(jobID), err)
	}
	if job == nil {
		return jobSourceSelection{}, fmt.Errorf("job %s not found", ids.FormatJobID(jobID))
	}
	attempts, err := db.ListAttempts(database, jobID)
	if err != nil {
		return jobSourceSelection{}, err
	}
	if len(attempts) == 0 {
		// Unplaced jobs (for example Studio drafts that never got a host)
		// record their submission-time source pin on the job row. That pin is
		// the only source identity such a job has, so serve it without an
		// attempt. An explicitly requested attempt number never falls back to
		// the job row.
		if attemptNumber == 0 && job.Metadata != nil {
			return jobSourceSelection{Job: job, Source: job.Metadata.Source}, nil
		}
		return jobSourceSelection{}, fmt.Errorf("job %s has no attempts", ids.FormatJobID(jobID))
	}
	attempt, err := selectAttemptFromList(attempts, attemptNumber)
	if err != nil {
		return jobSourceSelection{}, err
	}
	if attempt.Metadata != nil && attempt.Metadata.Source != nil {
		return jobSourceSelection{Job: job, Attempt: attempt, Source: attempt.Metadata.Source, FromAttempt: true}, nil
	}
	if attemptNumber == 0 && job.Metadata != nil {
		return jobSourceSelection{Job: job, Attempt: attempt, Source: job.Metadata.Source}, nil
	}
	return jobSourceSelection{Job: job, Attempt: attempt}, nil
}

// lookupJobSourcePin resolves the recorded, attempt-specific pinned source
// manifest for a job attempt. A nil pin means the record predates submit-time
// source pinning (or the requested historical attempt carries none), and the
// caller may fall back to the legacy bootstrap route.
func lookupJobSourcePin(database *sql.DB, jobID int64, attemptNumber int) (*db.Job, db.JobAttempt, *db.JobSourcePinMetadata, error) {
	job, attempt, sourceMeta, err := lookupJobSourceMetadata(database, jobID, attemptNumber)
	if err != nil {
		return nil, db.JobAttempt{}, nil, err
	}
	if sourceMeta == nil || sourceMeta.Pin == nil {
		return job, attempt, nil, nil
	}
	if len(sourceMeta.Pin.Roots) == 0 {
		return nil, db.JobAttempt{}, nil, fmt.Errorf("job %s attempt #%d has a pinned source manifest with no roots", ids.FormatJobID(jobID), attempt.AttemptNumber)
	}
	if err := validatePinnedRoots(sourceMeta.Pin); err != nil {
		return nil, db.JobAttempt{}, nil, fmt.Errorf("job %s attempt #%d: %w", ids.FormatJobID(jobID), attempt.AttemptNumber, err)
	}
	return job, attempt, sourceMeta.Pin, nil
}

func selectAttemptFromList(attempts []db.JobAttempt, attemptNumber int) (db.JobAttempt, error) {
	if attemptNumber == 0 {
		return attempts[0], nil
	}
	for _, attempt := range attempts {
		if attempt.AttemptNumber == attemptNumber {
			return attempt, nil
		}
	}
	return db.JobAttempt{}, fmt.Errorf("job %s has no attempt #%d", ids.FormatJobID(attempts[0].JobID), attemptNumber)
}

// validatePinnedRoots checks recorded pin root identities the same way cloud
// dispatch does (present R2 keys, safe unique mount basenames) so source
// inspection cannot be steered across roots or outside them by a bad record.
func validatePinnedRoots(pin *db.JobSourcePinMetadata) error {
	seen := make(map[string]struct{}, len(pin.Roots))
	for i, root := range pin.Roots {
		if strings.TrimSpace(root.R2Key) == "" {
			return fmt.Errorf("pinned source root %d (%s) has no R2 key", i, root.MountBasename)
		}
		if root.MountBasename == "" || root.MountBasename == "." || root.MountBasename == ".." || strings.ContainsAny(root.MountBasename, "/\\") {
			return fmt.Errorf("pinned source root %d has unsafe mount basename %q", i, root.MountBasename)
		}
		if _, dup := seen[root.MountBasename]; dup {
			return fmt.Errorf("pinned source manifest duplicates mount basename %q", root.MountBasename)
		}
		seen[root.MountBasename] = struct{}{}
	}
	return nil
}

// validateCompleteSourceClosure checks that a recorded source record is a
// complete immutable closure that a new job can adopt without consulting any
// working tree. It extends validatePinnedRoots with the same manifest
// contract the agent applies before materializing a pinned closure: lowercase
// SHA-256 root and blob identities, safe object keys and blob paths, unique
// blob paths, and a manifest hash that is exactly the hash of its ordered
// roots. It never infers completeness from a prior execution record.
func validateCompleteSourceClosure(source *db.JobSourceMetadata) error {
	if source == nil || source.Pin == nil {
		return fmt.Errorf("no recorded immutable source closure (legacy or unpinned submission)")
	}
	pin := source.Pin
	if strings.TrimSpace(pin.Hash) == "" || len(pin.Roots) == 0 {
		return fmt.Errorf("incomplete immutable source closure: pinned manifest has no hash or no roots")
	}
	if !isLowerSHA256Hex(pin.Hash) {
		return fmt.Errorf("incomplete immutable source closure: manifest hash %q is not a SHA-256", pin.Hash)
	}
	if source.Hash != "" && source.Hash != pin.Hash {
		return fmt.Errorf("inconsistent immutable source closure: recorded source hash %s differs from pinned manifest %s", source.Hash, pin.Hash)
	}
	if err := validatePinnedRoots(pin); err != nil {
		return fmt.Errorf("incomplete immutable source closure: %w", err)
	}
	identities := make([]dataplane.SourceManifestRoot, 0, len(pin.Roots))
	for i, root := range pin.Roots {
		if !isLowerSHA256Hex(root.Hash) {
			return fmt.Errorf("incomplete immutable source closure: pinned source root %d (%s) has no valid recorded hash", i, root.MountBasename)
		}
		if !sourceBlobRelPathSafe(root.R2Key) || strings.ContainsAny(root.R2Key, "\r\n") {
			return fmt.Errorf("incomplete immutable source closure: pinned source root %d (%s) has unsafe R2 key %q", i, root.MountBasename, root.R2Key)
		}
		paths := make(map[string]struct{}, len(root.Blobs))
		for j, blob := range root.Blobs {
			if !sourceBlobRelPathSafe(blob.R2Key) || strings.ContainsAny(blob.R2Key, "\r\n") {
				return fmt.Errorf("incomplete immutable source closure: root %s blob %d has unsafe R2 key %q", root.MountBasename, j, blob.R2Key)
			}
			if !sourceBlobRelPathSafe(blob.RelPath) {
				return fmt.Errorf("incomplete immutable source closure: root %s blob %d has unsafe relative path %q", root.MountBasename, j, blob.RelPath)
			}
			clean := path.Clean(blob.RelPath)
			if _, dup := paths[clean]; dup {
				return fmt.Errorf("incomplete immutable source closure: root %s duplicates blob path %q", root.MountBasename, clean)
			}
			paths[clean] = struct{}{}
			if !isLowerSHA256Hex(blob.SHA256) {
				return fmt.Errorf("incomplete immutable source closure: root %s blob %s has no valid SHA-256", root.MountBasename, blob.RelPath)
			}
		}
		identities = append(identities, dataplane.SourceManifestRoot{
			MountBasename: root.MountBasename,
			Hash:          root.Hash,
			R2Key:         root.R2Key,
			Blobs:         root.Blobs,
		})
	}
	actual, err := dataplane.SourceManifestSHA256(identities)
	if err != nil {
		return err
	}
	if actual != pin.Hash {
		return fmt.Errorf("inconsistent immutable source closure: manifest hash %s does not identify its recorded roots (%s)", pin.Hash, actual)
	}
	return nil
}

func isLowerSHA256Hex(value string) bool {
	if len(value) != sha256.Size*2 {
		return false
	}
	for _, r := range value {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

func inspectSourceMetadata(jobID int64, attempt db.JobAttempt, source *db.JobSourceMetadata) sourceInspection {
	view := sourceInspection{APIVersion: "weft.source.inspect.v1", JobID: ids.FormatJobID(jobID), Attempt: attempt.AttemptNumber, Verdict: db.SourceVerificationLegacyUnverifiable}
	if source == nil {
		return view
	}
	if origin := source.ReusedFrom; origin != nil {
		view.ReusedFrom = &sourceReuseView{JobID: ids.FormatJobID(origin.JobID), Attempt: origin.AttemptNumber, AttemptID: origin.AttemptID}
	}
	if source.Pin != nil {
		view.Submitted = &sourceIdentityView{Kind: db.SourceIdentityManifestV2, SHA256: source.Pin.Hash}
		for _, root := range source.Pin.Roots {
			view.Roots = append(view.Roots, sourceRootView{MountRel: root.MountRel, MountBasename: root.MountBasename, SHA256: root.Hash, R2Key: root.R2Key, SizeBytes: root.SizeBytes, BlobCount: len(root.Blobs)})
		}
	}
	if source.Execution == nil {
		if view.Submitted != nil {
			view.Verdict = db.SourceVerificationPending
		}
		return view
	}
	execution := *source.Execution
	view.Execution = &execution
	switch execution.Verification {
	case db.SourceVerificationMismatch, db.SourceVerificationObjectsUnavailable:
		view.Verdict = execution.Verification
	case db.SourceVerificationVerified:
		if view.Submitted != nil && execution.IdentityKind == view.Submitted.Kind && execution.DispatchedSHA256 == view.Submitted.SHA256 && execution.VerifiedSHA256 == view.Submitted.SHA256 {
			view.Verdict = db.SourceVerificationVerified
		}
	case db.SourceVerificationPending:
		view.Verdict = db.SourceVerificationPending
	}
	return view
}

func listPinnedSource(ctx context.Context, store sourceObjectStore, pin *db.JobSourcePinMetadata, prefix string, out io.Writer) error {
	prefix = cleanSourcePath(prefix)
	seen := make(map[string]struct{})
	var names []string
	for _, root := range pin.Roots {
		body, err := store.GetObjectReader(ctx, root.R2Key)
		if err != nil {
			return fmt.Errorf("fetch pinned source root from R2 key %s: %w", root.R2Key, err)
		}
		err = readSourceTarball(body, func(hdr *tar.Header, tr *tar.Reader) error {
			name := manifestSourcePath(root.MountRel, hdr.Name)
			if hdr.Typeflag == tar.TypeReg {
				_, _ = io.Copy(io.Discard, tr)
			}
			if sourcePathMatchesPrefix(name, prefix) {
				seen[name] = struct{}{}
			}
			return nil
		})
		closeErr := body.Close()
		if err != nil {
			return fmt.Errorf("list pinned source root %s: %w", root.R2Key, err)
		}
		if closeErr != nil {
			return closeErr
		}
		for _, blob := range root.Blobs {
			name := manifestSourcePath(root.MountRel, blob.RelPath)
			if sourcePathMatchesPrefix(name, prefix) {
				seen[name] = struct{}{}
			}
		}
	}
	for name := range seen {
		if name != "" {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	for _, name := range names {
		fmt.Fprintln(out, name)
	}
	return nil
}

func manifestSourcePath(mountRel, name string) string {
	name = cleanSourcePath(name)
	if mountRel == "" || mountRel == "." {
		return name
	}
	return path.Join(filepath.ToSlash(mountRel), name)
}

func sourcePathMatchesPrefix(name, prefix string) bool {
	return name != "" && (prefix == "" || name == prefix || strings.HasPrefix(name, prefix+"/"))
}

// pinnedRootForPath maps a manifest path — mount-relative, as printed by
// `weft source ls` — to the pin root that provides it, plus the path relative
// to that root. The most specific mount prefix wins when roots overlap.
func pinnedRootForPath(pin *db.JobSourcePinMetadata, target string) (*db.JobSourcePinRootMetadata, string, bool) {
	target = cleanSourcePath(target)
	if target == "" {
		return nil, "", false
	}
	var best *db.JobSourcePinRootMetadata
	bestPrefixLen := -1
	bestRel := ""
	for i := range pin.Roots {
		root := &pin.Roots[i]
		prefix := cleanSourcePath(root.MountRel)
		var rel string
		switch {
		case prefix == "":
			rel = target
		case target == prefix:
			rel = ""
		case strings.HasPrefix(target, prefix+"/"):
			rel = target[len(prefix)+1:]
		default:
			continue
		}
		if best == nil || len(prefix) > bestPrefixLen {
			best, bestPrefixLen, bestRel = root, len(prefix), rel
		}
	}
	return best, bestRel, best != nil
}

// pinnedSideTargetPath maps a diff target into one side's extracted tree. The
// second result is false when the side's pin has no root covering the target.
func pinnedSideTargetPath(sideDir string, pin *db.JobSourcePinMetadata, target string) (string, bool) {
	if pin == nil {
		// Legacy snapshots extract one flat tarball per side.
		return filepath.Join(sideDir, "main", filepath.FromSlash(target)), true
	}
	if target == "" {
		return sideDir, true
	}
	root, rel, ok := pinnedRootForPath(pin, target)
	if !ok {
		return "", false
	}
	return filepath.Join(sourceDiffRootDir(sideDir, root), filepath.FromSlash(rel)), true
}

// catPinnedSource prints one file from the recorded pin. Detached blobs are
// streamed straight from their content-addressed keys; files inside a root are
// streamed from that root's tarball. Only the containing root is fetched, and
// the scan stops once the target has been streamed.
func catPinnedSource(ctx context.Context, store sourceObjectStore, pin *db.JobSourcePinMetadata, target string, out io.Writer) error {
	target = cleanSourcePath(target)
	if target == "" {
		return fmt.Errorf("source path is required")
	}
	root, _, ok := pinnedRootForPath(pin, target)
	if !ok {
		return fmt.Errorf("source path %q not found", target)
	}
	for _, blob := range root.Blobs {
		if manifestSourcePath(root.MountRel, blob.RelPath) != target {
			continue
		}
		return catSourceBlob(ctx, store, blob.RelPath, blob.R2Key, blob.SHA256, out)
	}
	body, err := store.GetObjectReader(ctx, root.R2Key)
	if err != nil {
		return fmt.Errorf("fetch pinned source root from R2 key %s: %w", root.R2Key, err)
	}
	defer body.Close()
	return catPinnedRootFile(body, root.MountRel, target, out)
}

func catSourceBlob(ctx context.Context, store sourceObjectStore, relPath, r2Key, sha256Hex string, out io.Writer) error {
	if !sourceBlobRelPathSafe(relPath) {
		return fmt.Errorf("pinned source blob %q has an unsafe relative path", relPath)
	}
	body, err := store.GetObjectReader(ctx, r2Key)
	if err != nil {
		return fmt.Errorf("fetch pinned source blob %s from R2 key %s: %w", relPath, r2Key, err)
	}
	defer body.Close()
	if strings.TrimSpace(sha256Hex) == "" {
		_, err = io.Copy(out, body)
		return err
	}
	hash := sha256.New()
	if _, err := io.Copy(io.MultiWriter(out, hash), body); err != nil {
		return fmt.Errorf("read pinned source blob %s: %w", relPath, err)
	}
	if got := hex.EncodeToString(hash.Sum(nil)); got != strings.ToLower(sha256Hex) {
		return fmt.Errorf("pinned source blob %s has SHA-256 %s, want %s", relPath, got, strings.ToLower(sha256Hex))
	}
	return nil
}

// extractPinnedSourceSnapshot materializes logical roots in a neutral diff
// namespace, independent of checkout basenames. Root data stays separate from
// the synthetic namespace so source filenames cannot collide with its labels.
func extractPinnedSourceSnapshot(ctx context.Context, store sourceObjectStore, pin *db.JobSourcePinMetadata, dir string) error {
	if err := validatePinnedRoots(pin); err != nil {
		return err
	}
	seen := make(map[string]struct{}, len(pin.Roots))
	for i := range pin.Roots {
		rootDir := sourceDiffRootDir(dir, &pin.Roots[i])
		if _, exists := seen[rootDir]; exists {
			return fmt.Errorf("pinned source manifest duplicates logical mount %q", pin.Roots[i].MountRel)
		}
		seen[rootDir] = struct{}{}
		if err := extractPinnedSourceRoot(ctx, store, &pin.Roots[i], rootDir); err != nil {
			return err
		}
	}
	return nil
}

// extractPinnedSideForDiff extracts one diff side from a recorded pin. With a
// target path, only the root that provides the target is fetched: the rest of
// the closure cannot affect a single-path diff.
func extractPinnedSideForDiff(ctx context.Context, store sourceObjectStore, pin *db.JobSourcePinMetadata, dir string, target string) error {
	if target == "" {
		return extractPinnedSourceSnapshot(ctx, store, pin, dir)
	}
	if err := validatePinnedRoots(pin); err != nil {
		return err
	}
	root, _, ok := pinnedRootForPath(pin, target)
	if !ok {
		// No root covers this target. The caller reports the source job
		// whose pin cannot provide the requested path.
		return nil
	}
	return extractPinnedSourceRoot(ctx, store, root, sourceDiffRootDir(dir, root))
}

func sourceDiffRootDir(dir string, root *db.JobSourcePinRootMetadata) string {
	mount := path.Clean(filepath.ToSlash(root.MountRel))
	if mount == "." {
		return filepath.Join(dir, "main")
	}
	// Escaping keeps parent-relative and nested mounts inside this diff side
	// while retaining their logical identity rather than a checkout basename.
	return filepath.Join(dir, "roots", url.PathEscape(mount))
}

func extractPinnedSourceRoot(ctx context.Context, store sourceObjectStore, root *db.JobSourcePinRootMetadata, rootDir string) error {
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		return fmt.Errorf("create source root %s: %w", root.MountBasename, err)
	}
	body, err := store.GetObjectReader(ctx, root.R2Key)
	if err != nil {
		return fmt.Errorf("fetch pinned source root from R2 key %s: %w", root.R2Key, err)
	}
	extractErr := srcsync.ExtractTarballReader(body, rootDir)
	closeErr := body.Close()
	if extractErr != nil {
		return fmt.Errorf("extract pinned source root %s: %w", root.MountBasename, extractErr)
	}
	if closeErr != nil {
		return closeErr
	}
	if err := writePinnedSourceBlobs(ctx, store, root, rootDir); err != nil {
		return fmt.Errorf("materialize source root %s blobs: %w", root.MountBasename, err)
	}
	return nil
}

func writePinnedSourceBlobs(ctx context.Context, store sourceObjectStore, root *db.JobSourcePinRootMetadata, rootDir string) error {
	for _, blob := range root.Blobs {
		if !sourceBlobRelPathSafe(blob.RelPath) {
			return fmt.Errorf("pinned source blob %q has an unsafe relative path", blob.RelPath)
		}
		target := filepath.Join(rootDir, filepath.FromSlash(path.Clean(blob.RelPath)))
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return fmt.Errorf("prepare blob %s: %w", blob.RelPath, err)
		}
		body, err := store.GetObjectReader(ctx, blob.R2Key)
		if err != nil {
			return fmt.Errorf("fetch pinned source blob %s from R2 key %s: %w", blob.RelPath, blob.R2Key, err)
		}
		hash := sha256.New()
		f, err := os.Create(target)
		if err != nil {
			body.Close()
			return fmt.Errorf("write blob %s: %w", blob.RelPath, err)
		}
		_, copyErr := io.Copy(io.MultiWriter(f, hash), body)
		closeErr := body.Close()
		fileErr := f.Close()
		if copyErr != nil {
			return fmt.Errorf("write blob %s: %w", blob.RelPath, copyErr)
		}
		if closeErr != nil {
			return fmt.Errorf("read blob %s: %w", blob.RelPath, closeErr)
		}
		if fileErr != nil {
			return fmt.Errorf("close blob %s: %w", blob.RelPath, fileErr)
		}
		if want := strings.TrimSpace(blob.SHA256); want != "" {
			if got := hex.EncodeToString(hash.Sum(nil)); got != strings.ToLower(want) {
				return fmt.Errorf("pinned source blob %s has SHA-256 %s, want %s", blob.RelPath, got, strings.ToLower(want))
			}
		}
	}
	return nil
}

// sourceBlobRelPathSafe mirrors the worker-side blob path guard: blob paths
// are slash-separated and must stay inside their source root.
func sourceBlobRelPathSafe(relPath string) bool {
	clean := path.Clean(relPath)
	return relPath != "" && clean != "." && !path.IsAbs(clean) && clean != ".." && !strings.HasPrefix(clean, "../")
}

func runSourceCat(cmd *cobra.Command, args []string) error {
	jobID, err := parseSingleJobID(args[0])
	if err != nil {
		return err
	}

	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	client, err := newSourceStore()
	if err != nil {
		return err
	}
	ctx := cmd.Context()

	source, err := resolveJobSource(ctx, database, client, jobID, sourceAttempt)
	if err != nil {
		return err
	}

	targetPath, err := sourceCatTargetPath(source.Job, args)
	if err != nil {
		return err
	}
	if source.Pin != nil {
		return catPinnedSource(ctx, client, source.Pin, targetPath, cmd.OutOrStdout())
	}

	body, err := client.GetObjectReader(ctx, source.Mapping.R2Key)
	if err != nil {
		return fmt.Errorf("fetch source tarball from R2 key %s: %w", source.Mapping.R2Key, err)
	}
	defer body.Close()
	return catSourceTarballFile(body, targetPath, cmd.OutOrStdout())
}

// sourceCatTargetPath resolves the file to print: an explicit path argument,
// or the single source file referenced by the job command.
func sourceCatTargetPath(job *db.Job, args []string) (string, error) {
	if len(args) == 2 {
		return args[1], nil
	}
	candidates := inferCommandSourcePaths(job.Command)
	switch len(candidates) {
	case 0:
		return "", fmt.Errorf("could not infer source file from command %q; pass an explicit path", job.Command)
	case 1:
		return candidates[0], nil
	default:
		return "", fmt.Errorf("command references multiple source files (%s); pass an explicit path", strings.Join(candidates, ", "))
	}
}

func runSourceDiff(cmd *cobra.Command, args []string) error {
	aID, err := parseSingleJobID(args[0])
	if err != nil {
		return err
	}
	bID, err := parseSingleJobID(args[1])
	if err != nil {
		return err
	}
	target := ""
	if len(args) == 3 {
		target = cleanSourcePath(args[2])
	}

	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	client, err := newSourceStore()
	if err != nil {
		return err
	}
	ctx := cmd.Context()

	aSource, err := resolveJobSource(ctx, database, client, aID, sourceAttemptA)
	if err != nil {
		return err
	}
	bSource, err := resolveJobSource(ctx, database, client, bID, sourceAttemptB)
	if err != nil {
		return err
	}
	aPin, bPin := aSource.Pin, bSource.Pin

	tmp, err := os.MkdirTemp("", "weft-source-diff-*")
	if err != nil {
		return fmt.Errorf("create temp dir: %w", err)
	}
	defer os.RemoveAll(tmp)

	aDir := filepath.Join(tmp, "a")
	bDir := filepath.Join(tmp, "b")
	if err := os.MkdirAll(filepath.Join(aDir, "main"), 0o755); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(bDir, "main"), 0o755); err != nil {
		return err
	}
	aLabel := ids.FormatJobID(aSource.Job.ID)
	bLabel := ids.FormatJobID(bSource.Job.ID)
	if aPin != nil {
		if err := extractPinnedSideForDiff(ctx, client, aPin, aDir, target); err != nil {
			return fmt.Errorf("extract %s pinned source: %w", aLabel, err)
		}
	} else if err := extractSourceSnapshot(ctx, client, aSource.Mapping.R2Key, filepath.Join(aDir, "main")); err != nil {
		return fmt.Errorf("extract %s source %s: %w", aLabel, aSource.Mapping.R2Key, err)
	}
	if bPin != nil {
		if err := extractPinnedSideForDiff(ctx, client, bPin, bDir, target); err != nil {
			return fmt.Errorf("extract %s pinned source: %w", bLabel, err)
		}
	} else if err := extractSourceSnapshot(ctx, client, bSource.Mapping.R2Key, filepath.Join(bDir, "main")); err != nil {
		return fmt.Errorf("extract %s source %s: %w", bLabel, bSource.Mapping.R2Key, err)
	}

	left := aDir
	right := bDir
	if target != "" {
		if aPin != nil || bPin != nil {
			var leftOK, rightOK bool
			left, leftOK = pinnedSideTargetPath(aDir, aPin, target)
			right, rightOK = pinnedSideTargetPath(bDir, bPin, target)
			if !leftOK || !rightOK {
				uncovered := aLabel
				if leftOK {
					uncovered = bLabel
				}
				return fmt.Errorf("source path %q is not covered by snapshot %s", target, uncovered)
			}
		} else {
			left = filepath.Join(aDir, "main", filepath.FromSlash(target))
			right = filepath.Join(bDir, "main", filepath.FromSlash(target))
		}
	}
	return runRecursiveDiff(cmd.OutOrStdout(), left, right, aLabel, bLabel, target)
}

func parseSingleJobID(raw string) (int64, error) {
	jobIDs, err := ParseJobIDs([]string{raw})
	if err != nil {
		return 0, err
	}
	if len(jobIDs) != 1 {
		return 0, fmt.Errorf("expected one job ID, got %d", len(jobIDs))
	}
	return jobIDs[0], nil
}

// resolveJobSource resolves the immutable source snapshot for one attempt.
// A recorded pin is the authority whenever present: the bootstrap script and
// campaign manifest are consulted only for records that predate pinning.
func resolveJobSource(ctx context.Context, database *sql.DB, store sourceObjectStore, jobID int64, attemptNumber int) (*resolvedJobSource, error) {
	job, attempt, pin, err := lookupJobSourcePin(database, jobID, attemptNumber)
	if err != nil {
		return nil, err
	}
	if pin != nil {
		return &resolvedJobSource{Job: job, Attempt: attempt, Pin: pin}, nil
	}
	return resolveLegacyJobSource(ctx, store, job, attempt)
}

// resolveLegacyJobSource keeps the supported bootstrap route for attempts
// without a recorded pin: the launch bootstrap script lists the source
// tarballs it staged, and the campaign manifest matches a job to one of them.
func resolveLegacyJobSource(ctx context.Context, store sourceObjectStore, job *db.Job, attempt db.JobAttempt) (*resolvedJobSource, error) {
	jobID := job.ID
	if attempt.LaunchID == nil {
		return nil, fmt.Errorf("job %s attempt #%d has no source tarball; source inspection is only available for cloud attempts", ids.FormatJobID(jobID), attempt.AttemptNumber)
	}

	launchID := *attempt.LaunchID
	bootstrapKey := r2keys.BootstrapScript(launchID)
	bootstrapData, err := store.GetObject(ctx, bootstrapKey)
	if err != nil {
		return nil, fmt.Errorf("fetch bootstrap script from R2 key %s: %w", bootstrapKey, err)
	}
	sources, err := parseBootstrapSources(string(bootstrapData))
	if err != nil {
		return nil, fmt.Errorf("parse bootstrap script %s: %w", bootstrapKey, err)
	}
	if len(sources) == 0 {
		return nil, fmt.Errorf("bootstrap script %s contains no source tarball mappings", bootstrapKey)
	}

	agentJob, _ := fetchCampaignAgentJob(ctx, store, launchID, jobID, attempt.ID)
	if agentJob != nil {
		if mapping, ok := sourceForRemoteDir(sources, agentJob.Dir); ok {
			return &resolvedJobSource{Job: job, Attempt: attempt, Mapping: mapping, Manifest: agentJob}, nil
		}
	}

	if len(sources) == 1 {
		return &resolvedJobSource{Job: job, Attempt: attempt, Mapping: sources[0], Manifest: agentJob}, nil
	}

	if agentJob == nil {
		return nil, fmt.Errorf("could not match job %s attempt #%d to one of %d source tarballs; campaign manifest %s did not contain the job", ids.FormatJobID(jobID), attempt.AttemptNumber, len(sources), r2keys.CampaignManifest(launchID))
	}
	return nil, fmt.Errorf("could not match job directory %q to one of %d source tarballs in bootstrap %s", agentJob.Dir, len(sources), bootstrapKey)
}

func fetchCampaignAgentJob(ctx context.Context, store sourceObjectStore, launchID, jobID, attemptID int64) (*cloud.AgentJob, error) {
	manifestKey := r2keys.CampaignManifest(launchID)
	data, err := store.GetObject(ctx, manifestKey)
	if err != nil {
		return nil, err
	}
	var manifest cloud.CampaignManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, fmt.Errorf("parse campaign manifest %s: %w", manifestKey, err)
	}

	var fallback *cloud.AgentJob
	for i := range manifest.Jobs {
		job := &manifest.Jobs[i]
		if job.ID != jobID {
			continue
		}
		if job.RunID == attemptID {
			return job, nil
		}
		if fallback == nil {
			fallback = job
		}
	}
	return fallback, nil
}

var sourceCopyRe = regexp.MustCompile(`rclone copyto "r2:\$R2_BUCKET/([^"]+)" /tmp/src\.tar\.gz && tar xzf /tmp/src\.tar\.gz -C ("(?:\\.|[^"])*")`)

func parseBootstrapSources(script string) ([]sourceMapping, error) {
	var sources []sourceMapping
	for _, match := range sourceCopyRe.FindAllStringSubmatch(script, -1) {
		remoteDir, err := strconv.Unquote(match[2])
		if err != nil {
			return nil, fmt.Errorf("unquote remote source dir %s: %w", match[2], err)
		}
		sources = append(sources, sourceMapping{
			R2Key:     match[1],
			RemoteDir: remoteDir,
		})
	}
	return sources, nil
}

func sourceForRemoteDir(sources []sourceMapping, remoteDir string) (sourceMapping, bool) {
	remoteDir = cleanSourcePath(remoteDir)
	for _, source := range sources {
		if cleanSourcePath(source.RemoteDir) == remoteDir {
			return source, true
		}
	}
	return sourceMapping{}, false
}

func listSourceTarball(r io.Reader, prefix string, out io.Writer) error {
	prefix = cleanSourcePath(prefix)
	return readSourceTarball(r, func(hdr *tar.Header, tr *tar.Reader) error {
		name := cleanSourcePath(hdr.Name)
		if prefix != "" && name != prefix && !strings.HasPrefix(name, prefix+"/") {
			if hdr.Typeflag == tar.TypeReg {
				_, _ = io.Copy(io.Discard, tr)
			}
			return nil
		}
		if name != "" {
			fmt.Fprintln(out, name)
		}
		return nil
	})
}

// errSourceTargetStreamed stops a tarball scan as soon as the requested file
// has been fully copied, so a large archive is not read to the end just to
// report its remaining entries.
var errSourceTargetStreamed = errors.New("source target streamed")

func catSourceTarballFile(r io.Reader, target string, out io.Writer) error {
	return catTarballFileNamed(r, "", target, out)
}

// catPinnedRootFile prints one file from a pinned root tarball, matching tar
// entries against the mount-relative manifest path of the target.
func catPinnedRootFile(r io.Reader, mountRel, target string, out io.Writer) error {
	return catTarballFileNamed(r, mountRel, target, out)
}

func catTarballFileNamed(r io.Reader, mountRel, target string, out io.Writer) error {
	target = cleanSourcePath(target)
	if target == "" {
		return fmt.Errorf("source path is required")
	}

	var foundNonRegular bool
	err := readSourceTarball(r, func(hdr *tar.Header, tr *tar.Reader) error {
		name := manifestSourcePath(mountRel, hdr.Name)
		if name != target {
			if hdr.Typeflag == tar.TypeReg {
				_, _ = io.Copy(io.Discard, tr)
			}
			return nil
		}
		if hdr.Typeflag != tar.TypeReg {
			foundNonRegular = true
			return nil
		}
		if _, err := io.Copy(out, tr); err != nil {
			return err
		}
		if foundNonRegular {
			// Preserve the legacy verdict for archives that carry a
			// duplicate non-regular entry under the same name.
			return nil
		}
		return errSourceTargetStreamed
	})
	if errors.Is(err, errSourceTargetStreamed) {
		return nil
	}
	if err != nil {
		return err
	}
	if foundNonRegular {
		return fmt.Errorf("source path %q is not a regular file", target)
	}
	return fmt.Errorf("source path %q not found", target)
}

func readSourceTarball(r io.Reader, visit func(*tar.Header, *tar.Reader) error) error {
	gr, err := gzip.NewReader(r)
	if err != nil {
		return fmt.Errorf("create gzip reader: %w", err)
	}
	defer gr.Close()

	tr := tar.NewReader(gr)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read tar header: %w", err)
		}
		if err := visit(hdr, tr); err != nil {
			return err
		}
	}
}

func extractSourceSnapshot(ctx context.Context, store sourceObjectStore, key, dir string) error {
	body, err := store.GetObjectReader(ctx, key)
	if err != nil {
		return fmt.Errorf("fetch source tarball from R2 key %s: %w", key, err)
	}
	defer body.Close()
	return srcsync.ExtractTarballReader(body, dir)
}

func runRecursiveDiff(out io.Writer, left, right, leftLabel, rightLabel, target string) error {
	args := []string{"-ruN", left, right}
	cmd := exec.Command("diff", args...)
	data, err := cmd.CombinedOutput()
	text := string(data)
	if target != "" {
		leftLabel += "/" + target
		rightLabel += "/" + target
	}
	text = strings.ReplaceAll(text, left, leftLabel)
	text = strings.ReplaceAll(text, right, rightLabel)
	if text != "" {
		fmt.Fprint(out, text)
	}
	if err == nil {
		fmt.Fprintln(out, "No source differences.")
		return nil
	}
	if exitErr, ok := err.(*exec.ExitError); ok && exitErr.ExitCode() == 1 {
		return nil
	}
	return fmt.Errorf("run diff: %w", err)
}

var commandSourceExts = []string{".py", ".sh", ".bash", ".R", ".jl"}

func inferCommandSourcePaths(command string) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, token := range strings.Fields(command) {
		candidate := strings.Trim(token, `"'`)
		candidate = strings.TrimRight(candidate, `;:,`)
		if candidate == "" || strings.HasPrefix(candidate, "-") || strings.Contains(candidate, "=") {
			continue
		}
		ext := path.Ext(candidate)
		if !slices.Contains(commandSourceExts, ext) {
			continue
		}
		candidate = cleanSourcePath(candidate)
		if candidate == "" {
			continue
		}
		if _, ok := seen[candidate]; ok {
			continue
		}
		seen[candidate] = struct{}{}
		out = append(out, candidate)
	}
	return out
}

func cleanSourcePath(raw string) string {
	raw = strings.TrimSpace(raw)
	raw = strings.TrimPrefix(raw, "./")
	raw = strings.TrimPrefix(raw, "/")
	if raw == "" || raw == "." {
		return ""
	}
	return path.Clean(raw)
}
