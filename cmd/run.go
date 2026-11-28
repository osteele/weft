package cmd

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/google/uuid"
	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/bidding"
	"github.com/osteele/weft/internal/blockreason"
	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/edge"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/localmutate"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/runner"
	srcsync "github.com/osteele/weft/internal/sync"
	"github.com/osteele/weft/internal/workdir"
	toml "github.com/pelletier/go-toml"
	"github.com/spf13/cobra"
)

var runCmd = &cobra.Command{
	Use:   "run [flags] <command>",
	Short: "Queue a job on a remote host",
	Long: `Queue a job for managed execution on a remote host.

If --host is omitted, automatic placement selects the best host based on
GPU constraints (--gpu, --gpu-class, --gpu-mem), RAM constraints, and data
locality (--input). --cpu-mem is workload RAM and receives 2 GiB placement
headroom unless --cpu-mem-strict; --host-mem is a reported-capacity floor
with no headroom.

Examples:
  weft run 'python train.py'                           # Auto-place on best host
  weft run --gpu nvidia 'python train.py'              # Any NVIDIA GPU
  weft run --gpu nvidia>=24GB 'python train.py'        # 24+ GB capacity and conservative live gate
  weft run --gpu 'nvidia>=24GB' --gpu-mem 8 'python train.py' # Independent capacity + illustrative workload reservation
  weft run --gpu ampere+ 'python train.py'             # Ampere or newer
  weft run --gpu a100 'python train.py'                # Place on A100 host
  weft run --gpu-class a100 --gpu-mem 60 'python ...'  # Separate flags still work
  weft run --host cool30 'python train.py'              # Explicit host
  weft run -m "Training" --host cool30 'python train.py'
  weft run --after wj42 'python eval.py'                # Run after job wj42
  weft run --source-of wj42 'python eval.py'            # Reuse wj42's submitted source closure
  weft run --wait --host cool30 'python train.py'       # Queue and wait for completion
  weft run -f --host cool30 'python train.py'           # Queue and follow log output`,
	Args: usageArgs(func(cmd *cobra.Command, args []string) error {
		// --kill mode: no positional args needed (host is looked up from the job)
		if strings.TrimSpace(runKillJobIDRaw) != "" {
			return nil
		}
		// An explicit `--` separator means every following token forms the
		// command (e.g. `weft run uv run x.py -- --flag`); the host comes only
		// from --host in that form, so any positional count is acceptable.
		dashed := cmd.ArgsLenAtDash() >= 0
		// --from mode: 0 args (copies from source job) or a command override.
		if strings.TrimSpace(runFromRaw) != "" {
			if len(args) > 1 && !dashed {
				return fmt.Errorf("--from accepts at most one positional argument (command override)")
			}
			return nil
		}
		if dashed {
			if len(args) == 0 {
				return fmt.Errorf("requires <command> argument")
			}
			return nil
		}
		// Normal mode: command, or the legacy/documented <host> <command> form.
		if len(args) == 1 {
			return nil
		}
		if len(args) == 2 && runHost == "" {
			return nil
		}
		if len(args) == 2 {
			return fmt.Errorf("cannot use both --host and positional host")
		}
		return fmt.Errorf("requires <command> argument")
	}),
	RunE: runRun,
}

var (
	runHost                     string
	runHostPlacementIntentFile  string
	runDir                      string
	runDescription              string
	runProject                  string
	runDraft                    bool
	runSubmitterSessionOverride string
	runFollow                   bool
	runWait                     bool
	runNoWait                   bool // explicit no-op flag for tooling compatibility
	runKillJobID                int64
	runKillJobIDRaw             string
	runFrom                     int64
	runFromRaw                  string
	runEnvVars                  []string
	runTags                     []string
	runNoScriptTags             bool
	runAfter                    []int64
	runAfterRaw                 []string
	runDependsOnRaw             []string
	runAfterAny                 []int64
	runAfterAnyRaw              []string
	runGPU                      string
	runAffinity                 []string
	runDistinctGroup            string
	runGPUCount                 int
	runGPUMem                   int
	runGPUMemMax                int
	runGPUMemStrict             bool
	runInterconnect             string
	runPlatform                 string
	runCPUCores                 int
	runCPUReserve               int
	runSetupPolicy              string
	runCPUMem                   int
	runCPUMemStrict             bool
	runHostMem                  int
	runDiskGB                   int
	runDiskMaxGB                int
	runRuntimeDiskGB            int
	runGPUClass                 string
	runCUDADriverMin            string
	runProvider                 string
	runRunpodCloudType          string
	runMaxHourlyRate            string
	runMaxSpend                 string
	runMaxTime                  string
	runWallTime                 string
	runAllocationCheckpoint     string
	runAllocationCheckpointWait string
	runGPUIdleTimeout           string
	runStdoutSilenceTimeout     string
	runDuplicateRunRisk         string
	runGracePeriod              string
	runMinSurvival              float64
	runInputs                   []string
	runNoAutoInputs             bool
	runOutputs                  []string
	runProduces                 []string
	runNeeds                    []string
	runAttrs                    []string
	runAttributes               map[string]string
	runDryRun                   bool
	runNoSync                   bool
	runNoVerify                 bool
	runIfOnline                 bool
	runJSON                     bool
	runAgent                    string
	runCapabilities             []string
	runIdempotencyKey           string
	runHFToken                  bool
	runHFTokenFrom              string
	runSecretVars               []string
	runPayloads                 []string
	// runPublicationCaptureTokens carries repeated
	// --publication-capture-token values: opaque durable origin proofs minted
	// by `weft fence use` sessions (or other native external producers) for
	// original origins outside this working tree. They are admission
	// evidence, not a bypass: the store validates and binds each sealed
	// reference when the job row is recorded.
	runPublicationCaptureTokens []string

	submitJobsToInstanceFunc = campaign.SubmitJobsToInstance
)

const defaultGPUMemGB = opsqueue.DefaultGPUMemGB

const (
	runCloudReuseAckWaitTimeout  = 250 * time.Millisecond
	runCloudReuseAckPollInterval = 50 * time.Millisecond
	runAutoPlacementWaitTimeout  = 2 * time.Second
	runAutoPlacementPollInterval = 100 * time.Millisecond
)

var validateRentalJobImageFunc = campaign.ValidateJobImageAvailability
var pinRunSourceSnapshotFunc = pinRunSourceSnapshot
var evaluateRunPlacementFunc = placement.Evaluate
var buildRunPlacementR2Client = buildR2Client
var buildRunDependencyOnPremSource = func(r2Client *r2.Client) placement.CandidateSource {
	return &placement.OnPremSource{R2Client: r2Client}
}
var syncRunHostFunc = ops.SyncHost

// Tests replace these process-exiting boundaries, not job statuses or receipts.
var waitForRunJobCompletionFunc = waitForQueuedJobCompletion
var followRunJobFunc = followQueuedJob

type runPayloadDeclaration struct {
	Name string
	Path string
}

// runPayloadObjectStore publishes admission payloads. Identity checks use
// HEAD (size and single-part ETag) and, when the ETag cannot decide, a
// streamed SHA-256 of the existing object; existence alone never counts.
type runPayloadObjectStore interface {
	artifacts.PayloadRemote
	PutObject(context.Context, string, io.Reader, string) error
}

var buildRunPayloadObjectStore = func() (runPayloadObjectStore, error) {
	cfg, err := config.Load()
	if err != nil {
		return nil, err
	}
	client, err := buildR2Client(cfg)
	if err != nil || client == nil {
		// Untyped nil so the caller's "R2 is not configured" guard fires;
		// a nil *r2.Client in the interface would not compare equal to nil.
		return nil, err
	}
	return client, nil
}

func parseRunPayloadDeclarations(values []string) ([]runPayloadDeclaration, error) {
	seen := make(map[string]struct{}, len(values))
	out := make([]runPayloadDeclaration, 0, len(values))
	for _, value := range values {
		name, sourcePath, ok := strings.Cut(value, "=")
		if !ok || strings.TrimSpace(sourcePath) == "" {
			return nil, fmt.Errorf("--payload %q must use NAME=PATH", value)
		}
		name = strings.TrimSpace(name)
		if err := artifacts.ValidatePayloadName(name); err != nil {
			return nil, fmt.Errorf("--payload: %w", err)
		}
		if _, exists := seen[name]; exists {
			return nil, fmt.Errorf("--payload: duplicate name %q", name)
		}
		seen[name] = struct{}{}
		out = append(out, runPayloadDeclaration{Name: name, Path: sourcePath})
	}
	return out, nil
}

// captureRunPayloads captures each declaration into this operation's owned
// staging, publishes it to R2 with verified identity, and releases the stage
// before returning, on success and on every failure path. Submission is not
// archival: the job is accepted only after its packet is durable in R2, so
// the transient stage is never an accepted packet's custody and a failed
// pre-acceptance stage is disposable without any upload. The returned
// StoredPath is a locator only; it carries no residency promise.
//
// After the declarations, one bounded nonblocking collection pass reclaims
// staging that earlier crashed operations abandoned. Its problems are
// warnings on warn; they never fail or alter this submission.
func captureRunPayloads(ctx context.Context, database *sql.DB, warn io.Writer, declarations []runPayloadDeclaration) ([]db.JobPayload, error) {
	if len(declarations) == 0 {
		return nil, nil
	}
	store, err := buildRunPayloadObjectStore()
	if err != nil {
		return nil, fmt.Errorf("prepare payload storage: %w", err)
	}
	if store == nil {
		return nil, fmt.Errorf("prepare payload storage: R2 is not configured")
	}
	defer runPayloadStagingSweep(ctx, database, store, warn)
	payloads := make([]db.JobPayload, 0, len(declarations))
	for _, declaration := range declarations {
		payload, err := captureAndPublishRunPayload(ctx, store, declaration, warn)
		if err != nil {
			return nil, err
		}
		payloads = append(payloads, payload)
	}
	sort.Slice(payloads, func(i, j int) bool { return payloads[i].Name < payloads[j].Name })
	return payloads, nil
}

// resolveRunPayloads applies --payload as a complete replacement for inherited
// payloads. Without explicit declarations, --from reuses the donor's
// content-addressed R2 objects after verifying each immutable identity.
func resolveRunPayloads(ctx context.Context, database *sql.DB, donorJobID int64, declarations []runPayloadDeclaration, warn io.Writer) ([]db.JobPayload, error) {
	if len(declarations) > 0 {
		return captureRunPayloads(ctx, database, warn, declarations)
	}
	if donorJobID <= 0 {
		return nil, nil
	}
	payloads, err := db.ListJobPayloads(ctx, database, donorJobID)
	if err != nil {
		return nil, fmt.Errorf("read payloads from donor job %d: %w", donorJobID, err)
	}
	if len(payloads) == 0 {
		return nil, nil
	}
	store, err := buildRunPayloadObjectStore()
	if err != nil {
		return nil, fmt.Errorf("verify donor payloads in R2: %w", err)
	}
	if store == nil {
		return nil, fmt.Errorf("verify donor payloads in R2: R2 is not configured")
	}
	for _, payload := range payloads {
		if err := artifacts.ValidatePayloadName(payload.Name); err != nil {
			return nil, fmt.Errorf("donor job %d has invalid payload metadata: %w", donorJobID, err)
		}
		if payload.SizeBytes < 0 || payload.SHA256 == "" || payload.R2Key == "" {
			return nil, fmt.Errorf("donor job %d payload %q has incomplete identity metadata", donorJobID, payload.Name)
		}
		state, _, verifyErr := artifacts.VerifyRemotePayload(ctx, store, payload.R2Key, artifacts.PayloadIdentity{Size: payload.SizeBytes, SHA256: payload.SHA256}, 0)
		if verifyErr != nil {
			return nil, fmt.Errorf("verify donor job %d payload %q at %s: %w", donorJobID, payload.Name, payload.R2Key, verifyErr)
		}
		if state != artifacts.RemotePayloadVerified {
			return nil, fmt.Errorf("verify donor job %d payload %q at %s: expected %d bytes with SHA-256 %s, remote object is %s", donorJobID, payload.Name, payload.R2Key, payload.SizeBytes, payload.SHA256, state)
		}
	}
	return payloads, nil
}

func captureAndPublishRunPayload(ctx context.Context, store runPayloadObjectStore, declaration runPayloadDeclaration, warn io.Writer) (db.JobPayload, error) {
	stage, err := artifacts.CapturePayloadStage(declaration.Path)
	if err != nil {
		return db.JobPayload{}, fmt.Errorf("capture --payload %s=%s: %w", declaration.Name, declaration.Path, err)
	}
	// Only this operation's unique stage is ever removed here: never the
	// source file, and never another capture of the same content.
	defer func() {
		if releaseErr := stage.Release(); releaseErr != nil && warn != nil {
			fmt.Fprintf(warn, "Warning: payload %q staging was not removed: %v (the next payload operation or `weft artifact payload prune --apply` reclaims it)\n", declaration.Name, releaseErr)
		}
	}()
	key := r2keys.NamedAsset(stage.SHA256)
	if err := publishRunPayloadStage(ctx, store, stage, key, declaration.Name); err != nil {
		return db.JobPayload{}, err
	}
	return db.JobPayload{
		Name: declaration.Name, StoredPath: stage.StoredPath, SizeBytes: stage.Size,
		SHA256: stage.SHA256, R2Key: key,
	}, nil
}

// publishRunPayloadStage makes key hold exactly the stage's bytes. A
// verified existing object is reused; an absent object is uploaded; an
// existing object with different bytes is replaced (the key is content
// addressed, so the stage's verified bytes are the correct ones). An
// undecidable check fails the submission rather than guessing.
func publishRunPayloadStage(ctx context.Context, store runPayloadObjectStore, stage *artifacts.PayloadStage, key, name string) error {
	state, _, err := artifacts.VerifyRemotePayload(ctx, store, key, stage.Identity(), 0)
	switch state {
	case artifacts.RemotePayloadVerified:
		_ = stage.MarkPublished()
		return nil
	case artifacts.RemotePayloadAbsent, artifacts.RemotePayloadMismatch:
	default:
		return fmt.Errorf("check payload %q in R2: %w", name, err)
	}
	file, err := os.Open(stage.Path)
	if err != nil {
		return fmt.Errorf("open captured payload %q: %w", name, err)
	}
	uploadErr := store.PutObject(ctx, key, file, "application/octet-stream")
	closeErr := file.Close()
	if uploadErr != nil {
		return fmt.Errorf("upload payload %q: %w", name, uploadErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close payload %q: %w", name, closeErr)
	}
	// A completed PutObject is positive publication evidence.
	_ = stage.MarkPublished()
	return nil
}

// runPayloadStagingSweep is the bounded cleanup an accumulating payload
// operation pays. Busy collectors and retained entries are silent; only
// real failures are surfaced, as warnings.
func runPayloadStagingSweep(ctx context.Context, database *sql.DB, remote artifacts.PayloadRemote, warn io.Writer) {
	report, err := artifacts.SweepPayloadStaging(ctx, database, remote)
	reportPayloadSweepProblems(warn, report, err)
}

func reportPayloadSweepProblems(warn io.Writer, report *artifacts.PayloadCollectReport, err error) {
	if warn == nil {
		return
	}
	if err != nil {
		fmt.Fprintf(warn, "Warning: payload staging cleanup skipped: %v\n", err)
		return
	}
	for _, entry := range report.ErrorEntries() {
		fmt.Fprintf(warn, "Warning: payload staging cleanup: %s: %s: %s\n", entry.Path, entry.Reason, entry.Detail)
	}
	if report != nil && report.CursorError != "" {
		fmt.Fprintf(warn, "Warning: payload staging cleanup progress not saved: %s\n", report.CursorError)
	}
}

func requireRunPayloadMatch(database *sql.DB, jobID int64, submitted []db.JobPayload) error {
	existing, err := db.ListJobPayloads(context.Background(), database, jobID)
	if err != nil {
		return err
	}
	if len(existing) != len(submitted) {
		return fmt.Errorf("idempotency key already belongs to job %d with different payloads", jobID)
	}
	for i := range existing {
		if existing[i].Name != submitted[i].Name || existing[i].SizeBytes != submitted[i].SizeBytes || existing[i].SHA256 != submitted[i].SHA256 {
			return fmt.Errorf("idempotency key already belongs to job %d with different payload %q", jobID, submitted[i].Name)
		}
	}
	return nil
}

type cloudReuseSubmitOutcome int

const (
	cloudReuseSubmitFailed cloudReuseSubmitOutcome = iota
	cloudReuseAckReceived
	cloudReuseAckNotObserved
)

func submitJobToCloudReuse(database *sql.DB, r2Client *r2.Client, instanceID int64, job *db.Job) (cloudReuseSubmitOutcome, time.Duration, error) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), runCloudReuseAckWaitTimeout)
	defer cancel()
	ctx = controlplane.WithGraceAckPollInterval(ctx, runCloudReuseAckPollInterval)

	result, err := submitJobsToInstanceFunc(ctx, database, r2Client, instanceID, []*db.Job{job})
	duration := time.Since(start)
	if err == nil && len(result.SubmittedJobIDs) == 1 && result.SubmittedJobIDs[0] == job.ID {
		return cloudReuseAckReceived, duration, nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return cloudReuseAckNotObserved, duration, nil
	}
	if err == nil {
		err = db.ErrJobCanceled
	}
	return cloudReuseSubmitFailed, duration, err
}

func trySubmitJobToGraceReuse(cmd *cobra.Command, database *sql.DB, jobID int64) (bool, error) {
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return false, fmt.Errorf("load queued job %s: %w", ids.FormatJobID(jobID), err)
	}
	if job == nil || !job.IsUnplacedQueued() {
		return false, nil
	}
	inst, matchedJob, err := findGraceRetryCandidate(database, job, time.Now())
	if err != nil {
		return false, err
	}
	if inst == nil {
		return false, nil
	}

	r2Client, err := newR2ClientFromConfig()
	if err != nil {
		fmt.Fprintf(os.Stderr, "warning: found warm instance %s from failed job %s, but cannot submit automatically: %v\n",
			ids.FormatInstanceID(inst.ID), ids.FormatJobID(matchedJob.ID), err)
		return false, nil
	}

	outcome, _, err := submitJobToCloudReuse(database, r2Client, inst.ID, job)
	if err != nil {
		if errors.Is(err, db.ErrJobCanceled) {
			return false, err
		}
		fmt.Fprintf(os.Stderr, "warning: found warm instance %s from failed job %s, but automatic submit failed: %v\n",
			ids.FormatInstanceID(inst.ID), ids.FormatJobID(matchedJob.ID), err)
		return false, nil
	}
	switch outcome {
	case cloudReuseAckReceived:
		if !runJSON {
			fmt.Fprintf(cmd.OutOrStdout(), "Job %s accepted and assigned to warm instance %s\n",
				ids.FormatJobID(jobID), ids.FormatInstanceID(inst.ID))
			printRunSubmissionExpectation(cmd.Context(), cmd.OutOrStdout(), database, jobID)
		}
		return true, nil
	case cloudReuseAckNotObserved:
		fmt.Fprintf(os.Stderr, "warning: warm instance %s did not acknowledge job %s before the short submit timeout; continuing with normal placement\n",
			ids.FormatInstanceID(inst.ID), ids.FormatJobID(jobID))
		return false, nil
	default:
		return false, nil
	}
}

func findGraceRetryCandidate(database *sql.DB, job *db.Job, now time.Time) (*db.Launch, *db.Job, error) {
	if job == nil || job.WorkingDir == "" || job.Command == "" {
		return nil, nil, nil
	}
	launches, err := db.ListLaunches(database)
	if err != nil {
		return nil, nil, fmt.Errorf("list launches: %w", err)
	}
	var bestLaunch *db.Launch
	var bestJob *db.Job
	for _, inst := range launches {
		if !launchInActiveGrace(inst, now) {
			continue
		}
		jobs, err := db.GetLaunchJobsIncludingAttempts(database, inst.ID)
		if err != nil {
			return nil, nil, fmt.Errorf("list jobs for %s: %w", ids.FormatInstanceID(inst.ID), err)
		}
		for _, prior := range jobs {
			if !matchesGraceRetryJob(job, prior) {
				continue
			}
			if bestLaunch == nil || graceCandidateNewer(inst, bestLaunch) {
				bestLaunch = inst
				bestJob = prior
			}
		}
	}
	return bestLaunch, bestJob, nil
}

func launchInActiveGrace(inst *db.Launch, now time.Time) bool {
	if inst == nil || inst.Status != db.LaunchStatusGrace {
		return false
	}
	if inst.GraceDeadline == nil {
		return true
	}
	return *inst.GraceDeadline > now.Unix()
}

func graceCandidateNewer(a, b *db.Launch) bool {
	if a == nil {
		return false
	}
	if b == nil {
		return true
	}
	aStarted, bStarted := int64(0), int64(0)
	if a.GraceStartedAt != nil {
		aStarted = *a.GraceStartedAt
	}
	if b.GraceStartedAt != nil {
		bStarted = *b.GraceStartedAt
	}
	if aStarted != bStarted {
		return aStarted > bStarted
	}
	return a.ID > b.ID
}

func matchesGraceRetryJob(job, prior *db.Job) bool {
	if job == nil || prior == nil {
		return false
	}
	if prior.Status != db.StatusFailed {
		return false
	}
	if job.WorkingDir == "" || prior.WorkingDir == "" || job.WorkingDir != prior.WorkingDir {
		return false
	}
	return sameRetryCommandShape(job.Command, prior.Command)
}

func sameRetryCommandShape(a, b string) bool {
	a = strings.TrimSpace(a)
	b = strings.TrimSpace(b)
	if a == "" || b == "" {
		return false
	}
	if a == b {
		return true
	}
	aScripts := normalizedPythonScripts(a)
	bScripts := normalizedPythonScripts(b)
	return len(aScripts) == 1 && len(bScripts) == 1 && aScripts[0] == bScripts[0]
}

func normalizedPythonScripts(command string) []string {
	scripts := dataloc.ExtractPythonScripts(command)
	for i, script := range scripts {
		scripts[i] = filepath.Clean(strings.Trim(script, `"'`))
	}
	return scripts
}

type draftRunParams struct {
	Config           *config.Config
	Host             string
	WorkingDir       string
	Command          string
	SetupPolicy      string
	Description      string
	ProjectName      string
	EnvVars          []string
	SecretImports    []pendingSecretImport
	Tags             []string
	GPU              string
	GPUClass         string
	GPUMemGB         *int
	GPUMemMaxGB      *int
	MaxComputeCap    string
	SubmitterSession string
	CLIOverrides     *db.CLIResourceOverrides
	Inputs           []string
	Payloads         []db.JobPayload
	BestEffortInputs []string
	Outputs          []string
	OutputDirs       []string
	Produces         []string
	Needs            []string
	Disk             *db.JobDiskMetadata
	Source           *db.JobSourceMetadata
	// Publication carries the submit-time sealed capture references for the
	// captured source; RecordDraftJob binds them with the initial INSERT.
	Publication                 *db.PublicationAdmissionMetadata
	Attributes                  map[string]string
	WallTimeSeconds             int
	AllocationCheckpoint        *dataplane.AllocationCheckpointSpec
	GPUIdleTimeoutSeconds       *int
	StdoutSilenceTimeoutSeconds *int
	// InputsReplacedByCLI records the submission's explicit --input
	// replacement of the script's PEP 723 inputs; see db.JobMetadata.
	InputsReplacedByCLI bool
	// AutoInputsSuppressed records the submission's explicit --no-auto-inputs
	// suppression of fresh inference; see db.JobMetadata.
	AutoInputsSuppressed bool
	// DuplicateRunRisk is the job's own duplicate-run-risk policy; empty
	// leaves the global setting in charge. See db.JobMetadata.
	DuplicateRunRisk db.JobDuplicateRunRisk
}

func recordDraftRunJob(cmd *cobra.Command, database *sql.DB, params draftRunParams) error {
	importLock, err := acquireSecretStoreLockForImports(params.SecretImports)
	if err != nil {
		return fmt.Errorf("import env-sourced secrets: %w", err)
	}
	defer importLock.Close()
	metadata := &db.JobMetadata{
		Source:                      params.Source,
		WallTimeSeconds:             params.WallTimeSeconds,
		AllocationCheckpoint:        params.AllocationCheckpoint,
		GPUIdleTimeoutSeconds:       params.GPUIdleTimeoutSeconds,
		StdoutSilenceTimeoutSeconds: params.StdoutSilenceTimeoutSeconds,
		InputsReplacedByCLI:         params.InputsReplacedByCLI,
		AutoInputsSuppressed:        params.AutoInputsSuppressed,
		DuplicateRunRisk:            params.DuplicateRunRisk,
	}
	jobID, err := ops.RecordDraftJob(database, ops.QueueJobParams{
		Host:             params.Host,
		WorkingDir:       params.WorkingDir,
		Command:          params.Command,
		SetupPolicy:      params.SetupPolicy,
		Description:      params.Description,
		Project:          params.ProjectName,
		EnvVars:          params.EnvVars,
		Tags:             params.Tags,
		GPU:              params.GPU,
		GPUClass:         params.GPUClass,
		GPUMemGB:         params.GPUMemGB,
		GPUMemMaxGB:      params.GPUMemMaxGB,
		Inputs:           params.Inputs,
		Payloads:         params.Payloads,
		BestEffortInputs: params.BestEffortInputs,
		Outputs:          params.Outputs,
		OutputDirs:       params.OutputDirs,
		Produces:         params.Produces,
		Needs:            params.Needs,
		Disk:             params.Disk,
		Attributes:       params.Attributes,
		Metadata:         metadata,
		CLIOverrides:     params.CLIOverrides,
		MaxComputeCap:    params.MaxComputeCap,
		SubmitterSession: effectiveSubmitterSession(params.SubmitterSession),
		Publication:      params.Publication,
	})
	if err != nil {
		return fmt.Errorf("record draft job: %w", err)
	}
	backend := ""
	if params.Config != nil && params.Host != "" {
		backend = params.Config.HostBackend(params.Host)
	}
	if err := db.SetJobBackend(database, jobID, backend); err != nil {
		return fmt.Errorf("set job backend: %w", err)
	}

	if _, err := importSecretBatch(params.SecretImports); err != nil {
		if deleteErr := db.DeleteJob(database, jobID); deleteErr != nil {
			return errors.Join(fmt.Errorf("import env-sourced secrets: %w", err), fmt.Errorf("delete draft job after import failure: %w", deleteErr))
		}
		return fmt.Errorf("import env-sourced secrets: %w", err)
	}
	w := cmd.OutOrStdout()
	if params.Host != "" {
		fmt.Fprintf(w, "Draft job #%d saved for %s\n\n", jobID, params.Host)
	} else {
		fmt.Fprintf(w, "Draft job #%d saved\n\n", jobID)
	}
	fmt.Fprintf(w, "  Working dir: %s\n", params.WorkingDir)
	fmt.Fprintf(w, "  Command: %s\n", params.Command)
	if params.Description != "" {
		fmt.Fprintf(w, "  Description: %s\n", params.Description)
	}
	if err := printRunPayloadReceipt(w, database, jobID); err != nil {
		return err
	}
	return nil
}

func init() {
	rootCmd.AddCommand(runCmd)

	runCmd.Flags().StringVarP(&runHost, "host", "H", "", "Remote host to run on (default: auto-place)")
	runCmd.Flags().StringVar(&runHostPlacementIntentFile, "host-placement-intent", "", "Immutable versioned original host-pool intent JSON")
	runCmd.Flags().BoolVar(&runDraft, "draft", false, "Create the job in draft status without contacting remote hosts")
	runCmd.Flags().StringVarP(&runDir, "directory", "C", "", "Working directory (default: current directory path; alias: --dir)")
	runCmd.Flags().StringVar(&runProject, "project", "", "Project name (default: repo root name for the working directory)")
	runCmd.Flags().StringVarP(&runDescription, "message", "m", "", "Description of the job")
	runCmd.Flags().StringVar(&runSubmitterSessionOverride, "submitter-session", "", "Opaque submitter session recorded for lifecycle routing (default: detect from environment)")
	runCmd.Flags().StringVarP(&runDescription, "description", "d", "", "[deprecated: use -m] Description of the job")
	runCmd.Flags().MarkHidden("description")
	runCmd.Flags().BoolVarP(&runFollow, "follow", "f", false, "Follow log output after starting")
	runCmd.Flags().StringVar(&runKillJobIDRaw, "kill", "", "Kill a job by ID (synonym for 'weft kill')")
	runCmd.Flags().StringVar(&runFromRaw, "from", "", "Copy settings from existing job ID before running")
	addRunSourceOfFlags()
	runCmd.Flags().StringSliceVarP(&runEnvVars, "env", "e", nil, "Environment variable (VAR=value), can be repeated")
	addSecretEnvFlags(runCmd, &runHFToken, &runHFTokenFrom, &runSecretVars)
	runCmd.Flags().StringSliceVar(&runTags, "tag", nil, "Tag to attach to the job (can be repeated). Reserved tags: 'exclusive' runs alone; 'benchmark-isolation' waits for system-wide idle; 'rental' skips local placement; 'inventory' blocks rental placement; 'interruptible' allows interruptible cloud placement ('preemptible' is accepted as a synonym)")
	runCmd.Flags().BoolVar(&runNoScriptTags, "no-script-tags", false, "Do not infer tags (including interruptible) from script metadata")
	runCmd.Flags().StringArrayVar(&runAfterRaw, "after", nil, "Start job after every specified job succeeds; repeat for multiple prerequisites (implies --queue)")
	runCmd.Flags().StringArrayVar(&runDependsOnRaw, "depends-on", nil, "Alias for --after; repeatable and accumulates with --after (implies --queue)")
	runCmd.Flags().StringArrayVar(&runAfterAnyRaw, "after-any", nil, "Start job after every specified job completes, success or failure; repeat for multiple prerequisites (implies --queue)")
	runCmd.Flags().StringArrayVar(&runAffinity, "affinity", nil, "Pin this job to the Vast.ai physical machine of a machine ID, instance (wi...), or job (wj...); repeatable and comma-separated")
	runCmd.Flags().StringVar(&runDistinctGroup, "distinct-group", "", "Require jobs with this opaque key to use different provider physical machines")
	runCmd.Flags().StringVar(&runGPU, "gpu", "", "GPU constraint: class, generation, or family (e.g., a100, ampere+, nvidia); append >=NGB for memory (e.g., nvidia>=24GB); 'cpu' requests no GPU")
	runCmd.Flags().IntVar(&runGPUCount, "gpus", 0, "Exact number of GPUs to expose on one host or rental instance")
	runCmd.Flags().IntVar(&runGPUMem, "gpu-mem", 0, "Workload VRAM reservation per device in GiB (+2 GiB headroom by default); combine with --gpu 'nvidia>=24GB' for an independent physical capacity floor")
	runCmd.Flags().IntVar(&runGPUMemMax, "gpu-mem-max", 0, "Maximum GPU memory in GB per device (rejects instances with more VRAM)")
	runCmd.Flags().BoolVar(&runGPUMemStrict, "gpu-mem-strict", false, "Use exact gpu-mem matching without default safety headroom")
	runCmd.Flags().StringVar(&runInterconnect, "interconnect", "", "Multi-GPU interconnect requirement: any, pcie, nvlink (present), or nvlink-uniform (every GPU pair)")
	runCmd.Flags().StringVar(&runPlatform, "platform", "", "Required workload OS/architecture (e.g. linux/amd64 or darwin/arm64)")
	runCmd.Flags().Bool("nvlink-required", false, "Alias for --interconnect=nvlink")
	runCmd.Flags().Bool("same-host", false, "Require all requested GPUs on one host (default for --gpus)")
	runCmd.Flags().IntVar(&runCPUCores, "cpu-cores", 0, "Minimum effective CPU cores/vCPUs for rental placement")
	runCmd.Flags().IntVar(&runCPUMem, "cpu-mem", 0, "Minimum workload RAM in GiB; placement adds 2 GiB headroom unless --cpu-mem-strict")
	runCmd.Flags().BoolVar(&runCPUMemStrict, "cpu-mem-strict", false, "Use exact cpu-mem matching without the default 2 GiB workload headroom")
	runCmd.Flags().IntVar(&runHostMem, "host-mem", 0, "Minimum reported host RAM capacity in GiB (no headroom)")
	runCmd.Flags().IntVar(&runCPUReserve, "cpu-reserve", 0, "Per-job CPU reservation in cores, normalized on the destination host (e.g. 2 reserves 2 of the host's cores)")
	runCmd.Flags().StringVar(&runSetupPolicy, "setup", "", "Environment ownership: omit to auto-detect target-project setup, or \"none\" when the job owns its environment (e.g. installed workers)")
	runCmd.Flags().IntVar(&runDiskGB, "disk", 0, "Rental instance disk floor in GB")
	runCmd.Flags().IntVar(&runRuntimeDiskGB, "runtime-disk", 0, "Extra rental scratch/cache disk headroom in GB")
	runCmd.Flags().IntVar(&runDiskMaxGB, "disk-max", 0, "Cap the estimated rental disk at this many GB (may lower the request below the estimate)")
	runCmd.Flags().StringVar(&runGPUClass, "gpu-class", "", "GPU class or generation (e.g., a100, ampere, ampere+); '+' means that generation or newer")
	runCmd.Flags().StringVar(&runCUDADriverMin, "cuda-driver-min", "", "Minimum NVIDIA driver CUDA support required (e.g., 12.4, 12.8, hopper, blackwell). Filters cloud offers by cuda_max_good; the parallel PEP 723 key is `min-cuda` / `cuda-driver-min`")
	runCmd.Flags().StringVar(&runCUDADriverMin, "min-cuda", "", "Alias for --cuda-driver-min")
	_ = runCmd.Flags().MarkHidden("min-cuda")
	runCmd.Flags().StringVar(&runProvider, "provider", "", "Cloud provider for rental placement (vastai or runpod)")
	runCmd.Flags().StringVar(&runRunpodCloudType, "runpod-cloud-type", "", "RunPod cloud type for rental placement: community or secure")
	runCmd.Flags().StringVar(&runMaxHourlyRate, "max-hourly-rate", "", "Maximum rental offer rate in USD per hour; 0 clears")
	runCmd.Flags().StringVar(&runMaxSpend, "max-spend", "", "Maximum attributed rental spend for this logical job across attempts in USD; 0 clears")
	runCmd.Flags().StringVar(&runMaxTime, "max-time", "", "Maximum rental lifetime (for example, 3h); 0 clears")
	runCmd.Flags().StringVar(&runWallTime, "wall-time", "", "Maximum job wall-clock time including setup (for example, 2h); 0 clears")
	runCmd.Flags().StringVar(&runAllocationCheckpoint, "allocation-checkpoint", "", "Freeze this relative artifact after successful completion and hold the same GPU allocation for explicit admission")
	runCmd.Flags().StringVar(&runAllocationCheckpointWait, "allocation-checkpoint-wait", "2m", "Maximum checkpoint decision wait, bounded by the original rental lifetime")
	runCmd.Flags().StringVar(&runGPUIdleTimeout, "gpu-idle-timeout", "", "Kill the job after this much all-GPU-idle time (for example, 45m); 0/off disables; default picks by host cost")
	runCmd.Flags().StringVar(&runStdoutSilenceTimeout, "stdout-silence-timeout", "", "Kill the job after this much log silence (for example, 40m); 0/off disables; default picks by host cost")
	runCmd.Flags().StringVar(&runDuplicateRunRisk, "duplicate-run-risk", "", "This job's policy when its host becomes unobservable: accept (re-place it, may run twice) or avoid (keep it in place); default is [autopilot] duplicate_run_risk")
	runCmd.Flags().StringVar(&runGracePeriod, "grace-period", "", "Keep a failed rental alive for this duration; 0 disables, default clears")
	runCmd.Flags().Float64Var(&runMinSurvival, "min-survival", 0.4, "Minimum Weft learned end-to-end survival probability (0-1; 0 disables; distinct from provider reliability)")
	runCmd.Flags().BoolVar(&runWait, "wait", false, "Wait for job to complete before returning")
	runCmd.Flags().BoolVar(&runNoWait, "no-wait", false, "Don't wait for job (default behavior, for explicit acknowledgment)")
	runCmd.Flags().StringSliceVar(&runInputs, "input", nil, "Input data asset (e.g., hf:EleutherAI/pythia-160m), can be repeated")
	runCmd.Flags().BoolVar(&runNoAutoInputs, "no-auto-inputs", false, "Skip auto-detected HF inputs; declared inputs remain required")
	runCmd.Flags().StringSliceVar(&runOutputs, "output", nil, "Output data asset (e.g., checkpoint:llama-ft-v1), can be repeated")
	runCmd.Flags().StringSliceVar(&runProduces, "produces", nil, "Artifact path this job produces (repeatable, e.g., output/model.pt or output/model.pt:100)")
	runCmd.Flags().StringSliceVar(&runNeeds, "needs", nil, "Artifact path:version this job needs (repeatable, e.g., output/model.pt:100)")
	runCmd.Flags().StringArrayVar(&runPayloads, "payload", nil, "Immutable input artifact NAME=PATH (repeatable)")
	runCmd.Flags().StringArrayVar(&runPublicationCaptureTokens, "publication-capture-token", nil, "Opaque durable origin proof from `weft fence use --kind capture` for an original source outside this tree (repeatable)")
	runCmd.Flags().StringArrayVar(&runAttrs, "attr", nil, "Opaque client attribute KEY=VALUE recorded on the job and never read by weft (repeatable, at most 32; keys match ^[a-z][a-z0-9_.-]{0,63}$, values are 1-256 bytes of UTF-8 without control characters)")
	runCmd.Flags().BoolVar(&runDryRun, "dry-run", false, "Show placement scores without submitting the job")
	runCmd.Flags().BoolVar(&runNoVerify, "no-verify", false, "Skip pre-submit hooks and source-snapshot checks")
	runCmd.Flags().BoolVar(&runNoSync, "no-sync", false, "Record the job without pushing it to its host now; the daemon dispatches it on its next pass (the source snapshot is still pinned)")
	runCmd.Flags().BoolVar(&runIfOnline, "if-online", false, "Submit immediately to an online inventory host, or create no job")
	runCmd.Flags().BoolVar(&runIfOnline, "no-queue", false, "Alias for --if-online")
	runCmd.Flags().BoolVar(&runJSON, "json", false, "Print a versioned JSON submission receipt")
	runCmd.Flags().StringVar(&runAgent, "agent", "", "Require an authenticated agent CLI, e.g. claude or codex; shorthand for --require-capability agent:<name>")
	runCmd.Flags().StringSliceVar(&runCapabilities, "require-capability", nil, "Require a host capability label; can be repeated")
	runCmd.Flags().StringVar(&runIdempotencyKey, "idempotency-key", "", "Caller assignment ID used to deduplicate submission retries")
	addJobAddFlagAliases(runCmd)
}

var recordQueuedJobMutationFunc = localmutate.RecordQueuedJob

// refuseFencedRun returns err, first emitting a not_accepted receipt under
// --json when err is a fenced idempotency key: a key fenced while this run was
// in flight is refused by the database when the job is recorded.
func refuseFencedRun(cmd *cobra.Command, err error) error {
	if !runJSON || !errors.Is(err, db.ErrSubmitTokenFenced) {
		return err
	}
	if emitErr := emitRunReceipt(cmd, runSubmissionReceipt{
		PlacementDecision: "not_accepted",
		IdempotencyKey:    runIdempotencyKey,
		Rejection:         newRunRejection("idempotency_key_fenced", err),
	}); emitErr != nil {
		return emitErr
	}
	return err
}

func recordQueuedJobSingleWriter(database *sql.DB, params ops.QueueJobParams) (int64, error) {
	return recordQueuedJobMutationFunc(context.Background(), database, params)
}

type runRequestParts ops.QueueJobParams

// buildRunRequest is the database-free half of run submission. Both local and
// edge paths pass through it after flags and script metadata have been folded
// into one queue request.
func buildRunRequest(parts runRequestParts) ops.QueueJobParams {
	return ops.QueueJobParams(parts)
}

// recordAndPlaceRunRequest is the durable half shared by local run and the hub
// inbox poller. An edge provenance value is attached only after admission.
type runRequestRecorder func(context.Context, *sql.DB, ops.QueueJobParams) (int64, error)

func recordAndPlaceRunRequest(ctx context.Context, database *sql.DB, request ops.QueueJobParams, provenance *db.EdgeSubmissionProvenance, record runRequestRecorder) (int64, error) {
	request.EdgeProvenance = provenance
	return record(ctx, database, request)
}

func parseRunJobIDFlags() error {
	var err error
	if runKillJobID, err = parseOptionalJobIDFlag("kill", runKillJobIDRaw); err != nil {
		return err
	}
	if runFrom, err = parseOptionalJobIDFlag("from", runFromRaw); err != nil {
		return err
	}
	if runSourceOf, err = parseOptionalJobIDFlag("source-of", runSourceOfRaw); err != nil {
		return err
	}
	if runAfter, err = parseRunDependencyIDs("after/--depends-on", runAfterRaw, runDependsOnRaw); err != nil {
		return err
	}
	if runAfterAny, err = parseRunDependencyIDs("after-any", runAfterAnyRaw); err != nil {
		return err
	}
	return nil
}

func parseRunDependencyIDs(name string, groups ...[]string) ([]int64, error) {
	count := 0
	for _, group := range groups {
		count += len(group)
	}
	if count == 0 {
		return nil, nil
	}
	jobIDs := make([]int64, 0, count)
	for _, group := range groups {
		for _, raw := range group {
			jobID, err := parseOptionalJobIDFlag(name, raw)
			if err != nil {
				return nil, err
			}
			if jobID > 0 && !slices.Contains(jobIDs, jobID) {
				jobIDs = append(jobIDs, jobID)
			}
		}
	}
	return jobIDs, nil
}

// inheritFromJobTags copies scheduling and user labels without the source
// result's processed marker. An explicit --tag list bypasses inheritance.
func inheritFromJobTags(tags []string) []string {
	inherited := make([]string, 0, len(tags))
	for _, tag := range tags {
		if db.CanonicalizeTag(tag) == db.ProcessedTag {
			continue
		}
		inherited = append(inherited, tag)
	}
	if len(inherited) == 0 {
		return nil
	}
	return inherited
}

func runRun(cmd *cobra.Command, args []string) error {
	if cmd.Flags().Changed("distinct-group") && strings.TrimSpace(runDistinctGroup) == "" {
		return fmt.Errorf("--distinct-group must be non-empty")
	}
	if err := parseRunJobIDFlags(); err != nil {
		return err
	}
	if err := parseRunSourceOfFlags(); err != nil {
		return err
	}
	attributes, err := db.ParseJobAttributeMap(runAttrs)
	if err != nil {
		return usageError{err: err}
	}
	runAttributes = attributes
	edgeSubmit := activeEdgeSubmit != nil
	if edgeSubmit {
		switch {
		case runKillJobID > 0:
			return fmt.Errorf("--kill is a job-control request and is not served by the edge submission path in this phase")
		case runFrom > 0:
			return fmt.Errorf("--from requires a hub job lookup and is not served by the edge submission path in this phase")
		case runSourceOf > 0:
			return fmt.Errorf("--source-of requires a hub job and source-closure lookup and is not served by the edge submission path in this phase")
		case len(runAffinity) > 0:
			return fmt.Errorf("--affinity requires hub machine identity resolution and is not served by the edge submission path in this phase")
		case runDraft || runDryRun || runIfOnline:
			return fmt.Errorf("draft, dry-run, and if-online modes require hub-local execution and are not served by the edge submission path")
		case len(runAfter) > 0 || len(runAfterAny) > 0:
			return fmt.Errorf("job dependencies require hub job resolution and are not served by the edge submission path in this phase")
		case len(runPayloads) > 0:
			return fmt.Errorf("--payload uses the results store and is not served by the isolated edge submission path in this phase")
		case runWait || runFollow:
			return fmt.Errorf("--wait and --follow require post-admission hub state; submit without them and address the admitted job by nonce")
		}
	}
	if runIfOnline && (runDraft || len(runAfter) > 0 || len(runAfterAny) > 0 || runNoSync) {
		return fmt.Errorf("--if-online cannot be combined with --draft, dependencies, or --no-sync")
	}
	// Receipts acknowledge durable hub admission, not later execution or
	// job-control outcomes.
	if runJSON && (runDraft || runDryRun || runWait || runFollow || runKillJobID > 0) {
		return fmt.Errorf("--json is supported for direct and hub-local dependency submissions; it cannot be combined with draft, dry-run, wait/follow, or kill modes")
	}
	if key := strings.TrimSpace(runIdempotencyKey); strings.ContainsAny(key, "\r\n") || len(key) > 200 {
		return fmt.Errorf("--idempotency-key must be at most 200 characters and contain no newlines")
	}
	payloadDeclarations, err := parseRunPayloadDeclarations(runPayloads)
	if err != nil {
		return err
	}

	// Handle --kill mode
	if runKillJobID > 0 {
		oplog.Log(oplog.OpCLICommand, oplog.WithDetail("kill"), oplog.WithJobID(runKillJobID))
		result, err := killJobWithService(nil, runKillJobID, ops.TimeoutNormal, killAttribution(cmd))
		if err != nil {
			return err
		}
		if result.Outcome.Message != "" {
			fmt.Println(result.Outcome.Message)
		}
		return nil
	}
	rentalPolicyFlags, err := parseRentalPolicyFlags(
		cmd, runMaxHourlyRate, runMaxSpend, runMaxTime, runGracePeriod, runMinSurvival,
	)
	if err != nil {
		return err
	}
	effectiveWallTimeSeconds := 0
	var effectiveAllocationCheckpoint *dataplane.AllocationCheckpointSpec
	if cmd.Flags().Changed("wall-time") {
		parsedWallTime, parseErr := parseDurationCap("wall-time", runWallTime, true)
		if parseErr != nil {
			return parseErr
		}
		if parsedWallTime != nil {
			effectiveWallTimeSeconds = *parsedWallTime
		}
	}
	effectiveGPUIdleTimeoutSeconds, err := parseWatchdogTimeoutFlag(cmd, "gpu-idle-timeout", runGPUIdleTimeout)
	if err != nil {
		return err
	}
	effectiveStdoutSilenceTimeoutSeconds, err := parseWatchdogTimeoutFlag(cmd, "stdout-silence-timeout", runStdoutSilenceTimeout)
	if err != nil {
		return err
	}
	effectiveDuplicateRunRisk, err := parseDuplicateRunRiskFlag(cmd, runDuplicateRunRisk)
	if err != nil {
		return err
	}
	// The flag outranks script metadata and --from, as for the other
	// submit-time keys.
	duplicateRunRiskFromFlag := effectiveDuplicateRunRisk != ""
	// Explicit CPU intent (--gpu cpu / --gpu-class cpu) is checked against this
	// invocation's own GPU flags before --from or script defaults merge in, so
	// a contradictory command line is rejected rather than silently cleared.
	cliCPU, err := cpuGPUSelection(runGPU, runGPUClass)
	if err != nil {
		return fmt.Errorf("--gpu: %w", err)
	}
	if cliCPU {
		if err := validateCPUOnlyRequest(runGPUCount, runGPUMem, runGPUMemMax, ""); err != nil {
			return err
		}
		runGPU, runGPUClass = cpuGPUSelector, ""
	}

	// Open database early for --from support
	var database *sql.DB
	if !edgeSubmit {
		database, err = db.Open()
		if err != nil {
			return fmt.Errorf("open database: %w", err)
		}
		defer database.Close()
	}

	// --source-of selects a recorded immutable closure before any settings
	// are copied or the current tree is consulted. Its working directory and
	// project are source identity, so they default from the source job ahead
	// of --from (which stays a settings copy); an explicit --project wins and
	// an explicit --directory must agree with the closure.
	explicitRunDir := runDir
	var sourceReuse *runSourceReuse
	if runSourceOf > 0 {
		sourceReuse, err = resolveRunSourceReuse(database, runSourceOf, runSourceAttempt)
		if err != nil {
			return err
		}
		defer sourceReuse.cleanup()
		if runDir == "" {
			runDir = sourceReuse.sourceJob.WorkingDir
		}
		if strings.TrimSpace(runProject) == "" {
			runProject = sourceReuse.sourceJob.Project
		}
	}

	var host, command string
	// All --needs specs flow into jobs.needs and are classified later at
	// placement/launch time (see internal/campaign/needs_classify.go).
	resolvedNeeds := append([]string(nil), runNeeds...)

	// --host flag takes priority. Only explicit host intent is persisted; a
	// donor's effective placement is not a submission-time pin.
	host = runHost
	hostExplicit := cmd.Flags().Changed("host")

	var fromJob *db.Job
	var inheritedEffectiveGPUMem bool
	var inheritedGPUMemStrict bool
	gpuMemMaxOverridden := cmd.Flags().Changed("gpu-mem-max")
	// Handle --from mode: copy settings from existing job
	if runFrom > 0 {
		fromJob, err = db.GetJobByID(database, runFrom)
		if err != nil {
			return fmt.Errorf("get job %s: %w", ids.FormatJobID(runFrom), err)
		}
		if fromJob == nil {
			return fmt.Errorf("job %s not found", ids.FormatJobID(runFrom))
		}

		// Copy settings from existing job (explicit flags take priority).
		// The effective host may be an auto-placement outcome, not user intent.
		if host == "" && fromJob.CLIResourceOverrides != nil {
			if donorHost := strings.TrimSpace(fromJob.CLIResourceOverrides.Host); donorHost != "" {
				host = donorHost
				hostExplicit = true
			}
		}
		command = fromJob.Command
		if !cmd.Flags().Changed("setup") {
			runSetupPolicy = fromJob.SetupPolicy
		}
		if runDir == "" {
			runDir = fromJob.WorkingDir
		}
		if runDescription == "" {
			runDescription = fromJob.Description
		}
		if runProject == "" {
			runProject = fromJob.Project
		}
		if len(runTags) == 0 && !cmd.Flags().Changed("tag") {
			runTags = inheritFromJobTags(fromJob.Tags)
		}
		if runGPUClass == "" && runGPU == "" {
			runGPUClass = fromJob.GPUClass
			if cliOverridesSelectCPU(fromJob.CLIResourceOverrides) {
				runGPU = cpuGPUSelector
			}
		}
		// Under CPU intent (this command's or the copied job's), inherited GPU
		// requirements are lower-precedence defaults and do not apply.
		fromCPU := isCPUGPUSelector(runGPU)
		if runGPUCount == 0 && !fromCPU {
			if count := fromJob.RequestedGPUCount(); count > 1 {
				runGPUCount = count
			}
		}
		if runProvider == "" {
			if provider, ok := db.RequestedProvider(fromJob.Tags); ok {
				runProvider = provider
			}
		}
		if !cmd.Flags().Changed("runpod-cloud-type") && runRunpodCloudType == "" {
			runRunpodCloudType = fromJob.RequestedRunpodCloudType()
		}
		if !fromCPU && !cmd.Flags().Changed("gpu-mem") && fromJob.CLIResourceOverrides != nil && fromJob.CLIResourceOverrides.GPUMemGB != nil {
			runGPUMem = *fromJob.CLIResourceOverrides.GPUMemGB
			if !cmd.Flags().Changed("gpu-mem-strict") && fromJob.CLIResourceOverrides.GPUMemStrict != nil {
				runGPUMemStrict = *fromJob.CLIResourceOverrides.GPUMemStrict
				inheritedGPUMemStrict = true
			}
		} else if !fromCPU && runGPUMem == 0 && !cmd.Flags().Changed("gpu-mem") && fromJob.GPUMemGB != nil {
			runGPUMem = *fromJob.GPUMemGB
			// An effective reservation needs no additional headroom or device ceiling.
			inheritedEffectiveGPUMem = true
		}
		if !fromCPU && !gpuMemMaxOverridden {
			if fromJob.CLIResourceOverrides != nil && fromJob.CLIResourceOverrides.GPUMemMaxGB != nil {
				runGPUMemMax = *fromJob.CLIResourceOverrides.GPUMemMaxGB
				gpuMemMaxOverridden = true
			} else if fromJob.GPUMemMaxGB != nil {
				runGPUMemMax = *fromJob.GPUMemMaxGB
			}
		}
		if runInterconnect == "" {
			runInterconnect = fromJob.RequestedInterconnect()
		}
		if !cmd.Flags().Changed("platform") && runPlatform == "" {
			runPlatform = fromJob.RequestedPlatform()
		}
		if runCPUCores == 0 {
			runCPUCores = fromJob.RequestedCPUCores()
		}
		if !cmd.Flags().Changed("cpu-mem") && fromJob.CLIResourceOverrides != nil && fromJob.CLIResourceOverrides.CPUMemGB != nil {
			runCPUMem = *fromJob.CLIResourceOverrides.CPUMemGB
			if !cmd.Flags().Changed("cpu-mem-strict") && fromJob.CLIResourceOverrides.CPUMemStrict != nil {
				runCPUMemStrict = *fromJob.CLIResourceOverrides.CPUMemStrict
			}
		}
		if !cmd.Flags().Changed("host-mem") && fromJob.CLIResourceOverrides != nil && fromJob.CLIResourceOverrides.HostMemGB != nil {
			runHostMem = *fromJob.CLIResourceOverrides.HostMemGB
		}
		if fromJob.Metadata != nil && fromJob.Metadata.Disk != nil {
			if runDiskGB == 0 {
				runDiskGB = fromJob.Metadata.Disk.DiskGB
			}
			if runRuntimeDiskGB == 0 {
				runRuntimeDiskGB = fromJob.Metadata.Disk.RuntimeDiskGB
			}
			if runDiskMaxGB == 0 {
				runDiskMaxGB = fromJob.Metadata.Disk.DiskMaxGB
			}
		}
		if !cmd.Flags().Changed("wall-time") && fromJob.Metadata != nil {
			effectiveWallTimeSeconds = fromJob.Metadata.WallTimeSeconds
		}
		if fromJob.Metadata != nil {
			if fromJob.Metadata.AllocationCheckpoint != nil {
				spec := *fromJob.Metadata.AllocationCheckpoint
				effectiveAllocationCheckpoint = &spec
			}
			if !cmd.Flags().Changed("gpu-idle-timeout") {
				effectiveGPUIdleTimeoutSeconds = fromJob.Metadata.GPUIdleTimeoutSeconds
			}
			if !cmd.Flags().Changed("stdout-silence-timeout") {
				effectiveStdoutSilenceTimeoutSeconds = fromJob.Metadata.StdoutSilenceTimeoutSeconds
			}
		}
		if effectiveDuplicateRunRisk == "" {
			// Only a readable override is copied; an unreadable one is not
			// re-stated as a valid policy on the new job.
			if value, set, valid := fromJob.DuplicateRunRiskOverride(); set && valid {
				effectiveDuplicateRunRisk = value
			}
		}
		if len(runEnvVars) == 0 {
			runEnvVars = append([]string(nil), fromJob.EnvVars...)
		}
		if len(runInputs) == 0 {
			runInputs = append([]string(nil), fromJob.Inputs...)
		}
		if len(runOutputs) == 0 {
			runOutputs = append([]string(nil), fromJob.Outputs...)
		}
		if len(runNeeds) == 0 {
			runNeeds = append([]string(nil), fromJob.Needs...)
		}
		if len(runAttrs) == 0 && fromJob.Metadata != nil {
			// --from copies submission settings; opaque client attributes
			// travel with them unless this submission declares its own.
			runAttributes = db.CloneJobAttributes(fromJob.Metadata.Attributes)
		}
		if len(runCapabilities) == 0 && runAgent == "" && fromJob.Metadata != nil && fromJob.Metadata.Agent != nil {
			runCapabilities = append([]string(nil), fromJob.Metadata.Agent.RequiredCapabilities...)
		}

		// Allow overriding command from positional args. Joining supports the
		// passthrough form `weft run --from N -- python eval.py --flag`.
		if len(args) > 0 {
			command = strings.Join(args, " ")
		}
	} else {
		// Parse positional args. An explicit `--` separator means all
		// positionals form the command and the host comes only from --host
		// (e.g. `weft run uv run x.py -- --models gpt2`). Without `--`,
		// preserve the single-command form and the legacy `<host> <command>`
		// two-arg form.
		if cmd.ArgsLenAtDash() >= 0 {
			command = strings.Join(args, " ")
		} else if len(args) == 1 {
			command = args[0]
		} else if len(args) == 2 && host == "" {
			host = args[0]
			hostExplicit = true
			command = args[1]
		}
	}

	// Mint the submission token as soon as command parsing is complete. Keyed
	// runs persist received before config, source, or payload work can block.
	submitToken := "run-" + uuid.NewString()
	submissionNonce := ""
	var pendingSubmission *pendingRunSubmission
	if runIdempotencyKey = strings.TrimSpace(runIdempotencyKey); runIdempotencyKey != "" {
		submitToken = idempotencySubmitToken(runIdempotencyKey)
		submissionNonce = uuid.NewString()
		if !edgeSubmit && !runDryRun && !runDraft {
			pendingSubmission = beginKeyedRunIntake(io.Discard, submitToken, command, "", runDescription)
		}
	}

	// Validate command against blocked patterns
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	setUsageHintsFromConfig(cfg)
	if err := cfg.ValidateCommand(command); err != nil {
		return err
	}
	// Phase recorder: attribute wall-clock to predictor/placement/submit/sync
	// so users (and agents) can see where time went instead of guessing.
	// See cmd/run_progress.go.
	rec := newRunPhaseRecorder(cmd.ErrOrStderr(), command)
	defer rec.PrintSummary()

	// Parse "cd /path && command" pattern to extract working directory
	// Only if -C/--directory wasn't explicitly provided
	dirExplicit := runDir != ""
	parsedDir, parsedCmd := parseCdPrefix(command)
	if parsedDir != "" && runDir == "" {
		command = parsedCmd
		runDir = parsedDir
		dirExplicit = true
	}

	// Resolve working directory. A reused closure keeps the source job's
	// recorded working directory and never auto-maps the current directory.
	var workingDir string
	if sourceReuse != nil {
		// runDir was defaulted to the recorded directory above, so a command
		// "cd X && ..." prefix naming a different directory stays part of the
		// command and runs inside the closure, exactly as it does alongside an
		// explicit --directory.
		workingDir, err = sourceReuse.workingDir(explicitRunDir)
		if err != nil {
			return err
		}
	} else {
		workingDir, err = workdir.ResolveWorkingDir(runDir, cmd.ErrOrStderr())
		if err != nil {
			return fmt.Errorf("get working dir: %w", err)
		}
	}

	// Pinned execution materializes the recorded working directory as the
	// admitted source tree (--source-of and --from keep the recorded
	// directory; --directory sets it). A leading cd that redundantly names
	// that same directory would escape the materialization to whatever
	// currently sits at the recorded path on the destination host; strip
	// exactly that prefix and keep the remainder, verbatim. Deliberate cd
	// targets survive untouched, and the phase recorder above kept the
	// submitted spelling for auditing.
	command = dataloc.StripRedundantSourceRootCd(command, workingDir)

	// Warn about literal local home paths (e.g. /Users/alice/...) that won't exist on remote
	if dirExplicit {
		maybeWarnHomePrefixedDir(host, workingDir)
	}

	var projectName string
	if sourceReuse != nil {
		// Project identity comes from the submission, not from repo
		// detection in whatever tree now sits at the working directory.
		projectName = sourceReuse.projectName(runProject)
	} else {
		projectName, err = workdir.ResolveProjectName(runProject, workingDir)
		if err != nil {
			return fmt.Errorf("resolve project: %w", err)
		}
	}

	// Load output directories from .weft.toml for convention-based output collection
	localDir := workdir.ResolveLocal(workingDir)
	if sourceReuse != nil {
		// Every submit-time inspection below (project inputs/outputs, PEP 723
		// metadata, torch/runtime bounds, model refs, image defaults) reads
		// the verified materialization of the reused closure, never the
		// current files at the working directory.
		endView := rec.Phase("source", "materializing reused source closure")
		view, viewErr := sourceReuse.materialize(context.Background(), command)
		endView()
		if viewErr != nil {
			return refuseRunSourceReuse(cmd, host, viewErr)
		}
		localDir = view.ProjectDir
	}

	// Fail fast when the command directly execs a local script that lacks the
	// +x bit; otherwise the job dies at runtime with exit 126 "Permission denied".
	if err := dataloc.CheckBareScriptExecutable(localDir, command); err != nil {
		return err
	}
	warnPEP723ScriptEnvironmentMismatch(cmd.ErrOrStderr(), localDir, command)

	outputDirs := config.ProjectOutputDirs(localDir)

	// Merge project-level inputs with CLI --input flags
	originalRunInputs := append([]string(nil), runInputs...)
	projectInputs := config.ProjectInputs(localDir)
	runInputs = mergeDedup(projectInputs, runInputs)

	// Apply PEP 723 [tool.weft] script metadata as defaults (CLI flags take precedence).
	scriptMeta, scriptMetaErr := scanRunScriptMeta(localDir, command)
	if scriptMetaErr != nil {
		return scriptMetaErr
	}
	// Apply PEP 723 [tool.weft] script metadata as defaults. An explicit CLI
	// --input list replaces script-inferred inputs, while project declarations
	// remain independent and authoritative.
	scriptInputs := scriptMetaInputs(scriptMeta)
	if len(scriptInputs) > 0 && !cmd.Flags().Changed("input") {
		runInputs = mergeDedup(runInputs, scriptInputs)
	}
	explicitInputs := mergeDedup(projectInputs, originalRunInputs)
	if !cmd.Flags().Changed("input") {
		explicitInputs = mergeDedup(explicitInputs, scriptInputs)
	}
	// Record the CLI replacement intent on the job: a repeated --input list
	// replaces the script's PEP 723 inputs, so retry-time metadata refresh
	// must not re-merge them. Project declarations stay included either way,
	// and a submission without --input keeps the merged semantics.
	inputsReplacedByCLI := cmd.Flags().Changed("input")

	// Suppression affects fresh inference, not the required declarations
	// selected above; retries retain this submission intent in metadata.
	var autoDetectedInputs []string
	if !runNoAutoInputs {
		autoDetectedInputs = autoDetectedInputsForCommand(localDir, command, explicitInputs)
		runInputs = mergeDedup(runInputs, autoDetectedInputs)
		if len(autoDetectedInputs) > 0 {
			fmt.Fprintf(cmd.ErrOrStderr(), "Auto-detected inputs: %s\n", strings.Join(autoDetectedInputs, ", "))
		}
	}

	projectConfig, err := config.LoadProjectConfig(localDir)
	if err != nil {
		return fmt.Errorf("load project config: %w", err)
	}
	hooks := cfg.Submit.Hooks
	if projectConfig != nil {
		hooks = mergeSubmitHooks(hooks, projectConfig.Submit.Hooks)
	}
	var inheritedPayloadNames []string
	if !runNoVerify && fromJob != nil && len(payloadDeclarations) == 0 {
		inherited, listErr := db.ListJobPayloads(cmd.Context(), database, fromJob.ID)
		if listErr != nil {
			return fmt.Errorf("read payloads from donor job %d for pre-submit checks: %w", fromJob.ID, listErr)
		}
		for _, payload := range inherited {
			inheritedPayloadNames = append(inheritedPayloadNames, payload.Name)
		}
	}
	payloadContext := submitHookPayloadContext{declarations: payloadDeclarations, inheritedNames: inheritedPayloadNames}
	runAttributes, err = runPreSubmitChecksOrSkip(cmd.ErrOrStderr(), hooks, localDir, command, projectName, runInputs, runNeeds, runNoVerify, runAttributes, payloadContext)
	if err != nil {
		return err
	}

	// Capture CLI intent for resource flags BEFORE script defaults are merged in.
	// Resolve at submit rather than at placement: the reference forms are wi/wj
	// IDs whose machine is knowable now, and a job that names a machine weft
	// cannot resolve should fail here rather than sit unplaceable later.
	var affinityMachines []string
	if len(runAffinity) > 0 {
		database, err := db.Open()
		if err != nil {
			return fmt.Errorf("open database: %w", err)
		}
		resolved, warnings, err := db.ResolveAffinityMachineIDs(database, runAffinity)
		database.Close()
		if err != nil {
			return fmt.Errorf("resolve --affinity: %w", err)
		}
		for _, w := range warnings {
			fmt.Fprintf(os.Stderr, "warning: %s\n", w)
		}
		if len(resolved) == 0 {
			return fmt.Errorf("--affinity did not resolve to any machine_id")
		}
		affinityMachines = resolved
	}

	// These overrides are persisted on the job so retries can replay the user's
	// original submission intent against updated script metadata.
	cliOverrides := &db.CLIResourceOverrides{}
	if fromJob != nil {
		inheritRentalPolicyOverrides(cliOverrides, fromJob.CLIResourceOverrides)
		if fromJob.CLIResourceOverrides != nil {
			cliOverrides.NoScriptTags = fromJob.CLIResourceOverrides.NoScriptTags
			cliOverrides.DistinctGroup = fromJob.CLIResourceOverrides.DistinctGroup
		}
	}
	if cmd.Flags().Changed("no-script-tags") {
		cliOverrides.NoScriptTags = runNoScriptTags
	}
	if cmd.Flags().Changed("distinct-group") {
		// Validate before admission and persist the canonical group key.
		cliOverrides.DistinctGroup = db.NormalizeDistinctGroup(runDistinctGroup)
	}
	applyRentalPolicyFlags(cmd, cliOverrides, rentalPolicyFlags)
	if hostExplicit && strings.TrimSpace(host) != "" {
		cliOverrides.Host = strings.TrimSpace(host)
	}
	if runGPU != "" {
		cliOverrides.GPU = runGPU
	}
	if runGPUClass != "" {
		cliOverrides.GPUClass = runGPUClass
	}
	if runGPUCount != 0 {
		count := runGPUCount
		cliOverrides.GPUCount = &count
	}
	cliCPUIntent := isCPUGPUSelector(runGPU)
	if !cliCPUIntent && !inheritedEffectiveGPUMem && (runGPUMem != 0 || cmd.Flags().Changed("gpu-mem") || (fromJob != nil && fromJob.CLIResourceOverrides != nil && fromJob.CLIResourceOverrides.GPUMemGB != nil)) {
		mem := runGPUMem
		cliOverrides.GPUMemGB = &mem
	}
	if runGPUMemMax != 0 || gpuMemMaxOverridden {
		memMax := runGPUMemMax
		cliOverrides.GPUMemMaxGB = &memMax
	}
	if cliCPUIntent {
		// The recorded selector keeps CPU precedence on retry; an explicit zero
		// ceiling (distinct from absent) keeps a script gpu-mem-max out of
		// placement, which reads that key directly from script metadata.
		clear := 0
		cliOverrides.GPUMemMaxGB = &clear
	}
	if cmd.Flags().Changed("gpu-mem-strict") || inheritedGPUMemStrict {
		s := runGPUMemStrict
		cliOverrides.GPUMemStrict = &s
	}
	if runInterconnect != "" {
		cliOverrides.Interconnect = runInterconnect
	}
	if runCPUCores != 0 {
		cores := runCPUCores
		cliOverrides.CPUCores = &cores
	}
	if cmd.Flags().Changed("disk") {
		disk := runDiskGB
		cliOverrides.DiskGB = &disk
	}
	if cmd.Flags().Changed("runtime-disk") {
		runtimeDisk := runRuntimeDiskGB
		cliOverrides.RuntimeDiskGB = &runtimeDisk
	}
	if len(affinityMachines) > 0 {
		cliOverrides.MachineAffinity = affinityMachines
	}
	if cmd.Flags().Changed("disk-max") {
		diskMax := runDiskMaxGB
		cliOverrides.DiskMaxGB = &diskMax
	}
	if runCUDADriverMin != "" {
		canonical, parseErr := placement.ParseCUDADriverFloor(runCUDADriverMin)
		if parseErr != nil {
			return fmt.Errorf("--cuda-driver-min: %w", parseErr)
		}
		if canonical == "" {
			// "any"/"none" clears the inferred floor. Persist the sentinel
			// so daemon-side re-derivation (ConstraintsFromJob, the cloud
			// planner) honors the clear, not just this submit invocation.
			cliOverrides.MinCUDAVersion = "any"
		} else {
			cliOverrides.MinCUDAVersion = canonical
		}
	}
	// An unkeyed submission's only durable identity is the submit token minted
	// above, and before admission it exists nowhere but this process. Preprint
	// it and persist a pending-submission record so a client killed between
	// "submitting" and the acknowledged job ID can recover custody from the
	// ledger without replaying the held original. Keyed hub runs persist the
	// same token's intake phase; dry-runs, drafts, and edge submissions admit
	// nothing through this protocol.
	var receiptOutput *runSubmissionReceiptWriter
	admissionStarted := false
	if !edgeSubmit && !runDryRun && !runDraft {
		if runIdempotencyKey == "" {
			pendingSubmission = beginRunPendingSubmission(cmd.ErrOrStderr(), submitToken, command, projectName, runDescription)
		}
		originalOutput := cmd.OutOrStdout()
		receiptOutput = &runSubmissionReceiptWriter{Writer: originalOutput}
		cmd.SetOut(receiptOutput)
		defer func() {
			cmd.SetOut(originalOutput)
			// Before an admission call, every return is a positive no-job
			// outcome. Afterwards, only a delivered receipt or an explicit
			// no-job verdict resolves custody; lookup absence proves nothing.
			if !admissionStarted {
				pendingSubmission.resolve()
			}
		}()
	}
	recordRejection := func(code string, err error) { pendingSubmission.update("rejected", code, 0) }
	refuseAdmission := func(err error) error {
		if errors.Is(err, db.ErrSubmitTokenFenced) {
			recordRejection("idempotency_key_fenced", err)
		}
		// A fenced token is an authoritative no-job rejection. Resolve it
		// before emitting the refusal, even if that receipt cannot be written.
		if errors.Is(err, db.ErrSubmitTokenFenced) {
			pendingSubmission.resolve()
		}
		return refuseFencedRun(cmd, err)
	}
	finishReceipt := func(err error) error {
		if err != nil {
			return err
		}
		return pendingSubmission.receiptDelivered(receiptOutput)
	}
	runSubmitterSession := effectiveSubmitterSession(runSubmitterSessionOverride)
	requiredCapabilities, err := normalizeRunCapabilities(runAgent, runCapabilities)
	if err != nil {
		return err
	}

	if meta := scriptMeta; meta != nil {
		var applied []string
		// CPU intent from the CLI or --from outranks every script GPU
		// requirement, not only the script's selector.
		higherCPU := isCPUGPUSelector(runGPU)
		if runGPU == "" && runGPUClass == "" {
			metaCPU, metaErr := scriptMetaCPUSelection(meta)
			if metaErr != nil {
				return metaErr
			}
			if metaCPU {
				runGPU = cpuGPUSelector
				applied = append(applied, "gpu="+cpuGPUSelector)
			}
		}
		if runGPU == "" && runGPUClass == "" && meta.GPU != "" {
			runGPU = meta.GPU
			applied = append(applied, fmt.Sprintf("gpu=%s", meta.GPU))
		}
		if runGPU == "" && runGPUClass == "" && meta.GPUClass != "" {
			runGPUClass = meta.GPUClass
			applied = append(applied, fmt.Sprintf("gpu-class=%s", meta.GPUClass))
		}
		if !higherCPU && !cmd.Flags().Changed("gpus") && runGPUCount == 0 && meta.GPUCount > 0 {
			runGPUCount = meta.GPUCount
			applied = append(applied, fmt.Sprintf("gpus=%d", meta.GPUCount))
		}
		fromGPUMemOverride := inheritedEffectiveGPUMem || (fromJob != nil && fromJob.CLIResourceOverrides != nil && fromJob.CLIResourceOverrides.GPUMemGB != nil)
		if !higherCPU && !cmd.Flags().Changed("gpu-mem") && !fromGPUMemOverride && runGPUMem == 0 && meta.GPUMemGB > 0 {
			runGPUMem = meta.GPUMemGB
			applied = append(applied, fmt.Sprintf("gpu-mem=%dGB", meta.GPUMemGB))
		}
		if !higherCPU && !gpuMemMaxOverridden && runGPUMemMax == 0 && meta.GPUMemMaxGB != nil && *meta.GPUMemMaxGB > 0 {
			runGPUMemMax = *meta.GPUMemMaxGB
			applied = append(applied, fmt.Sprintf("gpu-mem-max=%dGB", *meta.GPUMemMaxGB))
		}
		if !higherCPU && !cmd.Flags().Changed("gpu-mem-strict") && !fromGPUMemOverride && meta.GPUMemStrict != nil {
			runGPUMemStrict = *meta.GPUMemStrict
			applied = append(applied, fmt.Sprintf("gpu-mem-strict=%t", runGPUMemStrict))
		}
		if !cmd.Flags().Changed("interconnect") && !cmd.Flags().Changed("nvlink-required") && runInterconnect == "" && meta.Interconnect != "" {
			runInterconnect = meta.Interconnect
			applied = append(applied, fmt.Sprintf("interconnect=%s", meta.Interconnect))
		}
		if !cmd.Flags().Changed("platform") && runPlatform == "" && meta.Platform != "" {
			runPlatform = meta.Platform
			applied = append(applied, "platform="+meta.Platform)
		}
		if !cmd.Flags().Changed("cpu-cores") && runCPUCores == 0 && meta.CPUCores > 0 {
			runCPUCores = meta.CPUCores
			applied = append(applied, fmt.Sprintf("cpu-cores=%d", meta.CPUCores))
		}
		fromOverrides := fromJob != nil && fromJob.CLIResourceOverrides != nil
		fromCPUMemOverride := fromOverrides && fromJob.CLIResourceOverrides.CPUMemGB != nil
		fromHostMemOverride := fromOverrides && fromJob.CLIResourceOverrides.HostMemGB != nil
		if !cmd.Flags().Changed("cpu-mem") && !fromCPUMemOverride && runCPUMem == 0 && meta.CPUMemGB > 0 {
			runCPUMem = meta.CPUMemGB
			applied = append(applied, fmt.Sprintf("cpu-mem=%dGB", meta.CPUMemGB))
		}
		if !cmd.Flags().Changed("cpu-mem-strict") && !fromCPUMemOverride && meta.CPUMemStrict != nil {
			runCPUMemStrict = *meta.CPUMemStrict
			applied = append(applied, fmt.Sprintf("cpu-mem-strict=%t", runCPUMemStrict))
		}
		if !cmd.Flags().Changed("host-mem") && !fromHostMemOverride && runHostMem == 0 && meta.HostMemGB > 0 {
			runHostMem = meta.HostMemGB
			applied = append(applied, fmt.Sprintf("host-mem=%dGB", meta.HostMemGB))
		}
		if !cmd.Flags().Changed("disk") && runDiskGB == 0 && meta.DiskGB > 0 {
			runDiskGB = meta.DiskGB
			applied = append(applied, fmt.Sprintf("disk=%dGB", meta.DiskGB))
		}
		if !cmd.Flags().Changed("runtime-disk") && runRuntimeDiskGB == 0 && meta.RuntimeDiskGB > 0 {
			runRuntimeDiskGB = meta.RuntimeDiskGB
			applied = append(applied, fmt.Sprintf("runtime-disk=%dGB", meta.RuntimeDiskGB))
		}
		if !cmd.Flags().Changed("disk-max") && runDiskMaxGB == 0 && meta.DiskMaxGB > 0 {
			runDiskMaxGB = meta.DiskMaxGB
			applied = append(applied, fmt.Sprintf("disk-max=%dGB", meta.DiskMaxGB))
		}
		if !cmd.Flags().Changed("wall-time") && meta.WallTime != "" {
			parsedWallTime, parseErr := parseDurationCap("wall-time", meta.WallTime, true)
			if parseErr != nil {
				return fmt.Errorf("script metadata: %w", parseErr)
			}
			effectiveWallTimeSeconds = 0
			if parsedWallTime != nil {
				effectiveWallTimeSeconds = *parsedWallTime
				applied = append(applied, fmt.Sprintf("wall-time=%s", time.Duration(effectiveWallTimeSeconds)*time.Second))
			}
		}
		if !cmd.Flags().Changed("gpu-idle-timeout") && meta.GPUIdleTimeout != "" {
			parsed, parseErr := parseWatchdogTimeoutOverride("gpu-idle-timeout", meta.GPUIdleTimeout)
			if parseErr != nil {
				return fmt.Errorf("script metadata: %w", parseErr)
			}
			effectiveGPUIdleTimeoutSeconds = parsed
			applied = append(applied, fmt.Sprintf("gpu-idle-timeout=%s", formatWatchdogTimeoutOverride(parsed)))
		}
		if !cmd.Flags().Changed("stdout-silence-timeout") && meta.StdoutSilenceTimeout != "" {
			parsed, parseErr := parseWatchdogTimeoutOverride("stdout-silence-timeout", meta.StdoutSilenceTimeout)
			if parseErr != nil {
				return fmt.Errorf("script metadata: %w", parseErr)
			}
			effectiveStdoutSilenceTimeoutSeconds = parsed
			applied = append(applied, fmt.Sprintf("stdout-silence-timeout=%s", formatWatchdogTimeoutOverride(parsed)))
		}
		if !duplicateRunRiskFromFlag && meta.DuplicateRunRisk != "" {
			// ParseScriptMeta already refused any value but accept/avoid.
			policy, parseErr := db.ParseJobDuplicateRunRisk(meta.DuplicateRunRisk)
			if parseErr != nil {
				return fmt.Errorf("script metadata: %w", parseErr)
			}
			effectiveDuplicateRunRisk = policy
			applied = append(applied, "duplicate-run-risk="+string(policy))
		}
		if len(meta.Inputs) > 0 && !cmd.Flags().Changed("input") {
			runInputs = mergeDedup(runInputs, meta.Inputs)
			explicitInputs = mergeDedup(explicitInputs, meta.Inputs)
			applied = append(applied, fmt.Sprintf("inputs=%v", meta.Inputs))
		}
		if len(meta.Outputs) > 0 {
			runOutputs = mergeDedup(runOutputs, meta.Outputs)
			applied = append(applied, fmt.Sprintf("outputs=%v", meta.Outputs))
		}
		if !cliOverrides.NoScriptTags {
			if len(meta.Tags) > 0 {
				runTags = mergeDedup(runTags, meta.Tags)
				applied = append(applied, fmt.Sprintf("tags=%v", meta.Tags))
			}
			if meta.Preemptible {
				runTags = mergeDedup(runTags, []string{db.TagInterruptible})
				applied = append(applied, "interruptible=true")
			}
		}
		if !cmd.Flags().Changed("runpod-cloud-type") && runRunpodCloudType == "" && meta.RunpodCloudType != "" {
			runRunpodCloudType = meta.RunpodCloudType
			applied = append(applied, fmt.Sprintf("runpod-cloud-type=%s", meta.RunpodCloudType))
		}
		if meta.Image != "" {
			applied = append(applied, fmt.Sprintf("image=%s", meta.Image))
		}
		if len(meta.UvArgs) > 0 {
			command = dataloc.ApplyUvArgs(command, meta.UvArgs)
			applied = append(applied, fmt.Sprintf("uv-args=%v", meta.UvArgs))
		}
		if meta.PreInstall != "" {
			command = meta.PreInstall + " && " + command
			applied = append(applied, fmt.Sprintf("pre-install=%s", meta.PreInstall))
		}
		if len(meta.Env) > 0 {
			runEnvVars = append(runEnvVars, applyEnvMap(meta.Env)...)
			applied = append(applied, fmt.Sprintf("env (%d variables)", len(meta.Env)))
		}
		if meta.HFOffline != nil && *meta.HFOffline {
			// Opt-in: run with HF offline so a fully-staged job never touches
			// the network. Declared inputs are pre-staged (and the staging gate
			// blocks jobs whose declared inputs aren't available); the user
			// asserts the job loads no undeclared HF assets at runtime.
			runEnvVars = append(runEnvVars, hfOfflineEnvVars(runInputs)...)
			applied = append(applied, "hf-offline=true")
		}
		if len(applied) > 0 {
			fmt.Fprintf(cmd.ErrOrStderr(), "Script metadata: %s\n", strings.Join(applied, ", "))
		}
	}

	// The intent binds the exact command recorded on the job, so it is checked
	// only after script metadata (uv-args, pre-install) has finished rewriting
	// the command.
	if cmd.Flags().Changed("host-placement-intent") {
		intent, err := readHostPlacementIntentFile(runHostPlacementIntentFile)
		if err != nil {
			return err
		}
		if strings.TrimSpace(host) == "" {
			// Without --host, the candidate the producer qualified is the initial
			// pool member; admission still requires it to be inside the pool.
			host = intent.SDKRequest.Candidate.Host
		}
		if err := intent.ValidateAdmission(command, "", host); err != nil {
			return err
		}
		cliOverrides.HostPlacementIntent = intent
		// --host chooses the initial pool member, not a permanent user pin.
		cliOverrides.Host = ""
	}

	// Prefer hf-dataset:X over a same-ID hf:X: the former is the authoritative
	// form (code-scanned from load_dataset or explicit), the latter is almost
	// always user error since datasets don't exist as HF models.
	if deduped, removed := dropModelRefsShadowedByDatasetRefs(runInputs); len(removed) > 0 {
		runInputs = deduped
		fmt.Fprintf(cmd.ErrOrStderr(),
			"Warning: dropping %s — also declared as hf-dataset. Use hf-dataset:<id> for HF datasets.\n",
			strings.Join(removed, ", "))
	}
	if normalized, corrected := dataloc.NormalizeMisprefixedHFDatasets(runInputs); len(corrected) > 0 {
		runInputs = normalized
		fmt.Fprintf(cmd.ErrOrStderr(),
			"Warning: %s declared as hf: but resolves to an HF dataset; staging as hf-dataset:. Declare hf-dataset:<id> to silence this.\n",
			strings.Join(corrected, ", "))
	}
	// Refuse statically unprovable Python interpreter scopes while this is
	// still an admission decision, before source publication or placement.
	// Commands that do not require the runner-owned CUDA environment probe
	// remain admissible without resolving its interpreter scope.
	if err := validateRunInterpreterScope(localDir, command, scriptMeta, runSetupPolicy, runEnvVars,
		isCPUGPUSelector(runGPU), runGPU != "" || runGPUClass != "" || runGPUMem > 0 || runGPUCount > 0 || extractGPUFromEnvVars(runEnvVars) != ""); err != nil {
		return err
	}
	if sourceReuse != nil {
		if err := sourceReuse.materializeInputs(context.Background(), runInputs); err != nil {
			return refuseRunSourceReuse(cmd, host, err)
		}
	}
	bestEffortInputs := bestEffortAutoDetectedInputs(runInputs, autoDetectedInputs, explicitInputs)
	if err := dataloc.ValidateExplicitHFInputs(runInputs, bestEffortInputs); err != nil {
		return fmt.Errorf("--input: %w", err)
	}
	var runSecretImports []pendingSecretImport
	runEnvVars, runSecretImports, err = applySecretEnv(runEnvVars, runInputs, runHFToken, runHFTokenFrom, runSecretVars)
	if err != nil {
		return err
	}
	// Resolve effective CPU intent to the canonical no-GPU request before GPU
	// memory estimation, torch CUDA/driver inference, persistence, and
	// placement. A GPU requirement that survived precedence (an explicit flag
	// alongside a script or --from CPU selection, or a device pin) contradicts
	// it and is rejected.
	cpuOnly := isCPUGPUSelector(runGPU)
	if cpuOnly {
		if err := validateCPUOnlyRequest(runGPUCount, runGPUMem, runGPUMemMax, extractGPUFromEnvVars(runEnvVars)); err != nil {
			return err
		}
		runGPU, runGPUClass = "", ""
	}
	var sourceMeta *db.JobSourceMetadata
	if runDryRun && sourceReuse != nil {
		sourceMeta, err = sourceReuse.admit(cmd.ErrOrStderr(), runInputs, command)
		if err != nil {
			return err
		}
	} else if runDryRun {
		sourceMeta, _, err = buildJobSourceMetadata(context.Background(), database, localDir, runInputs, []string{command})
		if err != nil {
			return err
		}
	}
	// Warn when the job appears torch-using and cloud-bound but the lockfile
	// has no torch pin to derive a driver floor from. Without a pin, weft
	// can't tell whether the rental's driver will satisfy the eventual
	// `uv sync` (or an in-script `uv venv` that resolves torch on-instance).
	// Most likely failure is `cuda_driver_too_old` 2-3 minutes into the run.
	// Only jobs that request a GPU consume a GPU rental where a driver floor
	// matters; a no-GPU job is CPU-placed, so the torch driver-floor gate has
	// nothing to protect (runGPU/runGPUClass/runGPUMem/runGPUCount already
	// reflect CLI flags and PEP 723 [tool.weft] GPU metadata by this point, and
	// explicit CPU intent has been resolved to the canonical no-GPU request).
	gpuRequested := runGPU != "" || runGPUClass != "" || runGPUMem > 0 || runGPUCount > 0
	if err := rejectUnlockedTorchCloudRuntime(localDir, command, host, runCUDADriverMin, runTags, scriptMeta, gpuRequested); err != nil {
		return err
	}
	maybeWarnNoTorchPinForCloud(cmd, localDir, command, host, runCUDADriverMin, scriptMeta, gpuRequested)

	// Print recommendations for common patterns
	printCommandRecommendations(command, localDir)

	// Validate flag combinations
	effectiveAllocationCheckpoint, err = parseAllocationCheckpointSpec(cmd, effectiveAllocationCheckpoint)
	if err != nil {
		return err
	}
	if effectiveAllocationCheckpoint != nil {
		if !db.HasBenchmarkTag(runTags) {
			return fmt.Errorf("--allocation-checkpoint requires --tag benchmark")
		}
		if !slices.Contains(runTags, "rental") {
			runTags = append(runTags, "rental")
		}
	}

	if runFollow && len(runAfter) > 0 {
		return fmt.Errorf("--follow cannot be used with --after/--depends-on")
	}
	if runFollow && len(runAfterAny) > 0 {
		return fmt.Errorf("--follow cannot be used with --after-any")
	}
	if len(runAfter) > 0 && len(runAfterAny) > 0 {
		return fmt.Errorf("cannot use both --after/--depends-on and --after-any")
	}
	if runDraft && runFollow {
		return fmt.Errorf("--draft cannot be combined with --follow")
	}
	if runDraft && (len(runAfter) > 0 || len(runAfterAny) > 0) {
		return fmt.Errorf("--draft cannot be combined with --after/--depends-on or --after-any")
	}
	if runWait && runFollow {
		return fmt.Errorf("--wait cannot be used with --follow")
	}
	if runWait && runDraft {
		return fmt.Errorf("--wait cannot be combined with --draft")
	}
	if runWait && runNoWait {
		return fmt.Errorf("--wait and --no-wait cannot be used together")
	}
	if cmd.Flags().Changed("nvlink-required") {
		required, _ := cmd.Flags().GetBool("nvlink-required")
		if required {
			if runInterconnect != "" && !strings.EqualFold(runInterconnect, placement.InterconnectNVLink) {
				return fmt.Errorf("--nvlink-required cannot be combined with --interconnect=%s", runInterconnect)
			}
			runInterconnect = placement.InterconnectNVLink
		}
	}
	if cmd.Flags().Changed("same-host") {
		sameHost, _ := cmd.Flags().GetBool("same-host")
		if !sameHost && runGPUCount > 1 {
			return fmt.Errorf("--same-host=false is not supported; multi-GPU requests are single-host only")
		}
	}
	if runGPUCount < 0 {
		return fmt.Errorf("--gpus must be >= 1")
	}
	if err := validateRunResourceFlags(runCPUCores, runCPUMem, runCPUReserve, runHostMem); err != nil {
		return err
	}
	if err := validateSetupPolicy(runSetupPolicy); err != nil {
		return err
	}
	var normalizeErr error
	if cmd.Flags().Changed("platform") && strings.TrimSpace(runPlatform) == "" {
		return fmt.Errorf("--platform requires a nonempty OS/architecture")
	}
	runPlatform, normalizeErr = compat.NormalizePlatform(runPlatform)
	if normalizeErr != nil {
		return normalizeErr
	}
	cliOverrides.Platform = runPlatform
	runInterconnect, normalizeErr = normalizeInterconnect(runInterconnect)
	if normalizeErr != nil {
		return normalizeErr
	}
	if runGPUCount > 1 && runInterconnect == "" {
		runInterconnect = placement.InterconnectAny
	}
	if runGPUCount > 0 {
		count := runGPUCount
		cliOverrides.GPUCount = &count
	}
	if runInterconnect != "" {
		cliOverrides.Interconnect = runInterconnect
	}
	if runCPUCores > 0 {
		cores := runCPUCores
		cliOverrides.CPUCores = &cores
	}
	if cmd.Flags().Changed("cpu-mem") || (fromJob != nil && fromJob.CLIResourceOverrides != nil && fromJob.CLIResourceOverrides.CPUMemGB != nil) {
		mem := runCPUMem
		cliOverrides.CPUMemGB = &mem
		strict := runCPUMemStrict
		cliOverrides.CPUMemStrict = &strict
	} else if runCPUMem > 0 {
		mem := runCPUMem
		cliOverrides.CPUMemGB = &mem
		if runCPUMemStrict {
			strict := true
			cliOverrides.CPUMemStrict = &strict
		}
	}
	if cmd.Flags().Changed("host-mem") || runHostMem > 0 || (fromJob != nil && fromJob.CLIResourceOverrides != nil && fromJob.CLIResourceOverrides.HostMemGB != nil) {
		mem := runHostMem
		cliOverrides.HostMemGB = &mem
	}
	providerFlagChanged := cmd.Flags().Changed("provider")
	if providerFlagChanged {
		normalizedProvider, providerErr := normalizeProviderFlag(runProvider)
		if providerErr != nil {
			return fmt.Errorf("--provider: %w", providerErr)
		}
		runProvider = normalizedProvider
		runTags, err = withProviderTag(runTags, runProvider)
		if err != nil {
			return fmt.Errorf("--provider: %w", err)
		}
	}
	if cmd.Flags().Changed("runpod-cloud-type") || strings.TrimSpace(runRunpodCloudType) != "" {
		normalizedCloudType, cloudTypeErr := normalizeRunpodCloudTypeFlag(runRunpodCloudType)
		if cloudTypeErr != nil {
			return fmt.Errorf("--runpod-cloud-type: %w", cloudTypeErr)
		}
		runRunpodCloudType = normalizedCloudType
		if runRunpodCloudType != "" {
			runTags, err = applyRunpodCloudTypeProviderIntent(runTags, host, runRunpodCloudType)
			if err != nil {
				return err
			}
			cliOverrides.RunpodCloudType = runRunpodCloudType
		}
	}

	gpuMemHardwareFloor := false
	gpuCapacityGB := 0
	if fromJob != nil && !cpuOnly && !cmd.Flags().Changed("gpu") && !cmd.Flags().Changed("gpu-class") {
		gpuCapacityGB = fromJob.RequestedGPUCapacityGB()
	}
	// Resolve --gpu into --gpu-class (and optionally a hardware memory floor).
	if runGPU != "" {
		if runGPUClass != "" {
			return fmt.Errorf("--gpu and --gpu-class cannot be used together")
		}
		parsedClass, parsedMem, err := parseGPUFlag(runGPU)
		if err != nil {
			return fmt.Errorf("--gpu: %w", err)
		}
		runGPUClass = parsedClass
		if parsedMem > 0 {
			if cmd.Flags().Changed("gpu-mem") || (cliOverrides.GPUMemGB != nil && *cliOverrides.GPUMemGB > 0) || (scriptMeta != nil && scriptMeta.GPUMemGB > 0) {
				gpuCapacityGB = parsedMem
			} else {
				runGPUMem = parsedMem
				gpuMemHardwareFloor = true
			}
		}
	}
	if gpuCapacityGB > 0 {
		capacity := gpuCapacityGB
		cliOverrides.GPUCapacityGB = &capacity
	} else if fromJob != nil && fromJob.CLIResourceOverrides != nil && fromJob.CLIResourceOverrides.GPUCapacityGB != nil && !cmd.Flags().Changed("gpu") && !cmd.Flags().Changed("gpu-class") {
		clear := 0
		cliOverrides.GPUCapacityGB = &clear
	}
	if err := validateGPUSKUMemory(runGPUClass); err != nil {
		return err
	}
	if runGPUMemMax > 0 && runGPUMem > 0 && runGPUMemMax < runGPUMem {
		return fmt.Errorf("--gpu-mem-max (%dGB) cannot be less than --gpu-mem (%dGB)", runGPUMemMax, runGPUMem)
	}

	// --input participates in placement, while --needs drives staging.
	runNeeds = appendNamedAssetInputNeeds(runInputs, runNeeds)

	// Validate --needs entries have valid path:version or asset:NAME format
	if err := runner.ValidateNeedsSpecs(runNeeds); err != nil {
		return fmt.Errorf("--needs: %w", err)
	}
	if err := campaign.ValidateCUDADriverMinOverride(cliOverrides.MinCUDAVersion); err != nil {
		return err
	}
	// Where producers stored their artifacts is a placement preference for an
	// automatic submission, never a host choice (wb300). It is weighed against
	// the consumer's resolved constraints below; an explicit, inherited or
	// positional host stays authoritative and is validated against producer
	// hosts inside resolveArtifactNeedsPlacement.
	var needsLocality artifactLocality
	if len(runNeeds) > 0 {
		if edgeSubmit {
			resolvedNeeds = append([]string(nil), runNeeds...)
		} else {
			locality, allNeeds, err := resolveArtifactNeedsPlacement(cmd.Context(), database, runNeeds, host, runTags)
			if err != nil {
				return fmt.Errorf("--needs: %w", err)
			}
			if strings.TrimSpace(host) == "" {
				needsLocality = locality
			}
			resolvedNeeds = allNeeds
		}
	}
	// A single eligible producer host is reused exactly as an explicit pin
	// would be, so keep the predictor off as that pinned path always has.
	artifactLocalityCandidate := host == "" && needsLocality.Host() != ""
	requestedProvider, hasRequestedProvider := db.RequestedProvider(runTags)
	if runIfOnline && (hasRequestedProvider || db.HasRentalTag(runTags) || db.IsLaunchHost(host)) {
		err := fmt.Errorf("--if-online admits inventory hosts only; no job was created")
		recordRejection("inventory_target_required", err)
		if runJSON {
			_ = emitRunReceipt(cmd, runSubmissionReceipt{
				PlacementDecision: "not_accepted",
				SelectedHost:      host,
				IdempotencyKey:    runIdempotencyKey,
				Rejection:         newRunRejection("inventory_target_required", err),
			})
		}
		return err
	}
	if hasRequestedProvider && host != "" && !db.IsLaunchHost(host) {
		return fmt.Errorf("--provider=%s cannot be used with inventory host %q; omit --host to keep the job unplaced for rental launch", requestedProvider, host)
	}
	if db.HasRentalTag(runTags) && host != "" && !db.IsLaunchHost(host) {
		return fmt.Errorf("--tag rental cannot be used with inventory host %q; omit --host to keep the job unplaced for rental launch", host)
	}
	fastAutoSubmit := host == "" && !runIfOnline && !runDraft && !runDryRun && !runWait && !runFollow && len(runAfter) == 0 && len(runAfterAny) == 0
	// Skip predictor entirely when placement won't use it: explicit --host,
	// rental-tagged jobs, draft submissions, and the fast auto-submit path.
	// The daemon/autopilot performs predictor-backed placement after the job
	// is durably recorded.
	predictorNeeded := !edgeSubmit && host == "" && !artifactLocalityCandidate && !db.HasRentalTag(runTags) && !runDraft && !fastAutoSubmit
	if predictorNeeded {
		endPredictor := rec.Phase("predictor", "checking predictor")
		err := ensurePredictorUsableFunc(cmd, cfg, "placement prediction")
		endPredictor()
		if err != nil {
			// Predictor is an optimization, never a gate: degrade to
			// heuristic estimates rather than blocking submission
			// (invariant PredictorNeverBlocksPlacement). Set
			// predictor.enabled = false to silence.
			fmt.Fprintf(cmd.ErrOrStderr(), "Warning: %v; using heuristic estimates\n", err)
		}
	}

	gpu := extractGPUFromEnvVars(runEnvVars)
	gpuClass := runGPUClass
	// Non-numeric GPU env values are treated as class names.
	if gpu != "" && !isNumericGPU(gpu) {
		gpuClass = gpu
		gpu = ""
	}
	// Query OOM history for this command
	oomFloor := 0
	if !edgeSubmit {
		oomFloor, _ = db.OOMFloor(database, command)
	}
	if oomFloor > 0 {
		fmt.Fprintf(cmd.ErrOrStderr(), "OOM history: requiring >=%dGB GPU memory (prior failure on %dGB GPU)\n", oomFloor, oomFloor-1)
	}
	gpuMemCfg := cfg
	if !predictorNeeded {
		gpuMemCfg = nil // Skip predictor shell-out; use explicit value or fallback.
	}
	gpuMemMaxOverride := cliOverrides.GPUMemMaxGB
	if gpuMemMaxOverride == nil {
		gpuMemMaxOverride = intPtrOrNil(runGPUMemMax)
	}
	resolvedGPUMemGB, resolvedGPUMemMaxGB, _ := resolveEffectiveGPUMemAndCeiling(gpuMemCfg, func() *int {
		if cliOverrides.GPUMemGB != nil {
			return cliOverrides.GPUMemGB
		}
		return intPtrOrNil(runGPUMem)
	}(), gpuMemMaxOverride, gpu, gpuClass, runGPUMemStrict, gpuMemHardwareFloor || inheritedEffectiveGPUMem, host, projectName, command, oomFloor)
	diskMeta := buildDiskMetadata(runDiskGB, runDiskMaxGB, runRuntimeDiskGB)

	// Placement scoring (used for auto-placement and dry-run)
	gpuMemGB := 0
	if resolvedGPUMemGB != nil {
		gpuMemGB = *resolvedGPUMemGB
	}
	gpuMemMaxGB := 0
	if resolvedGPUMemMaxGB != nil {
		gpuMemMaxGB = *resolvedGPUMemMaxGB
	}
	resolvedConstraints, err := placement.ResolveConstraints(placement.ConstraintSource{
		GPUClass:             gpuClass,
		Provider:             requestedProvider,
		NumGPUs:              runGPUCount,
		GPUMemGB:             gpuMemGB,
		GPUCapacityGB:        gpuCapacityGB,
		GPUMemMaxGB:          gpuMemMaxGB,
		CPUCores:             runCPUCores,
		CPUMemGB:             db.EffectiveCPUMemGB(runCPUMem, runCPUMemStrict),
		HostMemGB:            runHostMem,
		Interconnect:         runInterconnect,
		Platform:             runPlatform,
		Inputs:               runInputs,
		Needs:                resolvedNeeds,
		Command:              command,
		EnvVars:              runEnvVars,
		Project:              projectName,
		Tags:                 runTags,
		RequiredCapabilities: requiredCapabilities,
		LocalDir:             localDir,
		SetupPolicy:          runSetupPolicy,
		CLIOverrides:         cliOverrides,
		// A reused closure must execute exactly as pinned; initial placement
		// agrees with the persisted ReusedFrom marker the backend derives
		// the same requirement from.
		RequiresPinnedSource: runSourceOf > 0,
	})
	if err != nil {
		return err
	}
	placementConstraints := resolvedConstraints.Constraints
	var placementR2Client *r2.Client
	if (host == "" || runDryRun) && len(resolvedNeeds) > 0 {
		placementR2Client, _ = buildRunPlacementR2Client(cfg)
	}
	persistMaxComputeCap := resolvedConstraints.MaxComputeCapForPersistence
	// Tip placement toward producers' live rental instances so --needs
	// consumers co-locate with their producers and can read outputs from
	// the shared workdir (the classifier in internal/campaign/
	// needs_classify.go does the actual routing at launch time).
	if !edgeSubmit {
		placementConstraints.PreferredInstanceIDs = campaign.PreferredInstanceIDsFromNeeds(cmd.Context(), database, resolvedNeeds)
	}
	// Match the payload set that will be persisted: explicit declarations
	// replace inherited payloads, while --from inherits them when none are
	// declared. Dispatch uses that persisted set to require runner state.
	localityPayloadCount := len(payloadDeclarations)
	if localityPayloadCount == 0 && fromJob != nil {
		donorPayloads, err := db.ListJobPayloads(cmd.Context(), database, fromJob.ID)
		if err != nil {
			return fmt.Errorf("read payloads from donor job %d: %w", fromJob.ID, err)
		}
		localityPayloadCount = len(donorPayloads)
	}
	// Reuse the producer's inventory host only when it passes the same hard
	// eligibility every placement candidate must pass. Otherwise the job keeps
	// ordinary automatic placement with its tags untouched (wb300).
	localityHostChosen := false
	if !edgeSubmit && host == "" && len(needsLocality.Hosts) > 0 {
		target, reason, localityErr := artifactLocalityTarget(cmd.Context(), database, needsLocality, placementConstraints, placementR2Client, localityRequiresRunnerState(localityPayloadCount, resolvedNeeds, needsLocality.Hosts, placementConstraints))
		if localityErr != nil {
			return fmt.Errorf("artifact locality scoring: %w", localityErr)
		}
		if target != "" {
			host = target
			localityHostChosen = true
		} else if reason != "" {
			fmt.Fprintf(cmd.ErrOrStderr(), "Note: %s; using automatic placement\n", reason)
		}
	}

	var capturedPayloads []db.JobPayload
	if !runDryRun {
		pendingSubmission.update("capturing_payload", "", 0)
		endPayloadCapture := rec.Phase("payload", "capturing immutable input artifacts")
		donorJobID := int64(0)
		if fromJob != nil {
			donorJobID = fromJob.ID
		}
		capturedPayloads, err = resolveRunPayloads(context.Background(), database, donorJobID, payloadDeclarations, cmd.ErrOrStderr())
		endPayloadCapture()
		if err != nil {
			return err
		}
	}

	if !edgeSubmit && runIdempotencyKey != "" {
		fenced, fenceErr := db.IsSubmitTokenFenced(database, submitToken)
		if fenceErr != nil {
			return fmt.Errorf("check idempotency key fence: %w", fenceErr)
		}
		if fenced {
			recordRejection("idempotency_key_fenced", db.ErrSubmitTokenFenced)
			return refuseFencedRun(cmd, fmt.Errorf("idempotency key %q: %w", runIdempotencyKey, db.ErrSubmitTokenFenced))
		}
		if existingID, ok, lookupErr := db.FindJobIDBySubmitToken(database, submitToken); lookupErr != nil {
			return fmt.Errorf("look up idempotency key: %w", lookupErr)
		} else if ok {
			if err := requireRunPayloadMatch(database, existingID, capturedPayloads); err != nil {
				return err
			}
			existing, getErr := db.GetJobByID(database, existingID)
			if getErr != nil {
				return fmt.Errorf("read idempotent submission: %w", getErr)
			}
			pendingSubmission.update("admitted", "", existingID)
			if runJSON {
				return emitRunReceiptForJob(cmd, database, existing, "deduplicated", false, true, runIdempotencyKey)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Job %s already exists for idempotency key %q\n", ids.FormatJobID(existingID), runIdempotencyKey)
			return nil
		}
	}

	if !edgeSubmit && shouldValidateRentalJobImage(host, runTags, runDraft, runDryRun) {
		endImageProbe := rec.Phase("submit", "validating container image")
		ctx, cancel := context.WithTimeout(context.Background(), campaign.ImageProbeTimeout)
		err := validateRentalJobImageFunc(ctx, cfg, localDir, command)
		cancel()
		endImageProbe()
		if err != nil {
			return err
		}
	}

	// Build predictor closure if configured and used by this path.
	var predict placement.JobPredictor
	if predictorNeeded {
		predict = placement.BuildJobPredictorFromConfig(cfg, placementConstraints)
	}

	if runDryRun {
		endPlacement := rec.Phase("placement", "scoring hosts")
		scores, err := placement.ScoreHostsWithPredictorAndR2(cmd.Context(), database, placementConstraints, nil, predict, placementR2Client)
		endPlacement()
		if err != nil {
			return fmt.Errorf("placement scoring: %w", err)
		}

		// Probe all scored hosts for liveness
		allHosts := make([]string, len(scores))
		for i, s := range scores {
			allHosts[i] = s.Host
		}
		liveness := placement.ProbeHosts(allHosts, 5*time.Second)

		w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintf(w, "HOST\tSCORE\tELIGIBLE\tONLINE\tREASONS\n")
		for _, s := range scores {
			eligible := "yes"
			if !s.Eligible {
				eligible = "no"
			}
			online := "yes"
			if !liveness[s.Host] {
				online = "no"
			}
			fmt.Fprintf(w, "%s\t%.1f\t%s\t%s\t%s\n", s.Host, s.Total, eligible, online, strings.Join(s.Reasons, "; "))
		}
		w.Flush()
		printSourceRootsPreview(cmd.OutOrStdout(), sourceMeta, remoteSourceRootForPreview(workingDir, ""))
		return nil
	}

	var edgeSourceDigest string
	var edgeSourceClosure []byte
	var edgeSourceOrigins *edge.SourceOriginCapture
	var publication *db.PublicationAdmissionMetadata
	pinPrefix := "pin source snapshot"
	if sourceReuse != nil {
		// Reuse adopts the recorded closure: no capture, hashing, or upload
		// of the current tree, and no replacement of the recorded pin. The
		// adopted closure keeps the EXACT SELECTED source attempt's
		// publication refs and completeness — never a different attempt's
		// latest-job metadata, and never a fresh capture of the materialized
		// view. A legacy record without evidence stays unknown (nil). Only
		// explicitly supplied external capture tokens are added below.
		pinPrefix = "reuse source closure"
		endSourceReuse := rec.Phase("source", "reusing recorded source closure")
		sourceMeta, err = sourceReuse.admit(cmd.ErrOrStderr(), runInputs, command)
		endSourceReuse()
		publication = sourceReuse.publication
		// Nothing below inspects the materialized view.
		sourceReuse.cleanup()
	} else {
		endSourcePin := rec.Phase("source", "pinning source snapshot")
		if edgeSubmit {
			sourceMeta, edgeSourceDigest, edgeSourceClosure, edgeSourceOrigins, err = buildEdgeSourceClosure(cmd.Context(), localDir, runInputs)
			if err == nil {
				publication = &db.PublicationAdmissionMetadata{OriginsKnown: true}
			}
		} else {
			sourceMeta, publication, err = pinRunSourceSnapshotFunc(context.Background(), database, localDir, runInputs, []string{command})
		}
		endSourcePin()
	}
	if err != nil {
		pinErr := fmt.Errorf("%s: %w", pinPrefix, err)
		recordRejection("source_pin_failed", pinErr)
		if runJSON {
			if emitErr := emitRunReceipt(cmd, runSubmissionReceipt{
				PlacementDecision: "not_accepted",
				SelectedHost:      host,
				IdempotencyKey:    runIdempotencyKey,
				Rejection:         newRunRejection("source_pin_failed", pinErr),
			}); emitErr != nil {
				return emitErr
			}
		}
		return pinErr
	}
	publication, err = mergePublicationCaptureTokens(publication, runPublicationCaptureTokens)
	if err != nil {
		return err
	}
	var agentMetadata *db.JobAgentMetadata
	if len(requiredCapabilities) > 0 {
		agentMetadata = &db.JobAgentMetadata{RequiredCapabilities: requiredCapabilities}
	}

	buildRunQueueParams := func(targetHost string) ops.QueueJobParams {
		return buildRunRequest(runRequestParts{
			Host:             targetHost,
			WorkingDir:       workingDir,
			Command:          command,
			Description:      runDescription,
			Project:          projectName,
			EnvVars:          runEnvVars,
			Tags:             runTags,
			GPUClass:         gpuClass,
			Platform:         runPlatform,
			GPUMemGB:         resolvedGPUMemGB,
			GPUMemMaxGB:      resolvedGPUMemMaxGB,
			DepSpec:          encodeQueueDependencies(buildRunDependencies()),
			Inputs:           runInputs,
			Payloads:         capturedPayloads,
			BestEffortInputs: bestEffortInputs,
			CPUReserveCores:  runCPUReserve,
			SetupPolicy:      runSetupPolicy,
			Outputs:          runOutputs,
			OutputDirs:       outputDirs,
			Produces:         runProduces,
			Needs:            resolvedNeeds,
			Disk:             diskMeta,
			Attributes:       runAttributes,
			Metadata: &db.JobMetadata{
				Source:                      sourceMeta,
				Agent:                       agentMetadata,
				SubmissionNonce:             submissionNonce,
				WallTimeSeconds:             effectiveWallTimeSeconds,
				AllocationCheckpoint:        effectiveAllocationCheckpoint,
				GPUIdleTimeoutSeconds:       effectiveGPUIdleTimeoutSeconds,
				StdoutSilenceTimeoutSeconds: effectiveStdoutSilenceTimeoutSeconds,
				InputsReplacedByCLI:         inputsReplacedByCLI,
				AutoInputsSuppressed:        runNoAutoInputs,
				DuplicateRunRisk:            effectiveDuplicateRunRisk,
			},
			CLIOverrides:     cliOverrides,
			MaxComputeCap:    persistMaxComputeCap,
			SubmitToken:      submitToken,
			SubmitterSession: runSubmitterSession,
			Publication:      publication,
		})
	}

	if edgeSubmit {
		if err := rejectEdgeSecretImports(runSecretImports); err != nil {
			return err
		}
		return submitEdgeJob(cmd.Context(), cmd.OutOrStdout(), activeEdgeSubmit, cfg,
			buildRunQueueParams(host), edgeSourceDigest, edgeSourceClosure, edgeSourceOrigins)
	}

	// Route through local placement for non-draft, non-dependency submissions.
	// Auto-placement records jobs first and lets the daemon/autopilot do slow
	// live probes and dispatch. It may choose an on-prem host from recent DB
	// observations, but never contacts SSH on the submit path.
	if !runDraft && len(runAfter) == 0 && len(runAfterAny) == 0 {
		var placementResult *placement.PlacementResult
		var placementPlan *placement.PlacementPlan
		autoPlacementPendingReason := blockreason.ReasonPlacementPending
		autoPlacedFromDB := false

		if host == "" {
			if fastAutoSubmit {
				endPlacement := rec.Phase("placement", "checking recent host state")
				plan, recent, err := evaluateRecentOnPremPlacementWithR2(cmd.Context(), database, placementConstraints, placementR2Client)
				endPlacement()
				if err != nil {
					return err
				}
				autoPlacementPendingReason = fastSubmitPendingReasonForRecentOnPrem(autoPlacementPendingReason, runTags, recent, plan)
				if recent && plan != nil {
					placementPlan = plan
					pick := plan.Fast
					if pick == nil {
						pick = plan.Cheap
					}
					if pick != nil && pick.Kind == placement.CandidateOnPrem && pick.OnPrem != nil {
						placementResult = pick.OnPrem
						host = pick.OnPrem.Host
						autoPlacedFromDB = true
						oplog.Log(oplog.OpPlacementDecided,
							oplog.WithHost(host),
							oplog.WithDetail(placement.FormatPlacementDetail(pick.OnPrem)))
					}
				}
			} else {
				sources := []placement.CandidateSource{&placement.OnPremSource{R2Client: placementR2Client}, &campaign.ReuseSource{}}
				if runIfOnline {
					sources = []placement.CandidateSource{&placement.OnPremSource{R2Client: placementR2Client}}
				}
				endPlacement := rec.Phase("placement", "evaluating placement")
				plan, err := evaluateRunPlacementFunc(cmd.Context(), placement.EvaluateRequest{
					Constraints: placementConstraints,
					Predictor:   predict,
					Sources:     sources,
					Database:    database,
				})
				endPlacement()
				if err != nil {
					if runIfOnline {
						recordRejection("placement_evaluation_failed", err)
					}
					if runIfOnline && runJSON {
						_ = emitRunReceipt(cmd, runSubmissionReceipt{
							PlacementDecision: "not_accepted",
							SourcePin:         sourcePinFromMetadata(sourceMeta),
							IdempotencyKey:    runIdempotencyKey,
							Rejection:         newRunRejection("placement_evaluation_failed", err),
						})
					}
					return err
				}
				placementPlan = plan
				pick := plan.Fast
				if pick == nil {
					pick = plan.Cheap
				}
				if pick != nil && pick.Kind == placement.CandidateOnPrem && pick.OnPrem != nil {
					placementResult = pick.OnPrem
					host = pick.OnPrem.Host
					oplog.Log(oplog.OpPlacementDecided,
						oplog.WithHost(host),
						oplog.WithDetail(placement.FormatPlacementDetail(pick.OnPrem)))
				}
			}
		}

		params := buildRunQueueParams(host)

		if err := validatePinnedHostQueueGate(host, placementConstraints); err != nil {
			return err
		}
		if runIfOnline {
			if host == "" {
				err := fmt.Errorf("no eligible inventory host is online; no job was created")
				recordRejection("no_eligible_online_host", err)
				if runJSON {
					_ = emitRunReceipt(cmd, runSubmissionReceipt{
						PlacementDecision: "not_accepted",
						SourcePin:         sourcePinFromMetadata(sourceMeta),
						IdempotencyKey:    runIdempotencyKey,
						Rejection:         newRunRejection("no_eligible_online_host", err),
					})
				}
				return err
			}
			if spec := inventory.FindHost(host); spec != nil {
				verdict := placement.CheckHostConstraintsWithActiveJobs(cmd.Context(), database, *spec, placementConstraints)
				if !verdict.Eligible {
					err := fmt.Errorf("host %s cannot accept the job: %s; no job was created", host, strings.Join(verdict.Messages(), "; "))
					recordRejection("host_constraints_unsatisfied", err)
					if runJSON {
						_ = emitRunReceipt(cmd, runSubmissionReceipt{
							PlacementDecision: "not_accepted",
							SelectedHost:      host,
							SourcePin:         sourcePinFromMetadata(sourceMeta),
							IdempotencyKey:    runIdempotencyKey,
							Rejection:         newRunRejection("host_constraints_unsatisfied", err),
						})
					}
					return err
				}
			}
			if !placement.ProbeHosts([]string{host}, 5*time.Second)[host] {
				err := fmt.Errorf("host %s is offline; no job was created", host)
				recordRejection("host_offline", err)
				if runJSON {
					_ = emitRunReceipt(cmd, runSubmissionReceipt{
						PlacementDecision: "not_accepted",
						SelectedHost:      host,
						SourcePin:         sourcePinFromMetadata(sourceMeta),
						IdempotencyKey:    runIdempotencyKey,
						Rejection:         newRunRejection("host_offline", err),
					})
				}
				return err
			}
		}

		// Concentration check: when the user's constraints look likely
		// to match a narrow slice of the offer pool, warn before the
		// job is queued so they can broaden the constraint. Stays quiet
		// on healthy pools and on cold starts. Best-effort — a query
		// failure isn't worth blocking submission for.
		if host == "" && gpuClass != "" {
			vram := 0
			if resolvedGPUMemGB != nil {
				vram = *resolvedGPUMemGB
			}
			if w, err := bidding.CheckOfferConcentration(database, gpuClass, vram); err == nil && w.Message != "" {
				fmt.Fprintf(os.Stderr, "warning: %s\n", w.Message)
			}
		}

		endSubmit := rec.Phase("submit", "submitting job")
		admissionStarted = true
		var jobID int64
		secretImportTxn, err := admitWithSecretImports(runSecretImports, func() error {
			var recordErr error
			jobID, recordErr = recordAndPlaceRunRequest(cmd.Context(), database, params, nil, recordQueuedJobMutationFunc)
			return recordErr
		})
		endSubmit()
		if err != nil {
			return refuseAdmission(fmt.Errorf("submit job: %w", err))
		}
		defer func() {
			if commitErr := secretImportTxn.Commit(); commitErr != nil {
				slog.Warn("failed to release secret import lock", "error", commitErr)
			}
		}()
		if submissionNonce != "" {
			recorded, getErr := db.GetJobByID(database, jobID)
			if getErr != nil {
				return fmt.Errorf("read idempotent submission: %w", getErr)
			}
			if recorded == nil {
				return fmt.Errorf("job %d disappeared after idempotent admission; submission status unknown", jobID)
			}
			if recorded.Metadata == nil || recorded.Metadata.SubmissionNonce != submissionNonce {
				if rollbackErr := secretImportTxn.Rollback(); rollbackErr != nil {
					return fmt.Errorf("restore env-sourced secrets after idempotent deduplication: %w", rollbackErr)
				}
				pendingSubmission.update("admitted", "", jobID)
				if runJSON {
					return emitRunReceiptForJob(cmd, database, recorded, "deduplicated", false, true, runIdempotencyKey)
				}
				fmt.Fprintf(cmd.OutOrStdout(), "Job %s already exists for idempotency key %q\n", ids.FormatJobID(jobID), runIdempotencyKey)
				return nil
			}
		}
		pendingSubmission.update("admitted", "", jobID)
		recordRunPlacementTelemetry(database, cfg, jobID, "run", "fast", placementPlan, placementResult, predict)

		// Store placement telemetry if auto-placement was used
		if placementResult != nil {
			meta := buildPlacementMeta(placementResult, predict)
			if err := db.SetJobPlacementMeta(database, jobID, meta); err != nil {
				slog.Warn("failed to save placement meta", "error", err)
			}
		}

		if runIfOnline {
			if spec := inventory.FindHost(host); spec != nil {
				admittedConstraints := placementConstraints
				admittedConstraints.SelfJobID = jobID
				verdict := placement.CheckHostConstraintsWithActiveJobs(cmd.Context(), database, *spec, admittedConstraints)
				if !verdict.Eligible {
					// The admission bookkeeping lost the race, so no
					// dispatch was attempted: the record is fresh and
					// cannot have attempts.
					if deleteErr := db.DeleteQueuedJobIfNeverStarted(database, jobID); deleteErr != nil {
						return fmt.Errorf("capability admission failed and cleanup of %s failed: %v", ids.FormatJobID(jobID), deleteErr)
					}
					if rollbackErr := secretImportTxn.Rollback(); rollbackErr != nil {
						return fmt.Errorf("restore env-sourced secrets after admission cleanup: %w", rollbackErr)
					}
					pendingSubmission.undoAdmission(jobID)
					pendingSubmission.resolve()
					err := fmt.Errorf("host %s lost the admission race: %s; no job was created", host, strings.Join(verdict.Messages(), "; "))
					recordRejection("admission_race_lost", err)
					if runJSON {
						_ = emitRunReceipt(cmd, runSubmissionReceipt{
							PlacementDecision: "not_accepted",
							SelectedHost:      host,
							SourcePin:         sourcePinFromMetadata(sourceMeta),
							IdempotencyKey:    runIdempotencyKey,
							Rejection:         newRunRejection("admission_race_lost", err),
						})
					}
					return err
				}
			}
			endSync := rec.Phase("sync", fmt.Sprintf("dispatching immediately to %s", host))
			syncResult, syncErr := syncRunHostFunc(database, host, ops.HostSyncOptions{
				Timeout: 10 * time.Second,
				Logger:  ops.NewSilentSyncLogger(),
			}, func(h string) (bool, error) {
				return ensureQueueRunnerStartedWithDatabase(database, h)
			})
			endSync()
			job, getErr := db.GetJobByID(database, jobID)
			accepted := getErr == nil && job != nil && job.LastSyncedStatus == db.StatusQueued
			unobserved := syncErr == nil && !syncResult.HostContacted
			if !accepted && !unobserved {
				// Cleanup belongs to a proven failure only. When the host was
				// never contacted inside the budget the outcome is unobserved,
				// so the job is left in place for the daemon; see below.
				deleteErr := db.DeleteQueuedJobIfNeverStarted(database, jobID)
				if errors.Is(deleteErr, db.ErrJobAlreadyStarted) {
					accepted = true
					job, _ = db.GetJobByID(database, jobID)
					fmt.Fprintf(cmd.ErrOrStderr(), "Note: job %s dispatched and started before the receipt check; keeping it\n", ids.FormatJobID(jobID))
				} else if deleteErr != nil {
					return fmt.Errorf("immediate dispatch failed and cleanup of %s failed: %v (sync: %v)", ids.FormatJobID(jobID), deleteErr, syncErr)
				} else {
					if rollbackErr := secretImportTxn.Rollback(); rollbackErr != nil {
						return fmt.Errorf("restore env-sourced secrets after dispatch cleanup: %w", rollbackErr)
					}
					pendingSubmission.undoAdmission(jobID)
					pendingSubmission.resolve()
				}
			}
			if !accepted {
				// The host was never contacted inside the budget, which is an
				// observation failure rather than a refusal. That budget is
				// 10s while a real source sync to studio measures 34-580s, so
				// reporting the deadline as "the host never acknowledged"
				// destroyed work that would have run: a canary whose ack leg
				// exceeded 145s completed on the host as wj8492, and one
				// consumer's request spent all six attempts this way, minting
				// six cycles for one subject.
				//
				// The job stays queued and the daemon finishes the dispatch,
				// which is the path a non-immediate submission already takes.
				// A hard sync error still refuses, and so does a contacted
				// host that did not queue the job: both are evidence about the
				// host rather than about our deadline.
				if unobserved && job != nil {
					if commitErr := secretImportTxn.Commit(); commitErr != nil {
						return fmt.Errorf("release secret import lock: %w", commitErr)
					}
					ensureDaemonForWork(os.Stderr)
					if runJSON {
						return finishReceipt(emitRunReceiptForJob(cmd, database, job, "queued", false, false, runIdempotencyKey))
					}
					fmt.Fprintf(cmd.OutOrStdout(), "Job %s queued on %s; immediate dispatch was not acknowledged within the budget, the daemon will complete it\n", ids.FormatJobID(jobID), host)
					return finishReceipt(nil)
				}
				code := "dispatch_not_acknowledged"
				var err error
				if syncErr != nil {
					code = "immediate_dispatch_failed"
					err = fmt.Errorf("immediate dispatch to %s failed; no job was created: %w", host, syncErr)
				} else {
					err = fmt.Errorf("immediate dispatch to %s was not acknowledged; no job was created (contacted=%t)", host, syncResult.HostContacted)
				}
				recordRejection(code, err)
				if runJSON {
					_ = emitRunReceipt(cmd, runSubmissionReceipt{
						PlacementDecision: "not_accepted",
						SelectedHost:      host,
						SourcePin:         sourcePinFromMetadata(sourceMeta),
						IdempotencyKey:    runIdempotencyKey,
						Rejection:         newRunRejection(code, err),
					})
				}
				return err
			}
			if commitErr := secretImportTxn.Commit(); commitErr != nil {
				return fmt.Errorf("release secret import lock: %w", commitErr)
			}
			ensureDaemonForWork(os.Stderr)
			if runJSON {
				return finishReceipt(emitRunReceiptForJob(cmd, database, job, "accepted_immediately", true, false, runIdempotencyKey))
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Job %s accepted immediately on %s\n", ids.FormatJobID(jobID), host)
			if err := pendingSubmission.receiptDelivered(receiptOutput); err != nil {
				return err
			}
			if runWait {
				rec.PrintSummary()
				return waitForRunJobCompletionFunc(cmd.Context(), database, jobID, false)
			}
			if runFollow {
				rec.PrintSummary()
				return followRunJobFunc(cmd.Context(), database, jobID, host, false)
			}
			return nil
		}
		if commitErr := secretImportTxn.Commit(); commitErr != nil {
			return fmt.Errorf("release secret import lock: %w", commitErr)
		}

		if host == "" {
			accepted, err := trySubmitJobToGraceReuse(cmd, database, jobID)
			if err != nil {
				return err
			}
			if accepted {
				if runJSON {
					job, _ := db.GetJobByID(database, jobID)
					return finishReceipt(emitRunReceiptForJob(cmd, database, job, "accepted_immediately", true, false, runIdempotencyKey))
				}
				return finishReceipt(nil)
			}
			reasons := []string{autoPlacementPendingReason}
			if err := db.SetJobPlacementReasons(database, jobID, reasons); err != nil {
				slog.Warn("failed to save unplaced reasons", "job_id", jobID, "error", err)
			}
			ensureDaemonForWork(os.Stderr)
			if runJSON {
				job, _ := db.GetJobByID(database, jobID)
				return finishReceipt(emitRunReceiptForJob(cmd, database, job, "queued", false, false, runIdempotencyKey))
			}
			printAutoPlacementPending(cmd.Context(), cmd.OutOrStdout(), database, jobID, autoPlacementPendingReason)
			return finishReceipt(nil)
		}

		w := cmd.OutOrStdout()
		if !runJSON {
			fmt.Fprintf(w, "Job #%d queued on %s\n", jobID, host)
		}
		if !runJSON && placementResult != nil && placementResult.CompletionEst.Mean > 0 {
			est := placementResult.CompletionEst
			fmt.Fprintf(w, "  Est. completion: ~%.0fm", est.Mean.Minutes())
			// Show breakdown if any component is significant
			parts := []string{}
			if placementResult.Scores != nil {
				for _, s := range placementResult.Scores {
					if s.Host == host {
						if s.QueueDrainEst.Mean > 0 {
							parts = append(parts, fmt.Sprintf("%.0fm queue", s.QueueDrainEst.Mean.Minutes()))
						}
						if s.TransferEst.Mean > 0 {
							parts = append(parts, fmt.Sprintf("%.0fm transfer", s.TransferEst.Mean.Minutes()))
						}
						parts = append(parts, fmt.Sprintf("%.0fm run", s.RunEst.Mean.Minutes()))
						break
					}
				}
			}
			if len(parts) > 0 {
				fmt.Fprintf(w, " (%s)", strings.Join(parts, " + "))
			}
			fmt.Fprintln(w)
		}
		if !runJSON {
			printRunSubmissionExpectation(cmd.Context(), w, database, jobID)
			printSubmissionPreview(w, placementResult)
			fmt.Fprintln(w)
			fmt.Fprintf(w, "  Working dir: %s\n", workingDir)
			fmt.Fprintf(w, "  Command: %s\n", command)
			if runDescription != "" {
				fmt.Fprintf(w, "  Description: %s\n", runDescription)
			}
			if len(runEnvVars) > 0 {
				fmt.Fprintf(w, "  Env vars: %s\n", formatEnvVarsForDisplay(runEnvVars))
			}
			printDiskPreview(w, diskMeta)
			printSourceRootsPreview(w, sourceMeta, remoteSourceRootForPreview(workingDir, host))
		}

		// Push explicit-host jobs immediately. Auto-placed jobs intentionally
		// leave dispatch to the daemon so submission avoids live SSH probes.
		deferred := autoPlacedFromDB || localityHostChosen
		if deferred {
			rec.Event("sync deferred — daemon will dispatch selected host")
		} else {
			deferred = !syncHostWithProgress(database, host, runNoSync, rec)
		}
		ensureDaemonForWork(os.Stderr)
		if runJSON {
			job, _ := db.GetJobByID(database, jobID)
			acceptedImmediately := job != nil && job.LastSyncedStatus == db.StatusQueued
			decision := "queued"
			if acceptedImmediately {
				decision = "accepted_immediately"
			}
			return finishReceipt(emitRunReceiptForJob(cmd, database, job, decision, acceptedImmediately, false, runIdempotencyKey))
		}

		if err := pendingSubmission.receiptDelivered(receiptOutput); err != nil {
			return err
		}

		// wait/follow handlers call os.Exit, which would bypass the deferred
		// PrintSummary. Print it now so the user sees phase timing before
		// the wait begins. PrintSummary is idempotent.
		if runWait {
			rec.PrintSummary()
			return waitForRunJobCompletionFunc(cmd.Context(), database, jobID, deferred)
		}
		if runFollow {
			rec.PrintSummary()
			return followRunJobFunc(cmd.Context(), database, jobID, host, deferred)
		}
		return nil
	}

	// Below: draft or dependency modes only.

	if runDraft {
		return recordDraftRunJob(cmd, database, draftRunParams{
			Config:                      cfg,
			Host:                        host,
			WorkingDir:                  workingDir,
			Command:                     command,
			SetupPolicy:                 runSetupPolicy,
			Description:                 runDescription,
			ProjectName:                 projectName,
			SubmitterSession:            runSubmitterSession,
			EnvVars:                     runEnvVars,
			Tags:                        runTags,
			SecretImports:               runSecretImports,
			GPU:                         gpu,
			GPUClass:                    gpuClass,
			GPUMemGB:                    resolvedGPUMemGB,
			GPUMemMaxGB:                 resolvedGPUMemMaxGB,
			MaxComputeCap:               persistMaxComputeCap,
			CLIOverrides:                cliOverrides,
			Inputs:                      runInputs,
			Payloads:                    capturedPayloads,
			BestEffortInputs:            bestEffortInputs,
			Outputs:                     runOutputs,
			OutputDirs:                  outputDirs,
			Produces:                    runProduces,
			Needs:                       resolvedNeeds,
			Disk:                        diskMeta,
			Source:                      sourceMeta,
			Publication:                 publication,
			Attributes:                  runAttributes,
			WallTimeSeconds:             effectiveWallTimeSeconds,
			AllocationCheckpoint:        effectiveAllocationCheckpoint,
			GPUIdleTimeoutSeconds:       effectiveGPUIdleTimeoutSeconds,
			StdoutSilenceTimeoutSeconds: effectiveStdoutSilenceTimeoutSeconds,
			InputsReplacedByCLI:         inputsReplacedByCLI,
			AutoInputsSuppressed:        runNoAutoInputs,
			DuplicateRunRisk:            effectiveDuplicateRunRisk,
		})
	}

	// Placement for dependency modes (--after, --after-any).
	var placementResult *placement.PlacementResult
	if host == "" {
		endPlacement := rec.Phase("placement", "evaluating placement")
		plan, err := placement.Evaluate(cmd.Context(), placement.EvaluateRequest{
			Constraints: placementConstraints,
			Predictor:   predict,
			Sources:     []placement.CandidateSource{buildRunDependencyOnPremSource(placementR2Client)},
			Database:    database,
		})
		endPlacement()
		if err != nil {
			return fmt.Errorf("auto-placement failed: %w", err)
		}
		if !plan.Unplaced && plan.Cheap != nil && plan.Cheap.OnPrem != nil {
			placementResult = plan.Cheap.OnPrem
			host = plan.Cheap.OnPrem.Host
			oplog.Log(oplog.OpPlacementDecided,
				oplog.WithHost(host),
				oplog.WithDetail(placement.FormatPlacementDetail(plan.Cheap.OnPrem)))
		}
	}

	// Unplaced jobs: record locally and prompt for cloud launch
	if host == "" {
		params := buildRunQueueParams("")
		endSubmit := rec.Phase("submit", "recording unplaced job")
		admissionStarted = true
		var jobID int64
		secretImportTxn, err := admitWithSecretImports(runSecretImports, func() error {
			var recordErr error
			jobID, recordErr = recordQueuedJobSingleWriter(database, params)
			return recordErr
		})
		endSubmit()
		if err != nil {
			return refuseAdmission(fmt.Errorf("record unplaced job: %w", err))
		}
		defer func() {
			if commitErr := secretImportTxn.Commit(); commitErr != nil {
				slog.Warn("failed to release secret import lock", "error", commitErr)
			}
		}()
		// A concurrent submission under the same key wins the record and this
		// invocation is deduplicated onto its job: report that, and leave the
		// winner's placement telemetry and reasons alone.
		if submissionNonce != "" {
			recorded, getErr := db.GetJobByID(database, jobID)
			if getErr != nil {
				return fmt.Errorf("read idempotent submission: %w", getErr)
			}
			if recorded == nil {
				return fmt.Errorf("job %d disappeared after idempotent admission; submission status unknown", jobID)
			}
			if recorded.Metadata == nil || recorded.Metadata.SubmissionNonce != submissionNonce {
				if rollbackErr := secretImportTxn.Rollback(); rollbackErr != nil {
					return fmt.Errorf("restore env-sourced secrets after idempotent deduplication: %w", rollbackErr)
				}
				pendingSubmission.update("admitted", "", jobID)
				if err := requireRunPayloadMatch(database, jobID, capturedPayloads); err != nil {
					return err
				}
				if runJSON {
					return emitRunReceiptForJob(cmd, database, recorded, "deduplicated", false, true, runIdempotencyKey)
				}
				fmt.Fprintf(cmd.OutOrStdout(), "Job %s already exists for idempotency key %q\n", ids.FormatJobID(jobID), runIdempotencyKey)
				return nil
			}
		}
		if commitErr := secretImportTxn.Commit(); commitErr != nil {
			return fmt.Errorf("release secret import lock: %w", commitErr)
		}
		pendingSubmission.update("admitted", "", jobID)
		recordRunPlacementTelemetry(database, cfg, jobID, "run", "cheap", nil, placementResult, predict)
		if reasons, reasonErr := placement.ExplainUnplaced(cmd.Context(), database, placementConstraints); reasonErr != nil {
			slog.Warn("failed to explain unplaced job", "job_id", jobID, "error", reasonErr)
		} else if err := db.SetJobPlacementReasons(database, jobID, reasons); err != nil {
			slog.Warn("failed to save unplaced reasons", "job_id", jobID, "error", err)
		}
		// wb297: every successful dependent admission returns the created
		// identity. The rental-hint message below is advisory and
		// config-gated, so the recorded job ID is reported unconditionally,
		// matching the placed dependent and automatic unplaced paths.
		if runJSON {
			return finishReceipt(emitAdmittedRunReceipt(cmd, database, jobID, runIdempotencyKey))
		}
		fmt.Fprintf(cmd.OutOrStdout(), "Job %s recorded (unplaced — awaiting placement)\n", ids.FormatJobID(jobID))
		if cfg.ShowRentalHints {
			printUnplacedJobMessage(cmd.OutOrStdout(), jobID, placementConstraints, placementResult)
		}
		return finishReceipt(nil)
	}

	oplog.Log(oplog.OpCLICommand, oplog.WithHost(host), oplog.WithDetailf("run mode=queue cmd=%s", command))

	if err := validatePinnedHostQueueGate(host, placementConstraints); err != nil {
		return err
	}

	// Handle --after/--depends-on and --after-any dependencies (always uses remote queue)
	if len(runAfter) > 0 || len(runAfterAny) > 0 {
		// Dependency admissions join the idempotency contract: a retry under
		// the same key returns the recorded job instead of queueing a
		// duplicate, and a fenced key is refused before anything is queued.
		// The state read is one statement so a concurrent admission plus
		// fence is never split into a stale "absent and unfenced" answer;
		// the record itself re-checks both under the write lock through the
		// submit token passed to queueJob below.
		if runIdempotencyKey != "" {
			state, stateErr := db.LookupSubmitTokenState(database, submitToken)
			if stateErr != nil {
				return fmt.Errorf("look up idempotency key: %w", stateErr)
			}
			if state.Fenced {
				recordRejection("idempotency_key_fenced", db.ErrSubmitTokenFenced)
				return refuseFencedRun(cmd, fmt.Errorf("idempotency key %q: %w", runIdempotencyKey, db.ErrSubmitTokenFenced))
			}
			if state.Found {
				pendingSubmission.update("admitted", "", state.JobID)
				if err := requireRunPayloadMatch(database, state.JobID, capturedPayloads); err != nil {
					return err
				}
				if runJSON {
					existing, getErr := db.GetJobByID(database, state.JobID)
					if getErr != nil {
						return fmt.Errorf("read idempotent submission: %w", getErr)
					}
					if existing == nil {
						return fmt.Errorf("job %d disappeared after idempotent admission; submission status unknown", state.JobID)
					}
					return emitRunReceiptForJob(cmd, database, existing, "deduplicated", false, true, runIdempotencyKey)
				}
				fmt.Fprintf(cmd.OutOrStdout(), "Job %s already exists for idempotency key %q\n", ids.FormatJobID(state.JobID), runIdempotencyKey)
				return nil
			}
		}
		deps := []queueDependency{}
		cloudAfter := []db.JobDependencyRef{}
		waitType := "succeed"
		afterIDs := runAfter
		allowFailure := len(runAfterAny) > 0
		if allowFailure {
			afterIDs = runAfterAny
			waitType = "complete"
		}
		for _, afterID := range afterIDs {
			localDep, cloudDep, err := resolveDependencyForTarget(database, afterID, host, allowFailure)
			if err != nil {
				return err
			}
			if localDep != nil {
				deps = append(deps, *localDep)
			}
			if cloudDep != nil {
				cloudAfter = append(cloudAfter, *cloudDep)
			}
		}
		endSubmit := rec.Phase("submit", "queueing dependent job")
		// queueJob includes validation and recording but does not expose a
		// commit outcome on error. Treat an opaque error conservatively, not
		// as proof of rejection (nor is a subsequent lookup miss proof).
		admissionStarted = true
		res, err := queueJob(database, queueJobOptions{
			Host:                        host,
			WorkingDir:                  workingDir,
			Command:                     command,
			Description:                 runDescription,
			Project:                     projectName,
			SubmitterSession:            runSubmitterSession,
			EnvVars:                     runEnvVars,
			SecretImports:               runSecretImports,
			Tags:                        runTags,
			GPU:                         gpu,
			GPUClass:                    gpuClass,
			GPUMemGB:                    resolvedGPUMemGB,
			GPUMemMaxGB:                 resolvedGPUMemMaxGB,
			CPUCores:                    runCPUCores,
			CPUMemGB:                    db.EffectiveCPUMemGB(runCPUMem, runCPUMemStrict),
			HostMemGB:                   runHostMem,
			Interconnect:                runInterconnect,
			Platform:                    runPlatform,
			Dependencies:                deps,
			CPUReserveCores:             runCPUReserve,
			SetupPolicy:                 runSetupPolicy,
			AutoStart:                   true,
			Inputs:                      runInputs,
			BestEffortInputs:            bestEffortInputs,
			Outputs:                     runOutputs,
			OutputDirs:                  outputDirs,
			Produces:                    runProduces,
			Needs:                       resolvedNeeds,
			Payloads:                    capturedPayloads,
			CloudAfter:                  cloudAfter,
			GPUMemStrict:                true, // GPUMemGB is already resolved above; avoid re-applying headroom.
			Disk:                        diskMeta,
			Source:                      sourceMeta,
			Publication:                 publication,
			Attributes:                  runAttributes,
			WallTimeSeconds:             effectiveWallTimeSeconds,
			AllocationCheckpoint:        effectiveAllocationCheckpoint,
			GPUIdleTimeoutSeconds:       effectiveGPUIdleTimeoutSeconds,
			StdoutSilenceTimeoutSeconds: effectiveStdoutSilenceTimeoutSeconds,
			InputsReplacedByCLI:         inputsReplacedByCLI,
			AutoInputsSuppressed:        runNoAutoInputs,
			DuplicateRunRisk:            effectiveDuplicateRunRisk,
			CLIOverrides:                cliOverrides,
			WarningWriter:               cmd.ErrOrStderr(),
			MaxComputeCap:               persistMaxComputeCap,
			SubmitToken:                 submitToken,
			SubmissionNonce:             submissionNonce,
		})
		endSubmit()
		if err != nil {
			return refuseAdmission(fmt.Errorf("queue job: %w", err))
		}
		jobID := res.JobID
		defer func() {
			if commitErr := res.secretImports.Commit(); commitErr != nil {
				slog.Warn("failed to release secret import lock", "error", commitErr)
			}
		}()
		// A concurrent submission under the same key wins the record and this
		// invocation is deduplicated onto its job; report that instead of
		// claiming a new admission.
		if submissionNonce != "" {
			recorded, getErr := db.GetJobByID(database, jobID)
			if getErr != nil {
				return fmt.Errorf("read idempotent submission: %w", getErr)
			}
			if recorded == nil {
				return fmt.Errorf("job %d disappeared after idempotent admission; submission status unknown", jobID)
			}
			if recorded.Metadata == nil || recorded.Metadata.SubmissionNonce != submissionNonce {
				if rollbackErr := res.secretImports.Rollback(); rollbackErr != nil {
					return fmt.Errorf("restore env-sourced secrets after idempotent deduplication: %w", rollbackErr)
				}
				pendingSubmission.update("admitted", "", jobID)
				if err := requireRunPayloadMatch(database, jobID, capturedPayloads); err != nil {
					return err
				}
				if runJSON {
					return emitRunReceiptForJob(cmd, database, recorded, "deduplicated", false, true, runIdempotencyKey)
				}
				fmt.Fprintf(cmd.OutOrStdout(), "Job %s already exists for idempotency key %q\n", ids.FormatJobID(jobID), runIdempotencyKey)
				return nil
			}
		}
		if commitErr := res.secretImports.Commit(); commitErr != nil {
			return fmt.Errorf("release secret import lock: %w", commitErr)
		}
		pendingSubmission.update("admitted", "", jobID)
		if runJSON {
			// Acknowledge ledger admission before attempting remote dispatch.
			if err := finishReceipt(emitAdmittedRunReceipt(cmd, database, jobID, runIdempotencyKey)); err != nil {
				return err
			}
			syncHostWithProgress(database, host, runNoSync, rec)
			return nil
		}
		w := cmd.OutOrStdout()
		fmt.Fprintf(w, "Job %s added to queue on %s; waiting for", ids.FormatJobID(jobID), host)
		for _, afterID := range afterIDs {
			fmt.Fprintf(w, " %s", ids.FormatJobID(afterID))
		}
		fmt.Fprintf(w, " to %s\n\n", waitType)
		fmt.Fprintf(w, "  Working dir: %s\n", workingDir)
		fmt.Fprintf(w, "  Command: %s\n", command)
		if runDescription != "" {
			fmt.Fprintf(w, "  Description: %s\n", runDescription)
		}
		if len(runEnvVars) > 0 {
			fmt.Fprintf(w, "  Env vars: %s\n", formatEnvVarsForDisplay(runEnvVars))
		}
		printDiskPreview(w, diskMeta)
		printSourceRootsPreview(w, sourceMeta, remoteSourceRootForPreview(workingDir, host))
		if err := printRunPayloadReceipt(w, database, jobID); err != nil {
			return err
		}
		if err := finishReceipt(nil); err != nil {
			return err
		}

		syncHostWithProgress(database, host, runNoSync, rec)
		return nil
	}

	return nil
}

func fastSubmitPendingReasonForRecentOnPrem(current string, tags []string, recent bool, plan *placement.PlacementPlan) string {
	if !db.HasInventoryTag(tags) {
		return current
	}
	if !recent {
		return "recent host state unavailable"
	}
	if plan != nil && plan.Unplaced {
		return "waiting for an eligible on-prem host"
	}
	return current
}

func scanRunScriptMeta(localDir, command string) (*dataloc.ScriptMeta, error) {
	scriptMeta, err := dataloc.ScanScriptMeta(localDir, command)
	if err != nil {
		return nil, fmt.Errorf("invalid script metadata: %w", err)
	}
	return scriptMeta, nil
}

// normalizeInterconnect validates the flag value and phrases the error in
// flag terms. The rule itself lives in placement, which is also where script
// metadata is validated, so the two cannot accept different sets.
func normalizeInterconnect(value string) (string, error) {
	v, err := placement.NormalizeInterconnect(value)
	if err != nil {
		return "", fmt.Errorf("--interconnect must be one of %s", strings.Join(placement.InterconnectValues, ", "))
	}
	return v, nil
}

func evaluateRecentOnPremPlacement(ctx context.Context, database *sql.DB, constraints placement.Constraints) (*placement.PlacementPlan, bool, error) {
	return evaluateRecentOnPremPlacementWithR2(ctx, database, constraints, nil)
}

func evaluateRecentOnPremPlacementWithR2(ctx context.Context, database *sql.DB, constraints placement.Constraints, r2Client *r2.Client) (*placement.PlacementPlan, bool, error) {
	if db.HasRentalTag(constraints.Tags) || constraints.Provider != "" {
		return &placement.PlacementPlan{Unplaced: true}, true, nil
	}
	hostNames, err := placement.LoadHostNames()
	if err != nil {
		return nil, false, fmt.Errorf("load host inventory: %w", err)
	}
	metrics, recent, err := placement.RecentHostMetrics(database, hostNames, db.HostInfoStaleThreshold)
	if err != nil || !recent {
		return nil, recent, err
	}
	scores, err := placement.ScoreHostsWithPredictorAndR2(ctx, database, constraints, metrics, nil, r2Client)
	if err != nil {
		return nil, true, err
	}
	for _, s := range scores {
		if !s.Eligible || metrics[s.Host] == nil {
			continue
		}
		result := &placement.PlacementResult{
			Host:          s.Host,
			Reasons:       s.Reasons,
			Scores:        scores,
			Metrics:       metrics,
			CompletionEst: s.CompletionEst,
		}
		candidate := placement.Candidate{
			Kind:        placement.CandidateOnPrem,
			ID:          s.Host,
			DisplayName: s.Host,
			EstTime:     s.CompletionEst,
			Survival:    1.0,
			OnPrem:      result,
		}
		return &placement.PlacementPlan{
			Candidates: []placement.Candidate{candidate},
			Cheap:      &candidate,
			Fast:       &candidate,
			Fastest:    &candidate,
		}, true, nil
	}
	return &placement.PlacementPlan{Unplaced: true}, true, nil
}

func shouldValidateRentalJobImage(host string, tags []string, draft, dryRun bool) bool {
	if draft || dryRun || db.HasInventoryTag(tags) {
		return false
	}
	host = strings.TrimSpace(host)
	return host == "" || db.IsLaunchHost(host)
}

func printAutoPlacementPending(ctx context.Context, w io.Writer, database *sql.DB, jobID int64, reason string) {
	if runNoWait {
		fmt.Fprintf(w, "Job #%d accepted; placement pending (%s)\n", jobID, reason)
		printRunSubmissionExpectation(ctx, w, database, jobID)
		return
	}
	if placed := waitForAutoPlacement(database, jobID, runAutoPlacementWaitTimeout); placed != nil {
		switch placed.TargetKind() {
		case db.JobTargetInventoryHost:
			fmt.Fprintf(w, "Job #%d accepted and queued on %s\n", jobID, placed.Host)
		case db.JobTargetRentalInstance:
			if placed.LaunchID != nil {
				fmt.Fprintf(w, "Job #%d accepted and assigned to rental instance %s\n", jobID, ids.FormatInstanceID(*placed.LaunchID))
			} else {
				fmt.Fprintf(w, "Job #%d accepted and assigned to %s\n", jobID, placed.Host)
			}
		default:
			fmt.Fprintf(w, "Job #%d accepted; placement pending (%s)\n", jobID, reason)
		}
		printRunSubmissionExpectation(ctx, w, database, jobID)
		return
	}
	fmt.Fprintf(w, "Job #%d accepted; placement pending (%s)\n", jobID, reason)
	printRunSubmissionExpectation(ctx, w, database, jobID)
}

func printRunSubmissionExpectation(ctx context.Context, w io.Writer, database *sql.DB, jobID int64) {
	if w == nil || database == nil || jobID <= 0 {
		return
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		return
	}
	for _, line := range queuedExpectationLines(ctx, database, job) {
		switch line.Label {
		case "Normal range", "Action":
			fmt.Fprintf(w, "  %s: %s\n", line.Label, line.Value)
		}
	}
	if err := printRunPayloadReceipt(w, database, jobID); err != nil {
		fmt.Fprintf(w, "  Payload metadata unavailable: %v\n", err)
	}
}

func printRunPayloadReceipt(w io.Writer, database *sql.DB, jobID int64) error {
	payloads, err := db.ListJobPayloads(context.Background(), database, jobID)
	if err != nil {
		return fmt.Errorf("read payloads for job %s: %w", ids.FormatJobID(jobID), err)
	}
	for _, payload := range payloads {
		fmt.Fprintf(w, "  Payload: %s (%d bytes, sha256:%s)\n", payload.Name, payload.SizeBytes, payload.SHA256)
	}
	return nil
}

func waitForAutoPlacement(database *sql.DB, jobID int64, timeout time.Duration) *db.Job {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		job, err := db.GetJobByID(database, jobID)
		if err == nil && job != nil && job.TargetKind() != db.JobTargetUnplaced {
			return job
		}
		time.Sleep(runAutoPlacementPollInterval)
	}
	return nil
}

// printUnplacedJobMessage prints user-facing output when a job has no eligible local host.
func printUnplacedJobMessage(w io.Writer, jobID int64, constraints placement.Constraints, result *placement.PlacementResult) {
	if result != nil && result.SpilledToRental {
		// Auto-spill: on-prem was eligible but rental is faster
		fmt.Fprintf(w, "Job #%d needs rental (on-prem est. ~%.0fm",
			jobID, result.CompletionEst.Mean.Minutes())
		if result.RentalEst != nil {
			fmt.Fprintf(w, " vs rental ~%.0fm", result.RentalEst.Mean.Minutes())
		}
		fmt.Fprintln(w, ")")
	} else {
		constraintDesc := placement.DescribeConstraints(constraints)
		fmt.Fprintf(w, "No local host matches constraints: %s\n", constraintDesc)
		if db.HasInventoryTag(constraints.Tags) {
			fmt.Fprintf(w, "Job #%d accepted (waiting for inventory capacity)\n", jobID)
			fmt.Fprintf(w, "This job is inventory-only and will not launch on rental GPUs.\n")
			return
		}
		fmt.Fprintf(w, "Job #%d accepted (needs rental host)\n", jobID)
	}
	fmt.Fprintf(w, "Use 'weft instance launch' to launch on a rental GPU.\n")
}

func printSubmissionPreview(w io.Writer, result *placement.PlacementResult) {
	if result == nil || result.CompletionEst.Mean <= 0 {
		return
	}
	est := result.CompletionEst.Mean
	fmt.Fprintf(w, "  Wall-clock preview: ~%.0fm", est.Minutes())
	if est >= 30*time.Minute {
		fmt.Fprintf(w, " (long startup/run; ensure the job emits Progress: lines or checkpoints before watchdog/grace limits)")
	}
	fmt.Fprintln(w)
}

func printDiskPreview(w io.Writer, disk *db.JobDiskMetadata) {
	if disk == nil {
		return
	}
	if disk.DiskGB > 0 {
		fmt.Fprintf(w, "  Disk floor: %dGB\n", disk.DiskGB)
	}
	if disk.DiskMaxGB > 0 {
		fmt.Fprintf(w, "  Disk ceiling: %dGB (caps the estimate, overrides the floor)\n", disk.DiskMaxGB)
	}
	runtimeGB := disk.RuntimeDiskGB
	label := "Runtime disk"
	if runtimeGB == 0 {
		runtimeGB = disk.EstimatedRuntimeDiskGB
		label = "Runtime disk est."
	}
	if runtimeGB > 0 {
		fmt.Fprintf(w, "  %s: %dGB\n", label, runtimeGB)
	}
}

// buildJobSourceMetadata pins the submit-time source manifest for a new job.
// The multi-origin capture reads live source only under capture publication-use
// holds bound to jobIDs (nil for new unbound submissions); a held matching
// fence refuses the pin, and with it the submission. Once the last original
// read completes, the holds are sealed into durable capture references that
// the manifest carries as its publication provenance.
func buildJobSourceMetadata(ctx context.Context, database *sql.DB, localDir string, inputs []string, commands []string) (*db.JobSourceMetadata, *db.PublicationAdmissionMetadata, error) {
	if localDir == "" {
		return nil, nil, nil
	}
	manifest, tmpPaths, err := srcsync.BuildCloudSourceManifestForInputsAndCommands(ctx, database, localDir, inputs, commands)
	if err != nil {
		return nil, nil, err
	}
	for _, tmpPath := range tmpPaths {
		_ = os.Remove(tmpPath)
	}
	return jobSourceMetadataFromManifest(manifest, false), manifest.Publication, nil
}

// mergePublicationCaptureTokens folds explicitly supplied external original
// origin proofs into the submission's publication admission metadata. The
// tokens are opaque: run carries them exactly as supplied alongside the
// native source capture references, and the store — not this flag — decides
// whether each sealed reference is known, bound, and unwithdrawn. Supplied
// tokens add declared origins; they cannot establish missing native closure
// coverage, so the native record's completeness is preserved exactly: a
// complete native capture stays complete, and an unknown or mixed one stays
// unknown rather than becoming an empty known set. An empty token is a usage
// error, and old packet or root names are never accepted as proof.
func mergePublicationCaptureTokens(publication *db.PublicationAdmissionMetadata, tokens []string) (*db.PublicationAdmissionMetadata, error) {
	var supplied []db.PublicationCaptureRef
	for _, token := range tokens {
		token = strings.TrimSpace(token)
		if token == "" {
			return nil, fmt.Errorf("--publication-capture-token must be a non-empty opaque capture token")
		}
		supplied = append(supplied, db.PublicationCaptureRef{Token: token})
	}
	if len(supplied) == 0 {
		return publication, nil
	}
	merged := &db.PublicationAdmissionMetadata{}
	if publication != nil {
		merged.OriginsKnown = publication.OriginsKnown
		merged.Captures = append(merged.Captures, publication.Captures...)
	}
	merged.Captures = append(merged.Captures, supplied...)
	return merged, nil
}

// buildEdgeSourceClosure captures foreign physical source without opening a
// local ledger. Its complete origin list travels inside the signed payload,
// bound to the exact closure digest; only the hub can issue admission tokens.
func buildEdgeSourceClosure(ctx context.Context, localDir string, inputs []string) (*db.JobSourceMetadata, string, []byte, *edge.SourceOriginCapture, error) {
	snapshot, origins, err := srcsync.BuildForeignSourceSnapshot(ctx, localDir, inputs)
	if err != nil {
		return nil, "", nil, nil, err
	}
	defer snapshot.Cleanup()
	localDir = origins[0].Root
	tarPath, rootHash, err := srcsync.CreateSourceTarball(snapshot.Dir)
	if err != nil {
		return nil, "", nil, nil, err
	}
	defer os.Remove(tarPath)
	body, err := os.ReadFile(tarPath)
	if err != nil {
		return nil, "", nil, nil, fmt.Errorf("read source closure: %w", err)
	}
	sum := sha256.Sum256(body)
	contentDigest := "sha256:" + hex.EncodeToString(sum[:])
	r2Key := dataplane.SourceTarballV2(rootHash)
	manifestHash, err := dataplane.SourceManifestSHA256([]dataplane.SourceManifestRoot{{
		MountBasename: filepath.Base(localDir),
		Hash:          rootHash,
		R2Key:         r2Key,
	}})
	if err != nil {
		return nil, "", nil, nil, fmt.Errorf("identify source closure: %w", err)
	}
	root := db.JobSourceRootMetadata{
		LocalPath:     localDir,
		MountBasename: filepath.Base(localDir),
		Hash:          rootHash,
		R2Key:         r2Key,
		SizeBytes:     int64(len(body)),
	}
	meta := &db.JobSourceMetadata{
		Hash:  manifestHash,
		Roots: []db.JobSourceRootMetadata{root},
		Pin: &db.JobSourcePinMetadata{
			Hash: manifestHash,
			Roots: []db.JobSourcePinRootMetadata{{
				LocalPath:     localDir,
				MountBasename: filepath.Base(localDir),
				Hash:          rootHash,
				R2Key:         r2Key,
				SizeBytes:     int64(len(body)),
			}},
		},
	}
	capture := &edge.SourceOriginCapture{SourceDigest: contentDigest}
	for _, origin := range origins {
		capture.Origins = append(capture.Origins, edge.SourceOrigin{Root: origin.Root, Paths: origin.Paths})
	}
	return meta, contentDigest, body, capture, nil
}

func pinRunSourceSnapshot(ctx context.Context, database *sql.DB, localDir string, inputs []string, commands []string) (*db.JobSourceMetadata, *db.PublicationAdmissionMetadata, error) {
	if localDir == "" {
		return nil, nil, fmt.Errorf("working directory cannot be resolved to a local source directory; use --directory with a local project directory")
	}
	client, err := newR2ClientFromConfig()
	if err != nil {
		return nil, nil, err
	}
	// No flat wall-clock cap here: a fixed budget cannot bound a phase whose
	// duration is set by payload size and link speed, and a 10-minute one
	// admitted payloads it could not deliver (wb149). The sync layer bounds
	// the phases it can size — a stall watchdog per object and a
	// size-derived total — so a slow link finishes and a wedged one fails
	// by name.
	result, err := srcsync.UploadCloudSourceRootsToR2WithProgressForInputsAndCommands(ctx, database, nil, client, localDir, inputs, commands, nil)
	if err != nil {
		return nil, nil, err
	}
	return jobSourceMetadataFromManifest(result.Manifest, true), result.Manifest.Publication, nil
}

func jobSourceMetadataFromManifest(manifest srcsync.SourceManifest, pinned bool) *db.JobSourceMetadata {
	roots := make([]db.JobSourceRootMetadata, 0, len(manifest.Roots))
	for _, root := range manifest.Roots {
		item := db.JobSourceRootMetadata{
			LocalPath:     root.LocalPath,
			MountBasename: root.MountBasename,
			MountRel:      root.MountRel,
			Origins:       root.Origins,
			Hash:          root.Hash,
			R2Key:         root.R2Key,
			SizeBytes:     root.SizeBytes,
		}
		if root.VCS != nil {
			item.VCS = &db.JobSourceVCSMetadata{
				Type:     root.VCS.Type,
				Revision: root.VCS.Revision,
				ChangeID: root.VCS.ChangeID,
				Dirty:    root.VCS.Dirty,
			}
		}
		roots = append(roots, item)
	}
	warnings := make([]string, 0, len(manifest.Warnings))
	for _, warning := range manifest.Warnings {
		if warning.Message != "" {
			warnings = append(warnings, warning.Message)
		}
	}
	meta := &db.JobSourceMetadata{Hash: manifest.Hash, Roots: roots, Warnings: warnings}
	if pinned {
		pinRoots := make([]db.JobSourcePinRootMetadata, 0, len(manifest.Roots))
		for _, root := range manifest.Roots {
			pinRoots = append(pinRoots, db.JobSourcePinRootMetadata{
				LocalPath:     root.LocalPath,
				MountBasename: root.MountBasename,
				MountRel:      root.MountRel,
				Hash:          root.Hash,
				R2Key:         root.R2Key,
				SizeBytes:     root.SizeBytes,
				Blobs:         append([]dataplane.SourceBlob(nil), root.Blobs...),
			})
		}
		meta.Pin = &db.JobSourcePinMetadata{Hash: manifest.Hash, Roots: pinRoots}
	}
	return meta
}

func remoteSourceRootForPreview(workingDir, host string) string {
	if host == "" || db.IsLaunchHost(host) {
		local := workdir.ResolveLocal(workingDir)
		if local == "" {
			return workingDir
		}
		// The physical run is not known at submission; each attempt gets
		// its own tree under the rental attempts dir.
		return filepath.Join(cloud.RentalAttemptsDir, "job-<id>-run-<run>", filepath.Base(local))
	}
	return workingDir
}

func printSourceRootsPreview(w io.Writer, source *db.JobSourceMetadata, projectRemoteRoot string) {
	if source == nil || (len(source.Roots) <= 1 && len(source.Warnings) == 0) {
		return
	}
	fmt.Fprintln(w, "  Source roots:")
	projectParent := filepath.Dir(projectRemoteRoot)
	for i, root := range source.Roots {
		rel := root.MountRel
		remote := filepath.Join(projectParent, root.MountBasename)
		if i == 0 {
			rel = "."
			remote = projectRemoteRoot
		}
		hash := root.Hash
		if len(hash) > 8 {
			hash = hash[:8]
		}
		origin := sourceRootOriginLabel(root.Origins)
		if origin != "" {
			origin = "  (" + origin + ")"
		}
		fmt.Fprintf(w, "    %-18s -> %-32s %s%s\n", rel, remote, hash, origin)
	}
	for _, warning := range source.Warnings {
		fmt.Fprintf(w, "    Warning: %s\n", warning)
	}
}

func sourceRootOriginLabel(origins []string) string {
	labels := make([]string, 0, len(origins))
	for _, origin := range origins {
		if origin == "" || origin == srcsync.SourceRootOriginProject {
			continue
		}
		labels = append(labels, origin)
	}
	return strings.Join(labels, ", ")
}

func printJobSourceMetadata(w io.Writer, source *db.JobSourceMetadata) {
	if source == nil || len(source.Roots) == 0 {
		return
	}
	identityKind := "legacy/unknown"
	closureHash := source.Hash
	if source.Pin != nil {
		identityKind = db.SourceIdentityManifestV2
		closureHash = source.Pin.Hash
	}
	fmt.Fprintf(w, "Source closure: %s (%s)\n", shortHash(closureHash), identityKind)
	if origin := source.ReusedFrom; origin != nil {
		if origin.AttemptNumber > 0 {
			fmt.Fprintf(w, "Reused from:    %s attempt #%d\n", ids.FormatJobID(origin.JobID), origin.AttemptNumber)
		} else {
			fmt.Fprintf(w, "Reused from:    %s (submitted record)\n", ids.FormatJobID(origin.JobID))
		}
	}
	if source.Execution != nil {
		fmt.Fprintf(w, "Dispatch mode:  %s\n", source.Execution.DispatchMode)
		fmt.Fprintf(w, "Agent verification: %s", source.Execution.Verification)
		if source.Execution.VerifiedSHA256 != "" {
			fmt.Fprintf(w, " %s", shortHash(source.Execution.VerifiedSHA256))
		}
		if source.Execution.VerifiedAt > 0 {
			fmt.Fprintf(w, " at %s", formatUnixTime(source.Execution.VerifiedAt))
		}
		if source.Execution.AgentVersion != "" {
			fmt.Fprintf(w, " (agent %s)", source.Execution.AgentVersion)
		}
		fmt.Fprintln(w)
	} else if source.Pin != nil {
		fmt.Fprintln(w, "Dispatch mode:  not recorded")
		fmt.Fprintln(w, "Agent verification: not recorded (legacy agent or pending dispatch)")
	}
	fmt.Fprintf(w, "Roots:          %d\n", len(source.Roots))
	for i, root := range source.Roots {
		label := root.MountRel
		if i == 0 {
			label = "."
		}
		origin := sourceRootOriginLabel(root.Origins)
		if origin != "" {
			origin = " (" + origin + ")"
		}
		fmt.Fprintf(w, "             %s %s %s%s", label, root.LocalPath, shortHash(root.Hash), origin)
		if root.VCS != nil {
			vcsID := shortHash(root.VCS.Revision)
			if root.VCS.ChangeID != "" {
				vcsID = root.VCS.ChangeID
			}
			dirty := ""
			if root.VCS.Dirty {
				dirty = " dirty"
			}
			fmt.Fprintf(w, " %s:%s%s", root.VCS.Type, vcsID, dirty)
		}
		fmt.Fprintln(w)
	}
	for _, warning := range source.Warnings {
		fmt.Fprintf(w, "             Warning: %s\n", warning)
	}
}

func shortHash(hash string) string {
	if len(hash) <= 8 {
		return hash
	}
	return hash[:8]
}

// buildPlacementMeta extracts telemetry from a placement result and optional predictor.
func buildPlacementMeta(result *placement.PlacementResult, predict placement.JobPredictor) *db.PlacementMeta {
	meta := &db.PlacementMeta{}

	// Extract prediction for the selected host
	if predict != nil {
		p := predict(result.Host)
		if p != nil {
			meta.PredictedDurationS = p.DurationS
			meta.PredictedRSSKB = p.PeakRSSKB
			meta.PredictedRSSUpperKB = p.PeakRSSKBUpper
			meta.PredictedGPUMemMiB = p.MaxGPUMemMiB
		}
	}

	// Extract selected and runner-up scores in a single pass
	foundRunnerUp := false
	for _, s := range result.Scores {
		if s.Host == result.Host {
			meta.SelectedScore = s.Total
		} else if !foundRunnerUp && s.Eligible {
			meta.RunnerUpHost = s.Host
			meta.RunnerUpScore = s.Total
			foundRunnerUp = true
		}
	}

	return meta
}

func recordRunPlacementTelemetry(database *sql.DB, cfg *config.Config, jobID int64, operation, objective string, plan *placement.PlacementPlan, result *placement.PlacementResult, predict placement.JobPredictor) {
	if database == nil || jobID <= 0 {
		return
	}
	attemptID, err := db.GetLatestAttemptID(database, jobID)
	if err != nil {
		slog.Warn("failed to load attempt for placement telemetry", "job_id", jobID, "error", err)
	}
	var attemptPtr *int64
	if attemptID > 0 {
		attemptPtr = &attemptID
	}

	selectedKind := ""
	selectedTarget := ""
	var selectedScore *float64
	if result != nil {
		selectedKind = "on-prem"
		selectedTarget = result.Host
		for _, score := range result.Scores {
			if score.Host == result.Host {
				v := score.Total
				selectedScore = &v
				break
			}
		}
	} else if plan != nil && plan.Fast != nil {
		selectedKind = plan.Fast.Kind.String()
		selectedTarget = plan.Fast.ID
		v := -plan.Fast.EstTime.Mean.Seconds()
		selectedScore = &v
	}

	sampleKey := fmt.Sprintf("run:%d:%d:%s", jobID, attemptID, operation)
	sampled := db.ShouldSample(sampleKey, cfg.PlacementAlternativeSampleRate())
	candidates := runPlacementCandidates(database, plan, result, cfg.PlacementAlternativeTopK(), selectedTarget)
	_, err = db.RecordPlacementDecision(database, db.PlacementDecision{
		JobID:                  &jobID,
		AttemptID:              attemptPtr,
		DecisionKind:           "acted",
		Operation:              operation,
		Objective:              objective,
		PlacementPolicyVersion: placement.PolicyVersion,
		SelectedKind:           selectedKind,
		SelectedTarget:         selectedTarget,
		SelectedScore:          selectedScore,
		SampleCandidates:       sampled,
	}, candidates)
	if err != nil {
		slog.Warn("failed to record placement telemetry", "job_id", jobID, "error", err)
	}

	if predict != nil && selectedTarget != "" {
		if p := predict(selectedTarget); p != nil {
			if err := db.RecordPredictionHistory(database, db.PredictionHistory{
				JobID:     jobID,
				AttemptID: attemptPtr,
				Target:    "duration",
				Host:      selectedTarget,
				GPUClass:  selectedKind,
				Prediction: map[string]any{
					"duration_s":       p.DurationS,
					"duration_s_lower": p.DurationSLower,
					"duration_s_upper": p.DurationSUpper,
				},
				Metadata: map[string]any{
					"ood_reasons":        p.DurationOODReasons,
					"n_calibration":      p.DurationNCalibration,
					"epistemic_factor":   p.DurationEpistemicFactor,
					"placement_policy":   placement.PolicyVersion,
					"prediction_serving": "placement.JobPredictor",
				},
			}); err != nil {
				slog.Warn("failed to record prediction history", "job_id", jobID, "error", err)
			}
		}
	}
}

func runPlacementCandidates(database *sql.DB, plan *placement.PlacementPlan, result *placement.PlacementResult, limit int, selectedTarget string) []db.PlacementCandidate {
	if limit <= 0 {
		return nil
	}
	var out []db.PlacementCandidate
	if plan != nil {
		for _, c := range plan.Candidates {
			if len(out) >= limit {
				break
			}
			score := -c.EstTime.Mean.Seconds()
			estTime := c.EstTime.Mean.Seconds()
			cost := c.EstCost
			survival := c.Survival
			out = append(out, db.PlacementCandidate{
				Rank:          len(out) + 1,
				CandidateKind: c.Kind.String(),
				Target:        c.ID,
				Score:         &score,
				EstTimeS:      &estTime,
				EstCost:       &cost,
				Survival:      &survival,
				Selected:      c.ID == selectedTarget,
				Details:       cacheSnapshotDetails(database, c.ID),
			})
		}
		return out
	}
	if result == nil {
		return nil
	}
	for _, s := range result.Scores {
		if len(out) >= limit {
			break
		}
		score := s.Total
		estTime := s.CompletionEst.Mean.Seconds()
		out = append(out, db.PlacementCandidate{
			Rank:          len(out) + 1,
			CandidateKind: "on-prem",
			Target:        s.Host,
			Score:         &score,
			EstTimeS:      &estTime,
			Selected:      s.Host == selectedTarget,
			Reasons:       s.Reasons,
			Details: map[string]any{
				"eligible":          s.Eligible,
				"queue_drain_s":     s.QueueDrainEst.Mean.Seconds(),
				"transfer_s":        s.TransferEst.Mean.Seconds(),
				"run_s":             s.RunEst.Mean.Seconds(),
				"contention_factor": s.ContentionFactor,
				"cache_snapshot":    cacheSnapshotDetails(database, s.Host),
			},
		})
	}
	return out
}

func cacheSnapshotDetails(database *sql.DB, host string) map[string]any {
	if database == nil || host == "" {
		return nil
	}
	hash, count, err := dataloc.HostAssetSnapshotHash(database, host)
	if err != nil {
		return nil
	}
	return map[string]any{
		"host":        host,
		"asset_count": count,
		"md5":         hash,
	}
}

// parseCdPrefix extracts "cd /path && " or "cd /path; " prefix from a command.
// Returns (directory, remaining_command) if found, or ("", original_command) if not.
func parseCdPrefix(command string) (dir string, remaining string) {
	// Match: cd <path> && <rest> or cd <path>; <rest>
	// Path can be quoted or unquoted, may contain ~
	trimmed := strings.TrimSpace(command)

	if !strings.HasPrefix(trimmed, "cd ") {
		return "", command
	}

	// Skip "cd "
	rest := trimmed[3:]

	// Find the path - handle quoted and unquoted paths
	var path string
	var afterPath string

	if strings.HasPrefix(rest, "'") {
		// Single-quoted path
		endQuote := strings.Index(rest[1:], "'")
		if endQuote == -1 {
			return "", command
		}
		path = rest[1 : endQuote+1]
		afterPath = rest[endQuote+2:]
	} else if strings.HasPrefix(rest, "\"") {
		// Double-quoted path
		endQuote := strings.Index(rest[1:], "\"")
		if endQuote == -1 {
			return "", command
		}
		path = rest[1 : endQuote+1]
		afterPath = rest[endQuote+2:]
	} else {
		// Unquoted path - ends at space, &&, or ;
		for i, c := range rest {
			if c == ' ' || c == '&' || c == ';' {
				path = rest[:i]
				afterPath = rest[i:]
				break
			}
		}
		if path == "" {
			// No separator found - just "cd path" with no command after
			return "", command
		}
	}

	// Now look for && or ; separator
	afterPath = strings.TrimSpace(afterPath)
	if strings.HasPrefix(afterPath, "&&") {
		remaining = strings.TrimSpace(afterPath[2:])
		return path, remaining
	} else if strings.HasPrefix(afterPath, ";") {
		remaining = strings.TrimSpace(afterPath[1:])
		return path, remaining
	}

	// No valid separator found
	return "", command
}

func shellQuote(s string) string {
	if s == "" {
		return "''"
	}
	if strings.ContainsAny(s, " \t\n\"'`$\\~") {
		return "'" + strings.ReplaceAll(s, "'", "'\"'\"'") + "'"
	}
	return s
}

func maybeWarnHomePrefixedDir(host, dir string) {
	if dir == "" {
		return
	}
	if !usageHintsEnabled() {
		return
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return
	}
	if !pathHasHomePrefix(dir, home) {
		return
	}
	rel, _ := filepath.Rel(home, dir)
	fmt.Fprintf(os.Stderr, "\nWarning: local path %s may not exist on %s.\n", dir, host)
	fmt.Fprintf(os.Stderr, "Use -C '~/%s' for the remote home-relative path.\n", rel)
}

func pathHasHomePrefix(dir, home string) bool {
	dirClean := filepath.Clean(dir)
	homeClean := filepath.Clean(home)
	return dirClean == homeClean || strings.HasPrefix(dirClean, homeClean+string(os.PathSeparator))
}

// maybeWarnNoTorchPinForCloud prints a one-liner when a cloud-bound job
// looks torch-using but the project lockfile has no torch pin from which
// weft could derive a CUDA driver floor. Skipped when:
//   - usage hints are disabled,
//   - the user has already specified a CUDA/driver floor,
//   - --host targets an inventory host (driver floor is set there at boot),
//   - the project has a torch pin (the auto-floor will fire).
func maybeWarnNoTorchPinForCloud(cmd *cobra.Command, localDir, command, host, cudaDriverMin string, scriptMeta *dataloc.ScriptMeta, gpuRequested bool) {
	if !gpuRequested {
		// A no-GPU job is CPU-placed; the driver floor is irrelevant there.
		return
	}
	if !usageHintsEnabled() || hasExplicitCUDAFloor(localDir, cudaDriverMin, scriptMeta) || localDir == "" {
		return
	}
	if host != "" {
		// Submission targets a specific host (inventory or named). Driver
		// floor matters only for auto-placed cloud rentals.
		return
	}
	pin := dataloc.ScanTorchPin(localDir)
	if pin != nil && pin.CudaVariant != "" {
		// Auto-floor will fire; no warning needed.
		return
	}
	if dataloc.ScanScriptTorchRequirement(localDir, command) != nil {
		// PEP 723 script torch dependencies are handled independently of the
		// project lock because uv resolves inline scripts in isolated envs.
		return
	}
	if !dataloc.ProjectUsesTorch(localDir) {
		return
	}
	fmt.Fprintln(cmd.ErrOrStderr(),
		"Tip: this project looks torch-using but exposes no CUDA-pinned torch wheel in uv.lock / "+
			"pyproject.toml. Cloud rentals often carry OLDER CUDA drivers than the wheel `uv sync` "+
			"resolves on the rental — and the resolved wheel sometimes needs a NEWER driver than a "+
			"typical rental has. Add `--cuda-driver-min <version>` set to whatever your resolved wheel "+
			"needs (its cuXXX tag — frequently higher than common rental drivers) to gate placement on "+
			"driver version. See docs/guides/cloud-instance-debugging.md § \"Torch driver too old\".")
}

func rejectUnlockedTorchCloudRuntime(localDir, command, host, cudaDriverMin string, tags []string, scriptMeta *dataloc.ScriptMeta, gpuRequested bool) error {
	if !gpuRequested {
		// The gate protects GPU-rental placement: it fails fast when weft can't
		// derive a CUDA driver floor to filter offers / probe the rental driver
		// before `uv sync`. A job that requests no GPU is placed CPU-only, where
		// the driver floor is moot (CPU hosts satisfy GPU floor checks vacuously),
		// so rejecting it — e.g. an API-only PEP 723 script that merely lives in a
		// torch repo — is a false positive.
		return nil
	}
	if host != "" || localDir == "" || slices.Contains(tags, db.TagInventory) {
		return nil
	}
	if hasExplicitCUDAFloor(localDir, cudaDriverMin, scriptMeta) {
		return nil
	}
	if dataloc.ScanScriptTorchRequirement(localDir, command) != nil {
		return nil
	}
	if !dataloc.ProjectUsesTorch(localDir) {
		return nil
	}
	// Cloud placement is safe only when weft can derive a CUDA wheel variant —
	// and therefore a driver floor — from the torch pin. ScanTorchPin prefers
	// uv.lock (what actually installs) and falls back to pyproject.toml; a
	// variant gives the offer filter and pre-setup driver probe a floor to
	// enforce.
	if pin := dataloc.ScanTorchPin(localDir); pin != nil && pin.CudaVariant != "" {
		return nil
	}
	// A uv.lock with no recognizable CUDA variant (a CPU/macOS wheel, or a CUDA
	// runtime family the scanner does not recognize) yields no driver floor, so
	// uv can resolve a newer CUDA wheel on the rental than weft gated on. Fail
	// closed at submit rather than at the post-`uv sync` preflight after full
	// rental spend.
	if dataloc.HasUVLock(localDir) {
		return fmt.Errorf("torch runtime is locked but weft cannot derive a CUDA wheel variant (driver floor) from uv.lock: the lock may pin a CPU/macOS torch wheel or a CUDA family weft does not recognize, so `uv sync` can resolve a newer CUDA wheel on the rental than weft can gate placement on. Pass --cuda-driver-min <version> (the CUDA version your resolved wheel needs), pin a CUDA-specific torch wheel, or target an explicit --host")
	}
	req := dataloc.ScanPyprojectTorchRequirement(localDir)
	if req == nil || !req.Exact {
		return fmt.Errorf("torch runtime is not locked for cloud placement: %s. Weft cannot derive reliable CUDA/driver floors from an unlocked torch range before choosing a rental. Run `uv lock`, use an exact torch dependency, or target an explicit --host",
			describeTorchRequirement(req))
	}
	return fmt.Errorf("torch runtime is not locked for cloud placement: pyproject.toml pins torch %s but does not expose the CUDA wheel variant. Run `uv lock`, add a CUDA-specific [tool.uv] index, pass --cuda-driver-min, or target an explicit --host",
		req.Version)
}

func describeTorchRequirement(req *dataloc.TorchRequirement) string {
	if req == nil {
		return "project looks torch-using but pyproject.toml has no direct exact torch dependency and uv.lock is missing"
	}
	if req.Spec != "" {
		return fmt.Sprintf("pyproject.toml declares torch %s and uv.lock is missing", req.Spec)
	}
	return "pyproject.toml declares torch without an exact version and uv.lock is missing"
}

func hasExplicitCUDAFloor(localDir, cudaDriverMin string, scriptMeta *dataloc.ScriptMeta) bool {
	if strings.TrimSpace(cudaDriverMin) != "" {
		return true
	}
	minDriver, minCUDA := config.ProjectCloudRequirements(localDir)
	if strings.TrimSpace(minDriver) != "" || strings.TrimSpace(minCUDA) != "" {
		return true
	}
	return scriptMeta != nil && (strings.TrimSpace(scriptMeta.MinDriver) != "" || strings.TrimSpace(scriptMeta.MinCUDA) != "")
}

func hasEnvAssignment(envVars []string, key string) bool {
	prefix := key + "="
	for _, env := range envVars {
		if strings.HasPrefix(env, prefix) {
			return true
		}
	}
	return false
}

// printCommandRecommendations checks for common command patterns and suggests
// better alternatives using CLI flags. Returns true if any recommendations were printed.
func printCommandRecommendations(command, localDir string) bool {
	if !usageHintsEnabled() {
		return false
	}
	recommendations := commandRecommendations(command, localDir)
	if len(recommendations) == 0 {
		return false
	}
	fmt.Fprintln(os.Stderr)
	for _, rec := range recommendations {
		fmt.Fprintln(os.Stderr, rec)
	}
	return true
}

func commandRecommendations(command, localDir string) []string {
	var recommendations []string

	// Check for "VAR=value " prefix (environment variable)
	trimmed := strings.TrimSpace(command)
	if idx := strings.Index(trimmed, "="); idx > 0 && idx < len(trimmed)-1 {
		// Check if it looks like VAR=value at the start (VAR must be valid identifier)
		prefix := trimmed[:idx]
		// Valid env var names: start with letter or _, followed by letters, digits, or _
		isValidEnvVar := true
		for i, c := range prefix {
			if i == 0 {
				if !((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_') {
					isValidEnvVar = false
					break
				}
			} else {
				if !((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_') {
					isValidEnvVar = false
					break
				}
			}
		}
		if isValidEnvVar {
			// Find the value (up to the next space)
			rest := trimmed[idx+1:]
			var value string
			if spaceIdx := strings.Index(rest, " "); spaceIdx > 0 {
				value = rest[:spaceIdx]
				recommendations = append(recommendations,
					fmt.Sprintf("Tip: Instead of '%s=%s ...', consider using -e %s=%s to set environment variables.", prefix, value, prefix, value))
			}
		}
	}

	lowerCommand := strings.ToLower(command)
	if strings.Contains(lowerCommand, "sglang") && needsFrameworkRuntimeTip(command, localDir, "sglang") {
		recommendations = append(recommendations,
			"Tip: SGLang jobs should use the documented SGLang runtime path: PEP 723 or .weft.toml image metadata with lmsysorg/sglang:v0.5.10.post1, or lmsysorg/sglang:dev-cu13 for FP4 KV runs. See docs/guides/workflow-guide.md#tooluv-index-settings.")
	} else if needsFrameworkRuntimeTip(command, localDir, "vllm") {
		recommendations = append(recommendations,
			"Tip: vLLM jobs should declare vllm in PEP 723 or pyproject.toml and run through uv so weft can infer PyTorch CUDA image and disk headroom. See docs/guides/workflow-guide.md#script-metadata-pep-723.")
	}

	return recommendations
}

func warnPEP723ScriptEnvironmentMismatch(w io.Writer, localDir, command string) bool {
	if localDir == "" {
		return false
	}
	script := uvRunPythonScript(command)
	if script == "" || !dataloc.ScriptHasPEP723Metadata(localDir, command, script) {
		return false
	}
	fmt.Fprintf(w, "Warning: `uv run python %s` uses the project environment and project uv.lock, not the script's PEP 723 dependency environment or adjacent script lock. Use `uv run %s` to use the script environment.\n", script, script)
	return true
}

func uvRunPythonScript(command string) string {
	tokens := strings.Fields(command)
	for i := 0; i+1 < len(tokens); i++ {
		if strings.Trim(tokens[i], `"'`) != "uv" || strings.Trim(tokens[i+1], `"'`) != "run" {
			continue
		}
		for j := i + 2; j < len(tokens); j++ {
			tok := strings.Trim(tokens[j], `"'`)
			if tok == "--with" || tok == "--with-editable" || tok == "--with-requirements" {
				j++
				continue
			}
			if strings.HasPrefix(tok, "--with=") || strings.HasPrefix(tok, "--with-editable=") || strings.HasPrefix(tok, "--with-requirements=") {
				continue
			}
			if strings.HasPrefix(tok, "-") {
				continue
			}
			if !isPythonExecTokenForCommandHint(tok) {
				break
			}
			for k := j + 1; k < len(tokens); k++ {
				next := strings.Trim(tokens[k], `"'`)
				if strings.HasPrefix(next, "-") {
					continue
				}
				if strings.HasSuffix(next, ".py") {
					return next
				}
				break
			}
			break
		}
	}
	return ""
}

func isPythonExecTokenForCommandHint(token string) bool {
	base := filepath.Base(token)
	return base == "python" || base == "python2" || base == "python3" ||
		strings.HasPrefix(base, "python2.") || strings.HasPrefix(base, "python3.")
}

func needsFrameworkRuntimeTip(command, localDir, name string) bool {
	if !strings.Contains(strings.ToLower(command), name) {
		return false
	}
	if commandDeclaresPackageViaUVWith(command, name) || pyprojectDeclaresPackage(localDir, name) {
		return !commandHasUVRun(command)
	}
	if scriptDeclaresPackage(localDir, command, name) {
		return !commandUsesPEP723ScriptRunner(localDir, command)
	}
	return true
}

func commandDeclaresPackageViaUVWith(command, name string) bool {
	for _, dep := range dataloc.ScanUVRunWith(command) {
		if dep.Name == name {
			return true
		}
	}
	return false
}

func scriptDeclaresPackage(localDir, command, name string) bool {
	for _, dep := range dataloc.ParseDepSpecs(dataloc.ScanScriptDependencies(localDir, command)) {
		if dep.Name == name {
			return true
		}
	}
	return false
}

func pyprojectDeclaresPackage(localDir, name string) bool {
	if localDir == "" {
		return false
	}
	tree, err := toml.LoadFile(filepath.Join(localDir, "pyproject.toml"))
	if err != nil {
		return false
	}
	deps, ok := tree.Get("project.dependencies").([]interface{})
	if !ok {
		return false
	}
	for _, dep := range deps {
		s, ok := dep.(string)
		if !ok {
			continue
		}
		for _, spec := range dataloc.ParseDepSpecs([]string{s}) {
			if spec.Name == name {
				return true
			}
		}
	}
	return false
}

func commandHasUVRun(command string) bool {
	tokens := strings.Fields(command)
	for i := 0; i+1 < len(tokens); i++ {
		if strings.Trim(tokens[i], `"'`) == "uv" && strings.Trim(tokens[i+1], `"'`) == "run" {
			return true
		}
	}
	return false
}

func commandUsesPEP723ScriptRunner(localDir, command string) bool {
	if commandRunsScriptViaUV(command) {
		return true
	}
	return bareExecScriptHasUVScriptShebang(localDir, command)
}

func commandRunsScriptViaUV(command string) bool {
	tokens := strings.Fields(command)
	for i := 0; i+1 < len(tokens); i++ {
		if strings.Trim(tokens[i], `"'`) != "uv" || strings.Trim(tokens[i+1], `"'`) != "run" {
			continue
		}
		for j := i + 2; j < len(tokens); j++ {
			tok := strings.Trim(tokens[j], `"'`)
			if tok == "--with" || tok == "--with-editable" || tok == "--with-requirements" {
				j++
				continue
			}
			if strings.HasPrefix(tok, "--with=") || strings.HasPrefix(tok, "--with-editable=") || strings.HasPrefix(tok, "--with-requirements=") {
				continue
			}
			if strings.HasPrefix(tok, "-") {
				continue
			}
			return strings.HasSuffix(tok, ".py")
		}
	}
	return false
}

func bareExecScriptHasUVScriptShebang(localDir, command string) bool {
	if localDir == "" {
		return false
	}
	token := firstExecTokenForHint(command)
	if token == "" || !strings.HasSuffix(token, ".py") {
		return false
	}
	abs := token
	if !filepath.IsAbs(abs) {
		abs = filepath.Join(localDir, token)
	}
	content, err := os.ReadFile(abs)
	if err != nil {
		return false
	}
	firstLine, _, _ := strings.Cut(string(content), "\n")
	return strings.HasPrefix(firstLine, "#!") &&
		strings.Contains(firstLine, "uv") &&
		strings.Contains(firstLine, "run") &&
		strings.Contains(firstLine, "--script")
}

func firstExecTokenForHint(command string) string {
	for _, tok := range strings.Fields(command) {
		tok = strings.Trim(tok, `"'`)
		if strings.Contains(tok, "=") {
			name, _, ok := strings.Cut(tok, "=")
			if ok && isShellEnvName(name) {
				continue
			}
		}
		return tok
	}
	return ""
}

func isShellEnvName(name string) bool {
	if name == "" {
		return false
	}
	for i, c := range name {
		if i == 0 {
			if !((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_') {
				return false
			}
			continue
		}
		if !((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_') {
			return false
		}
	}
	return true
}

// dropModelRefsShadowedByDatasetRefs removes any "hf:<id>" entry from inputs
// when "hf-dataset:<id>" is also present, returning the filtered slice and
// the dropped refs.
// hfOfflineEnvVars returns per-library offline environment for declared HF
// model inputs. Avoid HF_HUB_OFFLINE: it also forces datasets offline, and
// hf-dataset staging is not yet guaranteed to be load_dataset-offline-ready.
func hfOfflineEnvVars(inputs []string) []string {
	for _, input := range inputs {
		if strings.HasPrefix(input, "hf:") {
			return []string{"TRANSFORMERS_OFFLINE=1"}
		}
	}
	return nil
}

func dropModelRefsShadowedByDatasetRefs(inputs []string) (filtered, removed []string) {
	datasets := make(map[string]bool)
	for _, s := range inputs {
		if strings.HasPrefix(s, "hf-dataset:") {
			datasets[strings.TrimPrefix(s, "hf-dataset:")] = true
		}
	}
	if len(datasets) == 0 {
		return inputs, nil
	}
	filtered = make([]string, 0, len(inputs))
	for _, s := range inputs {
		if strings.HasPrefix(s, "hf:") && datasets[strings.TrimPrefix(s, "hf:")] {
			removed = append(removed, s)
			continue
		}
		filtered = append(filtered, s)
	}
	return filtered, removed
}

func mergeDedup(a, b []string) []string {
	if len(a) == 0 {
		return b
	}
	if len(b) == 0 {
		return a
	}
	seen := make(map[string]bool, len(a)+len(b))
	var result []string
	for _, s := range a {
		if !seen[s] {
			seen[s] = true
			result = append(result, s)
		}
	}
	for _, s := range b {
		if !seen[s] {
			seen[s] = true
			result = append(result, s)
		}
	}
	return result
}

func scriptMetaInputs(meta *dataloc.ScriptMeta) []string {
	if meta == nil {
		return nil
	}
	return meta.Inputs
}

func autoDetectedInputsForCommand(localDir, command string, explicitInputs []string) []string {
	detected := mergeDedup(
		dataloc.ScanPythonHFRefsForCommand(localDir, command),
		dataloc.ScanCommandHFRefs(command),
	)
	return dataloc.FilterAutoDetectedInputs(detected, explicitInputs)
}

// filterNew returns items that exist in items but not in baseline.
func filterNew(items, baseline []string) []string {
	if len(items) == 0 {
		return nil
	}
	if len(baseline) == 0 {
		return append([]string(nil), items...)
	}
	seen := make(map[string]bool, len(baseline))
	for _, s := range baseline {
		seen[s] = true
	}
	var out []string
	for _, s := range items {
		if !seen[s] {
			out = append(out, s)
		}
	}
	return out
}

func bestEffortAutoDetectedInputs(finalInputs, autoDetectedInputs, explicitInputs []string) []string {
	if len(finalInputs) == 0 || len(autoDetectedInputs) == 0 {
		return nil
	}
	autoDetected := make(map[string]bool, len(autoDetectedInputs))
	for _, input := range autoDetectedInputs {
		autoDetected[input] = true
	}
	explicit := make(map[string]bool, len(explicitInputs))
	for _, input := range explicitInputs {
		explicit[input] = true
	}
	bestEffort := make([]string, 0, len(autoDetectedInputs))
	for _, input := range finalInputs {
		if autoDetected[input] && !explicit[input] {
			bestEffort = append(bestEffort, input)
		}
	}
	return bestEffort
}

// validateRunResourceFlags checks the CPU-related resource flags for
// malformed values. --cpu-reserve and --cpu are not in conflict here: a
// percent allotment can only be set after submission (weft describe), not on
// this command.
func validateRunResourceFlags(cpuCores, cpuMem, cpuReserve, hostMem int) error {
	if cpuCores < 0 {
		return fmt.Errorf("--cpu-cores must be >= 1")
	}
	if cpuMem < 0 {
		return fmt.Errorf("--cpu-mem must be >= 1")
	}
	if hostMem < 0 {
		return fmt.Errorf("--host-mem must be >= 0")
	}
	if cpuReserve < 0 {
		return fmt.Errorf("--cpu-reserve must be >= 0")
	}
	return nil
}

// validateRunInterpreterScope rejects only commands whose runner-owned CUDA
// environment probe would otherwise be required but cannot be scoped safely.
func validateRunInterpreterScope(workingDir, command string, scriptMeta *dataloc.ScriptMeta, setupPolicy string, envVars []string, cpuOnly, requestsGPU bool) error {
	if cpuOnly || !requestsGPU || !runner.ShouldRunTorchPreflight(workingDir, command, scriptMeta, setupPolicy, envVars) {
		return nil
	}
	if _, err := dataloc.PythonInterpreterCommandPrefix(command); err != nil {
		return fmt.Errorf("Python interpreter scope admission: %w", err)
	}
	return nil
}

// validateSetupPolicy accepts the documented environment-ownership values.
func validateSetupPolicy(policy string) error {
	switch policy {
	case "", "auto", "none":
		return nil
	default:
		return fmt.Errorf("--setup must be \"auto\" or \"none\"; got %q", policy)
	}
}

// intPtrOrNil returns a pointer to v if v > 0, or nil otherwise.
func intPtrOrNil(v int) *int {
	if v > 0 {
		return &v
	}
	return nil
}

func buildRunDependencies() []queueDependency {
	deps := make([]queueDependency, 0, len(runAfter)+len(runAfterAny))
	for _, jobID := range runAfter {
		deps = append(deps, queueDependency{JobID: jobID})
	}
	for _, jobID := range runAfterAny {
		deps = append(deps, queueDependency{JobID: jobID, AllowFailure: true})
	}
	return deps
}

func persistDraftArtifactFields(database *sql.DB, jobID int64, inputs, outputs, outputDirs, produces, needs []string) error {
	if len(inputs) > 0 {
		if err := db.SetJobInputs(database, jobID, inputs); err != nil {
			return fmt.Errorf("set draft job inputs: %w", err)
		}
	}
	if len(outputs) > 0 {
		if err := db.SetJobOutputs(database, jobID, outputs); err != nil {
			return fmt.Errorf("set draft job outputs: %w", err)
		}
	}
	if len(outputDirs) > 0 {
		if err := db.SetJobOutputDirs(database, jobID, outputDirs); err != nil {
			return fmt.Errorf("set draft job output dirs: %w", err)
		}
	}
	if len(produces) > 0 {
		if err := db.SetJobProduces(database, jobID, produces); err != nil {
			return fmt.Errorf("set draft job produces: %w", err)
		}
	}
	if len(needs) > 0 {
		if err := db.SetJobNeeds(database, jobID, needs); err != nil {
			return fmt.Errorf("set draft job needs: %w", err)
		}
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			return fmt.Errorf("verify draft job needs persistence: %w", err)
		}
		if !equalStringSlices(job.Needs, needs) {
			return fmt.Errorf("verify draft job needs persistence: stored=%v requested=%v", job.Needs, needs)
		}
	}
	return nil
}

func equalStringSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// syncHostQuietly syncs a host to push queued jobs to the remote.
// Returns true if the host was contacted, false if offline or skipped.
func syncHostQuietly(database *sql.DB, host string, noSync bool) bool {
	if host == "" || noSync {
		return false
	}
	syncResult, _ := ops.SyncHost(database, host, ops.HostSyncOptions{
		Timeout: 10 * time.Second,
		Logger:  ops.NewSilentSyncLogger(),
	}, func(h string) (bool, error) {
		return ensureQueueRunnerStartedWithDatabase(database, h)
	})
	return syncResult.HostContacted
}

// syncHostWithProgress runs the post-submission sync and emits phase-recorder
// progress lines for each outcome. Returns true if the host was contacted
// and the job was pushed; false when the sync was skipped (--no-sync), the
// host was empty, or the host was unreachable.
func syncHostWithProgress(database *sql.DB, host string, noSync bool, rec *runPhaseRecorder) bool {
	if noSync {
		rec.Event("sync skipped (--no-sync) — will sync on next background sync")
		return false
	}
	if host == "" {
		return false
	}
	endSync := rec.Phase("sync", fmt.Sprintf("syncing host %s", host))
	ok := syncHostQuietly(database, host, false)
	endSync()
	if !ok {
		rec.Event(fmt.Sprintf("sync deferred — %s offline, will retry on next sync", host))
	}
	return ok
}
