package cmd

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/smithy-go"
	"github.com/osteele/weft/internal/appdirs"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/edge"
	"github.com/osteele/weft/internal/ids"
	logutil "github.com/osteele/weft/internal/logging"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/secrets"
	"github.com/spf13/cobra"
)

type edgeInboxState struct {
	LastAttempt        time.Time `json:"last_attempt"`
	LastSuccessfulPoll time.Time `json:"last_successful_poll,omitempty"`
	PendingPointers    int       `json:"pending_pointers"`
	PendingStale       bool      `json:"pending_stale,omitempty"`
	PollError          string    `json:"poll_error,omitempty"`
	DeferredReason     string    `json:"deferred_reason,omitempty"`
	DeferredUntil      time.Time `json:"deferred_until,omitempty"`
	DeferredConfigKey  string    `json:"deferred_config_key,omitempty"`
}

type edgeSourceWriter interface {
	PutObject(context.Context, string, io.Reader, string) error
}

type edgeInboxDeps struct {
	Transport   edge.Transport
	Runtime     *edge.Runtime
	SourceStore edgeSourceWriter
	HubHost     string
}

func forgetEdgeNonce(seen edge.SeenSet, nonce string) error {
	forgetter, ok := seen.(interface{ Forget(string) error })
	if !ok {
		return fmt.Errorf("seen-set cannot roll back nonce %s", nonce)
	}
	return forgetter.Forget(nonce)
}

func shouldPollEdgeInbox(cfg *config.Config) bool {
	return cfg != nil && !cfg.Edge.IsEdge() && cfg.Edge.Inbound.Bucket != ""
}

func edgeInboxStatePath() (string, error) {
	dir, err := appdirs.StateDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "edge-inbox-poller.json"), nil
}

func loadEdgeInboxState() (edgeInboxState, error) {
	path, err := edgeInboxStatePath()
	if err != nil {
		return edgeInboxState{}, err
	}
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return edgeInboxState{}, nil
	}
	if err != nil {
		return edgeInboxState{}, fmt.Errorf("read edge inbox poller state: %w", err)
	}
	var state edgeInboxState
	if err := json.Unmarshal(data, &state); err != nil {
		return edgeInboxState{}, fmt.Errorf("decode edge inbox poller state: %w", err)
	}
	return state, nil
}

const edgeInboxCredentialRetry = 5 * time.Minute

var errEdgeInboxListing = errors.New("list edge inbox")
var edgeInboxNow = time.Now

var newEdgeInboxDeps = func(cfg *config.Config) (edgeInboxDeps, error) {
	runtime, _, err := edgeRuntimeWithConfig(cfg, "", false)
	if err != nil {
		return edgeInboxDeps{}, err
	}
	store, err := buildR2Client(cfg)
	if err != nil {
		return edgeInboxDeps{}, err
	}
	if store == nil {
		return edgeInboxDeps{}, fmt.Errorf("edge inbox source store is not configured")
	}
	hostname, err := os.Hostname()
	if err != nil {
		return edgeInboxDeps{}, fmt.Errorf("determine edge inbox hub host: %w", err)
	}
	return edgeInboxDeps{Transport: runtime.Transport, Runtime: runtime, SourceStore: store, HubHost: hostname}, nil
}

// edgeInboxDeferredCredentialError is intentionally narrow: a signed object
// refusal is an admission result, not a failure of the store credentials.
func edgeInboxDeferredCredentialError(err error) bool {
	var apiErr smithy.APIError
	return errors.Is(err, errEdgeInboxListing) && errors.As(err, &apiErr) && apiErr.ErrorCode() == "SignatureDoesNotMatch"
}

func edgeInboxConfigurationKey(cfg *config.Config) (string, error) {
	if cfg == nil {
		return "", fmt.Errorf("configuration unavailable")
	}
	resolved, err := cfg.Edge.Inbound.Resolved()
	if err != nil {
		return "", err
	}
	source := cfg.R2Settings()
	if source.Bucket != "" && source.AccessKeyID != "" {
		source, err = source.Resolved()
		if err != nil {
			return "", err
		}
	}
	// Hash the owner's configuration and resolved credentials, never their
	// plaintext values in persisted state. Expiry also reloads keyring contents.
	material, err := json.Marshal(struct {
		Edge                *config.EdgeConfig
		Inbound, Source     config.R2Config
		KeyringDir, SeenDir string
	}{&cfg.Edge, resolved, source, edgeKeyringDir(cfg), edgeSeenDir(cfg)})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(material)
	return hex.EncodeToString(sum[:]), nil
}

func edgeInboxShouldResume(state edgeInboxState, configKey string, now time.Time) bool {
	return state.DeferredReason == "" || configKey != state.DeferredConfigKey || !now.Before(state.DeferredUntil)
}

func saveEdgeInboxState(state edgeInboxState) error {
	path, err := edgeInboxStatePath()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create edge inbox poller state directory: %w", err)
	}
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("encode edge inbox poller state: %w", err)
	}
	data = append(data, '\n')
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return fmt.Errorf("write edge inbox poller state: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("replace edge inbox poller state: %w", err)
	}
	return nil
}

func writeEdgeAck(ctx context.Context, transport edge.Transport, ack edge.Ack) error {
	data, err := json.Marshal(ack)
	if err != nil {
		return fmt.Errorf("encode acknowledgement for %s: %w", ack.Nonce, err)
	}
	if err := transport.Put(ctx, edge.AckKey(ack.Nonce), data); err != nil {
		return fmt.Errorf("write acknowledgement for %s: %w", ack.Nonce, err)
	}
	return nil
}

func refusalAck(nonce, hubHost string, refusal *edge.Refusal, now time.Time) edge.Ack {
	phase := "admission"
	if refusal.IsAuthenticationFailure() {
		phase = "authentication"
	} else if refusal.IsAuthorizationFailure() {
		phase = "authorization"
	} else if refusal.Code == edge.ReasonActionFailed {
		phase = "execution"
	}
	return edge.Ack{
		Version: 1, Nonce: nonce, Accepted: false,
		ReasonCode: string(refusal.Code), Detail: refusal.Detail,
		Phase: phase, HubHost: hubHost, AckedAt: now, PhaseSince: now,
	}
}

func prepareEdgeSource(params *ops.QueueJobParams, body []byte) (string, error) {
	if len(body) == 0 {
		return "", fmt.Errorf("admitted edge job has no source closure")
	}
	if params.Metadata == nil || params.Metadata.Source == nil || params.Metadata.Source.Pin == nil || len(params.Metadata.Source.Pin.Roots) != 1 {
		return "", fmt.Errorf("admitted edge job must name exactly one pinned source root")
	}
	root := &params.Metadata.Source.Pin.Roots[0]
	if len(root.Hash) != sha256.Size*2 {
		return "", fmt.Errorf("admitted edge job source root has invalid canonical hash %q", root.Hash)
	}
	if _, err := hex.DecodeString(root.Hash); err != nil {
		return "", fmt.Errorf("admitted edge job source root has invalid canonical hash %q: %w", root.Hash, err)
	}
	reader, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return "", fmt.Errorf("admitted edge source closure is not gzip: %w", err)
	}
	hasher := sha256.New()
	_, copyErr := io.Copy(hasher, reader)
	closeErr := reader.Close()
	if copyErr != nil {
		if closeErr != nil {
			return "", fmt.Errorf("read admitted edge source closure: %w; close failed: %v", copyErr, closeErr)
		}
		return "", fmt.Errorf("read admitted edge source closure: %w", copyErr)
	}
	if closeErr != nil {
		return "", fmt.Errorf("close admitted edge source closure: %w", closeErr)
	}
	actual := hex.EncodeToString(hasher.Sum(nil))
	if actual != root.Hash {
		return "", fmt.Errorf("admitted edge source closure canonical hash is %s, want %s", actual, root.Hash)
	}
	key := dataplane.SourceTarballV2(root.Hash)
	root.R2Key = key
	if len(params.Metadata.Source.Roots) == 1 {
		params.Metadata.Source.Roots[0].R2Key = key
	}
	return key, nil
}

func installEdgeSource(ctx context.Context, store edgeSourceWriter, key string, body []byte) error {
	if store == nil {
		return fmt.Errorf("source object store is not configured")
	}
	return store.PutObject(ctx, key, bytes.NewReader(body), "application/gzip")
}

func edgeRequestTargetAllowed(host string, targets []string) bool {
	for _, target := range targets {
		if strings.EqualFold(host, target) {
			return true
		}
	}
	return false
}

func decodeEdgeRunRequest(data []byte) (ops.QueueJobParams, error) {
	var request ops.QueueJobParams
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return ops.QueueJobParams{}, err
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		if err == nil {
			return ops.QueueJobParams{}, fmt.Errorf("job request contains a second JSON value")
		}
		return ops.QueueJobParams{}, err
	}
	return request, nil
}

func forgetEdgeAdmission(seen edge.SeenSet, kinds *edge.KindRegistry, admission *edge.Admission) error {
	if err := forgetEdgeNonce(seen, admission.Envelope.Nonce); err != nil {
		return err
	}
	policy, ok := kinds.Lookup(admission.Envelope.PayloadKind)
	if !ok || !policy.ContentIdempotent {
		return nil
	}
	return forgetEdgeNonce(seen, edge.ContentSeenKey(admission.KeyID, admission.Envelope.PayloadKind, admission.Envelope.PayloadDigest))
}

func handleEdgeAdmission(ctx context.Context, database *sql.DB, deps edgeInboxDeps, admission *edge.Admission) (edge.Ack, *edge.Refusal, error) {
	if admission == nil {
		return edge.Ack{}, nil, fmt.Errorf("admission is nil")
	}
	switch admission.Envelope.PayloadKind {
	case edge.KindWeftJobSubmission:
		return handleEdgeJobSubmission(ctx, database, deps, admission)
	case edge.KindWeftJobControl:
		return handleEdgeJobControl(database, deps, admission)
	case edge.KindWeftBugReport:
		return handleEdgeBugReport(deps, admission)
	case edge.KindPlanEnded:
		return acceptedEdgeAck(admission, deps.HubHost, "Plan authority ended"), nil, nil
	default:
		return edge.Ack{}, nil, fmt.Errorf("admitted payload kind %q has no hub handler", admission.Envelope.PayloadKind)
	}
}

func acceptedEdgeAck(admission *edge.Admission, hubHost, detail string) edge.Ack {
	now := time.Now().UTC()
	return edge.Ack{
		Version: 1, Nonce: admission.Envelope.Nonce, Accepted: true, Detail: detail,
		Phase: "performed", HubHost: hubHost, AckedAt: now, PhaseSince: now,
	}
}

func handleEdgeJobSubmission(ctx context.Context, database *sql.DB, deps edgeInboxDeps, admission *edge.Admission) (edge.Ack, *edge.Refusal, error) {
	if admission.Job == nil {
		return edge.Ack{}, nil, fmt.Errorf("job submission admitted without a job payload")
	}
	request, err := decodeEdgeRunRequest(admission.Job.QueueParams)
	if err != nil {
		return edge.Ack{}, &edge.Refusal{Code: edge.ReasonMalformed, Detail: fmt.Sprintf("job request is not valid: %v", err)}, nil
	}
	if request.Command != admission.Job.Command || request.WorkingDir != admission.Job.WorkingDir || request.Project != admission.Job.Project {
		return edge.Ack{}, &edge.Refusal{Code: edge.ReasonMalformed, Detail: "job request fields do not match the authenticated payload"}, nil
	}
	if request.Host != "" && !edgeRequestTargetAllowed(request.Host, admission.Authorization.Targets) {
		return edge.Ack{}, &edge.Refusal{Code: edge.ReasonTargetNotAllowed, Detail: fmt.Sprintf("authenticated job request target %q is outside the authorized targets %v", request.Host, admission.Authorization.Targets)}, nil
	}
	if request.CLIOverrides != nil && request.CLIOverrides.DistinctGroup != "" {
		// A blank key is a malformed request, not an ungrouped job: refuse it
		// before any source install or runnable admission rather than drop
		// the constraint.
		group := db.NormalizeDistinctGroup(request.CLIOverrides.DistinctGroup)
		if group == "" {
			return edge.Ack{}, &edge.Refusal{Code: edge.ReasonMalformed, Detail: "distinct_group must be non-empty"}, nil
		}
		request.CLIOverrides.DistinctGroup = group
	}
	if request.Metadata != nil && request.Metadata.DuplicateRunRisk != "" {
		// Refuse an unrecognized per-job policy as malformed before any source
		// install, the way `weft run` refuses it at submit time.
		policy, policyErr := db.ParseJobDuplicateRunRisk(string(request.Metadata.DuplicateRunRisk))
		if policyErr != nil {
			return edge.Ack{}, &edge.Refusal{Code: edge.ReasonMalformed, Detail: policyErr.Error()}, nil
		}
		request.Metadata.DuplicateRunRisk = policy
	}
	sourceKey, err := prepareEdgeSource(&request, admission.SourceClosure)
	if err != nil {
		return edge.Ack{}, &edge.Refusal{Code: edge.ReasonPayloadMismatch, Detail: err.Error()}, nil
	}
	if err := installEdgeSource(ctx, deps.SourceStore, sourceKey, admission.SourceClosure); err != nil {
		return edge.Ack{}, nil, fmt.Errorf("install source closure: %w", err)
	}
	if request.CLIOverrides == nil {
		request.CLIOverrides = &db.CLIResourceOverrides{}
	}
	ceilingCents := int(math.Round(admission.Authorization.EffectiveSpendCeilingUSD * 100))
	request.CLIOverrides.MaxSpendCents = &ceilingCents

	// Admission already authenticated the signing host and authorized the
	// request. Capture provenance cannot grant targets or spending authority.
	sourceProjectRoot, publicationErr := prepareEdgePublication(ctx, database, deps.HubHost, admission, &request)
	if publicationErr != nil {
		if errors.Is(publicationErr, db.ErrForeignPublicationScopeInvalid) {
			return edge.Ack{}, &edge.Refusal{Code: edge.ReasonPayloadMismatch, Detail: publicationErr.Error()}, nil
		}
		return edge.Ack{}, nil, fmt.Errorf("record authenticated source origins: %w", publicationErr)
	}

	provenance := &db.EdgeSubmissionProvenance{
		SubmitterHost: admission.SigningHost, SigningKeyID: admission.KeyID,
		DeploymentSourceDigest: admission.Envelope.DeploymentSourceDigest, Nonce: admission.Envelope.Nonce,
		AuthorizedTargets: append([]string(nil), admission.Authorization.Targets...),
		SourceProjectRoot: sourceProjectRoot,
	}
	jobID, err := recordAndPlaceRunRequest(ctx, database, request, provenance,
		func(ctx context.Context, database *sql.DB, request ops.QueueJobParams) (int64, error) {
			return ops.RecordQueuedJobContext(ctx, database, request)
		})
	if err != nil {
		if db.IsPublicationFenceRefusal(err) {
			return edge.Ack{}, &edge.Refusal{Code: edge.ReasonPublicationFenced, Detail: err.Error()}, nil
		}
		if errors.Is(err, db.ErrSubmitTokenFenced) {
			return edge.Ack{}, &edge.Refusal{Code: edge.ReasonIdempotencyKeyFenced, Detail: err.Error()}, nil
		}
		return edge.Ack{}, nil, fmt.Errorf("record admitted job: %w", err)
	}
	ack := acceptedEdgeAck(admission, deps.HubHost, ids.FormatJobID(jobID))
	ack.JobID = jobID
	// The hub that recorded the job names its own ledger, under the same
	// host name it writes as hub_host. An unknown scope leaves the field out.
	ack.Issuer = observeLedgerIssuer(ctx, database, deps.HubHost, os.Stderr)
	ack.Phase = "placement_pending"
	if request.Host != "" {
		ack.Phase = "placed"
	}
	return ack, nil, nil
}

func prepareEdgePublication(ctx context.Context, database *sql.DB, hubHost string, admission *edge.Admission, request *ops.QueueJobParams) (string, error) {
	prior := request.Publication
	capture := admission.Job.SourceOrigins
	if capture == nil || hubHost == "" || admission.SigningHost == hubHost {
		// Legacy packets have no proven complete original closure. Preserve
		// any earlier hub tokens, but never infer completeness from a cwd.
		request.Publication = &db.PublicationAdmissionMetadata{}
		if prior != nil {
			request.Publication.Captures = append(request.Publication.Captures, prior.Captures...)
		}
		return "", nil
	}
	if capture.SourceDigest != admission.Job.SourceDigest || len(capture.Origins) == 0 {
		return "", fmt.Errorf("%w: signed source origins do not identify this source closure", db.ErrForeignPublicationScopeInvalid)
	}
	if request.Metadata == nil || request.Metadata.Source == nil || request.Metadata.Source.Pin == nil ||
		len(request.Metadata.Source.Pin.Roots) != 1 || capture.Origins[0].Root != request.Metadata.Source.Pin.Roots[0].LocalPath {
		return "", fmt.Errorf("%w: signed original base root differs from the pinned source", db.ErrForeignPublicationScopeInvalid)
	}
	origins := make([]db.ForeignPublicationOrigin, 0, len(capture.Origins))
	for _, origin := range capture.Origins {
		origins = append(origins, db.ForeignPublicationOrigin{Root: origin.Root, Paths: origin.Paths})
	}
	verified, err := db.RegisterVerifiedForeignPublicationCapture(ctx, database, admission.SigningHost, capture.SourceDigest, origins)
	if err != nil {
		return "", err
	}
	if prior != nil {
		verified.Publication.OriginsKnown = prior.OriginsKnown
		verified.Publication.Captures = append(verified.Publication.Captures, prior.Captures...)
	}
	request.Publication = verified.Publication
	return verified.ProjectRoot, nil
}

func controlCommand(payload *edge.WeftJobControlPayload) (*cobra.Command, error) {
	cmd := &cobra.Command{Use: string(payload.Action)}
	switch payload.Action {
	case edge.ControlKill:
		addKillFlags(cmd)
	case edge.ControlRestart:
		addRestartFlags(cmd)
	case edge.ControlEdit:
		addEditFlags(cmd)
	}
	for name, value := range payload.Flags {
		if cmd.Flags().Lookup(name) == nil {
			return nil, fmt.Errorf("action %s does not accept flag --%s", payload.Action, name)
		}
		if err := cmd.Flags().Set(name, value); err != nil {
			return nil, fmt.Errorf("set --%s: %w", name, err)
		}
	}
	return cmd, nil
}

func handleEdgeJobControl(database *sql.DB, deps edgeInboxDeps, admission *edge.Admission) (edge.Ack, *edge.Refusal, error) {
	payload := admission.Control
	if payload == nil {
		return edge.Ack{}, nil, fmt.Errorf("job control admitted without a control payload")
	}
	cmd, err := controlCommand(payload)
	if err != nil {
		return edge.Ack{}, &edge.Refusal{Code: edge.ReasonMalformed, Detail: err.Error()}, nil
	}
	commandContext := cmd.Context()
	if commandContext == nil {
		commandContext = context.Background()
	}
	cmd.SetContext(context.WithValue(
		commandContext,
		killActorContextKey{},
		fmt.Sprintf("edge:%s/%s", admission.SigningHost, admission.KeyID),
	))
	jobRef := ids.FormatJobID(payload.JobID)
	job, err := db.GetJobByID(database, payload.JobID)
	if err != nil {
		return edge.Ack{}, nil, fmt.Errorf("read job-control target %s: %w", jobRef, err)
	}
	if job == nil {
		return edge.Ack{}, &edge.Refusal{Code: edge.ReasonActionFailed, Detail: fmt.Sprintf("job %s not found", jobRef)}, nil
	}
	if refusal, err := edgeJobControlStateRefusal(database, payload, job); err != nil {
		return edge.Ack{}, nil, err
	} else if refusal != nil {
		return edge.Ack{}, refusal, nil
	}
	// A control that names no spend ceiling may narrow the stored ceiling to the
	// admitted grant, but it cannot widen an existing lower ceiling. An explicit
	// edit --max-spend installs its admitted value, including the plan grant when
	// the edge requested zero.
	spendCeilingCents := edgeControlSpendCeilingOverride(payload, job, int(math.Round(admission.Authorization.EffectiveSpendCeilingUSD*100)))

	previous := activeEdgeSubmit
	activeEdgeSubmit = nil
	defer func() { activeEdgeSubmit = previous }()
	args := []string{jobRef}
	switch payload.Action {
	case edge.ControlCancel:
		err = runCancelWithParser(cmd, args, ParseJobIDs)
	case edge.ControlKill:
		err = runKill(cmd, args)
	case edge.ControlPause:
		err = runPause(cmd, args)
	case edge.ControlResume:
		err = runResume(cmd, args)
	case edge.ControlUnpause:
		err = runUnpause(cmd, args)
	case edge.ControlRestart:
		err = runRestartWithSpendCeiling(cmd, args, spendCeilingCents)
	case edge.ControlMarkProcessed:
		err = setProcessedTag(args, true)
	case edge.ControlMarkUnprocessed:
		err = setProcessedTag(args, false)
	case edge.ControlEdit:
		err = runEditWithSpendCeiling(cmd, args, spendCeilingCents)
	default:
		return edge.Ack{}, &edge.Refusal{Code: edge.ReasonMalformed, Detail: fmt.Sprintf("unknown job-control action %q", payload.Action)}, nil
	}
	if err != nil {
		var stateDecision *jobStateDecisionError
		if isUsageError(err) || errors.Is(err, errFlagConflict) || errors.Is(err, db.ErrJobNotFound) || errors.As(err, &stateDecision) {
			return edge.Ack{}, &edge.Refusal{Code: edge.ReasonActionFailed, Detail: fmt.Sprintf("%s %s: %v", payload.Action, jobRef, err)}, nil
		}
		return edge.Ack{}, nil, fmt.Errorf("%s %s: %w", payload.Action, jobRef, err)
	}
	return acceptedEdgeAck(admission, deps.HubHost, fmt.Sprintf("Job %s: %s completed", jobRef, payload.Action)), nil, nil
}

func edgeControlSpendCeilingOverride(payload *edge.WeftJobControlPayload, job *db.Job, admittedCents int) *int {
	if payload.Action == edge.ControlEdit {
		if _, explicitlyRequested := payload.Flags["max-spend"]; explicitlyRequested {
			return &admittedCents
		}
	}
	if job.CLIResourceOverrides != nil && job.CLIResourceOverrides.MaxSpendCents != nil &&
		*job.CLIResourceOverrides.MaxSpendCents <= admittedCents {
		return nil
	}
	return &admittedCents
}

func edgeJobControlStateRefusal(database *sql.DB, payload *edge.WeftJobControlPayload, job *db.Job) (*edge.Refusal, error) {
	status := job.EffectiveStatus()
	startsWork := payload.Action == edge.ControlRestart ||
		payload.Action == edge.ControlEdit && (payload.Flags["retry"] == "true" || payload.Flags["status"] == db.StatusQueued)
	var retryAllowed bool
	if startsWork && status != db.StatusQueued && job.Backend != db.BackendSkyPilot {
		var err error
		retryAllowed, err = canRetryJob(database, job)
		if err != nil {
			return nil, fmt.Errorf("check edge retry eligibility: %w", err)
		}
	}
	detail := ""
	switch payload.Action {
	case edge.ControlPause:
		if job.Backend == db.BackendSkyPilot {
			detail = fmt.Sprintf("job %s is owned by SkyPilot and cannot be marked draft", ids.FormatJobID(job.ID))
		}
	case edge.ControlResume:
		if job.IsRentalJob() {
			detail = fmt.Sprintf("job %s: resume is not supported for rental jobs", ids.FormatJobID(job.ID))
		} else if status != db.StatusPaused {
			detail = fmt.Sprintf("job %s is %s; only paused jobs can be resumed", ids.FormatJobID(job.ID), status)
		}
	case edge.ControlUnpause:
		if job.Backend == db.BackendSkyPilot && status == db.StatusDraft {
			detail = fmt.Sprintf("cannot change status of SkyPilot job %s through Weft's local execution controls", ids.FormatJobID(job.ID))
		}
	case edge.ControlRestart:
		if job.Backend == db.BackendSkyPilot {
			detail = fmt.Sprintf("SkyPilot job %s cannot be restarted by Weft; submit a new external job instead", ids.FormatJobID(job.ID))
		} else if status != db.StatusQueued && !retryAllowed {
			detail = fmt.Sprintf("cannot retry job with status '%s'; only queued, unresolved, terminal, or held-outcome draft jobs can be retried", status)
		}
	case edge.ControlEdit:
		if job.Backend == db.BackendSkyPilot {
			detail = fmt.Sprintf("SkyPilot job %s cannot be edited through Weft; change executor-owned fields in SkyPilot", ids.FormatJobID(job.ID))
		} else if startsWork && status != db.StatusQueued && !retryAllowed {
			detail = fmt.Sprintf("cannot change job %s from '%s' to 'queued'; only unresolved, terminal, or held-outcome draft jobs can be requeued", ids.FormatJobID(job.ID), status)
		}
	case edge.ControlCancel, edge.ControlKill:
		if db.IsTerminalStatus(status) {
			detail = fmt.Sprintf("job %s is %s; nothing to %s", ids.FormatJobID(job.ID), status, payload.Action)
		}
	}
	if detail == "" {
		return nil, nil
	}
	return &edge.Refusal{Code: edge.ReasonActionFailed, Detail: detail}, nil
}

func handleEdgeBugReport(deps edgeInboxDeps, admission *edge.Admission) (edge.Ack, *edge.Refusal, error) {
	payload := admission.BugReport
	if payload == nil {
		return edge.Ack{}, nil, fmt.Errorf("bug record admitted without a bug-report payload")
	}
	tracker, err := currentBugTracker()
	if err != nil {
		return edge.Ack{}, nil, err
	}
	switch payload.Action {
	case edge.BugReportCreate:
		id, err := tracker.Report(db.BugReport{
			Title: payload.Title, Kind: payload.Kind, Scope: payload.Scope,
			Likelihood: payload.Likelihood, Severity: payload.Severity,
			Fingerprint: payload.Fingerprint, JobID: payload.JobID, Host: payload.Host,
			Summary: payload.Summary, Detail: payload.Detail, Note: payload.Note,
		})
		if err != nil {
			if db.IsBugFingerprintClosed(err) {
				return edge.Ack{}, &edge.Refusal{Code: edge.ReasonActionFailed, Detail: err.Error()}, nil
			}
			return edge.Ack{}, nil, err
		}
		// An empty id means the tracker filed the report without exposing a
		// number, not that it failed; say what is known rather than inventing
		// an identifier the submitter could not look up.
		detail := fmt.Sprintf("Reported: %s", payload.Title)
		if id != "" {
			detail = fmt.Sprintf("Reported %s: %s", id, payload.Title)
		}
		return acceptedEdgeAck(admission, deps.HubHost, detail), nil, nil
	case edge.BugReportNote:
		if err := tracker.Note(payload.BugID, payload.Note); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return edge.Ack{}, &edge.Refusal{Code: edge.ReasonActionFailed, Detail: fmt.Sprintf("bug %s not found", payload.BugID)}, nil
			}
			return edge.Ack{}, nil, err
		}
		return acceptedEdgeAck(admission, deps.HubHost, fmt.Sprintf("Added note to %s", payload.BugID)), nil, nil
	default:
		return edge.Ack{}, &edge.Refusal{Code: edge.ReasonMalformed, Detail: fmt.Sprintf("unknown bug-report action %q", payload.Action)}, nil
	}
}

func edgeVerifyOptions(runtime *edge.Runtime) edge.VerifyOptions {
	return edge.VerifyOptions{
		Keyring: runtime.Keyring, Kinds: runtime.Kinds, Now: time.Now(),
		DefaultTTL: time.Hour, ClockSkew: time.Minute,
	}
}

func recoverSeenEdgePointer(ctx context.Context, database *sql.DB, deps edgeInboxDeps, key, nonce string, object []byte) (bool, error) {
	if ack, err := edgeFetchAck(ctx, deps.Runtime, nonce); err == nil && ack != nil {
		if err := deps.Transport.Delete(ctx, key); err != nil {
			return false, fmt.Errorf("delete acknowledged edge pointer %s: %w", nonce, err)
		}
		return true, nil
	} else if err != nil && !errors.Is(err, edge.ErrNotFound) {
		return false, fmt.Errorf("recover acknowledgement for %s: %w", nonce, err)
	}

	verified, refusal, err := edge.VerifyRecorded(object, edgeVerifyOptions(deps.Runtime))
	if err != nil {
		return false, fmt.Errorf("authenticate recorded edge pointer %s: %w", nonce, err)
	}
	if refusal != nil {
		return false, fmt.Errorf("authenticate recorded edge pointer %s: %s", nonce, refusal.Detail)
	}
	envelope := verified.Envelope()
	if envelope.Nonce != nonce {
		return false, fmt.Errorf("recorded edge pointer key nonce %s does not match authenticated envelope nonce %s", nonce, envelope.Nonce)
	}

	switch envelope.PayloadKind {
	case edge.KindWeftJobSubmission:
		jobID, found, err := db.FindJobIDByEdgeNonce(database, nonce)
		if err != nil {
			return false, fmt.Errorf("recover admitted nonce %s: %w", nonce, err)
		}
		if !found {
			if err := forgetEdgeNonce(deps.Runtime.Seen, nonce); err != nil {
				return false, fmt.Errorf("nonce %s has no job row and could not be rolled back: %w", nonce, err)
			}
			return false, fmt.Errorf("nonce %s has no job row; rolled back admission for retry", nonce)
		}
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			return false, fmt.Errorf("read recovered job %s: %w", ids.FormatJobID(jobID), err)
		}
		phase := "placement_pending"
		if job != nil && job.Host != "" {
			phase = "placed"
		}
		now := time.Now().UTC()
		ack := edge.Ack{Version: 1, Nonce: nonce, Accepted: true, JobID: jobID,
			Phase: phase, HubHost: deps.HubHost, AckedAt: now, PhaseSince: now}
		// A recovered acceptance names the same ledger scope as the original one.
		ack.Issuer = observeLedgerIssuer(ctx, database, deps.HubHost, os.Stderr)
		if err := writeEdgeAck(ctx, deps.Transport, ack); err != nil {
			return false, err
		}
	case edge.KindWeftJobControl, edge.KindWeftBugReport, edge.KindPlanEnded:
		now := time.Now().UTC()
		ack := edge.Ack{
			Version: 1, Nonce: nonce, Accepted: true,
			Phase: "outcome_unknown", HubHost: deps.HubHost, AckedAt: now, PhaseSince: now,
			Detail: "Submission was admitted before the hub restarted; whether its action ran is unknown",
		}
		if err := writeEdgeAck(ctx, deps.Transport, ack); err != nil {
			return false, err
		}
	default:
		return false, fmt.Errorf("recorded payload kind %q has no recovery policy", envelope.PayloadKind)
	}
	if err := deps.Transport.Delete(ctx, key); err != nil {
		return false, fmt.Errorf("delete recovered edge pointer %s: %w", nonce, err)
	}
	return true, nil
}

func processEdgeInboxPointer(ctx context.Context, database *sql.DB, deps edgeInboxDeps, key string) (bool, error) {
	nonce := strings.TrimPrefix(key, edge.PrefixInbox)
	if nonce == "" || strings.Contains(nonce, "/") {
		return false, fmt.Errorf("invalid edge inbox key %q", key)
	}
	object, err := deps.Transport.Get(ctx, key)
	if errors.Is(err, edge.ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("read edge pointer %s: %w", nonce, err)
	}
	already, err := deps.Runtime.Seen.Seen(nonce)
	if err != nil {
		return false, fmt.Errorf("check seen nonce %s: %w", nonce, err)
	}
	if already {
		return recoverSeenEdgePointer(ctx, database, deps, key, nonce, object)
	}

	admission, refusal, err := edge.Admit(ctx, deps.Transport, object, edge.AdmitOptions{
		Verify: edgeVerifyOptions(deps.Runtime),
		Policy: deps.Runtime.Policy,
		Seen:   deps.Runtime.Seen,
		ControlJobs: func(jobID int64) (string, bool, error) {
			return db.FindJobEdgeSigningKey(database, jobID)
		},
	})
	if err != nil {
		return false, fmt.Errorf("admit edge submission %s: %w", nonce, err)
	}
	if refusal != nil {
		if err := writeEdgeAck(ctx, deps.Transport, refusalAck(nonce, deps.HubHost, refusal, time.Now().UTC())); err != nil {
			return false, err
		}
		if refusal.Quarantine {
			return false, nil
		}
		if err := deps.Transport.Delete(ctx, key); err != nil {
			return false, err
		}
		return true, nil
	}
	ack, handlingRefusal, err := handleEdgeAdmission(ctx, database, deps, admission)
	if err != nil {
		if rollbackErr := forgetEdgeAdmission(deps.Runtime.Seen, deps.Runtime.Kinds, admission); rollbackErr != nil {
			return false, fmt.Errorf("handle admitted submission %s: %w; seen rollback failed: %v", nonce, err, rollbackErr)
		}
		return false, fmt.Errorf("handle admitted submission %s: %w", nonce, err)
	}
	if handlingRefusal != nil {
		ack = refusalAck(nonce, deps.HubHost, handlingRefusal, time.Now().UTC())
	}
	if err := writeEdgeAck(ctx, deps.Transport, ack); err != nil {
		return false, err
	}
	if err := deps.Transport.Delete(ctx, key); err != nil {
		return false, err
	}
	fmt.Fprintf(os.Stderr, "edge inbox handled %s (%s)\n", nonce, admission.Envelope.PayloadKind)
	return true, nil
}

func pollEdgeInboxOnce(ctx context.Context, database *sql.DB, deps edgeInboxDeps) (int, error) {
	keys, err := deps.Transport.List(ctx, edge.PrefixInbox)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", errEdgeInboxListing, err)
	}
	pending := len(keys)
	var keyErrors []error
	for _, key := range keys {
		drained, err := processEdgeInboxPointer(ctx, database, deps, key)
		if err != nil {
			keyErrors = append(keyErrors, fmt.Errorf("edge inbox key %s: %w", key, err))
			continue
		}
		if drained {
			pending--
		}
	}
	return pending, errors.Join(keyErrors...)
}

type edgeInboxPoller struct {
	state     edgeInboxState
	deps      edgeInboxDeps
	activeKey string
}

func (p *edgeInboxPoller) poll(ctx context.Context, database *sql.DB, cfg *config.Config, loadErr error) bool {
	now := edgeInboxNow().UTC()
	key, initErr := edgeInboxConfigurationKey(cfg)
	if loadErr != nil {
		initErr = loadErr
	}
	if initErr != nil {
		key = ""
	}
	if !edgeInboxShouldResume(p.state, key, now) {
		return false
	}
	retrying := p.state.DeferredReason != ""
	p.state.DeferredReason, p.state.DeferredConfigKey = "", ""
	p.state.DeferredUntil = time.Time{}
	p.state.LastAttempt = now
	if initErr == nil && !shouldPollEdgeInbox(cfg) {
		initErr = fmt.Errorf("edge inbox disabled by role or configuration")
	}
	if initErr == nil && (retrying || p.activeKey != key || p.deps.Runtime == nil || p.deps.SourceStore == nil) {
		var deps edgeInboxDeps
		deps, initErr = newEdgeInboxDeps(cfg)
		if initErr == nil {
			p.deps, p.activeKey = deps, key
		}
	}
	pending := 0
	pollErr := initErr
	if pollErr == nil {
		pending, pollErr = pollEdgeInboxOnce(ctx, database, p.deps)
	}
	observedAt := edgeInboxNow().UTC()
	if pollErr != nil {
		p.state.PollError = secrets.RedactText(pollErr.Error())
		p.state.PendingStale = true
		if initErr != nil || edgeInboxDeferredCredentialError(pollErr) {
			p.state.DeferredReason = "edge inbox credentials/configuration unavailable"
			p.state.DeferredConfigKey = key
			p.state.DeferredUntil = observedAt.Add(edgeInboxCredentialRetry)
		}
		if strings.Contains(p.state.PollError, "SignatureDoesNotMatch") {
			logutil.WarnDaemonCoalesced(slog.Default(), logutil.SiteEdgeInboxSignature, p.deps.HubHost, "poll edge inbox", "host", p.deps.HubHost, "error", pollErr)
		} else {
			fmt.Fprintf(os.Stderr, "warning: poll edge inbox: %s\n", p.state.PollError)
		}
	} else {
		p.state.LastSuccessfulPoll = observedAt
		p.state.PendingPointers = pending
		p.state.PendingStale = false
		p.state.PollError = ""
	}
	return true
}

func runEdgeInboxPoller(ctx context.Context, database *sql.DB, cfg *config.Config) {
	interval := cfg.Edge.PollInterval()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	poller := edgeInboxPoller{}
	var err error
	poller.state, err = loadEdgeInboxState()
	if err != nil {
		fmt.Fprintf(os.Stderr, "warning: load edge inbox poller state: %s\n", secrets.RedactText(err.Error()))
	}
	poll := func() {
		loaded, loadErr := config.Load()
		if !poller.poll(ctx, database, loaded, loadErr) {
			return
		}
		if err := saveEdgeInboxState(poller.state); err != nil {
			fmt.Fprintf(os.Stderr, "warning: save edge inbox poller state: %s\n", err)
		}
	}
	poll()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			poll()
		}
	}
}
