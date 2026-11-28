package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/edgeview"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/issuer"
	"github.com/spf13/cobra"
)

// jobDetailView is the job-scoped document published by the hub. Each command
// has a presentation model because status and info intentionally expose
// different text surfaces for the same ledger row.
type jobDetailView struct {
	JobID  string              `json:"job_id"`
	Status jobPresentationView `json:"status"`
	Info   jobPresentationView `json:"info"`
}

// jobPresentationView is a stable, serializable command model. Text includes
// its trailing newline, so rendering is a byte-preserving write rather than a
// second formatting implementation on the edge.
type jobPresentationView struct {
	Version     int                  `json:"version"`
	JobID       string               `json:"job_id"`
	Host        string               `json:"host"`
	Status      string               `json:"status"`
	Description string               `json:"description,omitempty"`
	Directory   string               `json:"directory,omitempty"`
	Command     string               `json:"command,omitempty"`
	Text        string               `json:"text"`
	Warnings    string               `json:"warnings,omitempty"`
	Source      *edgeview.Provenance `json:"source,omitempty"`
	// Issuer is the control plane whose ledger this view was read from:
	// its host and state namespace, observed by that hub. It is not the
	// job's execution host. A mirrored view carries the hub's envelope
	// unchanged beside the edge's transport Source; nil is unknown.
	Issuer *issuer.Envelope `json:"issuer,omitempty"`
	// Machine identifies the selected attempt's execution target. Rental
	// identity comes from its launch row; inventory identity comes from the
	// attempt's recorded host.
	Machine         *jobMachineView     `json:"machine,omitempty"`
	MachineReason   string              `json:"machine_reason,omitempty"`
	TargetKind      db.JobTargetKind    `json:"target_kind,omitempty"`
	Timing          *jobTimingView      `json:"timing,omitempty"`
	Cost            *jobCostView        `json:"cost,omitempty"`
	RAMRequirements *jobRAMRequirements `json:"ram_requirements,omitempty"`
	GPURequirements *jobGPURequirements `json:"gpu_requirements,omitempty"`
}

type jobGPURequirements struct {
	DeclaredCapacityGiB     *int `json:"declared_capacity_floor_gib,omitempty"`
	EffectiveReservationGiB *int `json:"effective_reservation_gib,omitempty"`
}

func jobGPURequirementsFor(job *db.Job) *jobGPURequirements {
	if job == nil {
		return nil
	}
	r := &jobGPURequirements{}
	if cap := job.RequestedGPUCapacityGB(); cap > 0 {
		r.DeclaredCapacityGiB = &cap
	}
	if job.GPUMemGB != nil {
		r.EffectiveReservationGiB = job.GPUMemGB
	}
	if r.DeclaredCapacityGiB == nil && r.EffectiveReservationGiB == nil {
		return nil
	}
	return r
}

type jobRAMRequirements struct {
	DeclaredCPUWorkloadGiB     *int   `json:"declared_cpu_workload_gib,omitempty"`
	EffectiveCPUWorkloadGiB    *int   `json:"effective_cpu_workload_gib,omitempty"`
	CPUWorkloadAdjustment      string `json:"cpu_workload_adjustment,omitempty"`
	DeclaredHostCapacityGiB    *int   `json:"declared_host_capacity_floor_gib,omitempty"`
	EffectivePlacementFloorGiB *int   `json:"effective_combined_placement_floor_gib,omitempty"`
}

// jobMachineView is recorded rental identity, read from the launch row
// rather than the provider, so it survives the rental's destruction.
type jobMachineView struct {
	AttemptID          int64  `json:"attempt_id,omitempty"`
	AttemptNumber      int    `json:"attempt_number,omitempty"`
	TargetKind         string `json:"target_kind,omitempty"`
	Host               string `json:"host,omitempty"`
	InstanceID         string `json:"instance_id,omitempty"`
	Provider           string `json:"provider,omitempty"`
	ProviderInstanceID string `json:"provider_instance_id,omitempty"`
	MachineID          string `json:"machine_id,omitempty"`
	// Ref is provider/machine_id, the form --avoid and --affinity accept.
	Ref      string `json:"ref,omitempty"`
	Recorded bool   `json:"recorded"`
	Reason   string `json:"reason,omitempty"`
}

const jobPresentationVersion = 1

// jobInfoPresentationVersion stays 1: agent-execution's server policy binds
// `weft info --json` by exact version, so new fields must stay additive.
const jobInfoPresentationVersion = 1

func buildJobDetailView(ctx context.Context, database *sql.DB, jobID int64, statusHints bool) (jobDetailView, error) {
	statusView, err := buildJobStatusPresentation(ctx, database, jobID, statusHints)
	if err != nil {
		return jobDetailView{}, err
	}
	infoView, err := buildJobInfoPresentation(ctx, database, jobID)
	if err != nil {
		return jobDetailView{}, err
	}
	return jobDetailView{JobID: statusView.JobID, Status: statusView, Info: infoView}, nil
}

func hydrateJobsForStatusPresentation(ctx context.Context, database *sql.DB, jobs []*db.Job, opts ...QueueBlockedReasonOptions) error {
	if len(jobs) == 0 {
		return nil
	}
	if err := db.PopulateEdgeSubmissionProvenance(database, jobs); err != nil {
		return err
	}
	if len(opts) > 0 {
		hydrateQueueBlockedReasonsWithOptions(ctx, jobs, opts[0])
	} else {
		hydrateQueueBlockedReasons(ctx, jobs)
	}
	return nil
}

func buildJobStatusPresentationFromHydratedJob(ctx context.Context, database *sql.DB, job *db.Job, statusHints bool) (jobPresentationView, error) {
	formattedID := ids.FormatJobID(job.ID)
	var statusBuf bytes.Buffer
	provenance, err := loadAttemptDisplayProvenance(database, job)
	if err != nil {
		return jobPresentationView{}, fmt.Errorf("load attempt provenance for %s: %w", formattedID, err)
	}
	printJobStatusWithProvenance(ctx, &statusBuf, database, job, statusHints, provenance)
	return newJobPresentationView(job, formattedID, statusBuf.String()), nil
}

func buildJobStatusPresentation(ctx context.Context, database *sql.DB, jobID int64, statusHints bool) (jobPresentationView, error) {
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return jobPresentationView{}, fmt.Errorf("get job %s: %w", ids.FormatJobID(jobID), err)
	}
	if job == nil {
		return jobPresentationView{}, fmt.Errorf("job %s not found", ids.FormatJobID(jobID))
	}
	if err := hydrateJobsForStatusPresentation(ctx, database, []*db.Job{job}); err != nil {
		return jobPresentationView{}, err
	}
	return buildJobStatusPresentationFromHydratedJob(ctx, database, job, statusHints)
}

func buildJobInfoPresentation(ctx context.Context, database *sql.DB, jobID int64) (jobPresentationView, error) {
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return jobPresentationView{}, fmt.Errorf("get job %s: %w", ids.FormatJobID(jobID), err)
	}
	if job == nil {
		return jobPresentationView{}, fmt.Errorf("job %s not found", ids.FormatJobID(jobID))
	}
	if err := db.PopulateEdgeSubmissionProvenance(database, []*db.Job{job}); err != nil {
		return jobPresentationView{}, err
	}
	formattedID := ids.FormatJobID(job.ID)
	var infoBuf, infoErr bytes.Buffer
	if err := renderJobInfoFromLedger(ctx, &infoBuf, &infoErr, database, job); err != nil {
		return jobPresentationView{}, fmt.Errorf("build info for %s: %w", formattedID, err)
	}
	view := newJobPresentationView(job, formattedID, infoBuf.String())
	view.Version = jobInfoPresentationVersion
	view.Warnings = infoErr.String()
	machine, err := jobMachineForInfo(database, job)
	if err != nil {
		return jobPresentationView{}, fmt.Errorf("load machine for %s: %w", formattedID, err)
	}
	view.Machine = machine
	if machine == nil {
		attempts, attemptsErr := db.ListAttempts(database, job.ID)
		if attemptsErr == nil && len(attempts) == 0 && job.LaunchID != nil && *job.LaunchID > 0 {
			view.MachineReason = "job has a rental association but no attempt record identifies its execution"
		}
	}
	view.RAMRequirements = jobRAMRequirementsFor(job)
	view.GPURequirements = jobGPURequirementsFor(job)
	if err := populateJobInfoMetrics(database, job, &view); err != nil {
		return jobPresentationView{}, fmt.Errorf("load metrics for %s: %w", formattedID, err)
	}
	return view, nil
}

func selectedJobInfoAttempt(attempts []db.JobAttempt) *db.JobAttempt {
	for i := range attempts {
		if attempts[i].StartTime != nil && *attempts[i].StartTime > 0 {
			return &attempts[i]
		}
	}
	if len(attempts) > 0 {
		return &attempts[0]
	}
	return nil
}

func jobMachineForInfo(database *sql.DB, job *db.Job) (*jobMachineView, error) {
	attempts, err := db.ListAttempts(database, job.ID)
	if err != nil {
		return nil, err
	}
	attempt := selectedJobInfoAttempt(attempts)
	if attempt == nil {
		return nil, nil
	}
	view := &jobMachineView{
		AttemptID: attempt.ID, AttemptNumber: attempt.AttemptNumber,
		Host: attempt.Host, TargetKind: string(job.TargetKind()),
	}
	if attempt.LaunchID == nil || *attempt.LaunchID <= 0 {
		if strings.TrimSpace(attempt.Host) != "" {
			view.TargetKind = "inventory_host"
			view.Reason = "attempt targets inventory host; no rental machine identity applies"
		} else {
			view.TargetKind = "unknown"
			view.Reason = "attempt has no recorded rental launch or host identity"
		}
		return view, nil
	}
	launch, err := db.GetLaunch(database, *attempt.LaunchID)
	if err != nil {
		return nil, err
	}
	if launch == nil {
		view.TargetKind = "rental_instance"
		view.Reason = "attempt references a rental launch that is unavailable"
		return view, nil
	}
	return machineViewForLaunch(launch, attempt), nil
}

func machineViewForLaunch(launch *db.Launch, attempt *db.JobAttempt) *jobMachineView {
	view := &jobMachineView{
		InstanceID: ids.FormatInstanceID(launch.ID),
		Provider:   launch.Provider, ProviderInstanceID: launch.EffectiveProviderID(),
		TargetKind: "rental_instance",
	}
	if attempt != nil {
		view.AttemptID = attempt.ID
		view.AttemptNumber = attempt.AttemptNumber
		view.Host = attempt.Host
	}
	if machineID := strings.TrimSpace(launch.MachineID); machineID != "" {
		view.MachineID = machineID
		view.Ref = db.FormatMachineRef(launch.Provider, machineID)
		view.Recorded = true
	} else {
		view.Reason = "rental launch has no recorded machine identity"
	}
	return view
}
func jobRAMRequirementsFor(job *db.Job) *jobRAMRequirements {
	if job == nil {
		return nil
	}
	requirements := &jobRAMRequirements{}
	hasRequirement := false
	if job.CLIResourceOverrides != nil && job.CLIResourceOverrides.CPUMemGB != nil && *job.CLIResourceOverrides.CPUMemGB > 0 {
		declared := *job.CLIResourceOverrides.CPUMemGB
		effective := job.RequestedCPUWorkloadMemGB()
		requirements.DeclaredCPUWorkloadGiB = &declared
		requirements.EffectiveCPUWorkloadGiB = &effective
		strict := job.CLIResourceOverrides.CPUMemStrict != nil && *job.CLIResourceOverrides.CPUMemStrict
		if strict {
			requirements.CPUWorkloadAdjustment = "strict_no_headroom"
		} else {
			requirements.CPUWorkloadAdjustment = "default_2_gib_headroom"
		}
		hasRequirement = true
	}
	if hostMem := job.RequestedHostMemGB(); hostMem > 0 {
		requirements.DeclaredHostCapacityGiB = &hostMem
		hasRequirement = true
	}
	if hasRequirement {
		floor := job.RequestedCPUMemGB()
		requirements.EffectivePlacementFloorGiB = &floor
		return requirements
	}
	return nil
}

func newJobPresentationView(job *db.Job, formattedID, text string) jobPresentationView {
	return jobPresentationView{
		Version:     jobPresentationVersion,
		JobID:       formattedID,
		Host:        job.TargetDisplay(),
		Status:      job.EffectiveStatus(),
		Description: job.Description,
		Directory:   job.DisplayWorkingDir(),
		Command:     job.Command,
		Text:        text,
	}
}

func produceJobDetailSection(ctx context.Context, deps edgeViewDeps, jobID int64) ([]byte, error) {
	view, err := buildJobDetailView(ctx, deps.DB, jobID, true)
	if err != nil {
		return nil, err
	}
	// One observation per publication, shared by every job section.
	view.Status.Issuer = deps.Issuer
	view.Info.Issuer = deps.Issuer
	return marshalViewJSON(view)
}

func renderJobPresentation(w, errW io.Writer, view jobPresentationView) error {
	if _, err := io.WriteString(w, view.Text); err != nil {
		return err
	}
	if view.Warnings != "" {
		if _, err := io.WriteString(errW, view.Warnings); err != nil {
			return err
		}
	}
	return nil
}

func runJobStatusEdge(cmd *cobra.Command, args []string, em *edgeMirrorRuntime) error {
	if len(args) == 0 {
		return fmt.Errorf("the hub view serves status for named jobs; use `weft list --active` for the mirrored active-job index")
	}
	if statusWait {
		return fmt.Errorf("--wait needs live ledger updates; run it on the hub")
	}
	if statusSync || statusFast || statusSSHTimeout > 0 {
		return fmt.Errorf("status sync flags need live host access; omit them to read the hub view")
	}
	jobIDs, err := parseJobIDsInOrder(args)
	if err != nil {
		return err
	}
	views := make([]jobPresentationView, 0, len(jobIDs))
	for _, jobID := range jobIDs {
		view, prov, err := fetchJobDetailView(cmd, em, jobID)
		if err != nil {
			return err
		}
		view.Status.Source = &prov
		views = append(views, view.Status)
	}
	if statusJSON {
		return writeJobPresentationJSON(cmd.OutOrStdout(), views)
	}
	for i, view := range views {
		if i > 0 {
			fmt.Fprintln(cmd.OutOrStdout(), "---")
		}
		if err := renderJobPresentation(cmd.OutOrStdout(), cmd.ErrOrStderr(), view); err != nil {
			return err
		}
		printEdgeProvenance(cmd.OutOrStdout(), *view.Source)
	}
	return nil
}

func runJobInfoEdge(cmd *cobra.Command, args []string, em *edgeMirrorRuntime) error {
	if jobInfoSync || jobInfoAllAttempts {
		return fmt.Errorf("info sync and expanded-attempt flags need the live ledger; omit them to read the hub view")
	}
	jobIDs, err := ParseJobIDs(args)
	if err != nil {
		return err
	}
	views := make([]jobPresentationView, 0, len(jobIDs))
	for _, jobID := range jobIDs {
		view, prov, err := fetchJobDetailView(cmd, em, jobID)
		if err != nil {
			return err
		}
		view.Info.Source = &prov
		views = append(views, view.Info)
	}
	if jobInfoJSON {
		return writeJobPresentationJSON(cmd.OutOrStdout(), views)
	}
	for i, view := range views {
		if i > 0 {
			fmt.Fprintln(cmd.OutOrStdout(), "---")
		}
		if err := renderJobPresentation(cmd.OutOrStdout(), cmd.ErrOrStderr(), view); err != nil {
			return err
		}
		printEdgeProvenance(cmd.OutOrStdout(), *view.Source)
	}
	return nil
}

func fetchJobDetailView(cmd *cobra.Command, em *edgeMirrorRuntime, jobID int64) (jobDetailView, edgeview.Provenance, error) {
	section := edgeview.JobDetailSection(ids.FormatJobID(jobID))
	body, prov, err := em.fetch(cmd, section)
	if err != nil {
		return jobDetailView{}, edgeview.Provenance{}, err
	}
	view, err := decodeMirroredJobDetailView(body, cmd.ErrOrStderr(), section)
	if err != nil {
		return jobDetailView{}, edgeview.Provenance{}, err
	}
	want := ids.FormatJobID(jobID)
	if view.JobID != want {
		return jobDetailView{}, edgeview.Provenance{}, fmt.Errorf("hub view section %s contains job %s", section, view.JobID)
	}
	return view, prov, nil
}

// decodeMirroredJobDetailView decodes a hub job section. Each presentation's
// issuer is decoded and validated on its own, so a malformed issuer (wrong
// JSON type or invalid fields) becomes unknown with a warning instead of
// failing the whole view.
func decodeMirroredJobDetailView(body []byte, warn io.Writer, section string) (jobDetailView, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return jobDetailView{}, fmt.Errorf("decode hub view section %s: %w", section, err)
	}
	issuers := map[string]json.RawMessage{}
	for _, name := range []string{"status", "info"} {
		presentation, ok := raw[name]
		if !ok {
			continue
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(presentation, &fields); err != nil {
			return jobDetailView{}, fmt.Errorf("decode hub view section %s: %s: %w", section, name, err)
		}
		if issuerRaw, ok := fields["issuer"]; ok {
			issuers[name] = issuerRaw
			delete(fields, "issuer")
			stripped, err := json.Marshal(fields)
			if err != nil {
				return jobDetailView{}, err
			}
			raw[name] = stripped
		}
	}
	stripped, err := json.Marshal(raw)
	if err != nil {
		return jobDetailView{}, err
	}
	var view jobDetailView
	if err := json.Unmarshal(stripped, &view); err != nil {
		return jobDetailView{}, fmt.Errorf("decode hub view section %s: %w", section, err)
	}
	view.Status.Issuer = decodeMirroredIssuer(issuers["status"], warn, section)
	view.Info.Issuer = decodeMirroredIssuer(issuers["info"], warn, section)
	return view, nil
}

func decodeMirroredIssuer(raw json.RawMessage, warn io.Writer, section string) *issuer.Envelope {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var env issuer.Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		if warn != nil {
			fmt.Fprintf(warn, "warning: hub view section %s carries a malformed issuer; treating issuer scope as unknown: %s\n", section, err)
		}
		return nil
	}
	return mirroredIssuer(&env, warn, section)
}

func writeJobPresentationJSON(w io.Writer, views []jobPresentationView) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	if len(views) == 1 {
		return enc.Encode(views[0])
	}
	return enc.Encode(views)
}
