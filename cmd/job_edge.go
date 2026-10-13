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
	// Machine is the physical machine recorded for the job's rental at
	// launch. Omitted for a job with no rental instance; Recorded is false
	// when the instance exists but no machine identity was recorded.
	Machine    *jobMachineView  `json:"machine,omitempty"`
	TargetKind db.JobTargetKind `json:"target_kind,omitempty"`
	Timing     *jobTimingView   `json:"timing,omitempty"`
	Cost       *jobCostView     `json:"cost,omitempty"`
}

// jobMachineView is recorded rental identity, read from the launch row
// rather than the provider, so it survives the rental's destruction.
type jobMachineView struct {
	InstanceID         string `json:"instance_id"`
	Provider           string `json:"provider,omitempty"`
	ProviderInstanceID string `json:"provider_instance_id,omitempty"`
	MachineID          string `json:"machine_id,omitempty"`
	// Ref is provider/machine_id, the form --avoid and --affinity accept.
	Ref      string `json:"ref,omitempty"`
	Recorded bool   `json:"recorded"`
}

const jobPresentationVersion = 1

func buildJobDetailView(database *sql.DB, jobID int64, statusHints bool) (jobDetailView, error) {
	statusView, err := buildJobStatusPresentation(database, jobID, statusHints)
	if err != nil {
		return jobDetailView{}, err
	}
	infoView, err := buildJobInfoPresentation(database, jobID)
	if err != nil {
		return jobDetailView{}, err
	}
	return jobDetailView{JobID: statusView.JobID, Status: statusView, Info: infoView}, nil
}

func hydrateJobsForStatusPresentation(database *sql.DB, jobs []*db.Job, opts ...QueueBlockedReasonOptions) error {
	if len(jobs) == 0 {
		return nil
	}
	if err := db.PopulateEdgeSubmissionProvenance(database, jobs); err != nil {
		return err
	}
	if len(opts) > 0 {
		hydrateQueueBlockedReasonsWithOptions(jobs, opts[0])
	} else {
		hydrateQueueBlockedReasons(jobs)
	}
	applyAttemptOutcomeOverrides(database, jobs)
	return nil
}

func buildJobStatusPresentationFromHydratedJob(database *sql.DB, job *db.Job, statusHints bool) (jobPresentationView, error) {
	formattedID := ids.FormatJobID(job.ID)
	var statusBuf bytes.Buffer
	provenance, err := loadAttemptDisplayProvenance(database, job)
	if err != nil {
		return jobPresentationView{}, fmt.Errorf("load attempt provenance for %s: %w", formattedID, err)
	}
	printJobStatusWithProvenance(&statusBuf, database, job, statusHints, provenance)
	return newJobPresentationView(job, formattedID, statusBuf.String()), nil
}

func buildJobStatusPresentation(database *sql.DB, jobID int64, statusHints bool) (jobPresentationView, error) {
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return jobPresentationView{}, fmt.Errorf("get job %s: %w", ids.FormatJobID(jobID), err)
	}
	if job == nil {
		return jobPresentationView{}, fmt.Errorf("job %s not found", ids.FormatJobID(jobID))
	}
	if err := hydrateJobsForStatusPresentation(database, []*db.Job{job}); err != nil {
		return jobPresentationView{}, err
	}
	return buildJobStatusPresentationFromHydratedJob(database, job, statusHints)
}

func buildJobInfoPresentation(database *sql.DB, jobID int64) (jobPresentationView, error) {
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
	if err := renderJobInfoFromLedger(&infoBuf, &infoErr, database, job); err != nil {
		return jobPresentationView{}, fmt.Errorf("build info for %s: %w", formattedID, err)
	}
	view := newJobPresentationView(job, formattedID, infoBuf.String())
	view.Warnings = infoErr.String()
	machine, err := jobMachineForInfo(database, job)
	if err != nil {
		return jobPresentationView{}, fmt.Errorf("load machine for %s: %w", formattedID, err)
	}
	view.Machine = machine
	if err := populateJobInfoMetrics(database, job, &view); err != nil {
		return jobPresentationView{}, fmt.Errorf("load metrics for %s: %w", formattedID, err)
	}
	return view, nil
}

func jobMachineForInfo(database *sql.DB, job *db.Job) (*jobMachineView, error) {
	launchID := jobLifecycleLaunchID(database, job)
	if launchID == nil {
		return nil, nil
	}
	launch, err := db.GetLaunch(database, *launchID)
	if err != nil {
		return nil, err
	}
	if launch == nil {
		return nil, nil
	}
	view := &jobMachineView{
		InstanceID:         ids.FormatInstanceID(launch.ID),
		Provider:           launch.Provider,
		ProviderInstanceID: launch.EffectiveProviderID(),
	}
	if machineID := strings.TrimSpace(launch.MachineID); machineID != "" {
		view.MachineID = machineID
		view.Ref = db.FormatMachineRef(launch.Provider, machineID)
		view.Recorded = true
	}
	return view, nil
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
	view, err := buildJobDetailView(deps.DB, jobID, true)
	if err != nil {
		return nil, err
	}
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
	var view jobDetailView
	if err := json.Unmarshal(body, &view); err != nil {
		return jobDetailView{}, edgeview.Provenance{}, fmt.Errorf("decode hub view section %s: %w", section, err)
	}
	want := ids.FormatJobID(jobID)
	if view.JobID != want {
		return jobDetailView{}, edgeview.Provenance{}, fmt.Errorf("hub view section %s contains job %s", section, view.JobID)
	}
	return view, prov, nil
}

func writeJobPresentationJSON(w io.Writer, views []jobPresentationView) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	if len(views) == 1 {
		return enc.Encode(views[0])
	}
	return enc.Encode(views)
}
