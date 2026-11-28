package dashboard

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/logcache"
	"github.com/osteele/weft/internal/logfiles"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/predictor"
	"github.com/osteele/weft/internal/progress"
	"github.com/osteele/weft/internal/ssh"
)

func readCachedJobLog(database *sql.DB, job *db.Job) (string, error) {
	if job == nil {
		return "", fmt.Errorf("job unavailable")
	}
	if job.LatestRunID != nil && *job.LatestRunID > 0 {
		return logcache.ReadForRun(job.ID, *job.LatestRunID)
	}
	if database == nil {
		return "", fmt.Errorf("job log authority unavailable")
	}
	hedged, err := db.IsHedgedJob(database, job.ID)
	if err != nil {
		return "", err
	}
	if hedged {
		return "", fmt.Errorf("selected log authority unavailable")
	}
	return logcache.Read(job.ID)
}

func jobRunID(job *db.Job) int64 {
	if job != nil && job.LatestRunID != nil && *job.LatestRunID > 0 {
		return *job.LatestRunID
	}
	return 0
}

func (m Model) cachedJobLog(job *db.Job) (string, bool) {
	if job == nil {
		return "", false
	}
	runID := jobRunID(job)
	if runID == 0 {
		if m.database == nil {
			return "", false
		}
		hedged, err := db.IsHedgedJob(m.database, job.ID)
		if err != nil || hedged {
			return "", false
		}
	}
	content, ok := m.logCache[job.ID]
	if !ok || m.logCacheRun[job.ID] != runID {
		return "", false
	}
	return content, true
}

func (m *Model) rememberJobLog(jobID, runID int64, content string) {
	m.logCache[jobID] = content
	m.logCacheRun[jobID] = runID
}

func (m Model) createJob() tea.Cmd {
	database := m.database
	host := strings.TrimSpace(m.inputs[inputHost].Value())
	command := strings.TrimSpace(m.inputs[inputCommand].Value())
	description := strings.TrimSpace(m.inputs[inputDescription].Value())
	workingDir := strings.TrimSpace(m.inputs[inputWorkingDir].Value())
	envVarsStr := strings.TrimSpace(m.inputs[inputEnvVars].Value())
	gpuInput := strings.TrimSpace(m.inputs[inputGPU].Value())
	cpuInput := strings.TrimSpace(m.inputs[inputCPUAllotment].Value())
	cpuAllotment, cpuErr := parseCPUAllotmentInput(cpuInput)

	// Normalize command: extract cd/env prefixes into proper fields
	// This allows users to paste commands like "cd /foo && env CUDA=0 python train.py"
	normalizedDir, normalizedCmd, normalizedEnv := db.NormalizeCommand(command)
	if normalizedDir != "" && workingDir == "" {
		workingDir = normalizedDir
		command = normalizedCmd
	}

	if workingDir == "" {
		workingDir = "~"
	}

	// Parse env vars (comma-separated VAR=value pairs from form field)
	envVars := parseEnvInput(envVarsStr)

	// Append env vars extracted from command (if we didn't use them above)
	if normalizedDir != "" {
		// We extracted cd, so also use the normalized env vars
		envVars = append(envVars, normalizedEnv...)
	} else if len(normalizedEnv) > 0 {
		// No cd prefix, but we have env vars in the command - use them
		command = normalizedCmd
		envVars = append(envVars, normalizedEnv...)
	}

	// Merge GPU field with env vars
	existingGPU, envVars := splitGPUEnvVars(envVars)
	if gpuInput == "" {
		gpuInput = existingGPU
	}
	envVars = mergeGPUEnvVars(envVars, gpuInput)

	return func() tea.Msg {
		if cpuErr != nil {
			return jobCreatedMsg{err: cpuErr}
		}
		predCfg := placement.PredictorConfigFromApp(m.appConfig)
		projectName := db.DeriveProject(workingDir, command)
		gpuMemGB, gpuMemMaxGB, _ := predictor.ResolveGPUMem(predCfg, nil, gpuInput != "", host, projectName, "", command, opsqueue.DefaultGPUMemGB, 0, 0)
		params := ops.QueueJobParams{
			Host:         host,
			WorkingDir:   workingDir,
			Command:      command,
			Description:  description,
			EnvVars:      envVars,
			CPUAllotment: cpuAllotment,
			GPUMemGB:     gpuMemGB,
			GPUMemMaxGB:  gpuMemMaxGB,
		}
		// Queue job for sequential execution via queue runner
		result, err := ops.QueueJob(database, params, ops.DefaultOptions())

		if err != nil {
			return jobCreatedMsg{err: err}
		}

		return jobCreatedMsg{
			jobID:    result.JobID,
			deferred: result.Deferred,
		}
	}
}

func (m Model) editJob() tea.Cmd {
	database := m.database
	jobID := m.editingJobID
	newHost := strings.TrimSpace(m.inputs[inputHost].Value())
	newCommand := strings.TrimSpace(m.inputs[inputCommand].Value())
	newDescription := strings.TrimSpace(m.inputs[inputDescription].Value())
	newWorkingDir := strings.TrimSpace(m.inputs[inputWorkingDir].Value())
	envVarsStr := strings.TrimSpace(m.inputs[inputEnvVars].Value())
	gpuInput := strings.TrimSpace(m.inputs[inputGPU].Value())
	cpuInput := strings.TrimSpace(m.inputs[inputCPUAllotment].Value())

	return func() tea.Msg {
		newAllotment, err := parseCPUAllotmentInput(cpuInput)
		if err != nil {
			return jobEditedMsg{jobID: jobID, err: err}
		}
		// Get the current job to check status and get original host
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			return jobEditedMsg{jobID: jobID, err: fmt.Errorf("get job: %w", err)}
		}
		if job == nil {
			return jobEditedMsg{jobID: jobID, err: fmt.Errorf("job %s not found", ids.FormatJobID(jobID))}
		}
		if job.Backend == db.BackendSkyPilot {
			return jobEditedMsg{jobID: jobID, err: fmt.Errorf("SkyPilot execution fields cannot be edited by Weft")}
		}
		status := job.EffectiveStatus()
		if status != db.StatusQueued && status != db.StatusDraft {
			return jobEditedMsg{jobID: jobID, host: job.Host, err: fmt.Errorf("can only edit queued or draft jobs")}
		}
		editWasDraft := status == db.StatusDraft

		// Check if host is being changed - not allowed in edit, use job move instead
		if newHost != job.Host {
			return jobEditedMsg{jobID: jobID, host: job.Host, err: fmt.Errorf("cannot change host via edit; use 'job move' command")}
		}

		// Update fields in database
		if newDescription != job.Description {
			if err := db.UpdateJobDescription(database, jobID, newDescription); err != nil {
				return jobEditedMsg{jobID: jobID, host: job.Host, err: fmt.Errorf("update description: %w", err)}
			}
		}

		if newWorkingDir != job.WorkingDir {
			if err := db.UpdateJobWorkingDir(database, jobID, newWorkingDir); err != nil {
				return jobEditedMsg{jobID: jobID, host: job.Host, err: fmt.Errorf("update directory: %w", err)}
			}
		}

		if newCommand != job.Command {
			if err := db.UpdateJobCommand(database, jobID, newCommand); err != nil {
				return jobEditedMsg{jobID: jobID, host: job.Host, err: fmt.Errorf("update command: %w", err)}
			}
		}

		// Prepare env vars and GPU
		envVars := parseEnvInput(envVarsStr)
		existingGPU, envVars := splitGPUEnvVars(envVars)
		if gpuInput == "" {
			gpuInput = existingGPU
		}
		envVars = mergeGPUEnvVars(envVars, gpuInput)

		descriptionChanged := newDescription != job.Description
		workingDirChanged := newWorkingDir != job.WorkingDir
		commandChanged := newCommand != job.Command
		envChanged := !equalEnvVars(envVars, job.EnvVars)
		gpuChanged := gpuInput != job.GPU
		cpuChanged := !equalCPUAllotment(newAllotment, job.CPUAllotment)
		operationalChange := workingDirChanged || commandChanged || gpuChanged || envChanged || cpuChanged

		// Prepare dependency metadata for local update and, for queued jobs,
		// remote queue propagation below.
		depSpec := m.editingJobDepSpec
		if depSpec == "" {
			depSpec = job.DepSpec
		}
		depSpecChanged := depSpec != job.DepSpec
		var updates []string
		if descriptionChanged {
			updates = append(updates, "description")
		}
		if workingDirChanged {
			updates = append(updates, "directory")
		}
		if commandChanged {
			updates = append(updates, "command")
		}
		if envChanged {
			updates = append(updates, "env")
		}
		if gpuChanged {
			updates = append(updates, "gpu")
		}
		if cpuChanged {
			updates = append(updates, "cpu")
		}
		if depSpecChanged {
			updates = append(updates, "dependencies")
		}
		if envChanged {
			if err := db.SetJobEnvVars(database, jobID, envVars); err != nil {
				return jobEditedMsg{jobID: jobID, host: job.Host, err: fmt.Errorf("update env vars: %w", err)}
			}
		}
		if gpuChanged {
			if err := db.SetJobGPU(database, jobID, gpuInput); err != nil {
				return jobEditedMsg{jobID: jobID, host: job.Host, err: fmt.Errorf("update GPU: %w", err)}
			}
		}
		if cpuChanged {
			if err := db.SetJobCPUAllotment(database, jobID, newAllotment); err != nil {
				return jobEditedMsg{jobID: jobID, host: job.Host, err: fmt.Errorf("update CPU allotment: %w", err)}
			}
		}

		job.Command = newCommand
		job.WorkingDir = newWorkingDir
		job.Description = newDescription
		job.EnvVars = envVars
		job.GPU = gpuInput
		job.CPUAllotment = newAllotment
		job.DepSpec = depSpec

		if !editWasDraft && operationalChange {
			result, err := ops.RequestQueueUpdate(database, job, ops.OptionsForMode(ops.TimeoutFast))
			if err != nil {
				return jobEditedMsg{jobID: jobID, host: job.Host, err: err}
			}
			logTUIEditAudit(job, updates, result.Deferred)
			return jobEditedMsg{jobID: jobID, host: job.Host, deferred: result.Deferred}
		}

		logTUIEditAudit(job, updates, false)
		return jobEditedMsg{jobID: jobID, host: job.Host}
	}
}

func logTUIEditAudit(job *db.Job, updates []string, deferred bool) {
	if job == nil {
		return
	}
	detail := "action=edit"
	if deferred {
		detail += " deferred"
	}
	if len(updates) > 0 {
		detail += " fields=" + strings.Join(updates, ",")
	}
	oplog.LogJob(oplog.OpTUIAction, job.ID, job.Host, oplog.WithDetail(detail))
}

type queueEntryData struct {
	envVars []string
	depSpec string
}

func fetchQueueEntryData(database *sql.DB, jobID int64) (*queueEntryData, error) {
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return nil, err
	}
	if job == nil {
		return &queueEntryData{}, nil
	}
	return &queueEntryData{
		envVars: job.EnvVars,
		depSpec: job.DepSpec,
	}, nil
}

func (m Model) fetchQueuedJobEnv(job *db.Job) tea.Cmd {
	if job == nil {
		return nil
	}
	database := m.database
	jobID := job.ID
	return func() tea.Msg {
		data, err := fetchQueueEntryData(database, jobID)
		if err != nil {
			return jobEnvLoadedMsg{jobID: jobID, err: err}
		}
		if data == nil {
			data = &queueEntryData{}
		}
		envCopy := append([]string(nil), data.envVars...)
		return jobEnvLoadedMsg{
			jobID:   jobID,
			envVars: envCopy,
			depSpec: data.depSpec,
		}
	}
}

func (m Model) fetchJobLog(job *db.Job) tea.Cmd {
	if job == nil {
		return nil
	}

	jobCopy := *job
	ctx := m.ctx
	return func() tea.Msg {
		job := jobCopy
		if job.Backend == db.BackendSkyPilot {
			binding, err := db.GetExternalJobBindingByJobID(m.database, job.ID)
			if err != nil {
				return logFetchedMsg{jobID: job.ID, runID: jobRunID(&job), err: err}
			}
			if binding == nil {
				return logFetchedMsg{jobID: job.ID, runID: jobRunID(&job), err: fmt.Errorf("SkyPilot job has no external binding")}
			}
			if ctx == nil {
				ctx = context.Background()
			}
			logCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			var stdout, stderr bytes.Buffer
			err = skyClientForDashboard.StreamLogs(logCtx, binding.ExternalJobID, binding.ExternalTaskID, false, 500, &stdout, &stderr)
			if err != nil {
				if stderr.Len() > 0 {
					err = fmt.Errorf("%w: %s", err, strings.TrimSpace(stderr.String()))
				}
				return logFetchedMsg{jobID: job.ID, runID: jobRunID(&job), err: err}
			}
			content := stdout.String()
			return logFetchedMsg{jobID: job.ID, runID: jobRunID(&job), content: content, progress: progress.FindLastProgressPreferExplicit(content)}
		}
		// For terminal jobs, try local cache first
		if db.IsTerminalStatus(job.EffectiveStatus()) {
			if cached, err := readCachedJobLog(m.database, &job); err == nil {
				// Apply tail -500 equivalent
				lines := strings.Split(cached, "\n")
				if len(lines) > 500 {
					lines = lines[len(lines)-500:]
				}
				content := strings.Join(lines, "\n")
				prog := progress.FindLastProgressPreferExplicit(content)
				return logFetchedMsg{
					jobID:     job.ID,
					runID:     jobRunID(&job),
					content:   content,
					progress:  prog,
					fromCache: true,
				}
			}
			// Fall through to remote fetch if not cached
		}

		logFile, _ := logfiles.Resolve(&job)

		// Fetch the log content
		// Don't quote path - it contains ~ which needs shell expansion
		stdout, stderr, err := ssh.TryRunWithContext(ctx, job.Host, fmt.Sprintf("tail -500 %s 2>&1", logFile))
		if err != nil {
			// Pool busy or context cancelled - exit silently
			if errors.Is(err, ssh.ErrPoolBusy) || err == context.Canceled {
				return nil
			}
			// Check if it's a connection error
			combined := stdout + stderr
			if ssh.IsConnectionError(combined) {
				if cached, err := readCachedJobLog(m.database, &job); err == nil {
					return logFetchedMsg{
						jobID:     job.ID,
						runID:     jobRunID(&job),
						content:   cached,
						connError: true,
						fromCache: true,
					}
				}
				return logFetchedMsg{
					jobID:     job.ID,
					runID:     jobRunID(&job),
					content:   fmt.Sprintf("Host %s unreachable", job.Host),
					connError: true,
				}
			}
			// Check if log file doesn't exist
			if strings.Contains(combined, "No such file") || strings.Contains(combined, "cannot open") {
				msg := "No log file yet"
				if db.IsTerminalStatus(job.EffectiveStatus()) {
					msg = "Log file not found (may have been cleaned up)"
				}
				return logFetchedMsg{
					jobID:   job.ID,
					runID:   jobRunID(&job),
					content: msg,
				}
			}
			// Other SSH error
			return logFetchedMsg{
				jobID:   job.ID,
				runID:   jobRunID(&job),
				content: fmt.Sprintf("Error: %s", strings.TrimSpace(combined)),
			}
		}
		// Check if output indicates file not found (for cases where tail doesn't error)
		if strings.Contains(stdout, "No such file") || strings.Contains(stdout, "cannot open") {
			msg := "No log file yet"
			if db.IsTerminalStatus(job.EffectiveStatus()) {
				msg = "Log file not found (may have been cleaned up)"
			}
			return logFetchedMsg{
				jobID:   job.ID,
				runID:   jobRunID(&job),
				content: msg,
			}
		}

		// Extract progress information from log content
		prog := progress.FindLastProgressPreferExplicit(stdout)

		return logFetchedMsg{
			jobID:    job.ID,
			runID:    jobRunID(&job),
			content:  stdout,
			progress: prog,
		}
	}
}

func (m Model) fetchSelectedJobLog() tea.Cmd {
	if m.selectedJob == nil {
		return nil
	}
	return m.fetchJobLog(m.selectedJob)
}

// startSelectedJobLog routes external jobs around the inventory-host monitor.
// Production dashboard mode always installs a monitor, but SkyPilot logs are
// owned by the executor adapter rather than an SSH host.
func (m *Model) startSelectedJobLog() tea.Cmd {
	if m.selectedJob == nil {
		return nil
	}
	if m.selectedJob.Backend == db.BackendSkyPilot {
		if m.monitor != nil {
			m.monitor.WatchJobLog(nil)
			m.monitor.WatchJobStats(nil)
		}
		return m.fetchSelectedJobLog()
	}
	if m.monitor != nil {
		m.monitor.WatchJobLog(m.selectedJob)
		if m.selectedJob.Status == db.StatusRunning {
			m.monitor.WatchJobStats(m.selectedJob)
		}
		return nil
	}
	return m.fetchSelectedJobLog()
}

// fetchQuickProgress quickly greps the log file for the last progress line
// This is faster than fetching the full log and is used for periodic refresh
func (m Model) fetchQuickProgress(job *db.Job) tea.Cmd {
	if job == nil || job.Backend == db.BackendSkyPilot || job.EffectiveStatus() != db.StatusRunning {
		return nil
	}

	ctx := m.ctx
	return func() tea.Msg {
		// Find the log file via shared resolver
		logFile, _ := logfiles.Resolve(job)

		grepCmd := progress.GrepCommand(logFile)
		stdout, _, err := ssh.RunWithContext(ctx, job.Host, grepCmd)
		if err != nil || strings.TrimSpace(stdout) == "" {
			return quickProgressMsg{jobID: job.ID, progress: nil}
		}

		prog := progress.FindLastProgressPreferExplicit(strings.TrimSpace(stdout))
		return quickProgressMsg{jobID: job.ID, progress: prog}
	}
}

// fetchAllRunningJobsProgress fetches progress for all running jobs quickly
func (m Model) fetchAllRunningJobsProgress() tea.Cmd {
	var cmds []tea.Cmd
	for _, job := range m.allJobs {
		if job.EffectiveStatus() == db.StatusRunning && !job.Tombstoned {
			if cmd := m.fetchQuickProgress(job); cmd != nil {
				cmds = append(cmds, cmd)
			}
		}
	}
	if len(cmds) == 0 {
		return nil
	}
	return tea.Batch(cmds...)
}
