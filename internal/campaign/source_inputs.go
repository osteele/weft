package campaign

import (
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/workdir"
)

// Pinned commands apply deliberate directory changes during execution, so
// source and mount keys begin at their recorded working directory. Legacy
// dispatch removes that prefix from the command and uses its effective root.
func sourceWorkingDirForJob(job *db.Job) string {
	if job.Metadata != nil && job.Metadata.Source != nil && job.Metadata.Source.Pin != nil {
		return job.WorkingDir
	}
	return job.EffectiveWorkingDir()
}

// SourceInputsByDir groups declared inputs by resolved local working directory.
// Container paths and empty working directories are skipped.
func SourceInputsByDir(jobs []*db.Job) map[string][]string {
	inputsByDir := make(map[string][]string)
	for _, job := range jobs {
		if job == nil {
			continue
		}
		d := workdir.ResolveLocal(sourceWorkingDirForJob(job))
		if d == "" || workdir.IsContainerPath(d) {
			continue
		}
		inputsByDir[d] = mergeStringSlices(inputsByDir[d], job.Inputs)
	}
	return inputsByDir
}

// SourceCommandsByDir groups commands by resolved local working directory.
func SourceCommandsByDir(jobs []*db.Job) map[string][]string {
	commandsByDir := make(map[string][]string)
	for _, job := range jobs {
		if job == nil {
			continue
		}
		d := workdir.ResolveLocal(sourceWorkingDirForJob(job))
		if d == "" || workdir.IsContainerPath(d) {
			continue
		}
		commandsByDir[d] = mergeStringSlices(commandsByDir[d], []string{job.Command})
	}
	return commandsByDir
}
