package terminal

import (
	"sync/atomic"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/projectname"
)

// ProjectShortNamer is the display-name resolver; its core lives in
// internal/projectname so the daemon's activity snapshot can share it.
type ProjectShortNamer = projectname.Namer

// NewProjectShortNamer returns a namer that resolves project-config short
// names via config.ProjectShortName.
func NewProjectShortNamer(userNames map[string]string) *ProjectShortNamer {
	return projectname.NewNamer(userNames, config.ProjectShortName)
}

func newProjectShortNamer(userNames map[string]string, load func(string) string) *ProjectShortNamer {
	return projectname.NewNamer(userNames, load)
}

func realProjectLabel(job *db.Job) string { return projectname.RealLabel(job) }

// currentProjectShortNamer is the process-wide resolver used by display
// rendering. Installed with SetProjectShortNamer when a job set is loaded;
// swapped atomically because TUI load commands run on a different goroutine
// than rendering.
var currentProjectShortNamer atomic.Pointer[ProjectShortNamer]

func init() {
	currentProjectShortNamer.Store(NewProjectShortNamer(nil))
}

// SetProjectShortNamer installs the resolver used for display project names.
// A nil namer restores the no-short-names default.
func SetProjectShortNamer(n *ProjectShortNamer) {
	if n == nil {
		n = NewProjectShortNamer(nil)
	}
	currentProjectShortNamer.Store(n)
}

// InstallProjectShortNames builds a resolver from the user config and
// prewarms it against jobs, then installs it for display rendering. Call
// when a job set is loaded or reloaded.
func InstallProjectShortNames(cfg *config.Config, jobs []*db.Job) {
	n := NewProjectShortNamer(nil)
	if cfg != nil {
		n = NewProjectShortNamer(cfg.ProjectShortNames)
	}
	n.Prewarm(jobs)
	SetProjectShortNamer(n)
}

// DisplayProjectName returns the display name for job's project under the
// currently installed resolver. Exported for display surfaces outside this
// package (e.g. the watch exit report).
func DisplayProjectName(job *db.Job) string {
	return currentProjectShortNamer.Load().Name(job)
}

// displayProjectName is the package-local form used by render paths.
func displayProjectName(job *db.Job) string {
	return DisplayProjectName(job)
}

// FilterJobsByProjectDisplay filters jobs by project name, matching a job
// when the filter equals either its real project name or its short display
// name. Empty project returns all jobs.
func FilterJobsByProjectDisplay(jobs []*db.Job, project string) []*db.Job {
	if project == "" {
		return jobs
	}
	namer := currentProjectShortNamer.Load()
	filtered := make([]*db.Job, 0, len(jobs))
	for _, job := range jobs {
		if namer.Matches(job, project) {
			filtered = append(filtered, job)
		}
	}
	return filtered
}
