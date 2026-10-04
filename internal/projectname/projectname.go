// Package projectname resolves the display name for a job's project: a short
// name from the viewer's user config or the project's own .weft.toml, else
// the real project name. Display only: filters match either name, and
// machine output, the database, and actions keep the real name.
package projectname

import (
	"sync"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/db"
)

// Namer resolves the display name for a job's project. The
// viewer's user config ([project_short_names]) wins over the project's own
// [project] short_name in .weft.toml, and either beats the real project
// name. Resolution is cached per ProjectRoot for the namer's lifetime so
// rendering never re-reads project config files; Prewarm populates the
// cache when a job set is loaded or reloaded, not per frame.
type Namer struct {
	userNames map[string]string
	load      func(projectRoot string) string

	mu     sync.Mutex
	byRoot map[string]string // ProjectRoot -> short name ("" = none)
}

// NewNamer returns a namer over the user-config short names, resolving
// project-config short names with load. config.ProjectShortName is the
// production loader; a nil load resolves none.
func NewNamer(userNames map[string]string, load func(string) string) *Namer {
	if load == nil {
		load = func(string) string { return "" }
	}
	return &Namer{
		userNames: userNames,
		load:      load,
		byRoot:    make(map[string]string),
	}
}

// Name returns the display name for job's project: the user-config short
// name keyed by the job's project label, else the project-config
// short_name from the job's ProjectRoot, else the real project label.
func (n *Namer) Name(job *db.Job) string {
	if n == nil || job == nil {
		return RealLabel(job)
	}
	label := campaign.JobProjectLabel(job)
	if short := n.userNames[label]; short != "" {
		return short
	}
	root := job.ProjectRoot
	if root == "" {
		return label
	}
	n.mu.Lock()
	short, ok := n.byRoot[root]
	if !ok {
		short = n.load(root)
		n.byRoot[root] = short
	}
	n.mu.Unlock()
	if short != "" {
		return short
	}
	return label
}

// Prewarm resolves and caches the display name for every job's project root,
// so a later render never touches the filesystem.
func (n *Namer) Prewarm(jobs []*db.Job) {
	if n == nil {
		return
	}
	for _, job := range jobs {
		if job == nil {
			continue
		}
		n.Name(job)
	}
}

// Matches reports whether filter equals the job's real project name or its
// short display name.
func (n *Namer) Matches(job *db.Job, filter string) bool {
	if job == nil {
		return false
	}
	if RealLabel(job) == filter {
		return true
	}
	return n.Name(job) == filter
}

// RealLabel matches db.FilterJobsByProject's real-name computation:
// the stored project, falling back to the derived project.
func RealLabel(job *db.Job) string {
	if job == nil {
		return ""
	}
	project := job.Project
	if project == "" {
		project = db.DeriveProject(job.WorkingDir, job.Command)
	}
	return project
}
