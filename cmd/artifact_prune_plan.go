package cmd

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/workdir"
)

const (
	pruneR2Concurrency    = 4
	pruneProjectLookahead = 2
)

type pruneObjectStore interface {
	ListObjects(context.Context, string) ([]r2.ObjectInfo, error)
	HeadObject(context.Context, string) (*r2.ObjectInfo, error)
	DownloadObjectToWriterWithIdleTimeout(context.Context, string, io.Writer, time.Duration) (int64, error)
}

type pruneRecoverySource struct {
	LocalPath string
	Object    r2.ObjectInfo
}

type pruneCatalog struct {
	Sources  map[string][]pruneRecoverySource
	Complete bool
	Warnings []string
}

type localPrunePlanner struct {
	database         *sql.DB
	jobs             []*db.Job
	store            pruneObjectStore
	scopes           []string
	includeOutputs   bool
	includeArtifacts bool
	filter           pruneTimeFilter
	now              time.Time
}

// pruneStoreFactory builds the published-object store prune-local verifies
// against. Published R2 objects are its only recovery sources; the disposable
// central output cache is never one.
var pruneStoreFactory = configuredPruneStore

func configuredPruneStore() (pruneObjectStore, error) {
	cfg, err := config.Load()
	if err != nil {
		return nil, err
	}
	client, err := buildR2Client(cfg)
	if err != nil {
		return nil, err
	}
	if client == nil {
		return nil, nil
	}
	return newPruneRemoteStore(client, pruneR2Concurrency), nil
}

func (p *localPrunePlanner) plan(ctx context.Context, scopeRoot string) (localPrunePlan, error) {
	plan := localPrunePlan{ScopeRoot: scopeRoot}
	if _, err := os.Stat(scopeRoot); errors.Is(err, os.ErrNotExist) {
		plan.Warnings = append(plan.Warnings, fmt.Sprintf("scope %s is absent; no local files scanned", scopeRoot))
		return plan, nil
	} else if err != nil {
		return plan, fmt.Errorf("inspect scope %s: %w", scopeRoot, err)
	}
	projectConfig, err := config.LoadProjectConfig(scopeRoot)
	if err != nil {
		return plan, fmt.Errorf("read output directories for %s: %w", scopeRoot, err)
	}
	outputDirs := config.DefaultOutputDirs
	if projectConfig != nil {
		outputDirs = projectConfig.Outputs.EffectiveDirs()
	}
	project, err := workdir.ResolveProjectName("", scopeRoot)
	if err != nil {
		return plan, fmt.Errorf("resolve project %s: %w", scopeRoot, err)
	}
	jobs := filterJobsForScope(p.jobs, scopeRoot, project)
	catalogCtx, cancelCatalog := context.WithCancel(ctx)
	defer cancelCatalog()
	catalogReady := make(chan struct{})
	var catalog pruneCatalog
	var catalogErr error
	diskReady := make(chan struct{})
	var scan pruneDiskScan
	var scanErr error
	keepRecoveryPath := func(rel string) bool {
		select {
		case <-diskReady:
			if scanErr == nil && scan.complete && !scan.narrowed && p.includeOutputs {
				if isPruneOutputPath(rel, outputDirs) {
					_, exists := scan.files[rel]
					return exists
				}
				return p.includeArtifacts
			}
		default:
		}
		return true
	}
	go func() {
		catalog, catalogErr = discoverPruneSources(catalogCtx, p.database, jobs, p.store, p.includeOutputs, keepRecoveryPath)
		close(catalogReady)
	}()
	// Every exit joins discovery before the caller can close the database.
	defer func() {
		cancelCatalog()
		<-catalogReady
	}()
	completedCatalog := func() bool {
		select {
		case <-catalogReady:
			return catalogErr == nil && catalog.Complete
		default:
			return false
		}
	}

	scan, scanErr = collectLocalPruneCandidates(ctx, scopeRoot, outputDirs, p.includeOutputs, p.filter, p.now, completedCatalog)
	close(diskReady)
	if scanErr != nil {
		return plan, scanErr
	}
	// An output-only scan can prove there is nothing to prune. With explicit
	// artifacts enabled, paths outside the output directories are still unknown.
	emptyOutputs := !p.includeArtifacts && scan.complete && !scan.narrowed && len(scan.files) == 0
	if emptyOutputs {
		cancelCatalog()
	}
	<-catalogReady
	if err := ctx.Err(); err != nil {
		return plan, err
	}
	if catalogErr != nil && !(emptyOutputs && errors.Is(catalogErr, context.Canceled)) {
		return plan, catalogErr
	}
	plan.Warnings = append(plan.Warnings, scan.warnings...)
	if !emptyOutputs {
		plan.Warnings = append(plan.Warnings, catalog.Warnings...)
	}
	if p.includeArtifacts || scan.narrowed {
		root, err := os.OpenRoot(scopeRoot)
		if err != nil {
			return plan, err
		}
		defer root.Close()
		// The catalog is immutable after catalogReady closes. Only positively
		// discovered paths may extend or narrow the local candidate set.
		paths := make([]string, 0, len(catalog.Sources))
		for rel := range catalog.Sources {
			if p.includeArtifacts || isPruneOutputPath(rel, outputDirs) {
				paths = append(paths, rel)
			}
		}
		sort.Strings(paths)
		for _, rel := range paths {
			if err := ctx.Err(); err != nil {
				return plan, err
			}
			if _, seen := scan.seen[rel]; seen {
				continue
			}
			info, err := root.Lstat(filepath.FromSlash(rel))
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				plan.Warnings = append(plan.Warnings, fmt.Sprintf("inspect %s: %v", filepath.Join(scopeRoot, rel), err))
				continue
			}
			scan.add(scopeRoot, rel, info, p.filter, p.now)
		}
	}
	plan.ScannedCandidateFiles = scan.scanned
	plan.TimeFilteredFiles = scan.timeFiltered
	paths := make([]string, 0, min(len(scan.files), len(catalog.Sources)))
	for rel := range scan.files {
		if len(catalog.Sources[rel]) > 0 {
			paths = append(paths, rel)
		}
	}
	if len(paths) == 0 {
		return plan, nil
	}
	sort.Strings(paths)
	verifier, err := newPruneVerifier(p.store, scopeRoot, p.scopes)
	if err != nil {
		return plan, err
	}
	defer verifier.Close()
	for _, rel := range paths {
		if err := ctx.Err(); err != nil {
			return plan, err
		}
		sources := catalog.Sources[rel]
		candidate, matched, err := verifier.verify(ctx, scan.files[rel], sources)
		if err != nil {
			plan.Warnings = append(plan.Warnings, fmt.Sprintf("retain %s: %v", rel, err))
		}
		if !matched {
			continue
		}
		plan.RestorableMatchedFiles++
		plan.Files = append(plan.Files, candidate)
		plan.Bytes += candidate.Size
	}
	return plan, nil
}

type pruneDiskScan struct {
	files        map[string]localPruneCandidate
	seen         map[string]struct{}
	scanned      int
	timeFiltered int
	complete     bool
	narrowed     bool
	warnings     []string
}

func (s *pruneDiskScan) add(scopeRoot, rel string, info fs.FileInfo, filter pruneTimeFilter, now time.Time) {
	if !info.Mode().IsRegular() {
		return
	}
	if _, seen := s.seen[rel]; seen {
		return
	}
	s.seen[rel] = struct{}{}
	s.scanned++
	if !passesPruneTimeFilter(info.ModTime(), filter, now) {
		s.timeFiltered++
		return
	}
	s.files[rel] = localPruneCandidate{
		AbsPath: filepath.Join(scopeRoot, filepath.FromSlash(rel)), RelPath: rel,
		Size: info.Size(), ModTime: info.ModTime(), Info: info,
	}
}

var errPruneCatalogReady = errors.New("complete recovery catalog available")

func collectLocalPruneCandidates(ctx context.Context, scopeRoot string, outputDirs []string, includeOutputs bool, filter pruneTimeFilter, now time.Time, catalogComplete func() bool) (pruneDiskScan, error) {
	scan := pruneDiskScan{files: make(map[string]localPruneCandidate), seen: make(map[string]struct{}), complete: true}
	if !includeOutputs {
		return scan, nil
	}
	root, err := os.OpenRoot(scopeRoot)
	if err != nil {
		return scan, err
	}
	defer root.Close()
	for _, dir := range outputDirs {
		dir = strings.TrimSuffix(strings.TrimSpace(dir), "/")
		if dir == "" {
			continue
		}
		if dir != "." {
			normalized, valid := normalizeLocalRelPath(dir)
			if !valid {
				return scan, fmt.Errorf("invalid output directory %q in %s", dir, scopeRoot)
			}
			dir = normalized
		}
		err := fs.WalkDir(root.FS(), dir, func(rel string, entry fs.DirEntry, walkErr error) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if catalogComplete() {
				return errPruneCatalogReady
			}
			if walkErr != nil {
				if !errors.Is(walkErr, os.ErrNotExist) {
					scan.complete = false
					scan.warnings = append(scan.warnings, fmt.Sprintf("scan %s: %v", filepath.Join(scopeRoot, rel), walkErr))
				}
				return nil
			}
			if entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
				return nil
			}
			info, err := entry.Info()
			if err != nil {
				scan.complete = false
				scan.warnings = append(scan.warnings, fmt.Sprintf("inspect %s: %v", filepath.Join(scopeRoot, rel), err))
				return nil
			}
			scan.add(scopeRoot, rel, info, filter, now)
			return nil
		})
		if errors.Is(err, errPruneCatalogReady) {
			scan.narrowed = true
			break
		}
		if err != nil {
			return scan, err
		}
	}
	return scan, nil
}

func isPruneOutputPath(rel string, outputDirs []string) bool {
	for _, dir := range outputDirs {
		dir = filepath.ToSlash(filepath.Clean(strings.TrimSpace(dir)))
		if dir == "." || strings.HasPrefix(rel, dir+"/") {
			return true
		}
	}
	return false
}

// preparePrunePlans keeps at most two future plans in flight. Consumption is
// ordered and owns all rendering and deletion; a slow future project cannot
// delay the first project's result. Cancellation joins every started worker.
func preparePrunePlans(ctx context.Context, scopes []string, prepare func(context.Context, string) (localPrunePlan, error), consume func(localPrunePlan) error) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	type result struct {
		plan localPrunePlan
		err  error
	}
	width := min(pruneProjectLookahead, len(scopes))
	slots := make([]chan result, width)
	start := func(index int) {
		ch := make(chan result, 1)
		slots[index%width] = ch
		workers.Add(1)
		go func() {
			defer workers.Done()
			plan, err := prepare(ctx, scopes[index])
			ch <- result{plan, err}
		}()
	}
	for i := range width {
		start(i)
	}
	for i := range scopes {
		var next result
		select {
		case <-ctx.Done():
			return ctx.Err()
		case next = <-slots[i%width]:
		}
		if next.err != nil {
			return next.err
		}
		if i+width < len(scopes) {
			start(i + width)
		}
		if err := consume(next.plan); err != nil {
			return err
		}
	}
	return nil
}
