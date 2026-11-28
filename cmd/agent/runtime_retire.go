package main

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/runner"
)

// runtime-retire retires one legacy per-job runtime root
// (~/.cache/weft/jobs/<jobID>) that no runtime generation owns because it was
// prepared before generation fencing existed. It is an explicit operator
// action with positive evidence only:
//
//   - the job has no generation record (an owned generation is released by
//     its own attempt's publication cleanup instead);
//   - the root is exactly the audited directory (--root-identity DEV:INO);
//   - no execution, queue, dependency, hedge, or publication hold names the
//     job or its tree (a cleanup-only debt whose publication already
//     committed is not a hold);
//   - an archive whose SHA-256 matches --archive-sha256 holds every regular
//     file of the tree byte-for-byte (by SHA-256) and every symlink with the
//     same target; --exclude names directories the operator declares
//     regenerable and deliberately not archived, and each is reported.
//
// All checks and the removal run while holding the job's generation fence, so
// no source preparation can interleave. Without --apply nothing changes. The
// command never writes a generation record, publication state, or readiness.
const runtimeRetireUsage = "usage: weft-agent runtime-retire --job JOB_ID --root-identity DEV:INO --archive PATH --archive-sha256 HEX [--archive-base REL] [--exclude REL]... [--apply]"

type runtimeRetireOptions struct {
	jobID         int64
	root          runner.RootIdentity
	archive       string
	archiveSHA256 string
	archiveBase   string
	excludes      []string
	apply         bool
}

type runtimeRetireReport struct {
	Version          int      `json:"version"`
	JobID            int64    `json:"job_id"`
	Root             string   `json:"root"`
	RootIdentity     string   `json:"root_identity"`
	Archive          string   `json:"archive"`
	ArchiveSHA256    string   `json:"archive_sha256"`
	ArchiveBase      string   `json:"archive_base,omitempty"`
	Excluded         []string `json:"excluded,omitempty"`
	CleanupDebts     []string `json:"cleanup_debts,omitempty"`
	VerifiedFiles    int      `json:"verified_files"`
	VerifiedBytes    int64    `json:"verified_bytes"`
	VerifiedSymlinks int      `json:"verified_symlinks"`
	Applied          bool     `json:"applied"`
	State            string   `json:"state"`
}

type excludeFlag []string

func (e *excludeFlag) String() string     { return strings.Join(*e, ",") }
func (e *excludeFlag) Set(v string) error { *e = append(*e, v); return nil }

func parseRuntimeRetireArgs(args []string) (runtimeRetireOptions, error) {
	var opts runtimeRetireOptions
	fset := flag.NewFlagSet("runtime-retire", flag.ContinueOnError)
	fset.SetOutput(io.Discard)
	jobText := fset.String("job", "", "")
	rootText := fset.String("root-identity", "", "")
	fset.StringVar(&opts.archive, "archive", "", "")
	fset.StringVar(&opts.archiveSHA256, "archive-sha256", "", "")
	fset.StringVar(&opts.archiveBase, "archive-base", "", "")
	var excludes excludeFlag
	fset.Var(&excludes, "exclude", "")
	fset.BoolVar(&opts.apply, "apply", false, "")
	if err := fset.Parse(args); err != nil {
		return opts, err
	}
	if fset.NArg() != 0 {
		return opts, fmt.Errorf("unexpected arguments %q", fset.Args())
	}
	jobID, err := strconv.ParseInt(*jobText, 10, 64)
	if err != nil || jobID <= 0 {
		return opts, fmt.Errorf("invalid --job %q", *jobText)
	}
	opts.jobID = jobID
	if opts.root, err = runner.ParseRootIdentity(*rootText); err != nil {
		return opts, err
	}
	if opts.archive == "" || !filepath.IsAbs(opts.archive) {
		return opts, fmt.Errorf("--archive must be an absolute path")
	}
	sum := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(opts.archiveSHA256), "sha256:"))
	if decoded, err := hex.DecodeString(sum); err != nil || len(decoded) != sha256.Size {
		return opts, fmt.Errorf("invalid --archive-sha256 %q", opts.archiveSHA256)
	}
	opts.archiveSHA256 = sum
	if opts.archiveBase, err = cleanRuntimeRel(opts.archiveBase, true); err != nil {
		return opts, fmt.Errorf("--archive-base: %w", err)
	}
	for _, raw := range excludes {
		rel, err := cleanRuntimeRel(raw, false)
		if err != nil {
			return opts, fmt.Errorf("--exclude: %w", err)
		}
		if opts.archiveBase != "" && (rel == opts.archiveBase || strings.HasPrefix(opts.archiveBase, rel+"/")) {
			return opts, fmt.Errorf("--exclude %q would exclude the whole archived base %q", rel, opts.archiveBase)
		}
		opts.excludes = append(opts.excludes, rel)
	}
	return opts, nil
}

// cleanRuntimeRel normalizes a slash-separated path relative to the runtime
// root, refusing absolute paths and parent traversal.
func cleanRuntimeRel(raw string, allowRoot bool) (string, error) {
	raw = strings.TrimSpace(raw)
	if strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("%q must be relative to the runtime root", raw)
	}
	rel := path.Clean("/" + raw)[1:]
	if raw != "" && strings.Contains("/"+raw+"/", "/../") {
		return "", fmt.Errorf("%q must not traverse a parent directory", raw)
	}
	if rel == "" && !allowRoot {
		return "", fmt.Errorf("%q names the whole runtime root", raw)
	}
	return rel, nil
}

func runRuntimeRetire(args []string, out io.Writer) error {
	opts, err := parseRuntimeRetireArgs(args)
	if err != nil {
		return fmt.Errorf("%w\n%s", err, runtimeRetireUsage)
	}
	report, err := retireLegacyRuntime(opts, runner.DefaultConfig().QueueDir)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(report)
}

type archivedRuntimeEntry struct {
	typeflag byte
	size     int64
	sha256   string
	link     string
}

// retireLegacyRuntime verifies, and with opts.apply removes, the job's legacy
// runtime root. queueDir is the runner queue whose state and job files are
// consulted for execution and dependency holds.
func retireLegacyRuntime(opts runtimeRetireOptions, queueDir string) (runtimeRetireReport, error) {
	report := runtimeRetireReport{
		Version: 1, JobID: opts.jobID, Root: runner.PerJobRuntimeRoot(opts.jobID),
		RootIdentity: opts.root.String(), Archive: opts.archive, ArchiveSHA256: opts.archiveSHA256,
		ArchiveBase: opts.archiveBase,
	}
	if report.Root == "" {
		return report, errors.New("cannot locate the per-job runtime namespace: home directory unavailable")
	}
	archived, err := indexRuntimeArchive(opts.archive, opts.archiveSHA256)
	if err != nil {
		return report, err
	}
	seenExcludes := make(map[string]bool, len(opts.excludes))
	verify := func(entry runner.RuntimeEntry) error {
		if entry.Mode.IsDir() {
			if slices.Contains(opts.excludes, entry.Path) {
				seenExcludes[entry.Path] = true
				return runner.ErrSkipRuntimeSubtree
			}
			return nil
		}
		key, ok := archiveKeyFor(opts.archiveBase, entry.Path)
		if !ok {
			return fmt.Errorf("refusing retirement: %s lies outside archive base %q and is not excluded; no archived copy proves its bytes", entry.Path, opts.archiveBase)
		}
		want, ok := archived[key]
		if !ok {
			return fmt.Errorf("refusing retirement: %s is not in the archive (as %q)", entry.Path, key)
		}
		switch entry.Mode.Type() {
		case 0:
			if want.typeflag != tar.TypeReg || want.size != entry.Size {
				return fmt.Errorf("refusing retirement: %s (%d bytes) does not match the archived entry", entry.Path, entry.Size)
			}
			sum, err := hashRuntimeEntry(entry)
			if err != nil {
				return fmt.Errorf("refusing retirement: %w", err)
			}
			if sum != want.sha256 {
				return fmt.Errorf("refusing retirement: %s differs from its archived bytes", entry.Path)
			}
			report.VerifiedFiles++
			report.VerifiedBytes += entry.Size
		case fs.ModeSymlink:
			if want.typeflag != tar.TypeSymlink || want.link != entry.LinkTarget {
				return fmt.Errorf("refusing retirement: symlink %s does not match the archived link", entry.Path)
			}
			report.VerifiedSymlinks++
		default:
			return fmt.Errorf("refusing retirement: %s is a special file (%s) that no archive proves", entry.Path, entry.Mode.Type())
		}
		return nil
	}
	// A successful walk can positively establish a tree with no regular files.
	complete := func() error {
		for _, rel := range opts.excludes {
			if !seenExcludes[rel] {
				return fmt.Errorf("refusing retirement: --exclude %q is not a directory in the runtime tree", rel)
			}
		}
		return nil
	}
	holds := func() error {
		debts, err := legacyRuntimeHolds(opts.jobID, report.Root, queueDir)
		report.CleanupDebts = debts
		return err
	}
	err = runner.RetireLegacyRuntimeRoot(runner.LegacyRuntimeRetirement{
		JobID: opts.jobID, Root: opts.root, Holds: holds, Verify: verify, Complete: complete, Apply: opts.apply,
	})
	if err != nil {
		return report, err
	}
	report.Excluded = append([]string(nil), opts.excludes...)
	report.Applied = opts.apply
	report.State = "verified"
	if opts.apply {
		report.State = "retired"
	}
	return report, nil
}

// archiveKeyFor maps a tree path to its archive member name under base.
func archiveKeyFor(base, rel string) (string, bool) {
	if base == "" {
		return rel, true
	}
	if strings.HasPrefix(rel, base+"/") {
		return rel[len(base)+1:], true
	}
	return "", false
}

func hashRuntimeEntry(entry runner.RuntimeEntry) (string, error) {
	f, err := entry.Open()
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", entry.Path, err)
	}
	if n != entry.Size {
		return "", fmt.Errorf("%s changed size while it was being verified", entry.Path)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// indexRuntimeArchive verifies the whole archive file against wantSHA256 and
// then indexes its tar (optionally gzip-compressed) members from the same
// open file. Ambiguous or unsafe member names refuse the archive.
func indexRuntimeArchive(archivePath, wantSHA256 string) (map[string]archivedRuntimeEntry, error) {
	f, err := os.Open(archivePath)
	if err != nil {
		return nil, fmt.Errorf("open archive: %w", err)
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return nil, fmt.Errorf("hash archive: %w", err)
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != wantSHA256 {
		return nil, fmt.Errorf("refusing retirement: archive SHA-256 is %s, not %s", got, wantSHA256)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	buffered := bufio.NewReader(f)
	var stream io.Reader = buffered
	if magic, err := buffered.Peek(2); err == nil && magic[0] == 0x1f && magic[1] == 0x8b {
		gz, err := gzip.NewReader(buffered)
		if err != nil {
			return nil, fmt.Errorf("read archive: %w", err)
		}
		defer gz.Close()
		stream = gz
	}
	entries := make(map[string]archivedRuntimeEntry)
	tr := tar.NewReader(stream)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read archive: %w", err)
		}
		name, err := cleanRuntimeRel(hdr.Name, true)
		if err != nil {
			return nil, fmt.Errorf("refusing archive member: %w", err)
		}
		if name == "" {
			continue
		}
		if _, dup := entries[name]; dup {
			return nil, fmt.Errorf("refusing archive: member %q appears more than once", name)
		}
		entry := archivedRuntimeEntry{typeflag: hdr.Typeflag, size: hdr.Size, link: hdr.Linkname}
		if hdr.Typeflag == tar.TypeReg {
			sum := sha256.New()
			if _, err := io.Copy(sum, tr); err != nil {
				return nil, fmt.Errorf("read archive member %q: %w", name, err)
			}
			entry.sha256 = hex.EncodeToString(sum.Sum(nil))
		}
		entries[name] = entry
	}
	return entries, nil
}

// legacyRuntimeHolds refuses active or unconfirmed execution, queue, hedge, and
// publication holds. A leftover queue payload is released only by matching
// terminal-attempt evidence, never by an empty pending list or file age.
// A committed publication's cleanup-only debt is returned instead of refusing.
func legacyRuntimeHolds(jobID int64, root, queueDir string) ([]string, error) {
	jobText := strconv.FormatInt(jobID, 10)
	within := func(dir string) bool {
		dir = filepath.Clean(runner.ExpandTilde(dir))
		return dir == root || strings.HasPrefix(dir, root+string(filepath.Separator))
	}
	state, err := runner.LoadState(filepath.Join(queueDir, opsqueue.StateFileName()))
	if err != nil {
		return nil, fmt.Errorf("refusing retirement: runner state is unreadable, so execution holds are unknown: %w", err)
	}
	if state.Current != nil && *state.Current == jobID {
		return nil, fmt.Errorf("refusing retirement: job %d is current on this host", jobID)
	}
	if _, running := state.Running[jobText]; running {
		return nil, fmt.Errorf("refusing retirement: job %d has a running attempt on this host", jobID)
	}
	for id, running := range state.Running {
		if running.DiskPath != "" && within(running.DiskPath) {
			return nil, fmt.Errorf("refusing retirement: running job %s works inside %s", id, root)
		}
	}
	if slices.Contains(state.Pending, jobID) {
		return nil, fmt.Errorf("refusing retirement: job %d is pending on this host", jobID)
	}
	queued, err := os.ReadDir(queueDir)
	if err != nil && !confirmedAbsent(err) {
		return nil, fmt.Errorf("refusing retirement: list queued jobs: %w", err)
	}
	for _, entry := range queued {
		name := entry.Name()
		if !strings.HasPrefix(name, "job-") || !strings.HasSuffix(name, ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(queueDir, name))
		if err != nil {
			if confirmedAbsent(err) {
				continue
			}
			return nil, fmt.Errorf("refusing retirement: read queued job %s: %w", name, err)
		}
		var job opsqueue.CommandJob
		if err := json.Unmarshal(data, &job); err != nil {
			return nil, fmt.Errorf("refusing retirement: queued job %s is unreadable, so its dependencies are unknown: %w", name, err)
		}
		ownsRoot := name == "job-"+jobText+".json"
		usesRoot := job.Dir != "" && within(job.Dir)
		if !ownsRoot && !usesRoot {
			continue
		}
		if ownsRoot && job.ID != jobID {
			return nil, fmt.Errorf("refusing retirement: queue payload %s has inconsistent job identity", name)
		}
		_, running := state.Running[strconv.FormatInt(job.ID, 10)]
		current := state.Current != nil && *state.Current == job.ID
		if !running && !current && !slices.Contains(state.Pending, job.ID) {
			if _, terminal := runner.ConfirmedTerminalCompletion(runner.DefaultConfig().LogDir, job.ID, job.RunID); terminal {
				continue
			}
		}
		if ownsRoot {
			return nil, fmt.Errorf("refusing retirement: queue payload for job %d has an active or unconfirmed attempt", jobID)
		}
		return nil, fmt.Errorf("refusing retirement: active or unconfirmed job %d works inside %s", job.ID, root)
	}
	if _, err := os.Lstat(hedgeActiveAttemptMarkerPath(jobID)); err == nil {
		return nil, fmt.Errorf("refusing retirement: job %d has an active hedge retention", jobID)
	} else if !confirmedAbsent(err) {
		return nil, fmt.Errorf("refusing retirement: inspect hedge retention: %w", err)
	}
	return publicationHoldsForJob(jobID)
}

func publicationHoldsForJob(jobID int64) ([]string, error) {
	storeRoot := publicationDescriptorRoot()
	if storeRoot == "" {
		return nil, errors.New("refusing retirement: cannot locate publication descriptors")
	}
	scopes, err := os.ReadDir(storeRoot)
	if err != nil {
		if confirmedAbsent(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("refusing retirement: list publication descriptors: %w", err)
	}
	prefix := strconv.FormatInt(jobID, 10) + "-"
	var debts []string
	for _, scope := range scopes {
		if !scope.IsDir() {
			continue
		}
		dir := filepath.Join(storeRoot, scope.Name())
		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil, fmt.Errorf("refusing retirement: list publication scope %s: %w", dir, err)
		}
		for _, entry := range entries {
			name := entry.Name()
			if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, ".json") {
				continue
			}
			descriptorPath := filepath.Join(dir, name)
			data, err := os.ReadFile(descriptorPath)
			if err != nil {
				return nil, fmt.Errorf("refusing retirement: read publication descriptor %s: %w", descriptorPath, err)
			}
			var d publicationDescriptor
			if err := json.Unmarshal(data, &d); err != nil || d.JobID != jobID {
				return nil, fmt.Errorf("refusing retirement: publication descriptor %s is unreadable; publication ownership is unknown", descriptorPath)
			}
			if !d.CleanupPending || d.Stage != publicationFinalize || d.CustodyDir != "" {
				return nil, fmt.Errorf("refusing retirement: publication of attempt %d/%d is not complete (descriptor %s)", d.JobID, d.RunID, descriptorPath)
			}
			debts = append(debts, descriptorPath)
		}
		retained, err := os.ReadDir(filepath.Join(dir, "retained"))
		if err != nil && !confirmedAbsent(err) {
			return nil, fmt.Errorf("refusing retirement: list retained custody in %s: %w", dir, err)
		}
		for _, entry := range retained {
			if strings.HasPrefix(entry.Name(), prefix) {
				return nil, fmt.Errorf("refusing retirement: retained publication custody %s holds job %d", filepath.Join(dir, "retained", entry.Name()), jobID)
			}
		}
	}
	return debts, nil
}
