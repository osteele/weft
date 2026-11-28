package cmd

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	srcsync "github.com/osteele/weft/internal/sync"
	"github.com/osteele/weft/internal/workdir"
	"github.com/spf13/cobra"
)

// `weft run --source-of JOB [--source-attempt N] COMMAND` submits a new job
// whose source is the complete immutable closure recorded for an existing
// job attempt. Nothing is captured or uploaded from the current working tree:
// the recorded pin, its root archives, and its blobs are adopted unchanged,
// and every submit-time inspection that would normally read the live tree
// (.weft.toml inputs and output dirs, PEP 723 script metadata, torch/runtime
// bounds, auto-detected model inputs, image defaults) reads a private,
// verified materialization of that closure instead. See
// specs/source-data-sync.allium ReuseSubmittedSourceClosure.

var (
	runSourceOfRaw      string
	runSourceOf         int64
	runSourceAttemptRaw string
	runSourceAttempt    int
)

func addRunSourceOfFlags() {
	runCmd.Flags().StringVar(&runSourceOfRaw, "source-of", "", "Reuse the immutable source closure submitted for this job instead of capturing the current tree (combine with a command; --from copies settings independently)")
	runCmd.Flags().StringVar(&runSourceAttemptRaw, "source-attempt", "", "With --source-of, reuse exactly this attempt's recorded closure (default 0: latest)")
}

// parseRunSourceOfFlags validates the --source-attempt selector after
// --source-of has been parsed as a job ID. A selector is meaningless without
// a job, and attempt numbers are positive; 0 keeps the default latest-attempt
// convention shared with `weft source`.
func parseRunSourceOfFlags() error {
	runSourceAttempt = 0
	raw := strings.TrimSpace(runSourceAttemptRaw)
	if raw == "" {
		return nil
	}
	if runSourceOf <= 0 {
		return usageErrorf("--source-attempt requires --source-of")
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return usageErrorf("invalid --source-attempt %q: expected an attempt number (0 selects the latest)", raw)
	}
	if n < 0 {
		return usageErrorf("--source-attempt must be >= 0 (0 selects the latest attempt), got %d", n)
	}
	runSourceAttempt = n
	return nil
}

// sourceOfObjectStore is the object-store boundary for closure reuse: root
// archives and metadata-relevant blobs are read, and opaque data blobs that
// cannot affect submit-time inspection are only confirmed to exist.
type sourceOfObjectStore interface {
	GetObjectReader(context.Context, string) (io.ReadCloser, error)
	ObjectExists(context.Context, string) (bool, error)
}

var newSourceOfStore = func() (sourceOfObjectStore, error) {
	client, err := newR2Client()
	if err != nil {
		return nil, err
	}
	return sourceOfTimeoutStore{
		sourceTimeoutStore: sourceTimeoutStore{sourceObjectStore: client, timeout: sourceIOTimeout},
		exists:             client.ObjectExists,
	}, nil
}

// sourceOfTimeoutStore reuses the source-inspection stall bounds. It adds no
// retries: a failed or missing object is reported to the submitter.
type sourceOfTimeoutStore struct {
	sourceTimeoutStore
	exists func(context.Context, string) (bool, error)
}

func (s sourceOfTimeoutStore) ObjectExists(parent context.Context, key string) (bool, error) {
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	return s.exists(ctx, key)
}

// runSourceReuse is a validated selection of a recorded closure. The selected
// record is never mutated; submittedSource returns an independent copy.
type runSourceReuse struct {
	sourceJob *db.Job
	selected  *db.JobSourceMetadata
	// publication is the EXACT SELECTED record's original-origin admission
	// evidence: the selected attempt's own custody metadata when the closure
	// is that attempt's record, otherwise the source job's submission-time
	// evidence (the only source identity an unplaced job has). It is never
	// taken from a different attempt's latest-job metadata and never re-derived
	// from the materialized view; a legacy record without evidence stays nil,
	// which is unknown provenance, not an empty proof.
	publication *db.PublicationAdmissionMetadata
	origin      db.JobSourceReuseMetadata
	label       string
	view        *sourceOfView
}

// resolveRunSourceReuse selects the recorded closure for `weft run
// --source-of` and frames every refusal as a no-job outcome.
func resolveRunSourceReuse(database *sql.DB, jobID int64, attemptNumber int) (*runSourceReuse, error) {
	reuse, err := resolveRecordedSourceClosure(database, jobID, attemptNumber)
	if err != nil {
		return nil, fmt.Errorf("--source-of: %w; no job was created", err)
	}
	return reuse, nil
}

// resolveRecordedSourceClosure selects the recorded source closure using the
// shared `weft source` attempt convention and refuses anything that is not a
// complete immutable closure. It reads only the database; callers own the
// failure framing and the materialization that follows. `weft run --source-of`
// wraps it with its no-job receipt, and the same-ID `weft job restart
// --source-of` retry reports refusals against the borrower instead.
func resolveRecordedSourceClosure(database *sql.DB, jobID int64, attemptNumber int) (*runSourceReuse, error) {
	selection, err := lookupJobSourceSelection(database, jobID, attemptNumber)
	if err != nil {
		return nil, err
	}
	label := ids.FormatJobID(jobID)
	origin := db.JobSourceReuseMetadata{JobID: jobID}
	switch {
	case selection.FromAttempt:
		origin.AttemptID = selection.Attempt.ID
		origin.AttemptNumber = selection.Attempt.AttemptNumber
		label = fmt.Sprintf("%s attempt #%d", label, selection.Attempt.AttemptNumber)
	case selection.Attempt.ID != 0:
		label = fmt.Sprintf("%s (job record; attempt #%d has no source record)", label, selection.Attempt.AttemptNumber)
	default:
		label += " (submitted record)"
	}
	if err := validateCompleteSourceClosure(selection.Source); err != nil {
		return nil, fmt.Errorf("--source-of %s: %w", label, err)
	}
	if strings.TrimSpace(selection.Job.WorkingDir) == "" {
		return nil, fmt.Errorf("--source-of %s: source job has no recorded working directory for its closure", label)
	}
	reuse := &runSourceReuse{sourceJob: selection.Job, selected: selection.Source, origin: origin, label: label}
	if selection.FromAttempt {
		// The selected physical attempt's own custody evidence travels with
		// its closure; a different attempt's or the job row's metadata is
		// never substituted.
		if selection.Attempt.Metadata != nil {
			reuse.publication = selection.Attempt.Metadata.Publication
		}
	} else if selection.Job.Metadata != nil {
		reuse.publication = selection.Job.Metadata.Publication
	}
	return reuse, nil
}

// refuseRunSourceReuse reports a closure that cannot be adopted as a
// no-job outcome, with the same receipt shape as a failed source pin.
func refuseRunSourceReuse(cmd *cobra.Command, host string, err error) error {
	if runJSON {
		if emitErr := emitRunReceipt(cmd, runSubmissionReceipt{
			PlacementDecision: "not_accepted",
			SelectedHost:      host,
			IdempotencyKey:    strings.TrimSpace(runIdempotencyKey),
			Rejection:         newRunRejection("source_pin_failed", err),
		}); emitErr != nil {
			return emitErr
		}
	}
	return err
}

// workingDir keeps the source job's working-directory intent: the closure's
// first root is that directory, so a different directory cannot be honored.
// An explicit --directory must name the same directory.
func (r *runSourceReuse) workingDir(explicit string) (string, error) {
	recorded := r.sourceJob.WorkingDir
	if strings.TrimSpace(explicit) == "" {
		return recorded, nil
	}
	normalized, err := workdir.Normalize(explicit)
	if err != nil {
		return "", fmt.Errorf("get working dir: %w", err)
	}
	sameLocal := func() bool {
		a, b := workdir.ResolveLocal(normalized), workdir.ResolveLocal(recorded)
		return a != "" && filepath.Clean(a) == filepath.Clean(b)
	}
	if normalized != recorded && !sameLocal() {
		return "", fmt.Errorf("--directory %s conflicts with --source-of %s, whose closure was submitted from %s; omit --directory", normalized, r.label, recorded)
	}
	return recorded, nil
}

// projectName keeps project identity independent of the current tree: an
// explicit or --from-copied project wins, otherwise the source job's.
func (r *runSourceReuse) projectName(requested string) string {
	requested = strings.TrimSpace(requested)
	if requested != "" && requested != "." {
		return requested
	}
	return r.sourceJob.Project
}

// submittedSource returns the new job's source record: an independent copy
// of the selected closure (hash, provenance roots, pin roots and blobs, all
// identities unchanged) with the prior execution observation cleared and the
// immediate origin recorded. The new job starts pending and unverified.
func (r *runSourceReuse) submittedSource() *db.JobSourceMetadata {
	src := r.selected
	out := &db.JobSourceMetadata{
		Hash:     src.Hash,
		Warnings: slices.Clone(src.Warnings),
	}
	if out.Hash == "" {
		out.Hash = src.Pin.Hash
	}
	for _, root := range src.Roots {
		item := root
		item.Origins = slices.Clone(root.Origins)
		if root.VCS != nil {
			vcs := *root.VCS
			item.VCS = &vcs
		}
		out.Roots = append(out.Roots, item)
	}
	pin := &db.JobSourcePinMetadata{Hash: src.Pin.Hash}
	for _, root := range src.Pin.Roots {
		item := root
		item.Blobs = slices.Clone(root.Blobs)
		pin.Roots = append(pin.Roots, item)
	}
	out.Pin = pin
	origin := r.origin
	out.ReusedFrom = &origin
	return out
}

// materialize builds the private verified view used for submit-time
// inspection. The caller must Cleanup the returned view.
func (r *runSourceReuse) materialize(ctx context.Context, command string) (*sourceOfView, error) {
	store, err := newSourceOfStore()
	if err != nil {
		return nil, fmt.Errorf("--source-of %s: open source object store: %w; no job was created", r.label, err)
	}
	if store == nil {
		return nil, fmt.Errorf("--source-of %s: R2 is not configured; no job was created", r.label)
	}
	view, err := materializeSourceOfView(ctx, store, r.selected.Pin, command)
	if err != nil {
		return nil, fmt.Errorf("--source-of %s: %w; no job was created", r.label, err)
	}
	r.view = view
	return view, nil
}

// materializeInputs supplies declared local data to the existing inspection
// and validation paths. Unreferenced opaque blobs remain existence-only checks.
func (r *runSourceReuse) materializeInputs(ctx context.Context, inputs []string) error {
	_, inputPaths := dataloc.ClassifyInputs(inputs)
	if len(inputPaths) == 0 || len(r.selected.Pin.Roots[0].Blobs) == 0 {
		return nil
	}
	root := &r.selected.Pin.Roots[0]
	confined, err := os.OpenRoot(r.view.ProjectDir)
	if err != nil {
		return fmt.Errorf("open reused source inputs: %w", err)
	}
	defer confined.Close()
	var store sourceOfObjectStore
	for _, blob := range root.Blobs {
		rel := path.Clean(blob.RelPath)
		wanted := false
		for _, input := range inputPaths {
			input = path.Clean(filepath.ToSlash(strings.TrimSpace(input)))
			if input == "." || rel == input || strings.HasPrefix(rel, input+"/") {
				wanted = true
				break
			}
		}
		if !wanted {
			continue
		}
		if _, err := confined.Stat(filepath.FromSlash(rel)); err == nil {
			continue
		} else if !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("inspect reused source input %s: %w", rel, err)
		}
		if store == nil {
			store, err = newSourceOfStore()
			if err != nil {
				return fmt.Errorf("open reused source inputs: %w", err)
			}
			if store == nil {
				return fmt.Errorf("reused source inputs require configured R2 storage")
			}
		}
		if err := writeSourceOfBlob(ctx, store, confined, root.MountBasename, rel, blob.R2Key, blob.SHA256); err != nil {
			return err
		}
	}
	return nil
}

// admit checks the final submission against the reused closure and returns
// the source record to persist. Declared local: inputs must already be inside
// the closure, and the command's source roots must be roots the closure
// carries: neither is ever recaptured from the current tree.
func (r *runSourceReuse) admit(stderr io.Writer, inputs []string, command string) (*db.JobSourceMetadata, error) {
	if r.view == nil {
		return nil, fmt.Errorf("--source-of %s: source closure was not materialized", r.label)
	}
	if _, err := srcsync.LocalInputOverlays(r.view.ProjectDir, inputs, srcsync.RequireLocalInput); err != nil {
		return nil, fmt.Errorf("--source-of %s: %w (local inputs must already be in the reused closure; they are not recaptured)", r.label, err)
	}
	roots, warnings, err := srcsync.ResolveSourceRootsForCommands(r.view.ProjectDir, []string{command})
	if err != nil {
		return nil, fmt.Errorf("--source-of %s: resolve source roots in reused closure: %w", r.label, err)
	}
	carried := make(map[string]struct{}, len(r.selected.Pin.Roots))
	for _, root := range r.selected.Pin.Roots {
		carried[root.MountBasename] = struct{}{}
	}
	for _, root := range roots {
		if _, ok := carried[root.MountBasename]; !ok {
			return nil, fmt.Errorf("--source-of %s: command needs source root %s, which the reused closure does not carry", r.label, root.MountBasename)
		}
	}
	for _, warning := range warnings {
		if warning.Message != "" {
			fmt.Fprintf(stderr, "Warning: reused source closure: %s\n", warning.Message)
		}
	}
	return r.submittedSource(), nil
}

func (r *runSourceReuse) cleanup() {
	if r != nil {
		r.view.Cleanup()
	}
}

// sourceOfView is an owned scratch directory holding the closure in the
// native dispatch layout: <parent>/<root.MountBasename> for every root, the
// first being the project working directory.
type sourceOfView struct {
	scratch    string
	ProjectDir string
	once       sync.Once
}

func (v *sourceOfView) Cleanup() {
	if v == nil {
		return
	}
	v.once.Do(func() { _ = os.RemoveAll(v.scratch) })
}

// materializeSourceOfView downloads each root archive, verifies its canonical
// tar identity, extracts it with the shared tar-slip-safe extractor, places
// blobs needed for inspection through a root-confined handle, and rejects
// any symlink that resolves outside its root. A missing or mismatched object
// fails; nothing is substituted from the current tree.
func materializeSourceOfView(ctx context.Context, store sourceOfObjectStore, pin *db.JobSourcePinMetadata, command string) (_ *sourceOfView, err error) {
	scratch, err := os.MkdirTemp("", "weft-source-of-*")
	if err != nil {
		return nil, fmt.Errorf("create source view: %w", err)
	}
	view := &sourceOfView{scratch: scratch}
	defer func() {
		if err != nil {
			view.Cleanup()
		}
	}()
	parent := filepath.Join(scratch, "roots")
	archives := filepath.Join(scratch, "archives")
	for _, dir := range []string{parent, archives} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			return nil, fmt.Errorf("create source view: %w", err)
		}
	}
	// Project configuration lookup walks parent directories. Stop it at the
	// view boundary with an empty config so no file above the closure (in the
	// temp directory's ancestry) can supply inputs, outputs, or image intent;
	// the dispatched job sees no configuration above its roots either. It is
	// written before extraction so the symlink check below sees it.
	boundary, err := os.OpenFile(filepath.Join(parent, config.ProjectConfigFile), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, fmt.Errorf("isolate source view project configuration: %w", err)
	}
	if err := boundary.Close(); err != nil {
		return nil, fmt.Errorf("isolate source view project configuration: %w", err)
	}
	for i := range pin.Roots {
		root := &pin.Roots[i]
		rootDir := filepath.Join(parent, root.MountBasename)
		archive := filepath.Join(archives, strconv.Itoa(i)+".tar.gz")
		if err := fetchVerifiedSourceArchive(ctx, store, root, archive); err != nil {
			return nil, err
		}
		if err := os.Mkdir(rootDir, 0o755); err != nil {
			return nil, fmt.Errorf("create source root %s: %w", root.MountBasename, err)
		}
		if err := srcsync.ExtractTarball(archive, rootDir); err != nil {
			return nil, fmt.Errorf("extract pinned source root %s: %w", root.MountBasename, err)
		}
		if err := os.Remove(archive); err != nil {
			return nil, fmt.Errorf("discard source archive %s: %w", root.MountBasename, err)
		}
		var commandRel string
		if i == 0 {
			commandRel = command
		}
		if err := materializeSourceOfBlobs(ctx, store, root, rootDir, commandRel); err != nil {
			return nil, err
		}
	}
	// Check physical link resolution only once every root exists, so a link
	// that reaches into a sibling root or the scratch area is not missed
	// because its target had not been extracted yet.
	for i := range pin.Roots {
		root := &pin.Roots[i]
		if err := checkSourceViewSymlinks(root.MountBasename, filepath.Join(parent, root.MountBasename)); err != nil {
			return nil, err
		}
	}
	view.ProjectDir = filepath.Join(parent, pin.Roots[0].MountBasename)
	return view, nil
}

// fetchVerifiedSourceArchive stores one root archive in scratch and checks
// that its uncompressed tar stream has the recorded canonical SHA-256 — the
// identity the agent verifies before it executes a pinned closure.
func fetchVerifiedSourceArchive(ctx context.Context, store sourceOfObjectStore, root *db.JobSourcePinRootMetadata, dest string) error {
	body, err := store.GetObjectReader(ctx, root.R2Key)
	if err != nil {
		return fmt.Errorf("fetch pinned source root %s from R2 key %s: %w", root.MountBasename, root.R2Key, err)
	}
	f, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		body.Close()
		return fmt.Errorf("stage pinned source root %s: %w", root.MountBasename, err)
	}
	_, copyErr := io.Copy(f, body)
	readCloseErr := body.Close()
	fileErr := f.Close()
	if copyErr != nil {
		return fmt.Errorf("read pinned source root %s from R2 key %s: %w", root.MountBasename, root.R2Key, copyErr)
	}
	if readCloseErr != nil {
		return fmt.Errorf("read pinned source root %s from R2 key %s: %w", root.MountBasename, root.R2Key, readCloseErr)
	}
	if fileErr != nil {
		return fmt.Errorf("stage pinned source root %s: %w", root.MountBasename, fileErr)
	}
	if err := verifyCanonicalSourceArchive(dest, root.Hash); err != nil {
		return fmt.Errorf("verify pinned source root %s (R2 key %s): %w", root.MountBasename, root.R2Key, err)
	}
	return nil
}

func verifyCanonicalSourceArchive(filename, want string) error {
	f, err := os.Open(filename)
	if err != nil {
		return err
	}
	defer f.Close()
	gr, err := gzip.NewReader(f)
	if err != nil {
		return fmt.Errorf("open gzip stream: %w", err)
	}
	h := sha256.New()
	if _, err := io.Copy(h, gr); err != nil {
		_ = gr.Close()
		return fmt.Errorf("hash canonical tar stream: %w", err)
	}
	if err := gr.Close(); err != nil {
		return fmt.Errorf("close gzip stream: %w", err)
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != want {
		return fmt.Errorf("canonical tar SHA-256 %s, want %s", got, want)
	}
	return nil
}

// sourceOfOpaqueBlobExtensions name large-file formats that no submit-time
// inspection reads (model weights, datasets, archives, media, binaries).
// Blobs with these extensions are confirmed present instead of downloaded
// unless the command names them; every other blob is downloaded and verified
// so inspection is exact.
var sourceOfOpaqueBlobExtensions = map[string]struct{}{
	".pt": {}, ".pth": {}, ".bin": {}, ".safetensors": {}, ".ckpt": {}, ".onnx": {}, ".gguf": {},
	".h5": {}, ".hdf5": {}, ".npy": {}, ".npz": {}, ".pkl": {}, ".pickle": {}, ".joblib": {},
	".parquet": {}, ".arrow": {}, ".feather": {}, ".tfrecord": {}, ".msgpack": {}, ".lance": {},
	".tar": {}, ".gz": {}, ".tgz": {}, ".zip": {}, ".zst": {}, ".xz": {}, ".bz2": {}, ".7z": {},
	".png": {}, ".jpg": {}, ".jpeg": {}, ".gif": {}, ".webp": {}, ".tif": {}, ".tiff": {},
	".mp4": {}, ".mov": {}, ".mkv": {}, ".wav": {}, ".mp3": {}, ".flac": {},
	".db": {}, ".sqlite": {}, ".sqlite3": {}, ".so": {}, ".dylib": {}, ".a": {}, ".o": {},
}

func sourceOfBlobNeedsContent(relPath, command string) bool {
	if command != "" && strings.Contains(command, relPath) {
		return true
	}
	_, opaque := sourceOfOpaqueBlobExtensions[strings.ToLower(path.Ext(relPath))]
	return !opaque
}

func materializeSourceOfBlobs(ctx context.Context, store sourceOfObjectStore, root *db.JobSourcePinRootMetadata, rootDir, command string) error {
	if len(root.Blobs) == 0 {
		return nil
	}
	confined, err := os.OpenRoot(rootDir)
	if err != nil {
		return fmt.Errorf("open source root %s: %w", root.MountBasename, err)
	}
	defer confined.Close()
	for _, blob := range root.Blobs {
		rel := path.Clean(blob.RelPath)
		if !sourceOfBlobNeedsContent(rel, command) {
			exists, err := store.ObjectExists(ctx, blob.R2Key)
			if err != nil {
				return fmt.Errorf("check pinned source blob %s/%s at R2 key %s: %w", root.MountBasename, rel, blob.R2Key, err)
			}
			if !exists {
				return fmt.Errorf("pinned source blob %s/%s is missing from R2 key %s", root.MountBasename, rel, blob.R2Key)
			}
			continue
		}
		if err := writeSourceOfBlob(ctx, store, confined, root.MountBasename, rel, blob.R2Key, blob.SHA256); err != nil {
			return err
		}
	}
	return nil
}

// writeSourceOfBlob writes through an os.Root so neither the blob path nor a
// symlink extracted from the archive can place bytes outside the root.
func writeSourceOfBlob(ctx context.Context, store sourceOfObjectStore, confined *os.Root, mount, rel, r2Key, want string) error {
	local := filepath.FromSlash(rel)
	if dir := filepath.Dir(local); dir != "." {
		if err := confined.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("prepare pinned source blob %s/%s: %w", mount, rel, err)
		}
	}
	body, err := store.GetObjectReader(ctx, r2Key)
	if err != nil {
		return fmt.Errorf("fetch pinned source blob %s/%s from R2 key %s: %w", mount, rel, r2Key, err)
	}
	defer body.Close()
	f, err := confined.OpenFile(local, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("write pinned source blob %s/%s: %w", mount, rel, err)
	}
	h := sha256.New()
	_, copyErr := io.Copy(io.MultiWriter(f, h), body)
	fileErr := f.Close()
	if copyErr != nil {
		return fmt.Errorf("read pinned source blob %s/%s from R2 key %s: %w", mount, rel, r2Key, copyErr)
	}
	if fileErr != nil {
		return fmt.Errorf("write pinned source blob %s/%s: %w", mount, rel, fileErr)
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != want {
		return fmt.Errorf("pinned source blob %s/%s has SHA-256 %s, want %s", mount, rel, got, want)
	}
	return nil
}

// checkSourceViewSymlinks rejects any extracted symlink that resolves outside
// its own root. The extractor checks each link lexically; this checks the
// physical resolution, so link chains cannot steer inspection outside the
// owned scratch directory. Dangling in-root links are left as recorded.
func checkSourceViewSymlinks(mount, rootDir string) error {
	rootReal, err := filepath.EvalSymlinks(rootDir)
	if err != nil {
		return fmt.Errorf("resolve source root %s: %w", mount, err)
	}
	return filepath.WalkDir(rootDir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.Type()&fs.ModeSymlink == 0 {
			return nil
		}
		resolved, err := filepath.EvalSymlinks(p)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return fmt.Errorf("resolve source symlink %s: %w", p, err)
		}
		rel, err := filepath.Rel(rootReal, resolved)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
			name, _ := filepath.Rel(rootDir, p)
			return fmt.Errorf("pinned source root %s symlink %s resolves outside its root", mount, filepath.ToSlash(name))
		}
		return nil
	})
}
