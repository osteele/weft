package runner

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/osteele/weft/internal/config"
)

// DiscoverOutputs walks the configured output directories under workDir
// and returns a list of files with their sizes. Only regular files are included.
func DiscoverOutputs(workDir string, dirs []string) ([]OutputFile, error) {
	if workDir == "" || len(dirs) == 0 {
		return nil, nil
	}

	workDir = ExpandTilde(workDir)

	var files []OutputFile
	for _, dir := range dirs {
		dir = strings.TrimSuffix(dir, "/")
		discovered, err := discoverOutputDir(workDir, dir)
		if err != nil {
			return files, err
		}
		files = append(files, discovered...)
	}
	return files, nil
}

// DiscoverOutputRefs walks declared output references under workDir. References
// may be either regular files or directories.
func DiscoverOutputRefs(workDir string, refs []string) ([]OutputFile, error) {
	if workDir == "" || len(refs) == 0 {
		return nil, nil
	}

	workDir = ExpandTilde(workDir)

	var files []OutputFile
	seen := make(map[string]bool)
	for _, ref := range refs {
		cleanRef, ok := FilesystemOutputRefPath(ref)
		if !ok {
			continue
		}

		cleanRef = strings.TrimSuffix(cleanRef, "/")
		absPath := filepath.Join(workDir, cleanRef)
		info, err := os.Stat(absPath)
		if err != nil {
			continue
		}

		var discovered []OutputFile
		if info.IsDir() {
			discovered, err = discoverOutputDir(workDir, cleanRef)
		} else if info.Mode().IsRegular() {
			rel, relErr := filepath.Rel(workDir, absPath)
			if relErr != nil {
				continue
			}
			discovered = []OutputFile{{
				RelPath:   filepath.ToSlash(rel),
				SizeBytes: info.Size(),
			}}
		}
		if err != nil {
			return files, err
		}
		for _, f := range discovered {
			if seen[f.RelPath] {
				continue
			}
			seen[f.RelPath] = true
			files = append(files, f)
		}
	}
	return files, nil
}

// FilesystemOutputRefPath returns the workspace-relative path named by a
// filesystem output reference. Plain paths and local: paths are filesystem
// outputs; other colon-qualified refs identify data assets.
func FilesystemOutputRefPath(ref string) (string, bool) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return "", false
	}
	if strings.HasPrefix(ref, "local:") {
		ref = strings.TrimSpace(strings.TrimPrefix(ref, "local:"))
	}
	if ref == "" || strings.Contains(ref, ":") {
		return "", false
	}
	return ref, true
}

// DeclaredOutputRefs combines --output references with the filesystem paths
// in --produces specifications, whose optional versions are not path components.
func DeclaredOutputRefs(outputs, produces []string) []string {
	if len(produces) == 0 {
		return outputs
	}
	refs := make([]string, len(outputs), len(outputs)+len(produces))
	copy(refs, outputs)
	for _, raw := range produces {
		if path := strings.TrimSpace(ParseProducesSpec(raw).Path); path != "" {
			refs = append(refs, "local:"+path)
		}
	}
	return refs
}

// DiscoverJobOutputs discovers convention directories and declared filesystem
// output references for a job.
func DiscoverJobOutputs(workDir string, dirs, refs []string) ([]OutputFile, error) {
	files, err := DiscoverOutputs(workDir, dirs)
	if err != nil {
		return nil, err
	}
	refsFiles, err := DiscoverOutputRefs(workDir, refs)
	if err != nil {
		return files, err
	}
	seen := make(map[string]bool, len(files)+len(refsFiles))
	deduped := make([]OutputFile, 0, len(files)+len(refsFiles))
	for _, f := range append(files, refsFiles...) {
		if seen[f.RelPath] {
			continue
		}
		seen[f.RelPath] = true
		deduped = append(deduped, f)
	}
	return deduped, nil
}

// FilterStagedInputOutputs excludes unchanged staged inputs from discovered outputs.
// staged maps workspace-relative paths to SHA-256 identities; directory needs
// are represented by every member path. A missing identity is unknown and is
// retained so collection fails toward publishing. Explicit declarations win.
func FilterStagedInputOutputs(workDir string, files []OutputFile, staged map[string]string, explicit []string) []OutputFile {
	if len(files) == 0 || len(staged) == 0 {
		return files
	}
	workDir = ExpandTilde(workDir)
	keep := make([]OutputFile, 0, len(files))
	for _, file := range files {
		rel := filepath.ToSlash(filepath.Clean(filepath.FromSlash(file.RelPath)))
		if OutputRefsContain(explicit, rel) {
			keep = append(keep, file)
			continue
		}
		identity, ok := staged[rel]
		if !ok {
			keep = append(keep, file)
			continue
		}
		if identity == "" {
			fmt.Fprintf(os.Stderr, "weft: staged input identity unknown for %s; publishing possible output\n", rel)
			keep = append(keep, file)
			continue
		}
		f, err := os.Open(filepath.Join(workDir, filepath.FromSlash(rel)))
		if err != nil {
			fmt.Fprintf(os.Stderr, "weft: cannot verify staged input identity for %s: %v; publishing possible output\n", rel, err)
			keep = append(keep, file)
			continue
		}
		h := sha256.New()
		_, hashErr := io.Copy(h, f)
		closeErr := f.Close()
		if hashErr != nil || closeErr != nil {
			keep = append(keep, file)
			continue
		}
		if hex.EncodeToString(h.Sum(nil)) != identity {
			keep = append(keep, file)
		}
	}
	return keep
}

// StagedInputIdentitiesRelPath is the identity manifest's path relative to
// the attempt's working directory.
const StagedInputIdentitiesRelPath = ".weft/staged-input-identities.json"

// StagedInputIdentitiesPath is the attempt's staged-input identity manifest
// under workDir. Publication custody copies it beside the mirrored outputs so
// uploads from the mirror filter the same staged inputs.
func StagedInputIdentitiesPath(workDir string) string {
	return filepath.Join(ExpandTilde(workDir), filepath.FromSlash(StagedInputIdentitiesRelPath))
}

// ResetStagedInputIdentities clears staged-input identities before a new attempt.
func ResetStagedInputIdentities(workDir string) error {
	workDir = ExpandTilde(workDir)
	if workDir == "" {
		return nil
	}
	err := os.Remove(filepath.Join(workDir, filepath.FromSlash(StagedInputIdentitiesRelPath)))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

// RecordStagedInputPaths records SHA-256 identities after inputs have been
// materialized. Directory paths contribute every regular-file member.
func RecordStagedInputPaths(workDir string, paths []string) error {
	workDir = ExpandTilde(workDir)
	if workDir == "" || len(paths) == 0 {
		return nil
	}
	manifest := filepath.Join(workDir, filepath.FromSlash(StagedInputIdentitiesRelPath))
	identities := map[string]string{}
	if data, err := os.ReadFile(manifest); err == nil {
		if err := json.Unmarshal(data, &identities); err != nil {
			return fmt.Errorf("decode staged input identities: %w", err)
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	for _, raw := range paths {
		rel := filepath.Clean(filepath.FromSlash(raw))
		if rel == "." || filepath.IsAbs(rel) || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			continue
		}
		abs := filepath.Join(workDir, rel)
		info, err := os.Stat(abs)
		if err != nil {
			continue
		}
		if info.IsDir() {
			err = filepath.WalkDir(abs, func(p string, d fs.DirEntry, walkErr error) error {
				if walkErr != nil {
					return walkErr
				}
				if d.IsDir() {
					return nil
				}
				fi, statErr := d.Info()
				if statErr != nil || !fi.Mode().IsRegular() {
					return statErr
				}
				return recordStagedIdentity(workDir, p, identities)
			})
			if err != nil {
				return err
			}
		} else if info.Mode().IsRegular() {
			if err := recordStagedIdentity(workDir, abs, identities); err != nil {
				return err
			}
		}
	}
	if err := os.MkdirAll(filepath.Dir(manifest), 0o755); err != nil {
		return err
	}
	data, err := json.Marshal(identities)
	if err != nil {
		return err
	}
	tmp := manifest + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, manifest)
}

func recordStagedIdentity(workDir, file string, identities map[string]string) error {
	f, err := os.Open(file)
	if err != nil {
		return err
	}
	h := sha256.New()
	_, copyErr := io.Copy(h, f)
	closeErr := f.Close()
	if copyErr != nil {
		return copyErr
	}
	if closeErr != nil {
		return closeErr
	}
	rel, err := filepath.Rel(workDir, file)
	if err != nil {
		return err
	}
	identities[filepath.ToSlash(rel)] = hex.EncodeToString(h.Sum(nil))
	return nil
}

// LoadStagedInputIdentities returns recorded workspace-relative staged hashes.
func LoadStagedInputIdentities(workDir string) (map[string]string, error) {
	data, err := os.ReadFile(filepath.Join(ExpandTilde(workDir), filepath.FromSlash(StagedInputIdentitiesRelPath)))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var identities map[string]string
	if err := json.Unmarshal(data, &identities); err != nil {
		return nil, err
	}
	return identities, nil
}

// OutputRefsContain reports whether rel is, or lies under, a declared
// filesystem output reference. A reference to the workspace root (".")
// contains every workspace-relative path.
func OutputRefsContain(refs []string, rel string) bool {
	for _, ref := range refs {
		path, ok := FilesystemOutputRefPath(ref)
		if !ok {
			continue
		}
		path = filepath.ToSlash(filepath.Clean(filepath.FromSlash(path)))
		if path == "." || rel == path || strings.HasPrefix(rel, strings.TrimSuffix(path, "/")+"/") {
			return true
		}
	}
	return false
}

// AttemptOutputThreshold returns the attempt-window lower bound for
// attributing output files to an attempt: start − 1s of mtime slack, or zero
// time (no bound) when startUnix is unknown or the window is disabled (<= 0).
// Every attempt-window cutoff — output discovery, artifact sync, and the
// agent's upload walk — must share this boundary (spec: invariant Attribution
// in specs/job-lifecycle.allium).
func AttemptOutputThreshold(startUnix int64) time.Time {
	if startUnix <= 0 {
		return time.Time{}
	}
	return time.Unix(startUnix, 0).Add(-time.Second)
}

// DiscoverJobOutputsSince discovers job outputs and keeps only files modified
// at or after threshold. Use for attempt-scoped completion records so stale
// files in shared output directories are not attributed to a later job.
func DiscoverJobOutputsSince(workDir string, dirs, refs []string, threshold time.Time) ([]OutputFile, error) {
	files, err := DiscoverJobOutputs(workDir, dirs, refs)
	if err != nil {
		return nil, err
	}
	files = FilterOutputFilesSince(workDir, files, threshold)
	staged, err := LoadStagedInputIdentities(workDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "weft: cannot read staged input identities: %v; retaining discovered outputs\n", err)
		return files, nil
	}
	return FilterStagedInputOutputs(workDir, files, staged, refs), nil
}

// FilterOutputFilesSince keeps output files whose mtime is at or after
// threshold. A zero threshold leaves the list unchanged.
func FilterOutputFilesSince(workDir string, files []OutputFile, threshold time.Time) []OutputFile {
	if threshold.IsZero() || workDir == "" || len(files) == 0 {
		return files
	}
	workDir = ExpandTilde(workDir)
	filtered := make([]OutputFile, 0, len(files))
	for _, file := range files {
		path := filepath.Join(workDir, filepath.FromSlash(file.RelPath))
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		if info.ModTime().Before(threshold) {
			continue
		}
		filtered = append(filtered, file)
	}
	return filtered
}

// FilterOutputFilesUntil keeps output files whose mtime is at or before
// threshold. A zero threshold leaves the list unchanged. Used as the
// end-of-attempt bound on discovery so files written by later sibling jobs
// in a shared output directory are not attributed to this job.
func FilterOutputFilesUntil(workDir string, files []OutputFile, threshold time.Time) []OutputFile {
	if threshold.IsZero() || workDir == "" || len(files) == 0 {
		return files
	}
	workDir = ExpandTilde(workDir)
	filtered := make([]OutputFile, 0, len(files))
	for _, file := range files {
		path := filepath.Join(workDir, filepath.FromSlash(file.RelPath))
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		if info.ModTime().After(threshold) {
			continue
		}
		filtered = append(filtered, file)
	}
	return filtered
}

func discoverOutputDir(workDir, dir string) ([]OutputFile, error) {
	absDir := filepath.Join(workDir, dir)

	info, err := os.Stat(absDir)
	if err != nil || !info.IsDir() {
		return nil, nil
	}

	var files []OutputFile
	err = filepath.WalkDir(absDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(workDir, path)
		if err != nil {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return nil
		}
		files = append(files, OutputFile{
			RelPath:   filepath.ToSlash(rel),
			SizeBytes: fi.Size(),
		})
		return nil
	})
	return files, err
}

// ExpandTilde replaces a leading "~" with the user's home directory.
func ExpandTilde(path string) string {
	if path == "~" {
		if home, err := os.UserHomeDir(); err == nil {
			return home
		}
	}
	if strings.HasPrefix(path, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, path[2:])
		}
	}
	return path
}

// DiscoverOutputsWithDefaults discovers outputs using the project config defaults.
func DiscoverOutputsWithDefaults(workDir string) ([]OutputFile, error) {
	dirs := config.ProjectOutputDirs(workDir)
	return DiscoverOutputs(workDir, dirs)
}

// anyOutputMtimeAfter reports whether any regular file under the configured
// output directories has an mtime strictly after threshold. Bounded to a
// 5k-entry per-call cap and short-circuits on the first match so the
// hang-watchdog probe stays cheap on large output trees.
func anyOutputMtimeAfter(workDir string, dirs []string, threshold time.Time) bool {
	if workDir == "" || len(dirs) == 0 {
		return false
	}
	workDir = ExpandTilde(workDir)
	const maxEntries = 5000
	scanned := 0
	found := false
	for _, dir := range dirs {
		absDir := filepath.Join(workDir, dir)
		info, err := os.Stat(absDir)
		if err != nil || !info.IsDir() {
			continue
		}
		filepath.WalkDir(absDir, func(_ string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return nil
			}
			if scanned >= maxEntries {
				return filepath.SkipAll
			}
			scanned++
			if d.IsDir() {
				return nil
			}
			fi, err := d.Info()
			if err != nil {
				return nil
			}
			if fi.ModTime().After(threshold) {
				found = true
				return filepath.SkipAll
			}
			return nil
		})
		if found {
			return true
		}
	}
	return false
}

// TotalSizeMB returns the total size of all output files in megabytes.
func TotalSizeMB(files []OutputFile) int {
	var total int64
	for _, f := range files {
		total += f.SizeBytes
	}
	return int(total / (1024 * 1024))
}
