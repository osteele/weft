package runner

import (
	"bufio"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/textproto"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"
)

// UVPackage describes one installed package in an attempt's project
// environment. InstalledBytes is measured from the environment's dist-info
// RECORD. SizeBytes is the original wheel/download size; it is present only
// when established through a supported public boundary and is omitted
// (unknown) otherwise — it is never zero and never a re-labeled installed
// size.
type UVPackage struct {
	Name           string `json:"name"`
	Version        string `json:"version"`
	InstalledBytes int64  `json:"installed_bytes,omitempty"`
	SizeBytes      *int64 `json:"size_bytes,omitempty"`
}

// UVManifest is a per-lockfile, per-platform snapshot of the packages one
// attempt's project environment held after setup.
type UVManifest struct {
	LockfileHash string      `json:"lockfile_hash"`
	Platform     string      `json:"platform"`
	CollectedAt  time.Time   `json:"collected_at"`
	Packages     []UVPackage `json:"packages"`
}

// distInfoSuffix marks the installed-package metadata directory PEP 376
// places in site-packages.
const distInfoSuffix = ".dist-info"

// CollectUVManifest reads uv.lock from workingDir, hashes it, and reads the
// installed package metadata (PEP 376 dist-info METADATA/RECORD) from the
// project environment the job's own environment selected: UV_PROJECT_ENVIRONMENT
// as the job's final environment resolves it (last assignment over the
// runner's inherited environment, exactly as the child process receives it),
// otherwise uv's default <workingDir>/.venv. envVars must be the final
// environment the job's setup and command run with, so the collector
// describes the attempt's own environment and never a shared uv cache,
// whose contents belong to no attempt. Returns nil, nil if uv.lock does not
// exist. A missing environment or unreadable/malformed metadata is an
// error, not an empty manifest.
func CollectUVManifest(workingDir string, envVars []string) (*UVManifest, error) {
	lockPath := filepath.Join(workingDir, "uv.lock")
	lockData, err := os.ReadFile(lockPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read uv.lock: %w", err)
	}

	h := sha256.Sum256(lockData)
	lockHash := "sha256:" + hex.EncodeToString(h[:])

	envDir := uvProjectEnvironmentDir(workingDir, envVars)
	packages, err := scanInstalledEnvironment(envDir)
	if err != nil {
		return nil, err
	}

	return &UVManifest{
		LockfileHash: lockHash,
		Platform:     runtime.GOOS + "-" + runtime.GOARCH,
		CollectedAt:  time.Now().UTC(),
		Packages:     packages,
	}, nil
}

// WriteUVManifest serializes a manifest to <logDir>/uv-manifest.json.
func WriteUVManifest(logDir string, manifest *UVManifest) error {
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal manifest: %w", err)
	}
	return os.WriteFile(filepath.Join(logDir, "uv-manifest.json"), data, 0644)
}

// HasKnownSizes reports whether any package entry carries size evidence.
// A manifest whose entries are all unknown would estimate a zero-byte
// environment downstream, so consumers treat it like an empty one.
func (m *UVManifest) HasKnownSizes() bool {
	for _, p := range m.Packages {
		if p.InstalledBytes > 0 {
			return true
		}
		if p.SizeBytes != nil && *p.SizeBytes > 0 {
			return true
		}
	}
	return false
}

// uvProjectEnvironmentDir resolves the project environment the job's uv sync
// materialized. UV_PROJECT_ENVIRONMENT resolves over the job's final
// environment (later entries win), mirroring the environment the child
// process actually receives and the attempt environment guard's own
// effectiveEnvValue semantics. A relative value resolves against workingDir.
// Without the variable, the uv default <workingDir>/.venv applies. The uv
// cache location is deliberately never consulted: cache contents belong to
// no attempt's environment.
func uvProjectEnvironmentDir(workingDir string, envVars []string) string {
	value, home := os.Getenv("UV_PROJECT_ENVIRONMENT"), os.Getenv("HOME")
	for _, entry := range envVars {
		if v, ok := strings.CutPrefix(entry, "UV_PROJECT_ENVIRONMENT="); ok {
			value = v
		} else if v, ok := strings.CutPrefix(entry, "HOME="); ok {
			home = v
		}
	}
	value = strings.TrimSpace(value)
	if value == "" {
		return filepath.Join(workingDir, ".venv")
	}
	if home != "" {
		value = expandHomePath(value, home)
	}
	if !filepath.IsAbs(value) {
		value = filepath.Join(workingDir, value)
	}
	return filepath.Clean(value)
}

// scanInstalledEnvironment reads every dist-info directory in the
// environment's site-packages: METADATA for the canonical name and version,
// RECORD for the sizes of the files the installer recorded. Entries across
// the interpreter versions of one environment are deduplicated by
// (normalized name, version), keeping the largest measurement.
func scanInstalledEnvironment(envDir string) ([]UVPackage, error) {
	sitePackagesDirs, err := filepath.Glob(filepath.Join(envDir, "lib", "python*", "site-packages"))
	if err != nil {
		return nil, fmt.Errorf("glob site-packages under %s: %w", envDir, err)
	}
	if len(sitePackagesDirs) == 0 {
		return nil, fmt.Errorf("project environment %s has no site-packages", envDir)
	}
	sort.Strings(sitePackagesDirs)

	sizes := make(map[uvPkgKey]int64)
	for _, sitePackages := range sitePackagesDirs {
		entries, err := os.ReadDir(sitePackages)
		if err != nil {
			return nil, fmt.Errorf("read site-packages %s: %w", sitePackages, err)
		}
		for _, entry := range entries {
			if !entry.IsDir() || !strings.HasSuffix(entry.Name(), distInfoSuffix) {
				continue
			}
			distInfoDir := filepath.Join(sitePackages, entry.Name())
			name, version, err := distInfoNameVersion(distInfoDir)
			if err != nil {
				return nil, fmt.Errorf("read installed package metadata in %s: %w", envDir, err)
			}
			installed, err := installedBytesFromRecord(sitePackages, distInfoDir)
			if err != nil {
				return nil, fmt.Errorf("size installed package %s %s in %s: %w", name, version, envDir, err)
			}
			key := uvPkgKey{name: normalizePackageName(name), version: version}
			if installed > sizes[key] {
				sizes[key] = installed
			}
		}
	}

	packages := make([]UVPackage, 0, len(sizes))
	for k, installed := range sizes {
		packages = append(packages, UVPackage{
			Name:           k.name,
			Version:        k.version,
			InstalledBytes: installed,
		})
	}
	sort.Slice(packages, func(i, j int) bool {
		if packages[i].Name != packages[j].Name {
			return packages[i].Name < packages[j].Name
		}
		return packages[i].Version < packages[j].Version
	})
	return packages, nil
}

// distInfoNameVersion reads the core metadata Name and Version headers from
// a dist-info METADATA file. Both headers are required: a dist-info without
// them cannot identify what it describes.
func distInfoNameVersion(distInfoDir string) (string, string, error) {
	file, err := os.Open(filepath.Join(distInfoDir, "METADATA"))
	if err != nil {
		return "", "", fmt.Errorf("open METADATA: %w", err)
	}
	defer file.Close()
	headers, err := textproto.NewReader(bufio.NewReader(file)).ReadMIMEHeader()
	if err != nil && err != io.EOF {
		return "", "", fmt.Errorf("read METADATA headers: %w", err)
	}
	name := strings.TrimSpace(headers.Get("Name"))
	version := strings.TrimSpace(headers.Get("Version"))
	if name == "" || version == "" {
		return "", "", fmt.Errorf("%s: METADATA is missing Name or Version", distInfoDir)
	}
	return name, version, nil
}

type uvPkgKey struct {
	name    string
	version string
}

// installedBytesFromRecord sums the sizes of the installed files a package's
// RECORD lists inside sitePackages, measured from disk. RECORD paths are
// relative to site-packages, and rows resolving outside it (for example a
// script under the environment's bin directory) are skipped: those bytes
// belong to the environment, not the package. A RECORD that cannot be read
// or parsed, or that yields no measurable file, is an error — inaccessible
// or malformed evidence must not become a confirmed zero.
func installedBytesFromRecord(sitePackages, distInfoDir string) (int64, error) {
	f, err := os.Open(filepath.Join(distInfoDir, "RECORD"))
	if err != nil {
		return 0, fmt.Errorf("open RECORD: %w", err)
	}
	defer f.Close()

	reader := csv.NewReader(f)
	reader.FieldsPerRecord = -1

	var total int64
	seen := make(map[string]struct{})
	for {
		row, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return 0, fmt.Errorf("parse RECORD: %w", err)
		}
		if len(row) == 0 {
			continue
		}
		relPath := strings.TrimSpace(row[0])
		if relPath == "" {
			continue
		}
		absPath := filepath.Clean(filepath.Join(sitePackages, filepath.FromSlash(relPath)))
		if !isWithinDir(absPath, sitePackages) {
			continue
		}
		if _, ok := seen[absPath]; ok {
			continue
		}
		seen[absPath] = struct{}{}
		info, err := os.Stat(absPath)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return 0, fmt.Errorf("stat installed file %s: %w", absPath, err)
		}
		if info.IsDir() {
			continue
		}
		total += info.Size()
	}
	if total == 0 {
		return 0, fmt.Errorf("RECORD lists no measurable installed files")
	}
	return total, nil
}

func isWithinDir(path, dir string) bool {
	rel, err := filepath.Rel(dir, path)
	if err != nil {
		return false
	}
	if rel == "." {
		return true
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator))
}

// normalizePackageName converts a distribution name to a normalized form
// (PEP 503): lowercase, runs of [-_.] replaced with a single dash.
func normalizePackageName(name string) string {
	name = strings.ToLower(name)
	var b strings.Builder
	prevDash := false
	for _, c := range name {
		if c == '-' || c == '_' || c == '.' {
			if !prevDash {
				b.WriteByte('-')
				prevDash = true
			}
		} else {
			b.WriteRune(c)
			prevDash = false
		}
	}
	return b.String()
}

// collectAndWriteUVManifest collects the attempt's installed-package
// manifest and writes it to the log directory. Used by both single-job and
// queue runners. envVars must be the final environment the job's setup and
// command run with, so the collector reads the attempt's own project
// environment and never the agent process's global state.
func collectAndWriteUVManifest(jobID int64, workingDir, logDir string, envVars []string) {
	manifest, err := CollectUVManifest(workingDir, envVars)
	if err != nil {
		slog.Warn("uv manifest collection failed", "component", "runner", "job_id", jobID, "error", err)
		return
	}
	if manifest == nil {
		return
	}
	if err := WriteUVManifest(logDir, manifest); err != nil {
		slog.Warn("uv manifest write failed", "component", "runner", "job_id", jobID, "error", err)
	} else {
		slog.Debug("collected uv manifest", "component", "runner", "job_id", jobID, "packages", len(manifest.Packages))
	}
}
