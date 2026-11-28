package dataloc

import (
	"bufio"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"

	toml "github.com/pelletier/go-toml"
	"golang.org/x/sys/unix"
)

// TorchPin describes the torch version pinned in a project, plus the inferred
// CUDA wheel variant ("cu118", "cu121", ..., "cu128"). Either field can be
// empty if it could not be determined.
type TorchPin struct {
	Version     string // e.g. "2.4.1"
	CudaVariant string // e.g. "cu121"; "" if unknown
}

// TorchRequirement describes a direct torch dependency declaration. It is
// intentionally separate from TorchPin: a range like torch>=2.5 proves the
// project uses torch, but it is not a resolved runtime pin and must not drive
// placement compatibility as if it were one.
type TorchRequirement struct {
	// Spec is the full PEP 440 specifier set, e.g. ">=2.2,<2.7".
	Spec string
	// Version is the first version named in Spec.
	Version string
	Exact   bool
	// Ceiling is the highest torch major.minor release line Spec admits
	// ("2.6" for ">=2.2,<2.7"), or "" when Spec has no upper bound on the
	// release line (">=2.2", "~=2.6", "<3") and can resolve the newest torch.
	Ceiling string
}

// OpenEndedTorchCUDAFloor is the conservative provider CUDA floor for
// script-local torch ranges such as `torch>=2.2`. PEP 723 script environments
// resolve on the worker independently of the project lockfile, so an open range
// can pick the newest known torch CUDA stack.
const OpenEndedTorchCUDAFloor = "13.0"

// ScanTorchPin returns the torch pin for a project rooted at or above dir.
// It prefers uv.lock when present — that is what gets installed — and falls
// back to pyproject.toml. Returns nil if torch is not pinned.
//
// The walk stops at the first directory containing uv.lock or pyproject.toml,
// or when it crosses a filesystem boundary / reaches the filesystem root.
func ScanTorchPin(dir string) *TorchPin {
	root, ok := findProjectRoot(dir)
	if !ok {
		return nil
	}
	if pin := scanUVLock(filepath.Join(root, "uv.lock")); pin != nil {
		return pin
	}
	return scanPyprojectTorchPin(filepath.Join(root, "pyproject.toml"))
}

func findProjectRoot(dir string) (string, bool) {
	if dir == "" {
		return "", false
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", false
	}
	for {
		for _, marker := range []string{"uv.lock", "pyproject.toml"} {
			if _, err := os.Stat(filepath.Join(abs, marker)); err == nil {
				return abs, true
			}
		}
		parent := filepath.Dir(abs)
		if parent == abs {
			return "", false
		}
		abs = parent
	}
}

// ProjectRoot returns the nearest ancestor directory of dir containing
// uv.lock or pyproject.toml. Returns "" if not found. Exported for callers
// outside this package that need the same project-root semantics
// ScanTorchPin uses.
func ProjectRoot(dir string) string {
	root, ok := findProjectRoot(dir)
	if !ok {
		return ""
	}
	return root
}

// ProjectUsesTorch returns true when the project containing dir declares a
// torch-family dependency. It walks up to find pyproject.toml (the same
// root semantics as ScanTorchPin) and does a substring scan. The check is
// intentionally cheap and heuristic — false positives cost a torch
// preflight (~3s) and false negatives skip it. Returns false when no
// project root is found.
func ProjectUsesTorch(dir string) bool {
	root := ProjectRoot(dir)
	if root == "" {
		return false
	}
	for _, name := range []string{"pyproject.toml", "requirements.txt"} {
		path := filepath.Join(root, name)
		f, err := os.Open(path)
		if err != nil {
			continue
		}
		hit := scanFileForTorch(f)
		_ = f.Close()
		if hit {
			return true
		}
	}
	return false
}

func JobUsesTorch(dir, command string) bool {
	return ProjectUsesTorch(dir) || ScriptUsesTorch(dir, command)
}

// JobUsesTorchForEnvironment scopes JobUsesTorch to the environments the
// command can actually import. The project torch pin binds only when
// projectEnvImportable; a PEP 723 script environment — resolved by uv itself
// on the worker, whatever setup ran — binds regardless. Callers pass
// projectEnvImportable=false for a job that declared it owns its environment
// (setup policy "none") whose command cannot be shown to run project Python:
// the inspected project's torch pin is then data for that job, not a
// requirement (wb233).
func JobUsesTorchForEnvironment(dir, command string, projectEnvImportable bool) bool {
	if projectEnvImportable {
		return JobUsesTorch(dir, command)
	}
	return ScriptUsesTorch(dir, command)
}

// CUDAProjectPackages are Python packages with large Linux CUDA wheels. A
// pyproject.toml that mentions any of these is treated as a CUDA-using project
// for image-selection and disk-estimation purposes. Both consumers share this
// list so the two decisions cannot disagree about the same pyproject.
var CUDAProjectPackages = []string{
	"torch", "torchvision", "torchaudio",
	"nvidia-cublas", "nvidia-cuda-cupti", "nvidia-cuda-nvrtc",
	"nvidia-cuda-runtime", "nvidia-cudnn", "nvidia-cufft",
	"nvidia-curand", "nvidia-cusolver", "nvidia-cusparse",
	"nvidia-nccl", "nvidia-nvjitlink", "nvidia-nvtx",
	"jax", "jaxlib", "tensorflow", "vllm", "sglang", "lmcache",
}

// ProjectHasCUDAPackages reports whether the project containing dir declares
// any CUDA package in its pyproject.toml. It walks up to the project root so
// subdirectories resolve to the same project env as ScanTorchPin.
func ProjectHasCUDAPackages(dir string) bool {
	root := ProjectRoot(dir)
	if root == "" {
		return false
	}
	return PyprojectHasCUDAPackages(filepath.Join(root, "pyproject.toml"))
}

// PyprojectHasCUDAPackages scans one pyproject.toml for references to CUDA
// packages. Uses substring line scanning rather than full TOML parsing, which
// biases toward over-estimation (safe for disk sizing).
func PyprojectHasCUDAPackages(path string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.ToLower(scanner.Text())
		for _, pkg := range CUDAProjectPackages {
			if strings.Contains(line, pkg) {
				return true
			}
		}
	}
	return false
}

func torchFamilyDepName(name string) bool {
	n := strings.ToLower(strings.TrimSpace(name))
	return strings.Contains(n, "torch") || strings.Contains(n, "pytorch")
}

// HasUVLock reports whether the project containing dir has a uv.lock at
// its root. Walks upward to match ScanTorchPin's semantics — calling
// hasUVLock on a subdir of a uv-managed project should still return true.
func HasUVLock(dir string) bool {
	root := ProjectRoot(dir)
	if root == "" {
		return false
	}
	_, err := os.Stat(filepath.Join(root, "uv.lock"))
	return err == nil
}

// ScanPyprojectTorchRequirement returns the direct torch requirement from the
// nearest pyproject.toml, if present. Unlike ScanTorchPin, it does not consider
// uv.lock and it returns non-exact ranges so callers can reject unlocked cloud
// submissions before they resolve a different CUDA stack on the rental.
func ScanPyprojectTorchRequirement(dir string) *TorchRequirement {
	root := ProjectRoot(dir)
	if root == "" {
		return nil
	}
	return scanPyprojectTorchRequirement(filepath.Join(root, "pyproject.toml"))
}

func scanFileForTorch(f *os.File) bool {
	const maxLines = 500
	scanner := bufio.NewScanner(f)
	for i := 0; i < maxLines && scanner.Scan(); i++ {
		line := strings.ToLower(scanner.Text())
		if strings.Contains(line, "torch") || strings.Contains(line, "pytorch") {
			return true
		}
	}
	return false
}

// uvLockTorchHeader matches the start of the [[package]] block for torch.
var (
	uvLockNameRe         = regexp.MustCompile(`^name\s*=\s*"([^"]+)"`)
	uvLockVersionRe      = regexp.MustCompile(`^version\s*=\s*"([^"]+)"`)
	uvLockWhlCudaRe      = regexp.MustCompile(`/whl/(cu\d+)\b`)
	cudaRuntimeVersionRe = regexp.MustCompile(`^(\d+)\.(\d+)\.`)
	// cudaRuntimePackageRe matches uv.lock package names that ship native CUDA
	// runtime libraries bundled with a PyTorch wheel (the nvidia-*-cuNN family,
	// e.g. nvidia-cusparse-cu12, nvidia-nvjitlink-cu13). Pure-Python nvidia
	// packages such as nvidia-ml-py have no -cuNN suffix and do not match. The
	// suffix is left open (\d+) so CUDA 13+ stacks are recognized too.
	cudaRuntimePackageRe = regexp.MustCompile(`^nvidia-.+-cu\d+$`)
	// cudaToolkitVersionedNvidiaRe matches the nvidia-*-cuNN runtime packages
	// whose own PyPI version tracks the CUDA toolkit major.minor (cublas,
	// cusparse, nvjitlink, ...), which scanUVLock reads to infer a torch CUDA
	// variant. The -cuNN suffix is deliberately open so CUDA 13+ stacks
	// (nvidia-*-cu13) are recognized, not just the cu12 family. NCCL, cuDNN,
	// nvtx, and nvidia-ml-py are excluded: their versions do not track the CUDA
	// toolkit version, so reading them would infer a bogus variant.
	cudaToolkitVersionedNvidiaRe = regexp.MustCompile(
		`^nvidia-(?:cublas|cuda-cupti|cuda-nvrtc|cuda-runtime|cufft|curand|cusolver|cusparse|nvjitlink)-cu\d+$`)
)

// extraReusablePackages names non-nvidia packages that a PyTorch base image
// also provides bundled with its torch.
var extraReusablePackages = map[string]bool{
	"triton":         true,
	"pytorch-triton": true,
}

// torchImageBundledPackages are the torch packages a PyTorch base image
// provides directly.
var torchImageBundledPackages = []string{"torch", "torchaudio", "torchvision"}

// CUDAVariantVersion converts a torch CUDA wheel tag such as "cu128" or
// "cu121" to a provider CUDA version floor such as "12.8" or "12.1".
func CUDAVariantVersion(cudaVariant string) string {
	cu := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(cudaVariant)), "cu")
	if len(cu) < 3 {
		return ""
	}
	major := cu[:len(cu)-1]
	minor := cu[len(cu)-1:]
	for _, r := range major + minor {
		if r < '0' || r > '9' {
			return ""
		}
	}
	return major + "." + minor
}

// TorchMinCUDAVersion returns the provider CUDA compatibility floor implied by
// the project's pinned torch/CUDA packages.
func TorchMinCUDAVersion(dir string) string {
	pin := ScanTorchPin(dir)
	if pin == nil {
		return ""
	}
	return CUDAVariantVersion(pin.CudaVariant)
}

// CUDAFamilyFloor converts a torch CUDA wheel tag such as "cu128" to the
// CUDA *family* compatibility floor: "12.0" for cu12x, "11.0" for cu11x,
// "13.0" for cu13x. Pip wheels bundle the CUDA user-mode runtime and run on
// any same-major driver under CUDA minor-version compatibility, so the host
// floor implied by a pip-installed torch is the family base, not the wheel's
// exact toolkit version. (Exact toolkit floors remain appropriate for
// image-label-derived requirements, where the host's toolkit must match.)
func CUDAFamilyFloor(cudaVariant string) string {
	exact := CUDAVariantVersion(cudaVariant)
	if exact == "" {
		return ""
	}
	major, _, _ := strings.Cut(exact, ".")
	return major + ".0"
}

// supportedUVLockVersion is the uv.lock format version ReadImageTorchLock
// understands. Another format is unknown evidence.
const supportedUVLockVersion = 1

var (
	// cudaRuntimeLibraryRe matches the NVIDIA CUDA runtime library package,
	// whose version is the CUDA toolkit release it ships ("12.8.90").
	cudaRuntimeLibraryRe = regexp.MustCompile(`^nvidia-cuda-runtime-cu\d+$`)
	torchLocalCUDARe     = regexp.MustCompile(`^cu\d+$`)
)

// LockedImagePackage is one uv.lock package that a PyTorch image also
// provides.
type LockedImagePackage struct {
	Version string
	// TorchBuild marks the torch family (torch, torchvision, torchaudio). A
	// PyPI version of these omits the CUDA build that an image's local
	// version label ("+cu128") names.
	TorchBuild bool
}

// ImageTorchLock is strict uv.lock evidence for reusing a PyTorch image's
// installed packages instead of installing locked ones. Unlike ScanTorchPin,
// a placement heuristic, it never falls back to pyproject.toml and never
// picks one of several candidate entries.
type ImageTorchLock struct {
	// Packages maps every lock-listed package an image provides with its
	// torch — torch, torchvision, torchaudio, nvidia-*-cuNN runtime libraries,
	// and triton — to its single resolved entry. Reusing the image omits
	// exactly these packages from installation.
	Packages map[string]LockedImagePackage
	// CUDAVariant is the one CUDA wheel variant ("cu128") the lock names for
	// torch through its local version label, its wheel index, or the CUDA
	// runtime library version; "" when the lock names none.
	CUDAVariant string
}

// ReadImageTorchLock reads the uv.lock at uvLockPath as positive evidence of
// the packages a locked sync installs in place of image-provided ones. It
// returns an error instead of a guess when that evidence is not unique: a
// missing, unreadable, or malformed lock; an unsupported lock format; no
// torch entry; an image-provided package with several entries or with
// fork-specific resolution markers; an image-provided package that does not
// come from a supported canonical registry (requireCanonicalRegistry); or
// conflicting CUDA variants for torch. It does not evaluate markers, so a
// package that is locked but inactive on the image platform still has to be
// provided by the image.
func ReadImageTorchLock(uvLockPath string) (*ImageTorchLock, error) {
	data, err := os.ReadFile(uvLockPath)
	if err != nil {
		return nil, fmt.Errorf("read uv.lock: %w", err)
	}
	tree, err := toml.LoadBytes(data)
	if err != nil {
		return nil, fmt.Errorf("parse uv.lock: %w", err)
	}
	if version, _ := tree.Get("version").(int64); version != supportedUVLockVersion {
		return nil, fmt.Errorf("uv.lock format version %v is not the supported version %d", tree.Get("version"), supportedUVLockVersion)
	}
	entries, _ := tree.Get("package").([]*toml.Tree)
	lock := &ImageTorchLock{Packages: map[string]LockedImagePackage{}}
	var torch *toml.Tree
	for _, entry := range entries {
		name, _ := entry.Get("name").(string)
		name = strings.ToLower(strings.TrimSpace(name))
		if !imageProvidedPackage(name) {
			continue
		}
		if _, duplicate := lock.Packages[name]; duplicate {
			return nil, fmt.Errorf("uv.lock resolves %s more than once", name)
		}
		if markers, _ := entry.Get("resolution-markers").([]interface{}); len(markers) > 0 {
			return nil, fmt.Errorf("uv.lock resolves %s only for some resolution forks", name)
		}
		if err := requireCanonicalRegistry(name, entry); err != nil {
			return nil, err
		}
		version, _ := entry.Get("version").(string)
		if version = strings.TrimSpace(version); version == "" {
			return nil, fmt.Errorf("uv.lock entry for %s has no version", name)
		}
		lock.Packages[name] = LockedImagePackage{Version: version, TorchBuild: slices.Contains(torchImageBundledPackages, name)}
		if name == "torch" {
			torch = entry
		}
	}
	if torch == nil {
		return nil, errors.New("uv.lock does not resolve torch")
	}
	variant, err := lockedTorchCUDAVariant(torch, lock.Packages)
	if err != nil {
		return nil, err
	}
	lock.CUDAVariant = variant
	return lock, nil
}

func imageProvidedPackage(name string) bool {
	return slices.Contains(torchImageBundledPackages, name) || cudaRuntimePackageRe.MatchString(name) || extraReusablePackages[name]
}

// lockedTorchCUDAVariant collects every CUDA variant the lock states for
// torch and requires them to agree.
func lockedTorchCUDAVariant(torch *toml.Tree, packages map[string]LockedImagePackage) (string, error) {
	variants := map[string]bool{}
	if _, local, ok := strings.Cut(strings.ToLower(packages["torch"].Version), "+"); ok && torchLocalCUDARe.MatchString(local) {
		variants[local] = true
	}
	for _, raw := range uvLockEntryURLs(torch) {
		if m := uvLockWhlCudaRe.FindStringSubmatch(raw); m != nil {
			variants[m[1]] = true
		}
	}
	for name, pkg := range packages {
		if !cudaRuntimeLibraryRe.MatchString(name) {
			continue
		}
		if m := cudaRuntimeVersionRe.FindStringSubmatch(pkg.Version); m != nil {
			variants["cu"+m[1]+m[2]] = true
		}
	}
	found := make([]string, 0, len(variants))
	for variant := range variants {
		found = append(found, variant)
	}
	slices.Sort(found)
	switch len(found) {
	case 0:
		return "", nil
	case 1:
		return found[0], nil
	}
	return "", fmt.Errorf("uv.lock names conflicting CUDA variants for torch: %s", strings.Join(found, ", "))
}

// uvLockEntryURLs returns the index and artifact URLs of one uv.lock package
// entry.
func uvLockEntryURLs(entry *toml.Tree) []string {
	var urls []string
	if source, ok := entry.Get("source").(*toml.Tree); ok {
		for _, key := range []string{"registry", "url"} {
			if s, ok := source.Get(key).(string); ok {
				urls = append(urls, s)
			}
		}
	}
	for _, artifact := range uvLockEntryArtifacts(entry) {
		if s, ok := artifact.Get("url").(string); ok {
			urls = append(urls, s)
		}
	}
	return urls
}

// uvLockEntryArtifacts returns the sdist and wheel tables of one uv.lock
// package entry.
func uvLockEntryArtifacts(entry *toml.Tree) []*toml.Tree {
	// go-toml v1 decodes arrays of inline tables as []*toml.Tree, not []interface{}.
	wheels, _ := entry.Get("wheels").([]*toml.Tree)
	sdist, ok := entry.Get("sdist").(*toml.Tree)
	if !ok {
		return wheels
	}
	artifacts := make([]*toml.Tree, 1, len(wheels)+1)
	artifacts[0] = sdist
	return append(artifacts, wheels...)
}

// Supported image-reuse origins. An image distribution carries a name and a
// version, never the identity of the artifact it was installed from, so the
// version is evidence of the locked artifact only where one canonical
// publisher assigns versions: PyPI (https://pypi.org/simple, files on
// https://files.pythonhosted.org/packages/) and a PyTorch CUDA wheel index
// (https://download.pytorch.org/whl/cuNNN, files under that same variant
// directory). Every other origin — a private registry
// or mirror, a local find-links directory, a nightly index, a direct URL, a
// local wheel or project, an editable or virtual package, git — can publish a
// different artifact under the same name and version, so it is not proof that
// the image provides the locked artifact.
var pytorchCUDAIndexPathRe = regexp.MustCompile(`^/whl/cu\d+$`)

// requireCanonicalRegistry returns an error unless the uv.lock entry for the
// image-provided package name resolves from a supported canonical registry
// and every artifact it lists is served from that registry's file host.
func requireCanonicalRegistry(name string, entry *toml.Tree) error {
	source, ok := entry.Get("source").(*toml.Tree)
	if !ok {
		return fmt.Errorf("uv.lock entry for %s names no source", name)
	}
	if kinds := source.Keys(); len(kinds) != 1 || kinds[0] != "registry" {
		slices.Sort(kinds)
		return fmt.Errorf("uv.lock resolves %s from a %s source, not a package registry", name, strings.Join(kinds, "+"))
	}
	registry, _ := source.Get("registry").(string)
	host, pathPrefix, ok := canonicalRegistryFiles(registry)
	if !ok {
		return fmt.Errorf("uv.lock resolves %s from registry %q, not PyPI or a PyTorch CUDA index", name, registry)
	}
	for _, artifact := range uvLockEntryArtifacts(entry) {
		raw, _ := artifact.Get("url").(string)
		u, err := url.Parse(raw)
		if err != nil || !canonicalHTTPS(u, host) || artifact.Has("path") || artifact.Has("filename") {
			return fmt.Errorf("uv.lock lists a %s artifact outside %s registry files", name, registry)
		}
		if !strings.HasPrefix(u.EscapedPath(), pathPrefix) {
			return fmt.Errorf("uv.lock lists %s artifact %q outside %s registry files", name, raw, registry)
		}
	}
	return nil
}

// canonicalRegistryFiles returns the file host and path prefix of a
// supported canonical registry URL.
func canonicalRegistryFiles(registry string) (host, pathPrefix string, ok bool) {
	u, err := url.Parse(registry)
	if err != nil || (!canonicalHTTPS(u, "pypi.org") && !canonicalHTTPS(u, "download.pytorch.org")) {
		return "", "", false
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return "", "", false
	}
	path := strings.TrimSuffix(u.EscapedPath(), "/")
	switch {
	case u.Host == "pypi.org" && path == "/simple":
		return "files.pythonhosted.org", "/packages/", true
	case u.Host == "download.pytorch.org" && pytorchCUDAIndexPathRe.MatchString(path):
		return "download.pytorch.org", path + "/", true
	}
	return "", "", false
}

// canonicalHTTPS reports whether u is an https URL on exactly host, without
// credentials or an explicit port.
func canonicalHTTPS(u *url.URL, host string) bool {
	return u.Scheme == "https" && u.User == nil && u.Host == host && !u.ForceQuery && u.Opaque == ""
}

// UVNoInstallPackageFlags renders a ` --no-install-package <name>` flag for
// each package, ready to append to a `uv sync` command. Returns "" for an
// empty list.
func UVNoInstallPackageFlags(pkgs []string) string {
	var b strings.Builder
	for _, pkg := range pkgs {
		b.WriteString(" --no-install-package ")
		b.WriteString(pkg)
	}
	return b.String()
}

// uvLockScanCache memoizes scanUVLock by lockfile identity. Placement resolves
// constraints for every queued job several times per autopilot pass, and each
// resolution would otherwise re-read and re-scan the project lockfile, which
// for a large project is close to a megabyte.
var uvLockScanCache = struct {
	sync.Mutex
	entries map[string]uvLockScanEntry
}{entries: map[string]uvLockScanEntry{}}

type uvLockScanEntry struct {
	identity lockfileIdentity
	pin      *TorchPin
}

// lockfileIdentity changes whenever the file at a path is replaced or
// rewritten: a replacement has a new inode, and any write or metadata change
// advances the inode change time, which ordinary tools cannot set back.
// Size and modification time alone are not enough: a timestamp-preserving
// copy of equal-length contents keeps both.
type lockfileIdentity struct {
	dev, ino   uint64
	size       int64
	mtime      unix.Timespec
	changeTime unix.Timespec
}

func statLockfileIdentity(path string) (lockfileIdentity, error) {
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		return lockfileIdentity{}, err
	}
	return lockfileIdentity{
		dev:        uint64(st.Dev),
		ino:        uint64(st.Ino),
		size:       st.Size,
		mtime:      st.Mtim,
		changeTime: st.Ctim,
	}, nil
}

// scanUVLock scans uv.lock for a torch pin. Returns nil if the file is missing
// or torch is not present. A result is reused while the file's identity
// (lockfileIdentity) is unchanged.
func scanUVLock(path string) *TorchPin {
	identity, err := statLockfileIdentity(path)
	if err != nil {
		return nil
	}
	uvLockScanCache.Lock()
	entry, ok := uvLockScanCache.entries[path]
	uvLockScanCache.Unlock()
	if ok && entry.identity == identity {
		return cloneTorchPin(entry.pin)
	}
	pin := scanUVLockFile(path)
	uvLockScanCache.Lock()
	uvLockScanCache.entries[path] = uvLockScanEntry{identity: identity, pin: cloneTorchPin(pin)}
	uvLockScanCache.Unlock()
	return pin
}

func cloneTorchPin(pin *TorchPin) *TorchPin {
	if pin == nil {
		return nil
	}
	copied := *pin
	return &copied
}

func scanUVLockFile(path string) *TorchPin {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}

	var (
		torchVersion   string
		cudaFromWheel  string
		cudaFromNvidia string
		curName        string
		curVersion     string
		inPackageBlock bool
	)

	flush := func() {
		switch curName {
		case "torch":
			if curVersion != "" && torchVersion == "" {
				torchVersion = curVersion
			}
		default:
			if cudaToolkitVersionedNvidiaRe.MatchString(curName) {
				if m := cudaRuntimeVersionRe.FindStringSubmatch(curVersion); m != nil {
					cu := "cu" + m[1] + m[2]
					if cu > cudaFromNvidia {
						cudaFromNvidia = cu
					}
				}
			}
		}
		curName = ""
		curVersion = ""
	}

	for _, line := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "[[package]]" {
			flush()
			inPackageBlock = true
			continue
		}
		if !inPackageBlock {
			continue
		}
		if strings.HasPrefix(trimmed, "[") {
			// New section (e.g. [package.metadata]) — ignore but keep current
			// curName/curVersion until next [[package]] flush.
			continue
		}
		if m := uvLockNameRe.FindStringSubmatch(trimmed); m != nil {
			curName = m[1]
			continue
		}
		if curName == "torch" || cudaToolkitVersionedNvidiaRe.MatchString(curName) {
			if m := uvLockVersionRe.FindStringSubmatch(trimmed); m != nil && curVersion == "" {
				curVersion = m[1]
			}
		}
		if curName == "torch" && cudaFromWheel == "" {
			if m := uvLockWhlCudaRe.FindStringSubmatch(trimmed); m != nil {
				cudaFromWheel = m[1]
			}
		}
	}
	flush()

	if torchVersion == "" {
		return nil
	}
	pin := &TorchPin{Version: torchVersion}
	switch {
	case cudaFromWheel != "":
		pin.CudaVariant = cudaFromWheel
	case cudaFromNvidia != "":
		pin.CudaVariant = cudaFromNvidia
	}
	return pin
}

// scanPyprojectTorchPin extracts an exact torch pin from pyproject.toml. It
// looks at [project.dependencies] and [tool.uv] index URLs. Non-exact ranges
// such as "torch>=2.5" are deliberately not pins: an unlocked resolver can
// choose a newer CUDA wheel than the lower bound implies.
func scanPyprojectTorchPin(path string) *TorchPin {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	tree, err := toml.Load(string(data))
	if err != nil {
		return nil
	}

	req := torchRequirementFromDeps(tree)
	if req == nil || !req.Exact || req.Version == "" {
		return nil
	}

	cuda := ""
	if t := tree.Get("tool.uv"); t != nil {
		if ut, ok := t.(*toml.Tree); ok {
			cuda = cudaVariantFromUvTree(ut)
		}
	}
	return &TorchPin{Version: req.Version, CudaVariant: cuda}
}

func scanPyprojectTorchRequirement(path string) *TorchRequirement {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	tree, err := toml.Load(string(data))
	if err != nil {
		return nil
	}
	return torchRequirementFromDeps(tree)
}

func torchRequirementFromDeps(tree *toml.Tree) *TorchRequirement {
	candidates := [][]string{
		{"project", "dependencies"},
		{"dependency-groups", "dev"},
		{"tool", "poetry", "dependencies"},
	}
	for _, path := range candidates {
		v := tree.GetPath(path)
		if v == nil {
			continue
		}
		switch deps := v.(type) {
		case []interface{}:
			for _, item := range deps {
				if s, ok := item.(string); ok {
					if req := parseTorchRequirementString(s); req != nil {
						return req
					}
				}
			}
		case *toml.Tree:
			// poetry-style: { torch = "^2.4.1" }
			if raw := deps.Get("torch"); raw != nil {
				if s, ok := raw.(string); ok {
					if req := parseTorchRequirementString("torch " + s); req != nil {
						return req
					}
				}
			}
		}
	}
	return nil
}

var (
	pep508TorchRe  = regexp.MustCompile(`^\s*torch(?:\[[^\]]*\])?\s*([<>=!~]=?[^;]*)`)
	versionTokenRe = regexp.MustCompile(`(\d+(?:\.\d+){0,2})`)
	releaseRe      = regexp.MustCompile(`^\d+(?:\.\d+)*`)
)

// extractTorchVersionString parses a single requirement string. It handles
// both "torch==2.4.1" and the poetry/uv-style "torch ^2.4.1". The returned
// string is the bare version (no operator, no local +cu suffix).
func extractTorchVersionString(req string) string {
	parsed := parseTorchRequirementString(req)
	if parsed == nil {
		return ""
	}
	return parsed.Version
}

func parseTorchRequirementString(req string) *TorchRequirement {
	if !strings.HasPrefix(strings.ToLower(strings.TrimSpace(req)), "torch") {
		return nil
	}
	m := pep508TorchRe.FindStringSubmatch(req)
	if m == nil {
		// Allow "torch ^2.4.1" or "torch 2.4.1" forms by stripping the leading
		// name token and re-extracting a version.
		fields := strings.Fields(req)
		if len(fields) >= 2 {
			if v := versionTokenRe.FindString(fields[1]); v != "" {
				return &TorchRequirement{
					Spec:    fields[1],
					Version: v,
					Exact:   !strings.HasPrefix(fields[1], "^") && !strings.HasPrefix(fields[1], "~"),
				}
			}
		}
		return &TorchRequirement{Spec: strings.TrimSpace(req)}
	}
	spec := strings.TrimSpace(m[1])
	return &TorchRequirement{
		Spec:    spec,
		Version: versionTokenRe.FindString(spec),
		Exact:   strings.HasPrefix(spec, "==") && !strings.HasPrefix(spec, "==="),
		Ceiling: torchSpecCeiling(spec),
	}
}

// releaseLineKey is a torch major.minor release line.
type releaseLineKey struct{ maj, min int }

func (l releaseLineKey) less(o releaseLineKey) bool {
	return l.maj < o.maj || (l.maj == o.maj && l.min < o.min)
}

// torchSpecCeiling returns the highest major.minor release line a PEP 440
// specifier set admits. It returns "" when no clause bounds the release line
// from above, and when no line between the set's lower and upper bounds
// survives its wildcard exclusions (`!=2.7.*`), so an excluded or unsatisfiable
// line is never reported. Clauses are AND-combined.
func torchSpecCeiling(spec string) string {
	var ceiling, floor releaseLineKey
	bounded := false
	excludedLines := map[releaseLineKey]bool{}
	excludedMajors := map[int]bool{}
	raiseFloor := func(maj, min int, ok bool) {
		if l := (releaseLineKey{maj, min}); ok && floor.less(l) {
			floor = l
		}
	}
	lowerCeiling := func(maj, min int, ok bool) {
		if l := (releaseLineKey{maj, min}); ok && (!bounded || l.less(ceiling)) {
			ceiling, bounded = l, true
		}
	}
	for _, part := range strings.Split(spec, ",") {
		m := specOpRe.FindStringSubmatch(strings.TrimSpace(part))
		if m == nil {
			continue
		}
		op, ver := m[1], stripLocal(m[2])
		wildcard := strings.HasSuffix(ver, ".*")
		ver = strings.TrimSuffix(ver, ".*")
		switch op {
		case "==", "===":
			raiseFloor(releaseLine(ver))
			// "==2.*" admits every 2.x line, leaving the ceiling open.
			if !wildcard || strings.Contains(ver, ".") {
				lowerCeiling(releaseLine(ver))
			}
		case ">=", ">":
			raiseFloor(releaseLine(ver))
		case "<=":
			lowerCeiling(releaseLine(ver))
		case "<":
			lowerCeiling(lineBelow(ver))
		case "~=":
			raiseFloor(releaseLine(ver))
			if upper := compatibleReleaseUpperBound(ver); upper != "" {
				lowerCeiling(lineBelow(upper))
			}
		case "!=":
			// Only a wildcard exclusion removes whole release lines; "!=2.7.0"
			// leaves the rest of the 2.7 line admitted.
			if !wildcard {
				continue
			}
			switch parts := releaseParts(ver); len(parts) {
			case 1:
				excludedMajors[parts[0]] = true
			case 2:
				excludedLines[releaseLineKey{parts[0], parts[1]}] = true
			}
		}
	}
	if !bounded {
		return ""
	}
	for line := ceiling; !line.less(floor); line.min-- {
		if excludedMajors[line.maj] {
			// The highest admitted minor of an earlier major is unknown.
			return ""
		}
		if !excludedLines[line] {
			return strconv.Itoa(line.maj) + "." + strconv.Itoa(line.min)
		}
		if line.min == 0 {
			return ""
		}
	}
	return ""
}

// releaseLine returns the major.minor line containing version v ("2.6.3" ->
// 2.6; "2" -> 2.0).
func releaseLine(v string) (maj, min int, ok bool) {
	parts := releaseParts(v)
	if len(parts) == 0 {
		return 0, 0, false
	}
	if len(parts) == 1 {
		return parts[0], 0, true
	}
	return parts[0], parts[1], true
}

// lineBelow returns the highest major.minor line containing a release strictly
// below v. "<2.7" admits the 2.6 line; "<2.7.1" admits 2.7.0. "<3" and "<3.0"
// admit every 2.x release, which leaves the line open.
func lineBelow(v string) (maj, min int, ok bool) {
	parts := releaseParts(v)
	if len(parts) == 0 {
		return 0, 0, false
	}
	for i := 2; i < len(parts); i++ {
		if parts[i] != 0 {
			return releaseLine(v)
		}
	}
	if len(parts) < 2 || parts[1] == 0 {
		return 0, 0, false
	}
	return parts[0], parts[1] - 1, true
}

// releaseParts parses the numeric release segment of a PEP 440 version,
// ignoring pre/post/dev suffixes.
func releaseParts(v string) []int {
	rel := releaseRe.FindString(strings.TrimSpace(v))
	if rel == "" {
		return nil
	}
	fields := strings.Split(rel, ".")
	out := make([]int, len(fields))
	for i, f := range fields {
		n, err := strconv.Atoi(f)
		if err != nil {
			return nil
		}
		out[i] = n
	}
	return out
}

// cudaVariantFromUvTree returns the cuXXX tag implied by [tool.uv] settings,
// either via an index/extra-index URL or a [tool.uv.sources] entry.
func cudaVariantFromUvTree(ut *toml.Tree) string {
	check := func(s string) string {
		if m := uvLockWhlCudaRe.FindStringSubmatch(s); m != nil {
			return m[1]
		}
		return ""
	}
	if v, ok := ut.Get("index-url").(string); ok {
		if cu := check(v); cu != "" {
			return cu
		}
	}
	if extras, ok := ut.Get("extra-index-url").([]interface{}); ok {
		for _, e := range extras {
			if s, ok := e.(string); ok {
				if cu := check(s); cu != "" {
					return cu
				}
			}
		}
	}
	if v, ok := ut.Get("extra-index-url").(string); ok {
		if cu := check(v); cu != "" {
			return cu
		}
	}
	return ""
}
