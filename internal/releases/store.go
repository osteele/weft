// Package releases owns immutable CLI installations and their immediate rollback.
package releases

import (
	"context"
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/osteele/weft/internal/agentdeploy"
	"golang.org/x/sys/unix"
)

const format = "weft.releases/v1"

// Store uses one lock for publication and alias changes.
type Store struct {
	Root    string
	Aliases []string
	Current string
}

type State struct {
	Format   string   `json:"format"`
	Active   string   `json:"active"`
	Rollback string   `json:"rollback,omitempty"`
	Aliases  []string `json:"aliases"`
	Current  string   `json:"current"`
}

type manifest struct {
	Format       string `json:"format"`
	ID           string `json:"id"`
	SHA256       string `json:"sha256"`
	Size         int64  `json:"size"`
	AgentVersion string `json:"agent_version,omitempty"`
}

func validID(id string) bool {
	if id == "" || id == "." || id == ".." || len(id) > 160 {
		return false
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("._-", c)) {
			return false
		}
	}
	return true
}

func (s *Store) normalizeRoot() error {
	root, err := filepath.Abs(s.Root)
	if err != nil {
		return err
	}
	info, err := os.Lstat(root)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("release root is not a real directory: %s", root)
	}
	s.Root, err = filepath.EvalSymlinks(root)
	return err
}

func (s Store) withLock(create bool, fn func() error) error {
	root, err := filepath.Abs(s.Root)
	if err != nil {
		return err
	}
	info, err := os.Lstat(root)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("release root is not a real directory: %s", root)
	}
	flags := os.O_RDWR | syscall.O_NOFOLLOW
	if create {
		flags |= os.O_CREATE
	}
	lock, err := os.OpenFile(filepath.Join(root, ".lock"), flags, 0o600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return fmt.Errorf("release store is busy: %w", err)
	}
	defer unix.Flock(int(lock.Fd()), unix.LOCK_UN)
	return fn()
}

func (s Store) readState() (State, error) {
	var state State
	data, err := os.ReadFile(filepath.Join(s.Root, "state.json"))
	if err != nil {
		return state, fmt.Errorf("read release ownership (bootstrap with release adopt): %w", err)
	}
	if err := json.Unmarshal(data, &state); err != nil {
		return state, err
	}
	if state.Format != format || !validID(state.Active) || state.Rollback != "" && (!validID(state.Rollback) || state.Rollback == state.Active) {
		return state, fmt.Errorf("release ownership record is invalid")
	}
	if len(state.Aliases) == 0 || !filepath.IsAbs(state.Current) {
		return state, fmt.Errorf("release alias ownership is unknown")
	}
	for _, alias := range state.Aliases {
		if !filepath.IsAbs(alias) {
			return state, fmt.Errorf("release alias ownership is invalid")
		}
	}
	for _, id := range []string{state.Active, state.Rollback} {
		if id != "" {
			if _, err := regularBinary(filepath.Join(s.Root, id, "weft")); err != nil {
				return state, err
			}
		}
	}
	return state, nil
}

func regularBinary(path string) (os.FileInfo, error) {
	parent, err := os.Lstat(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	if !parent.IsDir() || parent.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("release directory is not owned: %s", filepath.Dir(path))
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 || info.Sys().(*syscall.Stat_t).Nlink != 1 {
		return nil, fmt.Errorf("release binary is not a standalone executable: %s", path)
	}
	return info, nil
}

func writeJSON(path string, value any) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".record-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if err := json.NewEncoder(file).Encode(value); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func syncDir(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	return file.Sync()
}

func (s Store) linkTargets(active string) ([]previousLink, error) {
	directory, err := filepath.Abs(filepath.Join(s.Root, active))
	if err != nil {
		return nil, err
	}
	links := make([]previousLink, 0, len(s.Aliases)+1)
	for _, alias := range s.Aliases {
		links = append(links, previousLink{path: alias, target: filepath.Join(directory, "weft")})
	}
	if s.Current != "" {
		links = append(links, previousLink{path: s.Current, target: directory})
	}
	return links, nil
}

func (s Store) checkAliases(active string) error {
	links, err := s.linkTargets(active)
	if err != nil {
		return err
	}
	for _, link := range links {
		wanted, err := filepath.EvalSymlinks(link.target)
		if err != nil {
			return err
		}
		actual, err := filepath.EvalSymlinks(link.path)
		if err != nil || actual != wanted {
			return fmt.Errorf("release ownership is ambiguous at %s; use release adopt with the verified active and rollback versions", link.path)
		}
	}
	return nil
}

type previousLink struct {
	path, target string
	missing      bool
}

// switchTo rolls aliases back on an ordinary failure. A process death between
// alias changes and the ownership record is detected by checkAliases on the
// next install, which refuses until `weft release adopt` settles the observed
// installation. Obsolete releases are collected by `agent-host-sync releases
// gc --tool weft`, not by this package.
func (s Store) switchTo(state State) error {
	var prior []previousLink
	desired, err := s.linkTargets(state.Active)
	if err != nil {
		return err
	}
	for _, link := range desired {
		alias := link.path
		info, err := os.Lstat(alias)
		if errors.Is(err, os.ErrNotExist) {
			prior = append(prior, previousLink{path: alias, missing: true})
			continue
		}
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink == 0 {
			if !info.Mode().IsRegular() {
				return fmt.Errorf("refusing non-executable installation entry %s", alias)
			}
			equal, err := sameContents(alias, link.target)
			if err != nil {
				return err
			}
			if !equal {
				return fmt.Errorf("regular installation %s differs from the explicitly adopted release", alias)
			}
			prior = append(prior, previousLink{path: alias, target: link.target})
			continue
		}
		target, err := os.Readlink(alias)
		if err != nil {
			return err
		}
		prior = append(prior, previousLink{path: alias, target: target})
	}
	changed := 0
	rollback := func(cause error) error {
		for i := changed - 1; i >= 0; i-- {
			old := prior[i]
			if old.missing {
				cause = errors.Join(cause, os.Remove(old.path))
			} else {
				cause = errors.Join(cause, replaceLink(old.path, old.target))
			}
		}
		return cause
	}
	for i, old := range prior {
		if err := os.MkdirAll(filepath.Dir(old.path), 0o755); err != nil {
			return rollback(err)
		}
		if err := replaceLink(old.path, desired[i].target); err != nil {
			return rollback(err)
		}
		changed++
	}
	state.Aliases = s.Aliases
	state.Current = s.Current
	if err := writeJSON(filepath.Join(s.Root, "state.json"), state); err != nil {
		return rollback(err)
	}
	return nil
}

func replaceLink(path, target string) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".link-*")
	if err != nil {
		return err
	}
	name := file.Name()
	if err := file.Close(); err != nil {
		os.Remove(name)
		return err
	}
	if err := os.Remove(name); err != nil {
		return err
	}
	defer os.Remove(name)
	if err := os.Symlink(target, name); err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

// Adopt records explicitly verified legacy deployment order. It never infers
// rollback from directory age, and never deletes a release.
func (s Store) Adopt(active, rollback string) error {
	if err := s.normalizeRoot(); err != nil {
		return err
	}
	if !validID(active) || rollback != "" && (!validID(rollback) || rollback == active) {
		return fmt.Errorf("invalid active/rollback selection")
	}
	return s.withLock(true, func() error {
		for _, id := range []string{active, rollback} {
			if id != "" {
				if err := s.claimLegacyRelease(id); err != nil {
					return err
				}
			}
		}
		return s.switchTo(State{Format: format, Active: active, Rollback: rollback})
	})
}

// Install publishes a prepared CLI/agent identity pair and advances rollback
// only on a new activation. Preparation must finish before entering this store.
func (s Store) Install(ctx context.Context, source string) (string, error) {
	if err := os.MkdirAll(s.Root, 0o755); err != nil {
		return "", err
	}
	if err := s.normalizeRoot(); err != nil {
		return "", err
	}
	var id string
	err := s.withLock(true, func() error {
		statePath := filepath.Join(s.Root, "state.json")
		_, stateErr := os.Lstat(statePath)
		var state State
		if errors.Is(stateErr, os.ErrNotExist) {
			links, err := s.linkTargets("")
			if err != nil {
				return err
			}
			for _, link := range links {
				if _, err := os.Lstat(link.path); !errors.Is(err, os.ErrNotExist) {
					return fmt.Errorf("existing installation requires explicit release adopt: %s", link.path)
				}
			}
			entries, err := os.ReadDir(s.Root)
			if err != nil {
				return err
			}
			for _, entry := range entries {
				if entry.IsDir() && !strings.HasPrefix(entry.Name(), ".publish-") {
					if _, err := ownedRelease(filepath.Join(s.Root, entry.Name())); err != nil {
						return fmt.Errorf("existing releases require explicit release adopt")
					}
				}
			}
			state = State{Format: format}
		} else {
			if stateErr != nil {
				return stateErr
			}
			var err error
			state, err = s.readState()
			if err != nil {
				return err
			}
			recorded := s
			recorded.Aliases = state.Aliases
			recorded.Current = state.Current
			if err := recorded.checkAliases(state.Active); err != nil {
				return err
			}
			for _, alias := range state.Aliases {
				if !slices.Contains(s.Aliases, alias) {
					s.Aliases = append(s.Aliases, alias)
				}
			}
			if s.Current != state.Current {
				return fmt.Errorf("release current-link ownership differs from the installed record")
			}
		}
		var err error
		id, err = s.publishLocked(ctx, source, false)
		if err != nil {
			return err
		}
		if state.Active != id {
			state.Rollback = state.Active
			state.Active = id
		}
		return s.switchTo(state)
	})
	return id, err
}

func (s Store) publishLocked(ctx context.Context, source string, allowMissingIdentity bool) (string, error) {
	input, err := os.Open(source)
	if err != nil {
		return "", err
	}
	defer input.Close()
	before, err := input.Stat()
	if err != nil {
		return "", err
	}
	if !before.Mode().IsRegular() || before.Mode().Perm()&0o111 == 0 {
		return "", fmt.Errorf("source is not an executable")
	}
	identity, err := agentdeploy.PreparedIdentityForExecutable(source)
	if err != nil && !(allowMissingIdentity && errors.Is(err, os.ErrNotExist)) {
		return "", fmt.Errorf("source executable needs verified prepared agent identity: %w", err)
	}
	stage, err := os.MkdirTemp(s.Root, ".publish-*")
	if err != nil {
		return "", err
	}
	defer removeExecutableDirectory(stage)
	if err := writeJSON(filepath.Join(stage, "publish.json"), struct {
		Format string `json:"format"`
	}{format}); err != nil {
		return "", err
	}
	output, err := os.OpenFile(filepath.Join(stage, "weft"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o755)
	if err != nil {
		return "", err
	}
	hash := sha256.New()
	count, copyErr := io.Copy(io.MultiWriter(output, hash), &contextReader{ctx: ctx, reader: input})
	timeErr := os.Chtimes(output.Name(), before.ModTime(), before.ModTime())
	syncErr := output.Sync()
	closeErr := output.Close()
	if err := errors.Join(copyErr, timeErr, syncErr, closeErr); err != nil {
		return "", err
	}
	after, err := input.Stat()
	if err != nil {
		return "", err
	}
	named, err := os.Stat(source)
	if err != nil {
		return "", err
	}
	if count != before.Size() || !os.SameFile(before, after) || !os.SameFile(before, named) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
		return "", fmt.Errorf("source executable changed during publication")
	}
	if identity.Version != "" {
		if err := agentdeploy.RecordPreparedIdentityForExecutable(filepath.Join(stage, "weft"), identity); err != nil {
			return "", err
		}
	}
	var cliDigest [sha256.Size]byte
	hash.Sum(cliDigest[:0])
	// CLI-only identity would collapse agent-only upgrades and destroy rollback.
	var binding [sha256.Size + 1 + 128]byte
	copy(binding[:sha256.Size], cliDigest[:])
	n := copy(binding[sha256.Size+1:], identity.Version)
	releaseDigest := sha256.Sum256(binding[:sha256.Size+1+n])
	id := hex.EncodeToString(releaseDigest[:])
	if err := writeJSON(filepath.Join(stage, "release.json"), manifest{Format: format, ID: id, SHA256: hex.EncodeToString(cliDigest[:]), Size: count, AgentVersion: identity.Version}); err != nil {
		return "", err
	}
	path := filepath.Join(s.Root, id)
	if err := os.Rename(stage, path); err != nil {
		if !errors.Is(err, syscall.EEXIST) && !errors.Is(err, syscall.ENOTEMPTY) {
			return "", err
		}
		body, err := ownedRelease(path)
		if err != nil {
			return "", fmt.Errorf("existing content-addressed release is not owned: %w", err)
		}
		equal, err := sameContents(filepath.Join(stage, "weft"), body)
		if err != nil {
			return "", err
		}
		if !equal {
			return "", fmt.Errorf("content-addressed release collision")
		}
		if identity.Version != "" {
			previous, err := agentdeploy.PreparedIdentityForExecutable(body)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return "", err
			}
			if previous.Version != "" && previous.Version != identity.Version {
				return "", fmt.Errorf("existing release agent identity conflicts with its address")
			}
			for _, target := range previous.Targets {
				if !slices.Contains(identity.Targets, target) {
					identity.Targets = append(identity.Targets, target)
				}
			}
			if err := agentdeploy.RecordPreparedIdentityForExecutable(body, identity); err != nil {
				return "", err
			}
			if err := syncDir(path); err != nil {
				return "", err
			}
		}
	}
	if err := syncDir(s.Root); err != nil {
		return "", err
	}
	return id, nil
}

// BootstrapLegacy imports a verified ordinary go-install executable before its
// aliases are replaced. Versioned stores require explicit known deployment order.
func (s Store) BootstrapLegacy(ctx context.Context, source string) error {
	if err := os.MkdirAll(s.Root, 0o755); err != nil {
		return err
	}
	if err := s.normalizeRoot(); err != nil {
		return err
	}
	return s.withLock(true, func() error {
		if _, err := os.Lstat(filepath.Join(s.Root, "state.json")); !errors.Is(err, os.ErrNotExist) {
			return err
		}
		entries, err := os.ReadDir(s.Root)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if entry.IsDir() && !strings.HasPrefix(entry.Name(), ".publish-") {
				if _, err := ownedRelease(filepath.Join(s.Root, entry.Name())); err != nil {
					return fmt.Errorf("versioned legacy installation requires explicit release adopt")
				}
			}
		}
		id, err := s.publishLocked(ctx, source, true)
		if err != nil {
			return err
		}
		return s.switchTo(State{Format: format, Active: id})
	})
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r *contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}

// ownedRelease excludes symlinks, foreign files, and mutable/hardlinked bodies.
// Legacy releases without this publisher's marker remain operator-owned.
func ownedRelease(path string) (string, error) {
	body := filepath.Join(path, "weft")
	info, err := regularBinary(body)
	if err != nil {
		return "", err
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return "", err
	}
	for _, entry := range entries {
		if !slices.Contains([]string{"weft", "release.json", "weft.agent-version.json", "publish.json"}, entry.Name()) {
			return "", fmt.Errorf("foreign release entry %s", entry.Name())
		}
		fileInfo, err := entry.Info()
		if err != nil {
			return "", err
		}
		if !fileInfo.Mode().IsRegular() || fileInfo.Sys().(*syscall.Stat_t).Nlink != 1 {
			return "", fmt.Errorf("non-owned release entry %s", entry.Name())
		}
	}
	data, err := os.ReadFile(filepath.Join(path, "release.json"))
	if err != nil {
		return "", err
	}
	var record manifest
	if err := json.Unmarshal(data, &record); err != nil {
		return "", err
	}
	if record.Format != format || record.Size != info.Size() || record.ID != filepath.Base(path) || !validID(record.ID) || len(record.SHA256) != 64 {
		return "", fmt.Errorf("invalid release manifest")
	}
	if _, err := hex.DecodeString(record.SHA256); err != nil {
		return "", err
	}
	return body, nil
}

func sameContents(left, right string) (bool, error) {
	var digests [2][sha256.Size]byte
	for i, path := range []string{left, right} {
		file, err := os.Open(path)
		if err != nil {
			return false, err
		}
		hash := sha256.New()
		_, readErr := io.Copy(hash, file)
		closeErr := file.Close()
		if err := errors.Join(readErr, closeErr); err != nil {
			return false, err
		}
		copy(digests[i][:], hash.Sum(nil))
	}
	return digests[0] == digests[1], nil
}

func (s Store) claimLegacyRelease(id string) error {
	path := filepath.Join(s.Root, id)
	if _, err := os.Lstat(filepath.Join(path, "release.json")); err == nil {
		_, err = ownedRelease(path)
		return err
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	body := filepath.Join(path, "weft")
	info, err := regularBinary(body)
	if err != nil {
		return err
	}
	build, err := buildinfo.ReadFile(body)
	if err != nil {
		return err
	}
	if build.Path != "github.com/osteele/weft" {
		return fmt.Errorf("legacy release is not a Weft CLI")
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Name() != "weft" && entry.Name() != "weft.agent-version.json" {
			return fmt.Errorf("foreign entry prevents adopting release %s: %s", id, entry.Name())
		}
		fileInfo, err := entry.Info()
		if err != nil {
			return err
		}
		if !fileInfo.Mode().IsRegular() || fileInfo.Sys().(*syscall.Stat_t).Nlink != 1 {
			return fmt.Errorf("non-owned legacy release entry %s", entry.Name())
		}
	}
	file, err := os.Open(body)
	if err != nil {
		return err
	}
	hash := sha256.New()
	_, readErr := io.Copy(hash, file)
	after, statErr := file.Stat()
	closeErr := file.Close()
	if err := errors.Join(readErr, statErr, closeErr); err != nil {
		return err
	}
	if !os.SameFile(info, after) || info.Size() != after.Size() || !info.ModTime().Equal(after.ModTime()) {
		return fmt.Errorf("legacy executable changed during adoption")
	}
	identity, err := agentdeploy.PreparedIdentityForExecutable(body)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return writeJSON(filepath.Join(path, "release.json"), manifest{Format: format, ID: id, SHA256: hex.EncodeToString(hash.Sum(nil)), Size: info.Size(), AgentVersion: identity.Version})
}
