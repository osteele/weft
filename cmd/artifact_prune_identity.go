package cmd

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/r2"
)

// A proof is deliberately tied to both the candidate and one independently
// recoverable copy. Catalog metadata alone is never a proof of content.
type pruneRecoveryProof struct {
	candidateInfo fs.FileInfo
	candidateHash [sha256.Size]byte
	parents       []pruneParentIdentity
	localPath     string
	localInfo     fs.FileInfo
	objectKey     string
	objectSize    int64
	objectETag    string
	rehashRemote  bool
}

type pruneParentIdentity struct {
	name string
	info fs.FileInfo
}

type pruneVerifier struct {
	root       *os.Root
	store      pruneObjectStore
	scopeRoot  string
	scopeInfo  fs.FileInfo
	allScopes  []string
	scopeInfos []fs.FileInfo
	buffer     []byte
	sha        hash.Hash
	md5        hash.Hash
}

func newPruneVerifier(store pruneObjectStore, scopeRoot string, allScopeRoots []string) (*pruneVerifier, error) {
	// The store is carried with the verifier rather than the proof: a preview
	// never holds open a remote connection, and apply can make fresh checks.
	root, err := os.OpenRoot(scopeRoot)
	if err != nil {
		return nil, fmt.Errorf("open prune scope %s: %w", scopeRoot, err)
	}
	info, err := root.Stat(".")
	if err != nil {
		root.Close()
		return nil, fmt.Errorf("stat prune scope %s: %w", scopeRoot, err)
	}
	scopes := allScopeRoots
	if !slices.Contains(scopes, scopeRoot) {
		scopes = append(slices.Clone(scopes), scopeRoot)
	}
	resolved := make([]string, 0, len(scopes))
	scopeInfos := make([]fs.FileInfo, 0, len(scopes))
	for _, scope := range scopes {
		path, err := pruneResolvedScope(scope)
		if err != nil {
			root.Close()
			return nil, fmt.Errorf("resolve prune scope %s: %w", scope, err)
		}
		scopeInfo, err := os.Stat(path)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			root.Close()
			return nil, fmt.Errorf("stat prune scope %s: %w", scope, err)
		}
		resolved = append(resolved, path)
		scopeInfos = append(scopeInfos, scopeInfo)
	}
	return &pruneVerifier{
		root: root, scopeRoot: filepath.Clean(scopeRoot), scopeInfo: info,
		allScopes: resolved, scopeInfos: scopeInfos, buffer: make([]byte, 128*1024), sha: sha256.New(), md5: md5.New(),
		store: store,
	}, nil
}

// Old job records can name projects that no longer exist. Resolve the longest
// existing ancestor so those names still protect a subsequently recreated
// directory without preventing pruning in an unrelated project.
func pruneResolvedScope(scope string) (string, error) {
	scope = filepath.Clean(scope)
	for parent := scope; ; parent = filepath.Dir(parent) {
		resolved, err := filepath.EvalSymlinks(parent)
		if err == nil {
			rel, err := filepath.Rel(parent, scope)
			if err != nil {
				return "", err
			}
			return filepath.Join(resolved, rel), nil
		}
		if !errors.Is(err, os.ErrNotExist) || parent == filepath.Dir(parent) {
			return "", err
		}
	}
}

func (v *pruneVerifier) Close() error { return v.root.Close() }

func (v *pruneVerifier) relative(candidate localPruneCandidate) (string, error) {
	rel, ok := normalizeLocalRelPath(candidate.RelPath)
	if !ok || rel != filepath.ToSlash(candidate.RelPath) || filepath.Clean(candidate.AbsPath) != filepath.Join(v.scopeRoot, filepath.FromSlash(rel)) {
		return "", fmt.Errorf("candidate is not within prune scope: %q", candidate.AbsPath)
	}
	return filepath.FromSlash(rel), nil
}

func (v *pruneVerifier) checkScope() error {
	current, err := os.Stat(v.scopeRoot)
	if err != nil {
		return err
	}
	if !os.SameFile(v.scopeInfo, current) {
		return fmt.Errorf("prune scope changed: %s", v.scopeRoot)
	}
	return nil
}

func (v *pruneVerifier) inspect(rel string) (fs.FileInfo, []pruneParentIdentity, error) {
	if err := v.checkScope(); err != nil {
		return nil, nil, err
	}
	var parents []pruneParentIdentity
	for parent := filepath.Dir(rel); parent != "."; parent = filepath.Dir(parent) {
		info, err := v.root.Lstat(parent)
		if err != nil {
			return nil, nil, err
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return nil, nil, fmt.Errorf("unsafe prune path ancestor: %s", parent)
		}
		parents = append(parents, pruneParentIdentity{name: parent, info: info})
	}
	info, err := v.root.Lstat(rel)
	if err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("prune candidate is no longer a regular file: %s", rel)
	}
	return info, parents, nil
}

func pruneSameFileState(original, current fs.FileInfo) bool {
	return original != nil && current != nil && os.SameFile(original, current) && original.Mode().IsRegular() && current.Mode().IsRegular() && original.Size() == current.Size() && original.ModTime().Equal(current.ModTime())
}

func (v *pruneVerifier) candidateHash(ctx context.Context, rel string, expected fs.FileInfo, parents []pruneParentIdentity) ([sha256.Size]byte, [md5.Size]byte, error) {
	var shaSum [sha256.Size]byte
	var md5Sum [md5.Size]byte
	before, observedParents, err := v.inspect(rel)
	if err != nil {
		return shaSum, md5Sum, err
	}
	if !pruneSameFileState(expected, before) || !pruneParentsEqual(parents, observedParents) {
		return shaSum, md5Sum, fmt.Errorf("prune candidate changed: %s", rel)
	}
	file, err := v.root.Open(rel)
	if err != nil {
		return shaSum, md5Sum, err
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil || !pruneSameFileState(before, opened) {
		return shaSum, md5Sum, errors.Join(fmt.Errorf("prune candidate changed while opening %s", rel), err)
	}
	v.sha.Reset()
	v.md5.Reset()
	n, err := v.hashFile(ctx, file, true)
	if err != nil {
		return shaSum, md5Sum, err
	}
	opened, err = file.Stat()
	if err != nil || n != before.Size() || !pruneSameFileState(before, opened) {
		return shaSum, md5Sum, errors.Join(fmt.Errorf("prune candidate changed while reading %s", rel), err)
	}
	after, afterParents, err := v.inspect(rel)
	if err != nil || !pruneSameFileState(before, after) || !pruneParentsEqual(parents, afterParents) {
		return shaSum, md5Sum, errors.Join(fmt.Errorf("prune candidate changed after reading %s", rel), err)
	}
	v.sha.Sum(shaSum[:0])
	v.md5.Sum(md5Sum[:0])
	return shaSum, md5Sum, nil
}

func pruneParentsEqual(a, b []pruneParentIdentity) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].name != b[i].name || !os.SameFile(a[i].info, b[i].info) {
			return false
		}
	}
	return true
}

func (v *pruneVerifier) hashFile(ctx context.Context, file *os.File, includeMD5 bool) (int64, error) {
	var n int64
	for {
		if err := ctx.Err(); err != nil {
			return n, err
		}
		count, err := file.Read(v.buffer)
		if count > 0 {
			v.sha.Write(v.buffer[:count])
			if includeMD5 {
				v.md5.Write(v.buffer[:count])
			}
			n += int64(count)
		}
		if err == io.EOF {
			return n, nil
		}
		if err != nil {
			return n, err
		}
	}
}

func (v *pruneVerifier) verify(ctx context.Context, candidate localPruneCandidate, sources []pruneRecoverySource) (localPruneCandidate, bool, error) {
	candidate.Proof = nil
	if err := ctx.Err(); err != nil {
		return candidate, false, err
	}
	rel, err := v.relative(candidate)
	if err != nil {
		return candidate, false, err
	}
	info, parents, err := v.inspect(rel)
	if err != nil {
		return candidate, false, err
	}
	if !pruneSameFileState(candidate.Info, info) || candidate.Size != info.Size() || !candidate.ModTime.Equal(info.ModTime()) {
		return candidate, false, fmt.Errorf("prune candidate changed: %s", candidate.AbsPath)
	}
	// Only hash a candidate with a size-compatible source. Failed cache
	// lookups remain unknown (and visible) rather than negative evidence.
	plausible := false
	var failures []error
	for _, source := range sources {
		switch {
		case source.LocalPath != "" && source.Object.Key == "":
			info, err := os.Stat(source.LocalPath)
			if err != nil {
				failures = append(failures, fmt.Errorf("cache %s: %w", source.LocalPath, err))
			} else if info.Mode().IsRegular() && info.Size() == candidate.Size {
				plausible = true
			}
		case source.LocalPath == "" && source.Object.Key != "":
			if source.Object.SizeBytes == candidate.Size {
				plausible = true
			}
		default:
			failures = append(failures, fmt.Errorf("invalid recovery source"))
		}
	}
	if !plausible {
		return candidate, false, errors.Join(failures...)
	}
	shaSum, md5Sum, err := v.candidateHash(ctx, rel, info, parents)
	if err != nil {
		return candidate, false, err
	}
	proof := &pruneRecoveryProof{candidateInfo: info, candidateHash: shaSum, parents: parents}
	for _, source := range sources {
		if err := ctx.Err(); err != nil {
			return candidate, false, err
		}
		if source.LocalPath != "" && source.Object.Key == "" {
			matched, readErr := v.matchLocal(ctx, source.LocalPath, info, shaSum, proof)
			if readErr != nil {
				failures = append(failures, fmt.Errorf("cache %s: %w", source.LocalPath, readErr))
			}
			if matched {
				candidate.Proof = proof
				return candidate, true, nil
			}
		} else if source.LocalPath == "" && source.Object.Key != "" && source.Object.SizeBytes == info.Size() {
			matched, readErr := v.matchRemote(ctx, source.Object, info.Size(), shaSum, md5Sum, proof)
			if readErr != nil {
				failures = append(failures, fmt.Errorf("R2 %s: %w", source.Object.Key, readErr))
			}
			if matched {
				candidate.Proof = proof
				return candidate, true, nil
			}
		}
	}
	return candidate, false, errors.Join(failures...)
}

func (v *pruneVerifier) matchLocal(ctx context.Context, path string, candidateInfo fs.FileInfo, expected [sha256.Size]byte, proof *pruneRecoveryProof) (bool, error) {
	canonical, err := filepath.EvalSymlinks(path)
	if err != nil {
		return false, err
	}
	if err := v.checkBackingOutsideScopes(canonical); err != nil {
		return false, err
	}
	file, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer file.Close()
	before, err := file.Stat()
	if err != nil {
		return false, err
	}
	if !before.Mode().IsRegular() || os.SameFile(candidateInfo, before) {
		return false, fmt.Errorf("backing copy is not an independent regular file")
	}
	if before.Size() != candidateInfo.Size() {
		return false, nil
	}
	v.sha.Reset()
	n, err := v.hashFile(ctx, file, false)
	if err != nil {
		return false, err
	}
	after, err := os.Stat(path)
	if err != nil {
		return false, err
	}
	openAfter, err := file.Stat()
	if err != nil {
		return false, err
	}
	if n != before.Size() || !pruneSameFileState(before, after) || !pruneSameFileState(before, openAfter) {
		return false, fmt.Errorf("backing copy changed while reading")
	}
	again, err := filepath.EvalSymlinks(path)
	if err != nil || again != canonical {
		return false, errors.Join(errors.New("backing path changed while reading"), err)
	}
	if err := v.checkBackingOutsideScopes(again); err != nil {
		return false, err
	}
	var got [sha256.Size]byte
	v.sha.Sum(got[:0])
	if got != expected {
		return false, nil
	}
	proof.localPath, proof.localInfo = path, before
	return true, nil
}

// Compare directory identities as well as paths: on case-insensitive filesystems
// the same directory can have a different spelling from a scope root.
func (v *pruneVerifier) checkBackingOutsideScopes(path string) error {
	for i, scope := range v.allScopes {
		if isWithinScope(scope, path) {
			return fmt.Errorf("backing copy is inside a pruning scope")
		}
		// A previously missing scope may have appeared since construction.
		if v.scopeInfos[i] == nil {
			info, err := os.Stat(scope)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			v.scopeInfos[i] = info
		}
	}
	// Stat each ancestor once, not once per project in a recursive sweep.
	for parent := path; ; parent = filepath.Dir(parent) {
		parentInfo, err := os.Stat(parent)
		if err != nil {
			return err
		}
		for _, scopeInfo := range v.scopeInfos {
			if scopeInfo != nil && os.SameFile(parentInfo, scopeInfo) {
				return fmt.Errorf("backing copy is inside a pruning scope")
			}
		}
		if filepath.Dir(parent) == parent {
			break
		}
	}
	return nil
}

const pruneRemoteIdleTimeout = 2 * time.Minute

type pruneRemoteHashWriter struct {
	ctx  context.Context
	hash hash.Hash
	max  int64
	n    int64
}

func (w *pruneRemoteHashWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	if int64(len(p)) > w.max-w.n {
		return 0, fmt.Errorf("R2 object exceeds expected size")
	}
	n, err := w.hash.Write(p)
	w.n += int64(n)
	return n, err
}

func pruneSinglePartMD5(etag string) ([md5.Size]byte, bool) {
	var digest [md5.Size]byte
	if len(etag) >= 2 && etag[0] == '"' && etag[len(etag)-1] == '"' {
		etag = etag[1 : len(etag)-1]
	}
	if len(etag) != md5.Size*2 {
		return digest, false
	}
	_, err := hex.Decode(digest[:], []byte(etag))
	return digest, err == nil
}

// R2 multipart ETags identify the constituent part digests, but cannot be
// compared directly with a file MD5. After a streamed SHA-256 match, the same
// multipart ETag can revalidate the object without downloading it again.
func pruneMultipartETag(etag string) bool {
	if len(etag) >= 2 && etag[0] == '"' && etag[len(etag)-1] == '"' {
		etag = etag[1 : len(etag)-1]
	}
	digest, suffix, ok := strings.Cut(etag, "-")
	if !ok || len(digest) != md5.Size*2 {
		return false
	}
	if _, valid := pruneSinglePartMD5(digest); !valid {
		return false
	}
	parts, err := strconv.Atoi(suffix)
	return err == nil && parts > 0 && parts <= 10000 && strconv.Itoa(parts) == suffix
}

func (v *pruneVerifier) matchRemote(ctx context.Context, listed r2.ObjectInfo, size int64, shaSum [sha256.Size]byte, md5Sum [md5.Size]byte, proof *pruneRecoveryProof) (bool, error) {
	if digest, ok := pruneSinglePartMD5(listed.ETag); ok && digest != md5Sum {
		return false, nil
	}
	head, err := v.store.HeadObject(ctx, listed.Key)
	if err != nil {
		return false, err
	}
	if head == nil {
		return false, fmt.Errorf("R2 HEAD returned no object")
	}
	if head.SizeBytes != listed.SizeBytes || listed.ETag != "" && head.ETag != listed.ETag {
		return false, fmt.Errorf("R2 object changed since discovery")
	}
	if head.SizeBytes != size {
		return false, nil
	}
	if digest, ok := pruneSinglePartMD5(head.ETag); ok {
		if digest != md5Sum {
			return false, nil
		}
	} else {
		got, err := v.streamRemote(ctx, listed.Key, size)
		if err != nil {
			return false, err
		}
		if got != shaSum {
			return false, nil
		}
		// Ensure the metadata observed before streaming is still current.
		again, err := v.store.HeadObject(ctx, listed.Key)
		if err != nil || again == nil || again.SizeBytes != head.SizeBytes || again.ETag != head.ETag {
			return false, errors.Join(errors.New("R2 object changed while streaming"), err)
		}
		proof.rehashRemote = !pruneMultipartETag(head.ETag)
	}
	proof.objectKey, proof.objectSize, proof.objectETag = listed.Key, size, head.ETag
	return true, nil
}

func (v *pruneVerifier) streamRemote(ctx context.Context, key string, size int64) ([sha256.Size]byte, error) {
	var sum [sha256.Size]byte
	v.sha.Reset()
	writer := pruneRemoteHashWriter{ctx: ctx, hash: v.sha, max: size}
	n, err := v.store.DownloadObjectToWriterWithIdleTimeout(ctx, key, &writer, pruneRemoteIdleTimeout)
	if err != nil {
		return sum, err
	}
	if writer.n != size || n != size {
		return sum, fmt.Errorf("R2 size changed while streaming %s", key)
	}
	v.sha.Sum(sum[:0])
	return sum, nil
}

func (v *pruneVerifier) remove(ctx context.Context, candidate localPruneCandidate) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	rel, err := v.relative(candidate)
	if err != nil {
		return err
	}
	proof := candidate.Proof
	if proof == nil || !pruneSameFileState(candidate.Info, proof.candidateInfo) {
		return fmt.Errorf("missing or obsolete content proof for %s", candidate.AbsPath)
	}
	// The selected backing must still be the same independent, recoverable
	// content. A different source cannot silently replace this proof.
	if proof.localPath != "" {
		backing := &pruneRecoveryProof{}
		matched, err := v.matchLocal(ctx, proof.localPath, proof.candidateInfo, proof.candidateHash, backing)
		if err != nil {
			return fmt.Errorf("revalidate backing: %w", err)
		}
		if !matched || !pruneSameFileState(proof.localInfo, backing.localInfo) {
			return fmt.Errorf("backing copy changed: %s", proof.localPath)
		}
	} else if proof.objectKey != "" {
		head, err := v.store.HeadObject(ctx, proof.objectKey)
		if err != nil {
			return fmt.Errorf("revalidate R2 backing: %w", err)
		}
		if head == nil || head.SizeBytes != proof.objectSize || proof.objectETag != "" && head.ETag != proof.objectETag {
			return fmt.Errorf("R2 backing changed: %s", proof.objectKey)
		}
		if proof.objectETag == "" || proof.rehashRemote {
			digest, err := v.streamRemote(ctx, proof.objectKey, proof.objectSize)
			if err != nil || digest != proof.candidateHash {
				return errors.Join(fmt.Errorf("R2 backing content changed: %s", proof.objectKey), err)
			}
			after, err := v.store.HeadObject(ctx, proof.objectKey)
			if err != nil || after == nil || after.SizeBytes != head.SizeBytes || after.ETag != head.ETag {
				return errors.Join(fmt.Errorf("R2 backing changed while streaming: %s", proof.objectKey), err)
			}
		}
	} else {
		return fmt.Errorf("missing recovery source for %s", candidate.AbsPath)
	}
	shaSum, _, err := v.candidateHash(ctx, rel, proof.candidateInfo, proof.parents)
	if err != nil {
		return fmt.Errorf("revalidate candidate: %w", err)
	}
	if shaSum != proof.candidateHash {
		return fmt.Errorf("prune candidate content changed: %s", candidate.AbsPath)
	}
	// Root.Remove confines the operation to the opened project, not a
	// potentially repointed absolute path. This is not an atomic compare/unlink
	// against a hostile writer racing in the final instant.
	current, currentParents, err := v.inspect(rel)
	if err != nil || !pruneSameFileState(proof.candidateInfo, current) || !pruneParentsEqual(proof.parents, currentParents) {
		return errors.Join(fmt.Errorf("prune candidate changed before removal: %s", candidate.AbsPath), err)
	}
	if err := v.root.Remove(rel); err != nil {
		return fmt.Errorf("remove %s: %w", candidate.AbsPath, err)
	}
	return nil
}
