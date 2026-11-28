package main

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/retry"
	"github.com/osteele/weft/internal/runner"
)

var copyCloudNeedFromR2Func = copyCloudNeedFromR2

// stageCloudPayloads materializes the job's verified payloads and returns the
// directory exposed as WEFT_PAYLOAD_DIR. A job running in an exact-attempt
// tree stages inside that tree, so the directory is fresh for each physical
// attempt and is released with the tree.
func stageCloudPayloads(ctx context.Context, bucket string, job *cloud.AgentJob) (string, error) {
	if job == nil || len(job.Payloads) == 0 {
		return "", nil
	}
	fetch := func(key, destination string) error {
		return copyCloudNeedFromR2Func(ctx, bucket, key, destination)
	}
	if root := attemptTreeRoot(*job); root != "" {
		stagedDir := filepath.Join(root, cloud.AttemptPayloadDirName)
		dir, err := artifacts.StagePayloadsInDir(stagedDir, job.Payloads, fetch)
		if err != nil {
			return "", err
		}
		if err := runner.RecordStagedInputPaths(root, []string{cloud.AttemptPayloadDirName}); err != nil {
			return "", fmt.Errorf("record staged payload identities: %w", err)
		}
		return dir, nil
	}
	return artifacts.StagePayloads(job.ID, job.Payloads, fetch)
}

// stageCloudNeeds materializes the job's controller-resolved --needs inputs
// from their exact R2 keys. Every input is downloaded into a fresh temporary
// path beside its destination, verified, and then published into the runtime
// directory with a rename, so the destination only ever holds either its
// prior bytes or the complete verified R2 bytes. Bytes already present at
// the destination (a producer's output on the same rental, an older
// attempt's copy, a file shipped in the source pin) and host-level satisfied
// markers never satisfy a need or short-circuit the transfer, and no marker is
// written: the staged R2 bytes are the only delivery.
//
// ctx is the caller's preparation scope. Transfers have no elapsed-time
// limit of their own; ending ctx stops the in-flight transfer and skips any
// remaining retries and needs. The interrupted need's destination keeps its
// prior contents; partial bytes are never installed.
func stageCloudNeeds(ctx context.Context, bucket string, jobID int64, workDir string, needs []cloud.CloudNeed) error {
	return stageArtifactNeeds(ctx, bucket, jobID, workDir, needs)
}

func stageArtifactNeeds(ctx context.Context, bucket string, jobID int64, workDir string, needs []cloud.CloudNeed) error {
	if len(needs) == 0 {
		return nil
	}
	expandedWorkDir := runner.ExpandTilde(workDir)
	if expandedWorkDir == "" {
		expandedWorkDir = workDir
	}
	if expandedWorkDir == "" {
		return fmt.Errorf("artifact staging: empty working dir")
	}
	expandedWorkDir, err := filepath.Abs(expandedWorkDir)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(expandedWorkDir, 0o755); err != nil {
		return err
	}
	expandedWorkDir, err = filepath.EvalSymlinks(expandedWorkDir)
	if err != nil {
		return err
	}

	fmt.Printf("Job %d: artifact staging start (%d artifact%s)\n", jobID, len(needs), pluralSuffix(len(needs)))
	oplog.LogJob(oplog.OpJobSync, jobID, "",
		oplog.WithDetailf("artifact staging start (%d artifact%s)", len(needs), pluralSuffix(len(needs))),
	)

	stagedPaths := make([]string, 0, len(needs))
	for _, need := range needs {
		stagedPaths = append(stagedPaths, need.Path)
	}
	for _, group := range groupCloudNeeds(needs) {
		label := group.label()
		if ctx.Err() != nil {
			err := fmt.Errorf("artifact staging stopped before %q: %w", label, contextStopError(ctx))
			oplog.LogJob(oplog.OpJobSync, jobID, "", oplog.WithDetailf("artifact staging fail: %s", label), oplog.WithError(err))
			return err
		}
		fmt.Printf("Job %d: artifact staging attempt: %s\n", jobID, label)
		oplog.LogJob(oplog.OpJobSync, jobID, "", oplog.WithDetailf("artifact staging attempt: %s", label))
		if err := stageCloudNeedGroup(ctx, bucket, jobID, expandedWorkDir, group); err != nil {
			oplog.LogJob(oplog.OpJobSync, jobID, "", oplog.WithDetailf("artifact staging fail: %s", label), oplog.WithError(err))
			return err
		}

		fmt.Printf("Job %d: artifact staging success: %s\n", jobID, label)
		oplog.LogJob(oplog.OpJobSync, jobID, "", oplog.WithDetailf("artifact staging success: %s", label))
	}
	if err := runner.RecordStagedInputPaths(expandedWorkDir, stagedPaths); err != nil {
		return fmt.Errorf("record staged artifact identities: %w", err)
	}

	fmt.Printf("Job %d: artifact staging complete (%d artifact%s)\n", jobID, len(needs), pluralSuffix(len(needs)))
	oplog.LogJob(oplog.OpJobSync, jobID, "",
		oplog.WithDetailf("artifact staging complete (%d artifact%s)", len(needs), pluralSuffix(len(needs))),
	)
	return nil
}

// cloudNeedGroup is one atomically published destination: a single file, a
// named directory asset (one archive), or every member of one producer
// directory artifact.
type cloudNeedGroup struct {
	root  string // workspace-relative destination
	dir   bool   // root is a directory assembled from needs
	needs []cloud.CloudNeed
}

func (g cloudNeedGroup) label() string {
	if len(g.needs) > 0 && strings.TrimSpace(g.needs[0].Spec) != "" {
		return g.needs[0].Spec
	}
	return g.root
}

func cleanNeedPath(p string) string {
	return path.Clean(strings.TrimPrefix(filepath.ToSlash(p), "/"))
}

// groupCloudNeeds assigns every need to the destination it publishes. A
// producer directory artifact arrives as one need per member; its members
// are staged together so the directory appears complete or not at all.
func groupCloudNeeds(needs []cloud.CloudNeed) []cloudNeedGroup {
	var groups []cloudNeedGroup
	index := map[string]int{}
	for _, need := range needs {
		root := cleanNeedPath(need.Path)
		dir := need.ContentType == string(dataloc.ContentTypeDirectory)
		if !dir {
			if parsed, err := runner.ParseNeedsSpec(need.Spec); err == nil && !parsed.IsAsset() {
				artifactRoot := cleanNeedPath(parsed.Path)
				if artifactRoot != "." && strings.HasPrefix(root, artifactRoot+"/") {
					root, dir = artifactRoot, true
				}
			}
		}
		key := root
		if i, ok := index[key]; ok {
			groups[i].needs = append(groups[i].needs, need)
			groups[i].dir = groups[i].dir || dir
			continue
		}
		index[key] = len(groups)
		groups = append(groups, cloudNeedGroup{root: root, dir: dir, needs: []cloud.CloudNeed{need}})
	}
	return groups
}

func stageCloudNeedGroup(ctx context.Context, bucket string, jobID int64, workDir string, group cloudNeedGroup) error {
	label := group.label()
	// Destinations are validated before any byte is downloaded.
	targetPath, err := archiveMemberTarget(workDir, group.root)
	if err != nil {
		return fmt.Errorf("prepare local staging path for %q: %w", label, err)
	}
	parent := filepath.Dir(targetPath)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return fmt.Errorf("prepare local staging path for %q: %w", label, err)
	}
	if !group.dir {
		need := group.needs[0]
		if len(group.needs) > 1 {
			return fmt.Errorf("artifact staging: %d inputs claim file destination %q", len(group.needs), group.root)
		}
		// The download lands in a fresh private directory beside the
		// destination, so the downloader has no pre-existing file to
		// compare with, and anything an interrupted transfer leaves behind
		// (including rclone's own partial file) is removed with the
		// directory rather than left in the runtime tree.
		stagingDir, err := os.MkdirTemp(parent, "."+filepath.Base(targetPath)+".weft-staging-*")
		if err != nil {
			return fmt.Errorf("prepare local staging path for %q: %w", label, err)
		}
		defer os.RemoveAll(stagingDir)
		staged := filepath.Join(stagingDir, filepath.Base(targetPath))
		if err := copyCloudNeedFromR2Func(ctx, bucket, need.R2Key, staged); err != nil {
			return fmt.Errorf("artifact staging failed for %q: %w", label, err)
		}
		if err := verifyStagedCloudNeed(ctx, need, staged); err != nil {
			return fmt.Errorf("verify staged artifact %q: %w", label, err)
		}
		if ctx.Err() != nil {
			return fmt.Errorf("artifact staging stopped before installing %q: %w", label, contextStopError(ctx))
		}
		if err := publishStagedPath(staged, targetPath); err != nil {
			return fmt.Errorf("install staged artifact %q: %w", label, err)
		}
		return nil
	}

	stagedDir, err := os.MkdirTemp(parent, "."+filepath.Base(targetPath)+".weft-staging-*")
	if err != nil {
		return fmt.Errorf("prepare local staging path for %q: %w", label, err)
	}
	defer os.RemoveAll(stagedDir)
	// A directory represented by per-file objects should not make every
	// transfer wait for the preceding object. Keep concurrency bounded to
	// avoid overwhelming the rental and the object store.
	const workers = 8
	jobs := make(chan cloud.CloudNeed)
	errs := make(chan error, len(group.needs))
	var wg sync.WaitGroup
	workerCount := min(workers, len(group.needs))
	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for need := range jobs {
				objectLabel := need.Spec
				if objectLabel == "" {
					objectLabel = need.Path
				}
				oplog.LogJob(oplog.OpJobSync, jobID, "", oplog.WithDetailf("artifact staging attempt: %s", objectLabel))
				var err error
				if need.ContentType == string(dataloc.ContentTypeDirectory) {
					err = stageDirectoryArchive(ctx, bucket, parent, stagedDir, need)
				} else {
					var memberPath string
					rel := strings.TrimPrefix(cleanNeedPath(need.Path), group.root+"/")
					memberPath, err = archiveMemberTarget(stagedDir, rel)
					if err == nil {
						err = os.MkdirAll(filepath.Dir(memberPath), 0o755)
					}
					if err == nil {
						err = copyCloudNeedFromR2Func(ctx, bucket, need.R2Key, memberPath)
					}
					if err == nil {
						err = verifyStagedCloudNeed(ctx, need, memberPath)
					}
				}
				if err != nil {
					err = fmt.Errorf("artifact %q: %w", objectLabel, err)
					oplog.LogJob(oplog.OpJobSync, jobID, "", oplog.WithDetailf("artifact staging fail: %s", objectLabel), oplog.WithError(err))
				} else {
					oplog.LogJob(oplog.OpJobSync, jobID, "", oplog.WithDetailf("artifact staging success: %s", objectLabel))
				}
				errs <- err
			}
		}()
	}
	for _, need := range group.needs {
		if ctx.Err() != nil {
			break
		}
		jobs <- need
	}
	close(jobs)
	wg.Wait()
	close(errs)
	var objectErrors []error
	for err := range errs {
		if err != nil {
			objectErrors = append(objectErrors, err)
		}
	}
	if ctx.Err() != nil {
		objectErrors = append(objectErrors, contextStopError(ctx))
	}
	if err := errors.Join(objectErrors...); err != nil {
		return fmt.Errorf("artifact staging failed for %q: %w", label, err)
	}
	if ctx.Err() != nil {
		return fmt.Errorf("artifact staging stopped before installing %q: %w", label, contextStopError(ctx))
	}
	if err := publishStagedPath(stagedDir, targetPath); err != nil {
		return fmt.Errorf("install staged artifact %q: %w", label, err)
	}
	return nil
}

// stageDirectoryArchive downloads a directory asset's archive into a fresh
// private directory, extracts it into the fresh staging directory, and
// verifies the extracted tree against the content-addressed key. The
// archive's directory, with anything an interrupted transfer left in it, is
// removed before returning.
func stageDirectoryArchive(ctx context.Context, bucket, scratchDir, stagedDir string, need cloud.CloudNeed) error {
	archiveDir, err := os.MkdirTemp(scratchDir, filepath.Base(stagedDir)+".weft-archive-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(archiveDir)
	archive := filepath.Join(archiveDir, "asset.tar.gz")
	if err := copyCloudNeedFromR2Func(ctx, bucket, need.R2Key, archive); err != nil {
		return err
	}
	if err := extractCloudNeedArchive(ctx, archive, stagedDir); err != nil {
		return fmt.Errorf("extract cloud directory asset: %w", err)
	}
	if want, ok := contentAddressedNeedHash(need.R2Key); ok {
		got, err := dataloc.DigestPath(stagedDir)
		if err != nil {
			return fmt.Errorf("digest extracted directory: %w", err)
		}
		if got.Hash != want {
			return fmt.Errorf("extracted directory digest %s does not match published %s", got.Hash, want)
		}
	}
	return nil
}

// contentAddressedNeedHash returns the digest a content-addressed asset key
// (assets/<sha256>) commits to.
func contentAddressedNeedHash(key string) (string, bool) {
	const prefix = "assets/"
	if !strings.HasPrefix(key, prefix) {
		return "", false
	}
	hash := strings.TrimPrefix(key, prefix)
	if len(hash) != sha256.Size*2 {
		return "", false
	}
	if _, err := hex.DecodeString(hash); err != nil {
		return "", false
	}
	return strings.ToLower(hash), true
}

// verifyStagedCloudNeed checks the downloaded bytes before they are
// published. The transfer is already checksummed end to end against the
// exact attempt-scoped R2 object; content-addressed assets are additionally
// verified against the digest their key commits to.
func verifyStagedCloudNeed(ctx context.Context, need cloud.CloudNeed, stagedPath string) error {
	info, err := os.Lstat(stagedPath)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("staged %s is not a regular file", need.R2Key)
	}
	want, ok := contentAddressedNeedHash(need.R2Key)
	if !ok {
		return nil
	}
	f, err := os.Open(stagedPath)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, contextReader{ctx: ctx, r: f}); err != nil {
		return err
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != want {
		return fmt.Errorf("staged digest %s does not match published %s", got, want)
	}
	return nil
}

// publishStagedPath atomically installs a completely staged file or
// directory at target. Anything already at target is moved aside first and
// removed only after the new bytes are in place.
func publishStagedPath(staged, target string) error {
	info, err := os.Lstat(target)
	if os.IsNotExist(err) {
		return os.Rename(staged, target)
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		// A regular file (or link) is replaced atomically by rename.
		if stagedInfo, statErr := os.Lstat(staged); statErr == nil && !stagedInfo.IsDir() {
			return os.Rename(staged, target)
		}
	}
	aside, err := freshCloudNeedStagingPath(filepath.Dir(target), filepath.Base(target)+".weft-replaced-*")
	if err != nil {
		return err
	}
	if err := os.Rename(target, aside); err != nil {
		return err
	}
	if err := os.Rename(staged, target); err != nil {
		// Restore what was there; the need fails either way.
		_ = os.Rename(aside, target)
		return err
	}
	return os.RemoveAll(aside)
}

// freshCloudNeedStagingPath reserves a unique name in dir and leaves it
// absent; publishStagedPath moves a replaced destination aside to it.
func freshCloudNeedStagingPath(dir, pattern string) (string, error) {
	f, err := os.CreateTemp(dir, "."+pattern)
	if err != nil {
		return "", err
	}
	name := f.Name()
	if err := f.Close(); err != nil {
		_ = os.Remove(name)
		return "", err
	}
	if err := os.Remove(name); err != nil {
		return "", err
	}
	return name, nil
}

func extractCloudNeedArchive(ctx context.Context, archivePath, targetDir string) error {
	f, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer f.Close()
	// Extraction reads through ctx so a cancelled caller stops it promptly;
	// the partially extracted tree stays inside the private staging dir.
	gz, err := gzip.NewReader(contextReader{ctx: ctx, r: f})
	if err != nil {
		return err
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	cleanRoot, err := filepath.Abs(targetDir)
	if err != nil {
		return err
	}
	for {
		header, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if header.Typeflag != tar.TypeReg {
			continue
		}
		target, err := archiveMemberTarget(cleanRoot, header.Name)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		out, err := os.OpenFile(target, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(out, tr)
		closeErr := out.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeErr != nil {
			return closeErr
		}
	}
}

// root is an absolute, symlink-resolved directory. Archive member names stay
// strictly relative; dependency paths are normalized before reaching this helper.
func archiveMemberTarget(root, name string) (string, error) {
	if strings.ContainsAny(name, "\\\x00") {
		return "", fmt.Errorf("unsafe artifact member path %q", name)
	}
	cleanName := filepath.Clean(filepath.FromSlash(name))
	if cleanName == "." || cleanName == ".." || strings.HasPrefix(cleanName, ".."+string(filepath.Separator)) || filepath.IsAbs(cleanName) {
		return "", fmt.Errorf("unsafe artifact member path %q", name)
	}
	current := root
	remaining := cleanName
	for remaining != "" {
		part, rest, _ := strings.Cut(remaining, string(filepath.Separator))
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if os.IsNotExist(err) {
			return filepath.Join(current, rest), nil
		}
		if err != nil {
			return "", err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			resolved, err := filepath.EvalSymlinks(current)
			if err != nil {
				return "", err
			}
			relative, err := filepath.Rel(root, resolved)
			if err != nil || !filepath.IsLocal(relative) {
				return "", fmt.Errorf("artifact member escapes target directory: %q", name)
			}
			current = resolved
		}
		remaining = rest
	}
	if current == root {
		return "", fmt.Errorf("artifact member resolves to target directory: %q", name)
	}
	return current, nil
}

// copyCloudNeedFromR2 downloads the exact object r2Key into targetPath. It
// makes up to three attempts, 5s and then 15s apart. An attempt has no
// elapsed-time limit: rclone's configured idle I/O and connection timeouts
// end a stalled transfer (see runRcloneDownload), while one that keeps
// making progress runs to completion. Ending ctx stops the in-flight attempt
// and any further retry, and the error wraps the context's error and cause.
func copyCloudNeedFromR2(ctx context.Context, bucket, r2Key, targetPath string) error {
	src := fmt.Sprintf("r2:%s/%s", bucket, r2Key)
	var lastErr error
	err := retry.Do(
		ctx,
		retry.ExplicitDelays(5*time.Second, 15*time.Second),
		func() error {
			// --checksum compares hashes rather than size/mtime, so nothing
			// already at the destination can make the transfer a no-op.
			if err := runRcloneDownload(ctx, "copyto", "--checksum", src, targetPath); err != nil {
				lastErr = fmt.Errorf("copy %s to %s: %w", src, targetPath, err)
				return lastErr
			}
			return nil
		},
		// A stopped caller is final: return the attempt's error now rather
		// than sleeping toward another attempt.
		retry.WithRetryIf(func(error) bool { return ctx.Err() == nil }),
	)
	if ctxErr := ctx.Err(); err != nil && ctxErr != nil && (err == ctxErr || !errors.Is(err, ctxErr)) {
		// The caller stopped after an attempt failed on its own: either
		// during the retry delay (the loop reports only the bare context
		// error) or just after the failure. Report the stop and its cause,
		// keeping the attempt's own error.
		return fmt.Errorf("copy %s to %s: stopped before retry: %w (previous attempt: %v)", src, targetPath, contextStopError(ctx), lastErr)
	}
	return err
}

func pluralSuffix(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}
