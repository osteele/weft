package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/controlplane"
)

// Regression coverage for the wb277 admission race. The invariant under test:
// no job or setup prewarm may be admitted against an unverified source pin,
// and no replacement or restoration may delete or extract into a root after a
// job has been admitted against it. Verification and the active-workdir count
// must share one critical section (admitIfPinVerified) on the same gate
// (runSourceReplacement) that serializes applySourceUpdate and restoration,
// so neither a check/admit window nor an ungated destructive section can
// reopen the race.

func installPinnedSourceTree(t *testing.T, workDir, r2Key, version string) {
	t.Helper()
	objectDir := t.TempDir()
	writeSourceTarball(t, objectDir, filepath.Base(r2Key), map[string]string{"version.txt": version})
	installFakeRcloneForSourceTarballs(t, objectDir)
	if err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: workDir, R2Key: r2Key}); err != nil {
		t.Fatalf("install pinned tree %s: %v", r2Key, err)
	}
}

func TestSourceAdmissionRefusesRootStillEmptyAfterRepair(t *testing.T) {
	resetSourceUpdateState(t)
	previousCacheDir := sourceCacheDirOverride
	sourceCacheDirOverride = t.TempDir()
	t.Cleanup(func() { sourceCacheDirOverride = previousCacheDir })
	workDir := filepath.Join(t.TempDir(), "project")
	mount := cloud.SourceMount{RemoteDir: workDir, R2Key: "sources/empty.tar.gz"}
	registerSourceMounts([]cloud.SourceMount{mount})
	cachePath := sourceCachePath(mount.R2Key)
	if err := os.MkdirAll(filepath.Dir(cachePath), 0o755); err != nil {
		t.Fatal(err)
	}
	if output, err := exec.Command("tar", "czf", cachePath, "-C", t.TempDir(), ".").CombinedOutput(); err != nil {
		t.Fatalf("create empty cached source archive: %v\n%s", err, output)
	}

	release, err := admitVerifiedSourceMounts("test-bucket", 4243, []cloud.SourceMount{mount})
	if err == nil || release != nil {
		t.Fatalf("unverified empty root admitted: release=%v err=%v", release != nil, err)
	}
	entries, err := os.ReadDir(workDir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("restored root = %v, err=%v; want an existing empty directory", entries, err)
	}
	if jobID, active := activeSourceWorkdirs.runningJob(workDir); active {
		t.Fatalf("refused admission left job %d holding the root", jobID)
	}
}

// A competing update may finish before verification or be refused by the
// active hold. Successful admission must retain the requested source pin
// while the job holds it.
func TestSourceAdmissionOutrunsCompetingReplacement(t *testing.T) {
	resetSourceUpdateState(t)
	workDir := filepath.Join(t.TempDir(), "workspace", "project")
	pinA := "sources/a.tar.gz"
	pinB := "sources/b.tar.gz"
	objectDir := t.TempDir()
	writeSourceTarball(t, objectDir, "a.tar.gz", map[string]string{"version.txt": "A\n"})
	writeSourceTarball(t, objectDir, "b.tar.gz", map[string]string{"version.txt": "B\n"})
	installFakeRcloneForSourceTarballs(t, objectDir)
	if err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: workDir, R2Key: pinA}); err != nil {
		t.Fatalf("install pinned tree A: %v", err)
	}

	type admission struct {
		release func()
		err     error
	}
	admitted := make(chan admission, 1)
	started := make(chan struct{})
	go func() {
		close(started)
		release, err := admitVerifiedSourceMounts("test-bucket", 4242, []cloud.SourceMount{{RemoteDir: workDir, R2Key: pinA}})
		admitted <- admission{release, err}
	}()
	<-started
	replacementDone := make(chan error, 1)
	go func() {
		replacementDone <- applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: workDir, R2Key: pinB})
	}()

	got := <-admitted
	if got.err != nil {
		t.Fatalf("admitVerifiedSourceMounts: %v", got.err)
	}
	// The job is still admitted here; the release is only called below.
	replacementErr := <-replacementDone
	tree, err := os.ReadFile(filepath.Join(workDir, "version.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(tree) != "A\n" {
		t.Fatalf("admitted job would run version.txt = %q, want its pinned tree A; replacement outcome: %v", tree, replacementErr)
	}
	if registered, ok := sources.lookupSource(workDir); !ok || registered.r2Key != pinA {
		t.Fatalf("registered source = %#v, ok=%v, want the job's pin %s", registered, ok, pinA)
	}

	// Once the job releases, the deferred replacement must go through: the
	// earlier refusal (if any) was the admission hold, nothing sticky.
	got.release()
	if err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: workDir, R2Key: pinB}); err != nil {
		t.Fatalf("applySourceUpdate after the admitted job released: %v", err)
	}
	tree, err = os.ReadFile(filepath.Join(workDir, "version.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(tree) != "B\n" {
		t.Fatalf("version.txt = %q after released replacement, want B", tree)
	}
}

// TestSourceRestorationRefusesActiveAdmittedRoot pins the restoration half of
// the gate: ensureOneSourceFresh's RemoveAll/extract repair must refuse while
// a job is admitted against the root instead of mutating it, and must succeed
// only after the job releases.
func TestSourceRestorationRefusesActiveAdmittedRoot(t *testing.T) {
	resetSourceUpdateState(t)
	workDir := filepath.Join(t.TempDir(), "workspace", "project")
	pinA := "sources/a.tar.gz"
	installPinnedSourceTree(t, workDir, pinA, "A\n")

	release, err := admitVerifiedSourceMounts("test-bucket", 777, []cloud.SourceMount{{RemoteDir: workDir, R2Key: pinA}})
	if err != nil {
		t.Fatalf("admitVerifiedSourceMounts: %v", err)
	}
	// The admitted job's disk loss must not be repaired by deleting and
	// re-extracting underneath it.
	if err := os.RemoveAll(workDir); err != nil {
		t.Fatal(err)
	}
	restoreErr := ensureSourceFreshMounts("test-bucket", []cloud.SourceMount{{RemoteDir: workDir, R2Key: pinA}})
	if restoreErr == nil {
		t.Fatal("restoration mutated an active admitted root; want refusal")
	}
	if _, err := os.Stat(filepath.Join(workDir, "version.txt")); !os.IsNotExist(err) {
		t.Fatalf("restored file appeared behind the admitted job's back: %v", err)
	}

	release()
	if err := ensureSourceFreshMounts("test-bucket", []cloud.SourceMount{{RemoteDir: workDir, R2Key: pinA}}); err != nil {
		t.Fatalf("restoration after release: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(workDir, "version.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "A\n" {
		t.Fatalf("restored version.txt = %q, want A", got)
	}
}

// TestSourceAdmissionFailureReleasesPartialMounts pins the rollback contract:
// a multi-mount admission that fails on a later mount must release every
// earlier hold, so neither counts nor refusals leak from the rejected job.
func TestSourceAdmissionFailureReleasesPartialMounts(t *testing.T) {
	resetSourceUpdateState(t)
	projectDir := filepath.Join(t.TempDir(), "workspace", "project")
	siblingDir := filepath.Join(t.TempDir(), "workspace", "research-expkit")
	pinA := "sources/a.tar.gz"
	installPinnedSourceTree(t, projectDir, pinA, "A\n")
	// siblingDir has no registered source payload: unknown is not verified.

	_, err := admitVerifiedSourceMounts("test-bucket", 501, []cloud.SourceMount{
		{RemoteDir: projectDir, R2Key: pinA},
		{RemoteDir: siblingDir},
	})
	if err == nil {
		t.Fatal("admission succeeded against an unregistered sibling root")
	}
	if users := activeSourceWorkdirs.users; len(users) != 0 {
		t.Fatalf("active source workdirs after failed admission = %v, want empty", users)
	}
	// Behavioral proof of the released hold: a pin switch on the first root
	// is refused only while a job is admitted. It must succeed now.
	bObjectDir := t.TempDir()
	writeSourceTarball(t, bObjectDir, "b.tar.gz", map[string]string{"version.txt": "B\n"})
	installFakeRcloneForSourceTarballs(t, bObjectDir)
	if err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: projectDir, R2Key: "sources/b.tar.gz"}); err != nil {
		t.Fatalf("applySourceUpdate after failed admission: %v", err)
	}
}

// TestSourceAdmissionOppositeMountOrdersMakeProgress pins the multi-mount
// contract: admissions whose mount lists cross (job 1 holds L then R, job 2
// holds R then L) must both complete without deadlock, both roots must be
// held against replacement while either job is admitted, and the shared
// counts must drain cleanly on release. All acquisitions happen under the one
// per-workdir gate, so the order within a job's list is the lock order and no
// ABBA pair can form.
func TestSourceAdmissionOppositeMountOrdersMakeProgress(t *testing.T) {
	resetSourceUpdateState(t)
	left := filepath.Join(t.TempDir(), "workspace", "left")
	right := filepath.Join(t.TempDir(), "workspace", "right")
	leftPin := "sources/a.tar.gz"
	installPinnedSourceTree(t, left, leftPin, "L\n")
	installPinnedSourceTree(t, right, "sources/r.tar.gz", "R\n")

	type admission struct {
		release func()
		err     error
	}
	results := make(chan admission, 2)
	go func() {
		release, err := admitVerifiedSourceMounts("test-bucket", 1, []cloud.SourceMount{
			{RemoteDir: left, R2Key: leftPin},
			{RemoteDir: right, R2Key: "sources/r.tar.gz"},
		})
		results <- admission{release, err}
	}()
	go func() {
		release, err := admitVerifiedSourceMounts("test-bucket", 2, []cloud.SourceMount{
			{RemoteDir: right, R2Key: "sources/r.tar.gz"},
			{RemoteDir: left, R2Key: leftPin},
		})
		results <- admission{release, err}
	}()

	var releases []func()
	for i := 0; i < 2; i++ {
		select {
		case got := <-results:
			if got.err != nil {
				t.Fatalf("crossed-order admission %d failed: %v", i+1, got.err)
			}
			releases = append(releases, got.release)
		case <-time.After(30 * time.Second):
			t.Fatal("crossed-order admissions deadlocked")
		}
	}

	// Both jobs hold both roots: replacement of either is refused.
	bObjectDir := t.TempDir()
	writeSourceTarball(t, bObjectDir, "b.tar.gz", map[string]string{"version.txt": "B\n"})
	installFakeRcloneForSourceTarballs(t, bObjectDir)
	err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: left, R2Key: "sources/b.tar.gz"})
	if err == nil {
		t.Fatal("replacement mutated a shared root while two jobs hold it")
	}

	for _, release := range releases {
		release()
	}
	if users := activeSourceWorkdirs.users; len(users) != 0 {
		t.Fatalf("active source workdirs after both releases = %v, want empty", users)
	}
	if err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: left, R2Key: "sources/b.tar.gz"}); err != nil {
		t.Fatalf("replacement after both jobs released: %v", err)
	}
}

// TestAdmitIfPinVerifiedCountsOnlyVerifiedMounts pins the atomicity contract
// of the merged section: a mount is counted as active in the same critical
// section that verified it, an unregistered root is a hard error (unknown is
// never verified), a wiped tree is not verified and records nothing, and a
// blob mismatch is not verified either.
func TestAdmitIfPinVerifiedCountsOnlyVerifiedMounts(t *testing.T) {
	resetSourceUpdateState(t)
	workDir := filepath.Join(t.TempDir(), "workspace", "project")
	pinA := "sources/a.tar.gz"
	installPinnedSourceTree(t, workDir, pinA, "A\n")

	release, verified, err := activeSourceWorkdirs.admitIfPinVerified(9, cloud.SourceMount{RemoteDir: workDir, R2Key: pinA})
	if err != nil || !verified {
		t.Fatalf("admitIfPinVerified = (%v, %v), want verified with no error", verified, err)
	}
	jobs := activeSourceWorkdirs.users[filepath.Clean(workDir)]
	if len(jobs) != 1 || jobs[9] != 1 {
		t.Fatalf("active counts after verified admission = %v, want exactly job 9", jobs)
	}
	release()
	if users := activeSourceWorkdirs.users; len(users) != 0 {
		t.Fatalf("active source workdirs after release = %v, want empty", users)
	}

	// A different pin on the same root is not verified and admits nothing.
	if _, verified, err := activeSourceWorkdirs.admitIfPinVerified(10, cloud.SourceMount{RemoteDir: workDir, R2Key: "sources/other.tar.gz"}); err != nil || verified {
		t.Fatalf("admitIfPinVerified for a foreign pin = (%v, %v), want unverified", verified, err)
	}
	// A blob mismatch against the registered payload is not verified either.
	if _, verified, err := activeSourceWorkdirs.admitIfPinVerified(10, cloud.SourceMount{
		RemoteDir: workDir, R2Key: pinA,
		Blobs: []controlplane.SourceBlob{{R2Key: "assets/x", RelPath: "x.bin", SHA256: "x"}},
	}); err != nil || verified {
		t.Fatalf("admitIfPinVerified with mismatched blobs = (%v, %v), want unverified", verified, err)
	}
	if users := activeSourceWorkdirs.users; len(users) != 0 {
		t.Fatalf("unverified mounts recorded active counts: %v", users)
	}

	// A wiped tree is not verified (the populated test only detects wipes
	// after the registry identity matched) and never substitutes for identity.
	if err := os.RemoveAll(workDir); err != nil {
		t.Fatal(err)
	}
	if _, verified, err := activeSourceWorkdirs.admitIfPinVerified(11, cloud.SourceMount{RemoteDir: workDir, R2Key: pinA}); err != nil || verified {
		t.Fatalf("admitIfPinVerified for a wiped tree = (%v, %v), want unverified", verified, err)
	}
	// An unregistered root stays a hard error: unknown is not verified.
	if _, _, err := activeSourceWorkdirs.admitIfPinVerified(11, cloud.SourceMount{RemoteDir: filepath.Join(t.TempDir(), "nope")}); err == nil {
		t.Fatal("admitIfPinVerified accepted an unregistered root")
	}
}

// TestRunSetupPrewarmAdmissionReleasesRoots pins the prewarm caller's release
// discipline: a successful setup prewarm must leave no active source holds
// behind, since it runs through the same gate-serialized admission as the job
// sequence.
func TestRunSetupPrewarmAdmissionReleasesRoots(t *testing.T) {
	resetSourceUpdateState(t)
	workDir := filepath.Join(t.TempDir(), "workspace", "project")
	installPinnedSourceTree(t, workDir, "sources/a.tar.gz", "A\n")

	result := runSetupPrewarm(cloud.AgentJob{
		ID: 33, Dir: workDir, Command: "python main.py",
	}, jobSequenceConfig{R2Bucket: "test-bucket"}, workDir, false, time.Time{})
	if !result.ok {
		t.Fatalf("prewarm result = %+v, want success against the verified pin", result)
	}
	if users := activeSourceWorkdirs.users; len(users) != 0 {
		t.Fatalf("active source workdirs after prewarm = %v, want empty", users)
	}
}
