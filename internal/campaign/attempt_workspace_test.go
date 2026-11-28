package campaign

import (
	"context"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	weftsync "github.com/osteele/weft/internal/sync"
)

// Regression coverage for rental per-attempt isolation (wb281) on the payload
// side: the launch and reuse builders give every physical attempt its own
// exact-attempt tree, the bootstrap extraction list names exactly the mounts
// the agent admits, and exact source keys stay the shared immutable identity.

func attemptTestManifest(projectLocal string) weftsync.SourceManifest {
	return weftsync.SourceManifest{Roots: []weftsync.SourceRoot{
		{LocalPath: projectLocal, MountBasename: filepath.Base(projectLocal), R2Key: "sources/v2/sha256/project.tar.gz", Hash: "project-hash"},
		{LocalPath: filepath.Join(filepath.Dir(projectLocal), "lib"), MountBasename: "lib", R2Key: "sources/v2/sha256/lib.tar.gz", Hash: "lib-hash"},
	}}
}

func attemptTestJob(id, run int64, workingDir string) *db.Job {
	return &db.Job{ID: id, WorkingDir: workingDir, Command: "uv run train.py", LatestRunID: &run}
}

func TestLaunchPayloadGivesEqualPinJobsSeparateAttemptTrees(t *testing.T) {
	local := filepath.Join(t.TempDir(), "project")
	manifests := map[string]weftsync.SourceManifest{local: attemptTestManifest(local)}
	group := InstanceGroup{Jobs: []*db.Job{attemptTestJob(1, 11, local), attemptTestJob(2, 21, local)}}

	remoteDirs := map[int64]string{}
	admitted := map[string]string{} // remote dir -> source key the agent admits there
	for _, job := range group.Jobs {
		dir, err := remoteDirForAttempt(job)
		if err != nil {
			t.Fatalf("remoteDirForAttempt(job %d): %v", job.ID, err)
		}
		wantRoot, _ := cloud.AttemptRootDir(job.ID, *job.LatestRunID)
		if path.Dir(dir) != wantRoot || path.Base(dir) != "project" {
			t.Fatalf("job %d project dir = %s, want %s/project", job.ID, dir, wantRoot)
		}
		remoteDirs[job.ID] = dir
		mounts := sourceMountsForJob(job, dir, nil, manifests)
		if len(mounts) != 2 {
			t.Fatalf("job %d mounts = %+v, want project and sibling", job.ID, mounts)
		}
		if mounts[0].RemoteDir != dir || mounts[1].RemoteDir != path.Join(wantRoot, "lib") {
			t.Fatalf("job %d mounts %s, %s; want project and adjacent sibling inside %s", job.ID, mounts[0].RemoteDir, mounts[1].RemoteDir, wantRoot)
		}
		if mounts[0].R2Key != manifests[local].Roots[0].R2Key || mounts[0].Hash != "project-hash" ||
			mounts[1].R2Key != manifests[local].Roots[1].R2Key || mounts[1].Hash != "lib-hash" {
			t.Fatalf("job %d mounts changed the immutable source identities: %+v", job.ID, mounts)
		}
		for _, mount := range mounts {
			if prior, shared := admitted[mount.RemoteDir]; shared {
				t.Fatalf("job %d mount %s is shared with another attempt (%s)", job.ID, mount.RemoteDir, prior)
			}
			admitted[mount.RemoteDir] = mount.R2Key
		}
	}

	sources := sourceMappingsForLaunch(group, remoteDirs, nil, manifests, nil)
	if len(sources) != len(admitted) {
		t.Fatalf("bootstrap extracts %d trees, agent admits %d: %+v", len(sources), len(admitted), sources)
	}
	for _, source := range sources {
		if key, ok := admitted[source.RemoteDir]; !ok || key != source.R2Key {
			t.Fatalf("bootstrap extracts %s into %s, which no attempt admits with that key", source.R2Key, source.RemoteDir)
		}
	}
}

func TestRetryOfSameJobGetsFreshAttemptTree(t *testing.T) {
	local := filepath.Join(t.TempDir(), "project")
	manifests := map[string]weftsync.SourceManifest{local: attemptTestManifest(local)}
	first := attemptTestJob(7, 70, local)
	retry := attemptTestJob(7, 71, local) // retry, move target, or hedge: a new physical attempt

	firstDir, err := remoteDirForAttempt(first)
	if err != nil {
		t.Fatal(err)
	}
	retryDir, err := remoteDirForAttempt(retry)
	if err != nil {
		t.Fatal(err)
	}
	if firstDir == retryDir || path.Dir(firstDir) == path.Dir(retryDir) {
		t.Fatalf("retry shares the first attempt's tree: %s vs %s", firstDir, retryDir)
	}
	firstMounts := sourceMountsForJob(first, firstDir, nil, manifests)
	retryMounts := sourceMountsForJob(retry, retryDir, nil, manifests)
	for i := range firstMounts {
		if firstMounts[i].RemoteDir == retryMounts[i].RemoteDir {
			t.Fatalf("root %d mounted at %s for both attempts", i, firstMounts[i].RemoteDir)
		}
		if firstMounts[i].R2Key != retryMounts[i].R2Key || firstMounts[i].Hash != retryMounts[i].Hash {
			t.Fatalf("root %d source identity differs between attempts of one pin", i)
		}
	}
	// The same physical attempt (for example a resumed, still-active one)
	// always maps back to its own tree.
	again, _ := remoteDirForAttempt(first)
	if again != firstDir {
		t.Fatalf("attempt tree not deterministic: %s then %s", firstDir, again)
	}
}

func TestPayloadBuildersRejectMissingPhysicalIdentity(t *testing.T) {
	local := filepath.Join(t.TempDir(), "project")
	zero := int64(0)
	for _, job := range []*db.Job{
		{ID: 9, WorkingDir: local},
		{ID: 9, WorkingDir: local, LatestRunID: &zero},
	} {
		if dir, err := remoteDirForAttempt(job); err == nil {
			t.Fatalf("remoteDirForAttempt(run=%v) = %q, want missing-identity error", job.LatestRunID, dir)
		}
	}
}

// Reuse admission charges the new attempt's own extracted source tree (and a
// possibly missing shared cache copy) against the instance's free disk, not
// only its environment: a large pin cannot slip onto a rental that cannot
// hold another exact-attempt tree.
func TestReuseAdmissionChargesTheAttemptsOwnSourceTree(t *testing.T) {
	job := pinnedSourceTestJob(31, filepath.Join(t.TempDir(), "project"), "sources/big.tar.gz")
	job.Metadata.Source.Pin.Roots[0].SizeBytes = 20_000_000_000
	instance := &db.Launch{Status: db.LaunchStatusRunning, DiskGB: 200, GPUMemGB: 24}

	ok, reason := MatchJobToInstance(job, InstanceCapacity{Instance: instance, DiskFreeGB: 30})
	if ok || !strings.Contains(reason, "exact-attempt source tree estimate=40GB") {
		t.Fatalf("reuse onto 30GB free = (%t, %q); want refusal charging the 20GB tree plus its cache", ok, reason)
	}
	if ok, reason := MatchJobToInstance(job, InstanceCapacity{Instance: instance, DiskFreeGB: 60}); !ok {
		t.Fatalf("reuse onto 60GB free refused: %s", reason)
	}
}

func TestSourceRootBytesChargedForEveryAttemptTree(t *testing.T) {
	one := estimateGroupSourceRootBytes(context.Background(), nil, InstanceGroup{Jobs: []*db.Job{
		pinnedSourceTestJob(1, "/projects/shared", "sources/pinned.tar.gz"),
	}}, nil)
	two := estimateGroupSourceRootBytes(context.Background(), nil, InstanceGroup{Jobs: []*db.Job{
		pinnedSourceTestJob(1, "/projects/shared", "sources/pinned.tar.gz"),
		pinnedSourceTestJob(2, "/projects/shared", "sources/pinned.tar.gz"),
	}}, nil)
	// One attempt: its extracted tree plus the shared immutable source cache.
	// A second equal-pin attempt adds a full extracted copy, never a second
	// cache copy and never nothing.
	perAttempt := two - one
	if one <= 0 || perAttempt <= 0 || one != 2*perAttempt {
		t.Fatalf("source bytes for one attempt = %d, two equal-pin attempts = %d; each attempt extracts its own tree beside one shared cache", one, two)
	}
}
