package cloud

import (
	"path"
	"strings"
	"testing"
)

func TestAttemptRootDirBindsLogicalJobAndPhysicalRun(t *testing.T) {
	seen := map[string]string{}
	for _, id := range []struct{ job, run int64 }{{1, 10}, {1, 11}, {2, 10}, {10, 1}} {
		root, err := AttemptRootDir(id.job, id.run)
		if err != nil {
			t.Fatalf("AttemptRootDir(%d, %d): %v", id.job, id.run, err)
		}
		if path.Dir(root) != RentalAttemptsDir || !strings.HasPrefix(root, ProjectRootDir+"/") {
			t.Fatalf("attempt tree %s is not under the rental workspace attempts dir %s", root, RentalAttemptsDir)
		}
		key := path.Base(root)
		if prior, dup := seen[key]; dup {
			t.Fatalf("attempt (%d, %d) shares tree %s with %s", id.job, id.run, root, prior)
		}
		seen[key] = root
		again, _ := AttemptRootDir(id.job, id.run)
		if again != root {
			t.Fatalf("attempt tree is not deterministic: %s then %s", root, again)
		}
	}
}

func TestAttemptRootDirRejectsMissingIdentity(t *testing.T) {
	for _, id := range []struct{ job, run int64 }{{0, 5}, {5, 0}, {-1, 5}, {5, -1}} {
		if root, err := AttemptRootDir(id.job, id.run); err == nil {
			t.Fatalf("AttemptRootDir(%d, %d) = %s, want an identity error", id.job, id.run, root)
		}
	}
}

func TestAttemptSourceDirKeepsSiblingsAdjacent(t *testing.T) {
	project, err := AttemptSourceDir(3, 30, "mental-spaces")
	if err != nil {
		t.Fatal(err)
	}
	sibling, err := AttemptSourceDir(3, 30, "research-expkit")
	if err != nil {
		t.Fatal(err)
	}
	if path.Join(project, "..", "research-expkit") != sibling {
		t.Fatalf("../research-expkit from %s resolves elsewhere than %s", project, sibling)
	}
	for _, bad := range []string{"", ".", "..", "a/b", `a\b`, AttemptPayloadDirName} {
		if dir, err := AttemptSourceDir(3, 30, bad); err == nil {
			t.Fatalf("AttemptSourceDir accepted basename %q -> %s", bad, dir)
		}
	}
}
