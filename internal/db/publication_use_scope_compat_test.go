package db

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

// A rootless job is not proof of an origin, but its explicit source read can
// still proceed as new unbound work when no matching fence exists.
func TestPublicationUseRootlessJobUnfenced(t *testing.T) {
	database := setupTestDB(t)
	root := t.TempDir()
	job := scopeInsertJob(t, database, "", "", "")
	lease, err := BeginPublicationUse(context.Background(), database, PublicationUseRequest{
		ProjectRoot: root, Kind: PublicationUseKindRead, JobID: job,
	})
	if err != nil {
		t.Fatalf("unfenced rootless job read: %v", err)
	}
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	var recorded string
	if err := database.QueryRow(`SELECT COALESCE(project_root, '') FROM jobs WHERE id = ?`, job).Scan(&recorded); err != nil {
		t.Fatal(err)
	}
	if recorded != "" {
		t.Fatalf("read fabricated job root %q", recorded)
	}
}

// A stop registered after a child-root read begins must observe that read even
// when its paths are expressed relative to the parent fence's root.
func TestPublicationUseChildReadObservedByParentFence(t *testing.T) {
	database := setupTestDB(t)
	root := t.TempDir()
	child := filepath.Join(root, "sub")
	if err := os.Mkdir(child, 0o755); err != nil {
		t.Fatal(err)
	}
	base := scopeTestWrite(t, root, "sub/input", "base", 0o644)
	lease, err := BeginPublicationUse(context.Background(), database, PublicationUseRequest{
		ProjectRoot: child, Kind: PublicationUseKindRead,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	fence, err := EstablishPublicationFence(context.Background(), database, PublicationFenceRequest{
		Key: "child-read", ProjectRoot: root, Paths: []string{"sub/input"},
		Change: []PublicationPathChange{{Path: "sub/input", Base: base, Target: base}},
		Holder: "holder", Owner: "owner", AuthorizedBy: "authorizer",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(fence.Observations.Read) == 0 || fence.State == PublicationFenceStateReady {
		t.Fatalf("parent fence failed to observe live child read: %+v", fence)
	}
}
