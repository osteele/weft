package db

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestPublicationCapturedExternalRead(t *testing.T) {
	ctx := context.Background()
	database := setupTestDB(t)
	primary, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	external, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	base := scopeTestWrite(t, external, "data", "base", 0644)
	token := scopeSealCapture(t, database, external, []string{"data"})
	metadata := fmt.Sprintf(`{"publication":{"origins_known":true,"captures":[{"token":%q}]}}`, token)
	job := scopeInsertJob(t, database, "project", primary, metadata)
	fence, err := EstablishPublicationFence(ctx, database, PublicationFenceRequest{
		Key: "captured-external", ProjectRoot: external, Paths: []string{"data"},
		Change: []PublicationPathChange{{Path: "data", Base: base, Target: base}},
		Holder: "h", Owner: "o", AuthorizedBy: "a",
	})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := BeginPublicationUse(ctx, database, PublicationUseRequest{Project: "project", ProjectRoot: external, Paths: []string{"data"}, Kind: PublicationUseKindRead, JobID: job})
	if err != nil {
		t.Fatalf("captured file read: %v", err)
	}
	status, err := PublicationFenceStatus(ctx, database, fence.Token)
	if err != nil {
		t.Fatal(err)
	}
	if len(status.Observations.Read) != 1 {
		t.Fatalf("captured read not observed: %+v", status.Observations)
	}
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = BeginPublicationUse(ctx, database, PublicationUseRequest{Project: "project", ProjectRoot: external, Kind: PublicationUseKindRead, JobID: job})
	var refusal *PublicationFenceRefusalError
	if !errors.As(err, &refusal) || refusal.Refusal.Code != PublicationRefusalScopeHeld {
		t.Fatalf("finite ownership authorized whole root: %v", err)
	}
}

func TestPublicationNestedAcceptedReadAndNewWork(t *testing.T) {
	ctx := context.Background()
	database := setupTestDB(t)
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	child := filepath.Join(root, "child")
	if err := os.Mkdir(child, 0755); err != nil {
		t.Fatal(err)
	}
	base := scopeTestWrite(t, root, "child/a", "base", 0644)
	job := scopeInsertJob(t, database, "project", root, "")
	fence, err := EstablishPublicationFence(ctx, database, PublicationFenceRequest{
		Key: "nested-accepted", ProjectRoot: root, Paths: []string{"child/a"},
		Change: []PublicationPathChange{{Path: "child/a", Base: base, Target: base}},
		Holder: "h", Owner: "o", AuthorizedBy: "a",
	})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := BeginPublicationUse(ctx, database, PublicationUseRequest{Project: "project", ProjectRoot: child, Paths: []string{"a"}, Kind: PublicationUseKindRead, JobID: job})
	if err != nil {
		t.Fatalf("accepted child read: %v", err)
	}
	status, err := PublicationFenceStatus(ctx, database, fence.Token)
	if err != nil {
		t.Fatal(err)
	}
	if len(status.Observations.Read) != 1 {
		t.Fatalf("read not observed: %+v", status.Observations)
	}
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	status, err = PublicationFenceStatus(ctx, database, fence.Token)
	if err != nil {
		t.Fatal(err)
	}
	if len(status.Observations.Read) != 0 {
		t.Fatalf("closed read observed: %+v", status.Observations)
	}
	_, err = BeginPublicationUse(ctx, database, PublicationUseRequest{ProjectRoot: child, Paths: []string{"a"}, Kind: PublicationUseKindRead})
	var refusal *PublicationFenceRefusalError
	if !errors.As(err, &refusal) || refusal.Refusal.Code != PublicationRefusalScopeHeld {
		t.Fatalf("new overlapping read: %v", err)
	}
	other, err := BeginPublicationUse(ctx, database, PublicationUseRequest{ProjectRoot: child, Paths: []string{"b"}, Kind: PublicationUseKindRead})
	if err != nil {
		t.Fatalf("disjoint file read: %v", err)
	}
	if err := other.Close(); err != nil {
		t.Fatal(err)
	}

	external, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	extBase := scopeTestWrite(t, external, "data", "base", 0644)
	_, err = EstablishPublicationFence(ctx, database, PublicationFenceRequest{
		Key: "unowned-external", ProjectRoot: external, Paths: []string{"data"},
		Change: []PublicationPathChange{{Path: "data", Base: extBase, Target: extBase}},
		Holder: "h", Owner: "o", AuthorizedBy: "a",
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = BeginPublicationUse(ctx, database, PublicationUseRequest{Project: "project", ProjectRoot: external, Paths: []string{"data"}, Kind: PublicationUseKindRead, JobID: job})
	if !errors.As(err, &refusal) || refusal.Refusal.Code != PublicationRefusalScopeHeld {
		t.Fatalf("unowned old job read: %v", err)
	}
}
