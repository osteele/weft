package db

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestPublicationGenerationFollowsPhysicalFileAcrossRoots(t *testing.T) {
	for _, test := range []struct {
		name, captureRoot, releaseRoot, releasePath string
		paths                                       []string
		stale                                       bool
	}{
		{"child capture parent release", "original/sub", "original", "sub/a", []string{"a"}, true},
		{"parent capture child release", "original", "original/sub", "a", []string{"sub/a"}, true},
		{"whole child parent release", "original/sub", "original", "sub/a", nil, true},
		{"whole child disjoint parent release", "original/sub", "original", "other", nil, false},
		{"literal wildcard root characters", "literal%_repo", "literalXQrepo", "a", nil, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			database := setupTestDB(t)
			base := t.TempDir()
			captureRoot := filepath.Join(base, test.captureRoot)
			releaseRoot := filepath.Join(base, test.releaseRoot)
			for _, root := range []string{captureRoot, releaseRoot} {
				if err := os.MkdirAll(root, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			scopeTestWrite(t, captureRoot, "control", "control", 0o644)
			vector := scopeTestWrite(t, releaseRoot, test.releasePath, "base", 0o644)
			old := scopeSealCapture(t, database, captureRoot, test.paths)
			scopeReleaseTarget(t, database, releaseRoot, test.releasePath, "base", 0o644, vector, "physical-target")
			publication := &PublicationAdmissionMetadata{OriginsKnown: true, Captures: []PublicationCaptureRef{{Token: old}}}
			err := scopeValidateToken(t, database, 0, publication)
			if test.stale {
				var refusal *PublicationFenceRefusalError
				if !errors.As(err, &refusal) || refusal.Refusal.Code != PublicationRefusalScopeUnknown {
					t.Fatalf("old physical origin validation = %v, want typed stale-scope refusal", err)
				}
			} else if err != nil {
				t.Fatalf("unrelated physical release invalidated original capture: %v", err)
			}
			packet := t.TempDir()
			insert := func(token string) error {
				metadata := fmt.Sprintf(`{"publication":{"origins_known":true,"captures":[{"token":%q}]}}`, token)
				_, err := database.Exec(`INSERT INTO jobs (working_dir, command, requested_status, project, project_root, created_at, job_metadata)
					VALUES (?, 'true', 'queued', 'packet', ?, unixepoch(), ?)`, packet, packet, metadata)
				return err
			}
			if err := insert(old); (err != nil) != test.stale {
				t.Fatalf("raw old-origin admission = %v; stale = %v", err, test.stale)
			}
			fresh := scopeSealCapture(t, database, captureRoot, test.paths)
			if err := insert(fresh); err != nil {
				t.Fatalf("fresh physical origin failed the same raw admission path: %v", err)
			}
		})
	}
}

func TestPublicationReplaceCannotBorrowRetainedAdmission(t *testing.T) {
	database := setupTestDB(t)
	root := t.TempDir()
	vector := scopeTestWrite(t, root, "a", "base", 0o644)
	token := scopeSealCapture(t, database, root, []string{"a"})
	metadata := fmt.Sprintf(`{"publication":{"origins_known":true,"captures":[{"token":%q}]}}`, token)
	job := scopeInsertJob(t, database, "project", root, metadata)
	var admission int64
	if err := database.QueryRow(`SELECT admission_seq FROM publication_job_admissions WHERE job_id=?`, job).Scan(&admission); err != nil {
		t.Fatal(err)
	}
	if _, err := EstablishPublicationFence(t.Context(), database, PublicationFenceRequest{
		Key: "held-original", ProjectRoot: root, Paths: []string{"a"},
		Change: []PublicationPathChange{{Path: "a", Base: vector, Target: vector}},
		Holder: "holder", Owner: "owner", AuthorizedBy: "test",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`INSERT OR REPLACE INTO jobs (id, working_dir, command, requested_status, project, project_root, created_at, job_metadata)
		VALUES (?, ?, 'true', 'queued', 'project', ?, unixepoch(), ?)`, job, root, root, metadata); err == nil {
		t.Fatal("a replacement row borrowed the original pre-cutoff admission")
	}
	if _, err := database.Exec(`INSERT INTO jobs (id, working_dir, command, requested_status, project, project_root, created_at, job_metadata)
		VALUES (?, ?, 'true', 'queued', 'project', ?, unixepoch(), ?)
		ON CONFLICT(id) DO UPDATE SET description='retained'`, job, root, root, metadata); err != nil {
		t.Fatalf("retained original upsert was treated as replacement: %v", err)
	}
	var retained int64
	if err := database.QueryRow(`SELECT admission_seq FROM publication_job_admissions WHERE job_id=?`, job).Scan(&retained); err != nil {
		t.Fatal(err)
	}
	if retained != admission {
		t.Fatalf("retained upsert admission = %d, want original %d", retained, admission)
	}
}

func TestPublicationReplaceStartsNewOriginCustody(t *testing.T) {
	database := setupTestDB(t)
	left, right, packet := t.TempDir(), t.TempDir(), t.TempDir()
	leftVector := scopeTestWrite(t, left, "a", "left", 0o644)
	rightVector := scopeTestWrite(t, right, "a", "right", 0o644)
	leftToken := scopeSealCapture(t, database, left, []string{"a"})
	rightToken := scopeSealCapture(t, database, right, []string{"a"})
	metadata := func(token string) string {
		return fmt.Sprintf(`{"publication":{"origins_known":true,"captures":[{"token":%q}]}}`, token)
	}
	job := scopeInsertJob(t, database, "packet", packet, metadata(leftToken))
	var before int64
	if err := database.QueryRow(`SELECT admission_seq FROM publication_job_admissions WHERE job_id=?`, job).Scan(&before); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`INSERT OR REPLACE INTO jobs (id, working_dir, command, requested_status, project, project_root, created_at, job_metadata)
		VALUES (?, ?, 'true', 'queued', 'packet', ?, unixepoch(), ?)`, job, packet, packet, metadata(rightToken)); err != nil {
		t.Fatal(err)
	}
	var after int64
	if err := database.QueryRow(`SELECT admission_seq FROM publication_job_admissions WHERE job_id=?`, job).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if after <= before {
		t.Fatalf("replacement admission %d did not follow deleted original %d", after, before)
	}
	for _, test := range []struct {
		key, root string
		vector    *PublicationFileVector
		state     string
	}{
		{"retired-origin", left, leftVector, PublicationFenceStateReady},
		{"current-origin", right, rightVector, PublicationFenceStateHeld},
	} {
		fence, err := EstablishPublicationFence(t.Context(), database, PublicationFenceRequest{
			Key: test.key, ProjectRoot: test.root, Paths: []string{"a"},
			Change: []PublicationPathChange{{Path: "a", Base: test.vector, Target: test.vector}},
			Holder: "holder", Owner: "owner", AuthorizedBy: "test",
		})
		if err != nil {
			t.Fatal(err)
		}
		if fence.State != test.state {
			t.Fatalf("%s readiness = %s, want %s", test.key, fence.State, test.state)
		}
	}
}
