package db

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"
)

func TestArtifactCacheResidentBytesDeduplicatesStoredFilesAndExcludesMetadataOnly(t *testing.T) {
	database := setupTestDB(t)
	for _, row := range []struct {
		name, stored string
		size         int64
	}{
		{"a", "1/output/same", 11}, {"alias", "1/output/same", 11},
		{"other", "1/output/other", 13}, {"remote-only", "", 5000},
	} {
		if err := UpsertArtifact(database, Artifact{JobID: 1, Name: row.name, Path: row.name, StoredPath: row.stored, SizeBytes: row.size, SHA256: row.name}); err != nil {
			t.Fatal(err)
		}
	}
	got, err := ArtifactCacheResidentBytes(database)
	if err != nil || got != 24 {
		t.Fatalf("resident bytes = %d, %v; want 24", got, err)
	}
}

func TestArtifactCacheResidentBytesFailsClosedOnUnknownSize(t *testing.T) {
	database := setupTestDB(t)
	if err := UpsertArtifact(database, Artifact{JobID: 1, Name: "unknown", Path: "output/unknown", StoredPath: "1/output/unknown", SizeBytes: -1}); err != nil {
		t.Fatal(err)
	}
	if bytes, err := ArtifactCacheResidentBytes(database); err == nil {
		t.Fatalf("unknown residency returned %d without an error", bytes)
	}
}

func TestArtifactCacheCandidateHashesLimitedAndRejectsLargeAliases(t *testing.T) {
	database := setupTestDB(t)
	for i := 0; i < 12; i++ {
		path := string(rune('a' + i))
		if err := UpsertArtifact(database, Artifact{JobID: 1, Name: path, Path: path, StoredPath: "1/output/" + path, SizeBytes: 8, SHA256: path}); err != nil {
			t.Fatal(err)
		}
	}
	hashes, err := ArtifactCacheCandidateHashes(database, 4, 10)
	if err != nil || len(hashes) != 4 {
		t.Fatalf("candidate bound = %v, %v; want four", hashes, err)
	}
	hashes, err = ArtifactCacheCandidateHashes(database, 4, 7)
	if err != nil || len(hashes) != 0 {
		t.Fatalf("over-limit candidates = %v, %v", hashes, err)
	}
}

func TestArtifactCacheReferenceBoundsNeverHideMetadataOnlyOwners(t *testing.T) {
	database := setupTestDB(t)
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte("shared output")))
	for i := 0; i < 11; i++ {
		name := fmt.Sprintf("reference-%d", i)
		stored := ""
		if i == 0 {
			stored = "1/output/shared"
		}
		if err := UpsertArtifact(database, Artifact{JobID: 1, Name: name, Path: name, StoredPath: stored, SizeBytes: 13, SHA256: digest}); err != nil {
			t.Fatal(err)
		}
	}
	if rows, err := ArtifactCacheRowsForHash(database, digest, 10); !errors.Is(err, ErrArtifactCacheReferenceLimit) || rows != nil {
		t.Fatalf("incomplete ownership accepted: rows=%d err=%v", len(rows), err)
	}
	rows, err := ArtifactCacheRowsForHash(database, digest, 11)
	if err != nil || len(rows) != 11 {
		t.Fatalf("complete ownership unavailable: rows=%d err=%v", len(rows), err)
	}
	hashes, err := ArtifactCacheCandidateHashes(database, 4, 100)
	if err != nil || len(hashes) != 0 {
		t.Fatalf("bounded maintenance admitted a group with hidden owners: %v, %v", hashes, err)
	}
}
