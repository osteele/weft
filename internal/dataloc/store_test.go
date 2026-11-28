package dataloc

import (
	"context"
	"database/sql"
	_ "modernc.org/sqlite"
	"testing"
	"time"
)

func setupTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err := InitSchema(db); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestInitSchema(t *testing.T) {
	db := setupTestDB(t)

	// Should be idempotent
	if err := InitSchema(db); err != nil {
		t.Fatalf("second InitSchema: %v", err)
	}
}

func TestRecordAsset_Insert(t *testing.T) {
	db := setupTestDB(t)
	now := time.Now().Truncate(time.Second)

	entry := HostDataEntry{
		Host:      "host-alpha",
		Asset:     DataAsset{Kind: AssetHFModel, ID: "meta-llama/Llama-3-8B"},
		Path:      "~/.cache/huggingface/hub/models--meta-llama--Llama-3-8B",
		SizeBytes: 16_000_000_000,
		LastSeen:  now,
	}
	if err := RecordAsset(db, entry); err != nil {
		t.Fatalf("RecordAsset: %v", err)
	}

	entries, err := ListHostAssets(db, "host-alpha")
	if err != nil {
		t.Fatalf("ListHostAssets: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("got %d entries, want 1", len(entries))
	}
	got := entries[0]
	if got.Asset.Kind != AssetHFModel || got.Asset.ID != "meta-llama/Llama-3-8B" {
		t.Errorf("asset mismatch: %v", got.Asset)
	}
	if got.SizeBytes != 16_000_000_000 {
		t.Errorf("size: got %d, want 16000000000", got.SizeBytes)
	}
	if !got.LastSeen.Equal(now) {
		t.Errorf("last_seen: got %v, want %v", got.LastSeen, now)
	}
}

func TestRecordAsset_Upsert(t *testing.T) {
	db := setupTestDB(t)
	t1 := time.Now().Add(-time.Hour).Truncate(time.Second)
	t2 := time.Now().Truncate(time.Second)

	entry := HostDataEntry{
		Host:      "host-alpha",
		Asset:     DataAsset{Kind: AssetHFModel, ID: "bert-base"},
		SizeBytes: 1000,
		LastSeen:  t1,
	}
	if err := RecordAsset(db, entry); err != nil {
		t.Fatal(err)
	}

	// Update with new timestamp and size
	entry.SizeBytes = 2000
	entry.LastSeen = t2
	if err := RecordAsset(db, entry); err != nil {
		t.Fatal(err)
	}

	entries, err := ListHostAssets(db, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("upsert should not duplicate: got %d entries", len(entries))
	}
	if entries[0].SizeBytes != 2000 {
		t.Errorf("size not updated: got %d", entries[0].SizeBytes)
	}
	if !entries[0].LastSeen.Equal(t2) {
		t.Errorf("last_seen not updated: got %v, want %v", entries[0].LastSeen, t2)
	}
}

func TestListHostAssets_Empty(t *testing.T) {
	db := setupTestDB(t)
	entries, err := ListHostAssets(db, "nonexistent")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("expected empty, got %d", len(entries))
	}
}

func TestListHostAssets_MultipleHosts(t *testing.T) {
	db := setupTestDB(t)
	now := time.Now().Truncate(time.Second)

	assets := []HostDataEntry{
		{Host: "host-alpha", Asset: DataAsset{AssetHFModel, "llama"}, LastSeen: now},
		{Host: "host-alpha", Asset: DataAsset{AssetHFDataset, "wikitext"}, LastSeen: now},
		{Host: "host-beta", Asset: DataAsset{AssetHFModel, "llama"}, LastSeen: now},
	}
	for _, a := range assets {
		if err := RecordAsset(db, a); err != nil {
			t.Fatal(err)
		}
	}

	hostAlpha, err := ListHostAssets(db, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if len(hostAlpha) != 2 {
		t.Errorf("hostAlpha: got %d assets, want 2", len(hostAlpha))
	}

	hostBeta, err := ListHostAssets(db, "host-beta")
	if err != nil {
		t.Fatal(err)
	}
	if len(hostBeta) != 1 {
		t.Errorf("hostBeta: got %d assets, want 1", len(hostBeta))
	}
}

func TestFindAssetHosts(t *testing.T) {
	db := setupTestDB(t)
	now := time.Now().Truncate(time.Second)

	llama := DataAsset{AssetHFModel, "meta-llama/Llama-3-8B"}

	// Record on two hosts
	for _, host := range []string{"host-alpha", "host-beta"} {
		if err := RecordAsset(db, HostDataEntry{
			Host: host, Asset: llama, LastSeen: now,
		}); err != nil {
			t.Fatal(err)
		}
	}

	hosts, err := FindAssetHosts(context.Background(), db, llama)
	if err != nil {
		t.Fatal(err)
	}
	if len(hosts) != 2 {
		t.Fatalf("got %d hosts, want 2", len(hosts))
	}

	// Should not find unrelated asset
	hosts, err = FindAssetHosts(context.Background(), db, DataAsset{AssetHFModel, "nonexistent"})
	if err != nil {
		t.Fatal(err)
	}
	if len(hosts) != 0 {
		t.Errorf("expected 0 hosts for nonexistent asset, got %d", len(hosts))
	}
}

func TestRemoveStaleEntries(t *testing.T) {
	db := setupTestDB(t)
	old := time.Now().Add(-48 * time.Hour).Truncate(time.Second)
	recent := time.Now().Truncate(time.Second)

	if err := RecordAsset(db, HostDataEntry{
		Host: "host-alpha", Asset: DataAsset{AssetHFModel, "old-model"}, LastSeen: old,
	}); err != nil {
		t.Fatal(err)
	}
	if err := RecordAsset(db, HostDataEntry{
		Host: "host-alpha", Asset: DataAsset{AssetHFModel, "new-model"}, LastSeen: recent,
	}); err != nil {
		t.Fatal(err)
	}

	cutoff := time.Now().Add(-24 * time.Hour)
	removed, err := RemoveStaleEntries(db, "host-alpha", cutoff)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 1 {
		t.Errorf("removed %d, want 1", removed)
	}

	entries, err := ListHostAssets(db, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("got %d entries, want 1", len(entries))
	}
	if entries[0].Asset.ID != "new-model" {
		t.Errorf("wrong entry survived: %s", entries[0].Asset.ID)
	}
}

func TestRemoveStaleEntries_OnlyAffectsSpecifiedHost(t *testing.T) {
	db := setupTestDB(t)
	old := time.Now().Add(-48 * time.Hour).Truncate(time.Second)

	if err := RecordAsset(db, HostDataEntry{
		Host: "host-alpha", Asset: DataAsset{AssetHFModel, "model"}, LastSeen: old,
	}); err != nil {
		t.Fatal(err)
	}
	if err := RecordAsset(db, HostDataEntry{
		Host: "host-beta", Asset: DataAsset{AssetHFModel, "model"}, LastSeen: old,
	}); err != nil {
		t.Fatal(err)
	}

	cutoff := time.Now()
	removed, err := RemoveStaleEntries(db, "host-alpha", cutoff)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 1 {
		t.Errorf("removed %d, want 1", removed)
	}

	// hostBeta's entry should still exist
	entries, err := ListHostAssets(db, "host-beta")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Errorf("hostBeta entry should survive, got %d", len(entries))
	}
}

func TestRemoveStaleEntriesForKinds(t *testing.T) {
	db := setupTestDB(t)
	old := time.Now().Add(-48 * time.Hour).Truncate(time.Second)
	now := time.Now().Truncate(time.Second)

	// Mix of stale and fresh, across different kinds.
	seed := []HostDataEntry{
		// Stale on host-alpha
		{Host: "host-alpha", Asset: DataAsset{AssetHFModel, "stale-hf-model"}, LastSeen: old},
		{Host: "host-alpha", Asset: DataAsset{AssetHFDataset, "stale-hf-dataset"}, LastSeen: old},
		{Host: "host-alpha", Asset: DataAsset{AssetCorpus, "stale-corpus"}, LastSeen: old},
		// Stale checkpoint and job-output — these must NOT be removed
		// because the HF/corpus scans don't cover them.
		{Host: "host-alpha", Asset: DataAsset{AssetCheckpoint, "stale-checkpoint"}, LastSeen: old},
		{Host: "host-alpha", Asset: DataAsset{AssetJobOutput, "stale-output"}, LastSeen: old},
		// Fresh on host-alpha
		{Host: "host-alpha", Asset: DataAsset{AssetHFModel, "fresh-hf-model"}, LastSeen: now},
		// Stale on host-beta — must NOT be removed by a host-alpha scan.
		{Host: "host-beta", Asset: DataAsset{AssetHFModel, "stale-other-host"}, LastSeen: old},
	}
	for _, e := range seed {
		if err := RecordAsset(db, e); err != nil {
			t.Fatal(err)
		}
	}

	cutoff := time.Now().Add(-24 * time.Hour)
	removed, err := RemoveStaleEntriesForKinds(db, "host-alpha", cutoff,
		[]AssetKind{AssetHFModel, AssetHFDataset})
	if err != nil {
		t.Fatal(err)
	}
	if removed != 2 {
		t.Errorf("removed %d, want 2 (stale-hf-model + stale-hf-dataset)", removed)
	}

	entries, err := ListHostAssets(db, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	survived := map[string]bool{}
	for _, e := range entries {
		survived[string(e.Asset.Kind)+":"+e.Asset.ID] = true
	}
	for _, want := range []string{
		"corpus:stale-corpus",
		"checkpoint:stale-checkpoint",
		"job-output:stale-output",
		"hf-model:fresh-hf-model",
	} {
		if !survived[want] {
			t.Errorf("expected %s to survive on host-alpha", want)
		}
	}
	for _, gone := range []string{
		"hf-model:stale-hf-model",
		"hf-dataset:stale-hf-dataset",
	} {
		if survived[gone] {
			t.Errorf("expected %s to be removed", gone)
		}
	}

	// host-beta should be untouched.
	betaEntries, err := ListHostAssets(db, "host-beta")
	if err != nil {
		t.Fatal(err)
	}
	if len(betaEntries) != 1 {
		t.Errorf("host-beta should still have 1 entry, got %d", len(betaEntries))
	}
}

func TestRemoveStaleEntriesForKinds_EmptyKinds(t *testing.T) {
	db := setupTestDB(t)
	old := time.Now().Add(-48 * time.Hour).Truncate(time.Second)
	if err := RecordAsset(db, HostDataEntry{
		Host: "host-alpha", Asset: DataAsset{AssetHFModel, "m"}, LastSeen: old,
	}); err != nil {
		t.Fatal(err)
	}
	removed, err := RemoveStaleEntriesForKinds(db, "host-alpha", time.Now(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 0 {
		t.Errorf("empty kinds slice should remove nothing, got %d", removed)
	}
}

func TestListAllAssets(t *testing.T) {
	db := setupTestDB(t)
	now := time.Now()

	// Record assets on multiple hosts
	assets := []HostDataEntry{
		{Host: "host-beta", Asset: DataAsset{Kind: AssetHFModel, ID: "meta-llama/Llama-3-8B"}, LastSeen: now},
		{Host: "host-alpha", Asset: DataAsset{Kind: AssetHFModel, ID: "meta-llama/Llama-3-8B"}, LastSeen: now},
		{Host: "host-alpha", Asset: DataAsset{Kind: AssetHFDataset, ID: "allenai/dolma"}, LastSeen: now},
	}
	for _, a := range assets {
		if err := RecordAsset(db, a); err != nil {
			t.Fatalf("record: %v", err)
		}
	}

	all, err := ListAllAssets(db)
	if err != nil {
		t.Fatalf("ListAllAssets: %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("expected 3 entries, got %d", len(all))
	}

	// Ordered by kind, id, host — datasets come before models alphabetically
	if all[0].Asset.Kind != AssetHFDataset {
		t.Errorf("first entry should be dataset, got %s", all[0].Asset.Kind)
	}
	// The two model entries should be grouped together
	if all[1].Asset.ID != all[2].Asset.ID {
		t.Errorf("model entries should be grouped: got %s and %s", all[1].Asset.ID, all[2].Asset.ID)
	}
}

func TestRecentAssetUseCounts(t *testing.T) {
	db := setupTestDB(t)
	_, err := db.Exec(`
		CREATE TABLE jobs (
			host TEXT,
			inputs TEXT,
			start_time INTEGER
		)
	`)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	_, err = db.Exec(`
		INSERT INTO jobs (host, inputs, start_time) VALUES
			('host-alpha', '["hf:model-a", "hf-dataset:data-a"]', ?),
			('host-alpha', '["hf:model-a"]', ?),
			('host-beta', '["hf:model-a"]', ?),
			('host-alpha', '["hf:model-a"]', ?)
	`, now.Unix(), now.Add(-time.Hour).Unix(), now.Unix(), now.Add(-48*time.Hour).Unix())
	if err != nil {
		t.Fatal(err)
	}
	entries := []HostDataEntryWithUsage{
		{HostDataEntry: HostDataEntry{Host: "host-alpha", Asset: DataAsset{Kind: AssetHFModel, ID: "model-a"}}},
		{HostDataEntry: HostDataEntry{Host: "host-alpha", Asset: DataAsset{Kind: AssetHFDataset, ID: "data-a"}}},
	}

	counts, err := RecentAssetUseCounts(db, entries, now.Add(-24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}

	if got := counts[evictionEntryKey(entries[0])]; got != 2 {
		t.Fatalf("model count = %d, want 2", got)
	}
	if got := counts[evictionEntryKey(entries[1])]; got != 1 {
		t.Fatalf("dataset count = %d, want 1", got)
	}
}
