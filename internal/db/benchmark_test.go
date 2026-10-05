package db

import "testing"

func TestBenchmarkAliasStoredAndLegacyTags(t *testing.T) {
	database := SetupTestDB(t)
	id, err := RecordQueuedWithGPU(database, "", t.TempDir(), "true", "benchmark", "a100")
	if err != nil {
		t.Fatal(err)
	}
	for _, tag := range []string{"benchmark", TagBenchmark} {
		if err := SetJobTags(database, id, []string{tag}); err != nil {
			t.Fatal(err)
		}
		job, err := GetJobByID(database, id)
		if err != nil || !job.HasTag(TagBenchmark) || !HasBenchmarkTag(job.Tags) {
			t.Fatalf("tag=%s job=%+v err=%v", tag, job, err)
		}
		if err := AddJobTag(database, id, TagInterruptible); err == nil {
			t.Fatalf("%s allowed with interruptible", tag)
		}
	}
	// Existing rows and manifests containing the short spelling must work
	// without mutating historical attempts or requiring a data migration.
	if _, err := database.Exec(`UPDATE jobs SET tags = '["benchmark"]' WHERE id = ?`, id); err != nil {
		t.Fatal(err)
	}
	job, err := GetJobByID(database, id)
	if err != nil || len(job.Tags) != 1 || job.Tags[0] != TagBenchmark {
		t.Fatalf("legacy read=%+v err=%v", job, err)
	}
	if !HasBenchmarkTag([]string{"benchmark"}) {
		t.Fatal("raw cloud manifest alias ignored")
	}
	if err := RemoveJobTag(database, id, "benchmark"); err != nil {
		t.Fatal(err)
	}
	job, err = GetJobByID(database, id)
	if err != nil || HasBenchmarkTag(job.Tags) {
		t.Fatalf("alias removal=%+v err=%v", job, err)
	}
}
