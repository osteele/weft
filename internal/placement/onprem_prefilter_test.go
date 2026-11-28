package placement

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
)

func TestPrefilterOnPremSkipsCordonedHostMetrics(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.SetInventoryExecutionTargetCordoned(database, "host-b", true, "maintenance"); err != nil {
		t.Fatal(err)
	}
	originalLoad, originalCollect := loadInventoryHosts, collectOnPremMetrics
	t.Cleanup(func() { loadInventoryHosts, collectOnPremMetrics = originalLoad, originalCollect })
	loadInventoryHosts = func() ([]inventory.HostSpec, error) {
		return []inventory.HostSpec{{Name: "host-a"}, {Name: "host-b"}}, nil
	}
	probedEligibleHost := false
	collectOnPremMetrics = func(_ *sql.DB, hosts []string, _ time.Duration) map[string]*HostMetrics {
		for _, host := range hosts {
			if host == "host-b" {
				t.Fatal("cordoned host reached prefilter metrics collector")
			}
			if host == "host-a" {
				probedEligibleHost = true
			}
		}
		return map[string]*HostMetrics{"host-a": {QueueDepth: 0}}
	}
	jobs := []*db.Job{{ID: 1}}
	PrefilterOnPrem(context.Background(), database, jobs, nil, PrefilterCallbacks{})
	if !probedEligibleHost {
		t.Fatal("non-cordoned host was not probed")
	}
}

func TestPrefilterOnPremPlacesOnlyReachableInventoryJobs(t *testing.T) {
	database := db.SetupTestDB(t)

	job1, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py --epochs 1", "job 1", "nvidia")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU(job1): %v", err)
	}
	job2, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py --epochs 2", "job 2", "nvidia")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU(job2): %v", err)
	}
	rentalID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python rental.py", "rental", "nvidia")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU(rental): %v", err)
	}

	jobs := []*db.Job{
		{ID: rentalID, GPUClass: "nvidia", Command: "python rental.py", Tags: []string{db.TagRental}},
		{ID: job1, GPUClass: "nvidia", Command: "python train.py --epochs 1"},
		{ID: job2, GPUClass: "nvidia", Command: "python train.py --epochs 2"},
	}

	originalLoad := loadInventoryHosts
	originalCollect := collectOnPremMetrics
	t.Cleanup(func() {
		loadInventoryHosts = originalLoad
		collectOnPremMetrics = originalCollect
	})

	hosts := []inventory.HostSpec{
		{Name: "host-a", OS: "linux", Arch: "amd64", CPUCores: 16, Memory: "64GB",
			GPUs: []inventory.GPUSpec{{Name: "A100", Class: "a100", Memory: "40GB", Indices: []int{0}}}},
		{Name: "host-b", OS: "linux", Arch: "amd64", CPUCores: 16, Memory: "64GB",
			GPUs: []inventory.GPUSpec{{Name: "A100", Class: "a100", Memory: "40GB", Indices: []int{0}}}},
	}

	loadInventoryHosts = func() ([]inventory.HostSpec, error) {
		return hosts, nil
	}
	collectOnPremMetrics = func(_ *sql.DB, names []string, timeout time.Duration) map[string]*HostMetrics {
		return map[string]*HostMetrics{
			"host-a": {QueueDepth: 0},
		}
	}

	remaining := PrefilterOnPrem(context.Background(), database, jobs, nil, PrefilterCallbacks{})
	if len(remaining) != 1 || remaining[0].ID != rentalID {
		t.Fatalf("remaining jobs = %#v, want only rental job %d", remaining, rentalID)
	}

	for _, jobID := range []int64{job1, job2} {
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			t.Fatalf("GetJobByID(%d): %v", jobID, err)
		}
		if job.Host != "host-a" {
			t.Fatalf("job %d host = %q, want host-a", jobID, job.Host)
		}
	}
	rental, err := db.GetJobByID(database, rentalID)
	if err != nil {
		t.Fatalf("GetJobByID(rental): %v", err)
	}
	if rental.Host != "" || rental.Status != db.StatusQueued {
		t.Fatalf("rental placement changed: host=%q status=%q", rental.Host, rental.Status)
	}
}

func TestPrefilterOnPrem_RentalOnlyDoesNotProbeHosts(t *testing.T) {
	jobs := []*db.Job{
		{ID: 1, Tags: []string{db.TagRental}},
		{ID: 2, Tags: []string{"cpu-intensive", db.TagRental}},
		{ID: 3, Tags: []string{"cloud"}},
	}
	originalLoad := loadInventoryHosts
	originalCollect := collectOnPremMetrics
	t.Cleanup(func() {
		loadInventoryHosts = originalLoad
		collectOnPremMetrics = originalCollect
	})
	loadInventoryHosts = func() ([]inventory.HostSpec, error) {
		return []inventory.HostSpec{{Name: "host-alpha"}}, nil
	}
	collectOnPremMetrics = func(_ *sql.DB, hosts []string, _ time.Duration) map[string]*HostMetrics {
		t.Fatalf("rental-only placement attempted host probes: %v", hosts)
		return nil
	}

	remaining := PrefilterOnPrem(context.Background(), nil, jobs, nil, PrefilterCallbacks{})
	if len(remaining) != len(jobs) {
		t.Fatalf("remaining jobs = %d, want %d", len(remaining), len(jobs))
	}
	for i, job := range remaining {
		if job.ID != jobs[i].ID {
			t.Fatalf("remaining job %d = %d, want %d", i, job.ID, jobs[i].ID)
		}
	}
}
