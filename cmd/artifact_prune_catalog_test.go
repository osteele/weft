package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

type pruneCatalogStoreFixture struct {
	list     func(context.Context, string) ([]r2.ObjectInfo, error)
	head     func(context.Context, string) (*r2.ObjectInfo, error)
	download func(context.Context, string, io.Writer, time.Duration) (int64, error)
}

func (s pruneCatalogStoreFixture) ListObjects(ctx context.Context, prefix string) ([]r2.ObjectInfo, error) {
	return s.list(ctx, prefix)
}
func (s pruneCatalogStoreFixture) HeadObject(ctx context.Context, key string) (*r2.ObjectInfo, error) {
	return s.head(ctx, key)
}
func (s pruneCatalogStoreFixture) DownloadObjectToWriterWithIdleTimeout(ctx context.Context, key string, dst io.Writer, idle time.Duration) (int64, error) {
	return s.download(ctx, key, dst, idle)
}

func pruneCatalogJob(t *testing.T, database *sql.DB, rental bool) *db.Job {
	t.Helper()
	jobID, err := db.RecordQueued(database, "host-alpha", t.TempDir(), "echo hi", "prune fixture")
	if err != nil {
		t.Fatal(err)
	}
	if rental {
		launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
			t.Fatal(err)
		}
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func TestPruneCatalogMapsExactNamespacesAndKeepsEveryBacking(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	job := pruneCatalogJob(t, database, true)
	for _, entry := range []db.Artifact{
		{JobID: job.ID, Name: "cache", Path: "artifacts/literal.txt", StoredPath: fmt.Sprintf("%d/artifacts/literal.txt", job.ID)},
		{JobID: job.ID, Name: "cached output", Path: "output/model.bin", StoredPath: fmt.Sprintf("%d/output/model.bin", job.ID)},
	} {
		if err := db.UpsertArtifact(database, entry); err != nil {
			t.Fatal(err)
		}
	}
	root := r2keys.JobPrefix(job.ID) + "/"
	listed := []r2.ObjectInfo{
		{Key: r2keys.JobAttemptArtifactFilesPrefix(job.ID, 23) + "output/model.bin", SizeBytes: 13, ETag: `"historical"`},
		{Key: r2keys.JobAttemptOutputsPrefix(job.ID, 23) + "artifacts/literal.txt", SizeBytes: 15, ETag: `"literal"`},
		{Key: r2keys.JobAttemptOutputsPrefix(job.ID, 23) + "output/model.bin", SizeBytes: 17, ETag: `"recent"`},
		{Key: r2keys.JobAttemptOutputsPrefix(job.ID, 0) + "output/model.bin", SizeBytes: 11, ETag: `"legacy"`},
		{Key: r2keys.JobAttemptArtifactFilesPrefix(job.ID, 0) + "output/model.bin", SizeBytes: 12, ETag: `"legacy-artifact"`},
		{Key: root + "runs/0/outputs/output/ignore", SizeBytes: 1},
		{Key: root + "runs/-1/artifacts/files/output/ignore", SizeBytes: 1},
		{Key: root + "runs/023/outputs/output/ignore", SizeBytes: 1},
		{Key: root + "runs/nan/outputs/output/ignore", SizeBytes: 1},
		{Key: root + "runs/23/results/output/ignore", SizeBytes: 1},
		{Key: root + "runs/23/artifacts/manifest.json", SizeBytes: 1},
		{Key: root + "outputs/output/../escape", SizeBytes: 1},
		{Key: root + "artifacts/files/../../escape", SizeBytes: 1},
		{Key: root + "outputs//escape", SizeBytes: 1},
		{Key: root + "outputs/output\\escape", SizeBytes: 1},
		{Key: r2keys.JobPrefix(job.ID+1) + "/outputs/output/foreign", SizeBytes: 1},
	}
	var prefixes []string
	store := pruneCatalogStoreFixture{list: func(_ context.Context, prefix string) ([]r2.ObjectInfo, error) {
		prefixes = append(prefixes, prefix)
		return listed, nil
	}}
	catalog, err := discoverPruneSources(context.Background(), database, []*db.Job{job}, store, true, nil)
	if err != nil || !catalog.Complete || len(catalog.Warnings) != 0 {
		t.Fatalf("catalog = %+v, error = %v", catalog, err)
	}
	if !reflect.DeepEqual(prefixes, []string{root}) {
		t.Fatalf("R2 listings = %v; want exactly one job-prefix listing", prefixes)
	}
	// Registered central-cache bindings are disposable and never backings.
	sources := catalog.Sources["output/model.bin"]
	if len(sources) != 4 {
		t.Fatalf("historical output backings = %+v", sources)
	}
	keys := make(map[string]string)
	for _, source := range sources {
		if source.LocalPath != "" {
			t.Fatalf("central cache copy offered as a prune backing: %+v", source)
		}
		keys[source.Object.Key] = source.Object.ETag
	}
	historical := r2keys.JobAttemptArtifactFilesPrefix(job.ID, 23) + "output/model.bin"
	if keys[historical] != `"historical"` {
		t.Fatalf("lost object identity: %q = %q", historical, keys[historical])
	}
	if len(keys) != 4 || keys[r2keys.JobAttemptOutputsPrefix(job.ID, 0)+"output/model.bin"] != `"legacy"` {
		t.Fatalf("historical keys/ETags = %v", keys)
	}
	literal := catalog.Sources["artifacts/literal.txt"]
	if len(literal) != 1 || literal[0].LocalPath != "" || literal[0].Object.Key != r2keys.JobAttemptOutputsPrefix(job.ID, 23)+"artifacts/literal.txt" {
		t.Fatalf("literal artifacts/ worktree path = %+v", literal)
	}
	if len(catalog.Sources) != 2 {
		t.Fatalf("unrelated or invalid protocol keys leaked: %+v", catalog.Sources)
	}
}

func TestPruneCatalogPartialDiscoveryAndMissingCloudConfig(t *testing.T) {
	database := db.SetupTestDB(t)
	cloud := pruneCatalogJob(t, database, true)
	inventory := pruneCatalogJob(t, database, false)
	for _, job := range []*db.Job{cloud, inventory} {
		if err := db.UpsertArtifact(database, db.Artifact{JobID: job.ID, Name: "saved", Path: "output/saved", StoredPath: fmt.Sprintf("%d/output/saved", job.ID)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := dataloc.RecordAsset(database, dataloc.HostDataEntry{
		Host: "host-alpha",
		Asset: dataloc.DataAsset{
			Kind: dataloc.AssetJobOutput,
			ID:   fmt.Sprintf("%d/output/host-only", inventory.ID),
		},
		Path: "output/host-only",
	}); err != nil {
		t.Fatal(err)
	}
	store := pruneCatalogStoreFixture{list: func(_ context.Context, prefix string) ([]r2.ObjectInfo, error) {
		return []r2.ObjectInfo{{Key: r2keys.JobOutputsPrefix(cloud.ID) + "output/confirmed"}}, errors.New("interrupted pagination")
	}}
	catalog, err := discoverPruneSources(context.Background(), database, []*db.Job{cloud, inventory}, store, true, nil)
	if err != nil || catalog.Complete || len(catalog.Warnings) != 1 || !strings.Contains(catalog.Warnings[0], "interrupted pagination") {
		t.Fatalf("partial catalog = %+v, err = %v", catalog, err)
	}
	if len(catalog.Sources["output/confirmed"]) == 0 {
		t.Fatalf("missing independently successful source: %+v", catalog.Sources)
	}
	if _, ok := catalog.Sources["output/saved"]; ok {
		t.Fatalf("central cache binding offered as a prune backing: %+v", catalog.Sources["output/saved"])
	}
	withoutR2, err := discoverPruneSources(context.Background(), database, []*db.Job{inventory, cloud}, nil, true, nil)
	if err != nil || withoutR2.Complete || len(withoutR2.Warnings) != 1 || !strings.Contains(withoutR2.Warnings[0], fmt.Sprint(cloud.ID)) {
		t.Fatalf("R2 unconfigured = %+v, err = %v", withoutR2, err)
	}
	if len(withoutR2.Sources) != 0 {
		t.Fatalf("sources without any published backing: %+v", withoutR2.Sources)
	}
	if _, ok := withoutR2.Sources["output/host-only"]; ok {
		t.Fatalf("host-data row misclassified as recoverable local cache: %+v", withoutR2.Sources["output/host-only"])
	}
}

func TestPruneCatalogDeterministicMergeDespiteReverseCompletion(t *testing.T) {
	database := db.SetupTestDB(t)
	first, second := pruneCatalogJob(t, database, true), pruneCatalogJob(t, database, true)
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondFinished := make(chan struct{})
	store := pruneCatalogStoreFixture{list: func(ctx context.Context, prefix string) ([]r2.ObjectInfo, error) {
		switch prefix {
		case r2keys.JobPrefix(first.ID) + "/":
			close(firstStarted)
			select {
			case <-releaseFirst:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return []r2.ObjectInfo{{Key: r2keys.JobOutputsPrefix(first.ID) + "output/shared"}}, errors.New("first failed after page")
		case r2keys.JobPrefix(second.ID) + "/":
			close(secondFinished)
			return []r2.ObjectInfo{{Key: r2keys.JobOutputsPrefix(second.ID) + "output/shared"}}, errors.New("second failed after page")
		default:
			return nil, fmt.Errorf("unexpected prefix %q", prefix)
		}
	}}
	type outcome struct {
		catalog pruneCatalog
		err     error
	}
	finished := make(chan outcome, 1)
	go func() {
		catalog, err := discoverPruneSources(context.Background(), database, []*db.Job{first, second}, store, true, nil)
		finished <- outcome{catalog, err}
	}()
	<-firstStarted
	<-secondFinished
	close(releaseFirst)
	got := <-finished
	if got.err != nil || got.catalog.Complete || len(got.catalog.Warnings) != 2 || !strings.Contains(got.catalog.Warnings[0], "first failed") || !strings.Contains(got.catalog.Warnings[1], "second failed") {
		t.Fatalf("merge = %+v, error = %v", got.catalog, got.err)
	}
	sources := got.catalog.Sources["output/shared"]
	if len(sources) != 2 || sources[0].Object.Key != r2keys.JobOutputsPrefix(first.ID)+"output/shared" || sources[1].Object.Key != r2keys.JobOutputsPrefix(second.ID)+"output/shared" {
		t.Fatalf("merge order = %+v", sources)
	}
}

func TestPruneRemoteStoreSharesSemaphoreAcrossCatalogHeadAndDownload(t *testing.T) {
	database := db.SetupTestDB(t)
	first, second := pruneCatalogJob(t, database, true), pruneCatalogJob(t, database, true)
	listStarted := make(chan struct{})
	releaseList := make(chan struct{})
	var mu sync.Mutex
	active, peak := 0, 0
	var calls []string
	enter := func(label string) {
		mu.Lock()
		active++
		if active > peak {
			peak = active
		}
		calls = append(calls, label)
		mu.Unlock()
	}
	leave := func() { mu.Lock(); active--; mu.Unlock() }
	backend := pruneCatalogStoreFixture{
		list: func(ctx context.Context, prefix string) ([]r2.ObjectInfo, error) {
			enter("list:" + prefix)
			defer leave()
			if prefix == r2keys.JobPrefix(first.ID)+"/" {
				close(listStarted)
				select {
				case <-releaseList:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return nil, nil
		},
		head: func(_ context.Context, key string) (*r2.ObjectInfo, error) {
			enter("head:" + key)
			defer leave()
			return &r2.ObjectInfo{Key: key}, nil
		},
		download: func(_ context.Context, key string, dst io.Writer, idle time.Duration) (int64, error) {
			enter("download:" + key)
			defer leave()
			return io.Copy(dst, bytes.NewBufferString("ok"))
		},
	}
	shared := newPruneRemoteStore(backend, 1)
	catalogDone := make(chan error, 1)
	go func() {
		_, err := discoverPruneSources(context.Background(), database, []*db.Job{first}, shared, true, nil)
		catalogDone <- err
	}()
	<-listStarted
	blockedCtx, cancelBlocked := context.WithTimeout(context.Background(), 250*time.Millisecond)
	_, blockedErr := shared.HeadObject(blockedCtx, "capacity-probe")
	cancelBlocked()
	if !errors.Is(blockedErr, context.DeadlineExceeded) {
		t.Fatalf("HEAD exceeded the occupied network budget: %v", blockedErr)
	}

	waitingCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := shared.HeadObject(waitingCtx, "cancelled"); !errors.Is(err, context.Canceled) {
		t.Fatalf("queued cancellation = %v", err)
	}
	secondDone := make(chan error, 1)
	go func() {
		_, err := discoverPruneSources(context.Background(), database, []*db.Job{second}, shared, true, nil)
		secondDone <- err
	}()
	headDone := make(chan error, 1)
	go func() { _, err := shared.HeadObject(context.Background(), "head"); headDone <- err }()
	downloadDone := make(chan error, 1)
	go func() {
		var dst bytes.Buffer
		_, err := shared.DownloadObjectToWriterWithIdleTimeout(context.Background(), "stream", &dst, time.Second)
		if err == nil && dst.String() != "ok" {
			err = fmt.Errorf("downloaded %q", dst.String())
		}
		downloadDone <- err
	}()
	mu.Lock()
	inFlight, before := active, len(calls)
	mu.Unlock()
	if inFlight != 1 || before != 1 {
		t.Fatalf("network operations started while slot held: active=%d calls=%d", inFlight, before)
	}
	close(releaseList)
	for _, done := range []<-chan error{catalogDone, secondDone, headDone, downloadDone} {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if peak != 1 || active != 0 || len(calls) != 4 {
		t.Fatalf("shared network budget peak=%d active=%d calls=%v", peak, active, calls)
	}
}

func TestPruneRemoteStoreReleasesSlotAfterErrorsAndQueuedCancel(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	backend := pruneCatalogStoreFixture{
		list: func(ctx context.Context, _ string) ([]r2.ObjectInfo, error) {
			close(started)
			select {
			case <-release:
				return nil, errors.New("list failed")
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
		head: func(_ context.Context, key string) (*r2.ObjectInfo, error) {
			if key == "failed" {
				return nil, errors.New("head failed")
			}
			return &r2.ObjectInfo{Key: key}, nil
		},
		download: func(_ context.Context, _ string, _ io.Writer, _ time.Duration) (int64, error) {
			return 0, errors.New("download failed")
		},
	}
	store := newPruneRemoteStore(backend, 1)
	listDone := make(chan error, 1)
	go func() { _, err := store.ListObjects(context.Background(), "prefix"); listDone <- err }()
	<-started
	waitCtx, cancel := context.WithCancel(context.Background())
	waitDone := make(chan error, 1)
	go func() { _, err := store.HeadObject(waitCtx, "queued"); waitDone <- err }()
	cancel()
	if err := <-waitDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("waiting for network slot ignored cancellation: %v", err)
	}
	close(release)
	if err := <-listDone; err == nil || err.Error() != "list failed" {
		t.Fatalf("list error: %v", err)
	}
	if _, err := store.HeadObject(context.Background(), "failed"); err == nil || err.Error() != "head failed" {
		t.Fatalf("head error: %v", err)
	}
	if _, err := store.DownloadObjectToWriterWithIdleTimeout(context.Background(), "failed", io.Discard, time.Second); err == nil || err.Error() != "download failed" {
		t.Fatalf("download error: %v", err)
	}
	if got, err := store.HeadObject(context.Background(), "still available"); err != nil || got == nil || got.Key != "still available" {
		t.Fatalf("semaphore slot leaked after errors: got=%+v err=%v", got, err)
	}
}

func TestPruneCatalogCancellationJoinsWorkers(t *testing.T) {
	database := db.SetupTestDB(t)
	job := pruneCatalogJob(t, database, true)
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	finished := make(chan struct{})
	store := pruneCatalogStoreFixture{list: func(ctx context.Context, _ string) ([]r2.ObjectInfo, error) {
		close(started)
		<-ctx.Done()
		defer close(finished)
		return nil, ctx.Err()
	}}
	result := make(chan error, 1)
	go func() { _, err := discoverPruneSources(ctx, database, []*db.Job{job}, store, true, nil); result <- err }()
	<-started
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled catalog: %v", err)
	}
	select {
	case <-finished:
	default:
		t.Fatal("catalog returned before worker joined")
	}
}
