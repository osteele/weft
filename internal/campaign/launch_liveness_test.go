package campaign

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

// stallingLaunchStore is an R2 endpoint whose selected PUTs never answer
// until the client gives up, like a stalled upload on a saturated link.
type stallingLaunchStore struct {
	client       *r2.Client
	mu           sync.Mutex
	objects      map[string][]byte
	stall        func(key string) bool
	failResponse func(key string) bool
	stalled      chan string
	release      chan struct{}
}

func newStallingLaunchStore(t *testing.T) *stallingLaunchStore {
	t.Helper()
	store := &stallingLaunchStore{
		objects: make(map[string][]byte),
		stalled: make(chan string, 16),
		release: make(chan struct{}),
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
			prefix := r.URL.Query().Get("prefix")
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated>`)
			store.mu.Lock()
			for objectKey, body := range store.objects {
				if strings.HasPrefix(objectKey, prefix) {
					_, _ = fmt.Fprintf(w, `<Contents><Key>%s</Key><Size>%d</Size></Contents>`, objectKey, len(body))
				}
			}
			store.mu.Unlock()
			_, _ = io.WriteString(w, `</ListBucketResult>`)
			return
		}
		key := strings.TrimPrefix(r.URL.Path, "/test/")
		if r.Method != http.MethodPut {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		store.mu.Lock()
		stall := store.stall
		store.mu.Unlock()
		if stall != nil && stall(key) {
			select {
			case store.stalled <- key:
			default:
			}
			select {
			case <-r.Context().Done():
			case <-store.release:
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		store.mu.Lock()
		store.objects[key] = body
		failResponse := store.failResponse
		store.mu.Unlock()
		if failResponse != nil && failResponse(key) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("ETag", `"test-etag"`)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	// Registered after server.Close so it runs first: no handler outlives the test.
	t.Cleanup(func() { close(store.release) })
	client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test", AccessKeyID: "test", SecretAccessKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	store.client = client
	return store
}

func (s *stallingLaunchStore) setStall(stall func(key string) bool) {
	s.mu.Lock()
	s.stall = stall
	s.mu.Unlock()
}

func withLaunchStartupPublicationTimeout(t *testing.T, d time.Duration) {
	t.Helper()
	previous := launchStartupPublicationTimeout
	launchStartupPublicationTimeout = d
	t.Cleanup(func() { launchStartupPublicationTimeout = previous })
}

type launchOutcome struct {
	id  int64
	err error
}

// launchWithin runs LaunchInstance and fails the test if it does not return
// within bound: an unbounded wait here is exactly a placement pass, and its
// singleton slot, held indefinitely by one stalled dependency.
func launchWithin(t *testing.T, bound time.Duration, launch func() (int64, error)) launchOutcome {
	t.Helper()
	done := make(chan launchOutcome, 1)
	go func() {
		id, err := launch()
		done <- launchOutcome{id: id, err: err}
	}()
	select {
	case out := <-done:
		return out
	case <-time.After(bound):
		t.Fatalf("LaunchInstance did not return within %s while a dependency was stalled", bound)
		return launchOutcome{}
	}
}

// A stalled startup publication ends within its phase bound or when the
// owning pass ends, before any provider create. Its reservation is released
// and the job returns to placement. Once publication recovers, ordinary
// placement of the same job admits exactly one rental.
func TestLaunchInstanceStalledStartupPublicationDefersWithoutRental(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cancel bool
	}{
		{name: "phase bound expires"},
		{name: "owning pass ends", cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			if tc.cancel {
				// Only the pass ending can stop this launch.
				withLaunchStartupPublicationTimeout(t, time.Hour)
			} else {
				withLaunchStartupPublicationTimeout(t, 2*time.Second)
			}
			database := setupTestDB(t)
			store := newStallingLaunchStore(t)
			store.setStall(func(key string) bool { return strings.HasPrefix(key, "bootstrap/") && strings.HasSuffix(key, ".sh") })
			jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo stalled", "stalled publication", "")
			if err != nil {
				t.Fatal(err)
			}
			var mu sync.Mutex
			creates := 0
			client := &cloud.MockClient{
				ProviderVal: cloud.ProviderVastai,
				CreateInstanceFunc: func(string, cloud.CreateOpts) (*cloud.Instance, error) {
					mu.Lock()
					creates++
					mu.Unlock()
					return &cloud.Instance{ProviderID: "rental-created", Provider: cloud.ProviderVastai, Status: cloud.ProviderStatusRunning}, nil
				},
				ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
					return &cloud.Instance{ProviderID: id, Provider: cloud.ProviderVastai, Status: cloud.ProviderStatusRunning}, nil
				},
				DestroyInstanceFunc: func(string) error {
					t.Error("destroy called although no stalled launch created a rental")
					return nil
				},
			}
			createCount := func() int {
				mu.Lock()
				defer mu.Unlock()
				return creates
			}
			launch := func(ctx context.Context) (int64, error) {
				job, err := db.GetJobByID(database, jobID)
				if err != nil {
					return 0, err
				}
				return LaunchInstance(ctx, client, nil, database, nil, InstanceGroup{Jobs: []*db.Job{job}},
					cloud.Offer{Provider: cloud.ProviderVastai, ProviderID: "offer", CostPerHour: .25}, LaunchOpts{},
					cloud.R2Config{Bucket: "test"}, cloud.CreateOpts{Image: cloud.DefaultImage},
					R2Assets{Client: store.client, AgentR2Key: "agents/test"}, nil, nil, nil)
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancel {
				go func() {
					select {
					case <-store.stalled:
						cancel()
					case <-ctx.Done():
					}
				}()
			}
			stalled := launchWithin(t, 30*time.Second, func() (int64, error) { return launch(ctx) })
			if stalled.err == nil {
				t.Fatal("launch with a stalled startup publication reported success")
			}
			if got := createCount(); got != 0 {
				t.Fatalf("provider creates after stalled pre-create publication = %d, want 0", got)
			}
			first, err := db.GetLaunch(database, stalled.id)
			if err != nil || first == nil {
				t.Fatalf("stalled launch row: %+v, %v", first, err)
			}
			if first.ProviderInstanceID != "" || first.Status == db.LaunchStatusRunning || first.Status == db.LaunchStatusLaunching {
				t.Fatalf("stalled launch = status %q provider %q, want a closed launch with no rental", first.Status, first.ProviderInstanceID)
			}
			attempts, err := db.ListRentalCreateAttempts(database, db.RentalCreateAttemptFilter{LaunchID: stalled.id})
			if err != nil {
				t.Fatal(err)
			}
			for _, attempt := range attempts {
				if !attempt.DispatchedAt.IsZero() || attempt.ProviderInstanceID != "" {
					t.Fatalf("stalled launch dispatched a provider create: %+v", attempt)
				}
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.LaunchID != nil || job.EffectiveStatus() != db.StatusQueued {
				t.Fatalf("job after deferred launch = launch %v status %q, want queued and unplaced", job.LaunchID, job.EffectiveStatus())
			}

			// The dependency recovers; an ordinary placement proceeds.
			store.setStall(nil)
			launchStartupPublicationTimeout = time.Minute
			next := launchWithin(t, 30*time.Second, func() (int64, error) { return launch(t.Context()) })
			if next.err != nil {
				t.Fatalf("ordinary placement after the deferred launch: %v", next.err)
			}
			if got := createCount(); got != 1 {
				t.Fatalf("provider creates = %d, want exactly one admission", got)
			}
			job, err = db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.LaunchID == nil || *job.LaunchID != next.id || next.id == stalled.id {
				t.Fatalf("job placement = %v, want the new launch %d", job.LaunchID, next.id)
			}
		})
	}
}

// After a provider create succeeds, an admission publication that cannot be
// confirmed within its bound is an unknown outcome. The launch keeps its
// provider identity and its job, nothing is destroyed, and a further
// placement attempt for the job admits no duplicate rental.
func TestLaunchCampaignUnknownAdmissionRetainsCustody(t *testing.T) {
	for _, tc := range []struct {
		name         string
		failResponse bool
	}{
		{name: "deadline"},
		{name: "published without successful response", failResponse: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			timeout := 2 * time.Second
			if tc.failResponse {
				timeout = time.Minute
			}
			withLaunchStartupPublicationTimeout(t, timeout)
			database := setupTestDB(t)
			store := newStallingLaunchStore(t)
			jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo admitted", "unknown admission", "")
			if err != nil {
				t.Fatal(err)
			}
			var mu sync.Mutex
			var registered int64
			isAdmission := func(key string) bool {
				mu.Lock()
				defer mu.Unlock()
				return registered != 0 && key == r2keys.InstanceStartupAccepted(registered)
			}
			if tc.failResponse {
				store.mu.Lock()
				store.failResponse = isAdmission
				store.mu.Unlock()
			} else {
				store.setStall(isAdmission)
			}
			creates, destroys := 0, 0
			client := &cloud.MockClient{
				ProviderVal: cloud.ProviderVastai,
				CreateInstanceFunc: func(string, cloud.CreateOpts) (*cloud.Instance, error) {
					mu.Lock()
					creates++
					mu.Unlock()
					return &cloud.Instance{ProviderID: "rental-live", Provider: cloud.ProviderVastai, Status: cloud.ProviderStatusRunning}, nil
				},
				ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
					return &cloud.Instance{ProviderID: id, Provider: cloud.ProviderVastai, Status: cloud.ProviderStatusRunning}, nil
				},
				DestroyInstanceFunc: func(string) error {
					mu.Lock()
					destroys++
					mu.Unlock()
					return nil
				},
			}
			var campaignID int64
			launch := func() (int64, error) {
				job, err := db.GetJobByID(database, jobID)
				if err != nil {
					return 0, err
				}
				stager := &R2AssetStager{
					Client: store.client, AgentVersion: "test",
					agentKey: newStringPromise(), sourcePromises: map[string]*sourceUploadPromise{},
				}
				stager.agentKey.resolve("agents/test", nil)
				result, err := LaunchCampaignWithAssetStager(stager, []cloud.Client{client}, database,
					[]InstanceGroup{{Jobs: []*db.Job{job}}},
					[]cloud.Offer{{Provider: cloud.ProviderVastai, ProviderID: "offer", CostPerHour: .25}},
					nil, nil, LaunchOpts{}, cloud.R2Config{Bucket: "test"},
					func(cloud.Provider) (cloud.CreateOpts, error) {
						return cloud.CreateOpts{Image: cloud.DefaultImage}, nil
					}, nil, func(id int64) { campaignID = id }, func(_ InstanceGroup, id int64) {
						mu.Lock()
						registered = id
						mu.Unlock()
					})
				if err != nil {
					return 0, err
				}
				err = errors.Join(result.Errors...)
				var unknown *launchOutcomeUnknownError
				if errors.As(err, &unknown) {
					return unknown.LaunchID, err
				}
				return 0, err
			}

			out := launchWithin(t, 30*time.Second, launch)
			var unknown *launchOutcomeUnknownError
			if !errors.As(out.err, &unknown) || unknown.LaunchID != out.id {
				t.Fatalf("stalled admission error = %v, want an unknown outcome for launch %d", out.err, out.id)
			}
			if tc.failResponse {
				if errors.Is(out.err, context.DeadlineExceeded) {
					t.Fatalf("response failure reached the phase deadline instead of exercising an earlier unconfirmed write: %v", out.err)
				}
				store.mu.Lock()
				acceptance := string(store.objects[r2keys.InstanceStartupAccepted(out.id)])
				store.mu.Unlock()
				if acceptance != "vastai:rental-live" {
					t.Fatalf("unconfirmed startup publication bytes = %q, want the recorded provider identity", acceptance)
				}
			}
			if isRetryableCreateError(out.err) {
				t.Fatalf("unknown outcome is retryable and could authorize a replacement launch: %v", out.err)
			}
			mu.Lock()
			gotCreates, gotDestroys := creates, destroys
			mu.Unlock()
			if gotCreates != 1 || gotDestroys != 0 {
				t.Fatalf("creates=%d destroys=%d, want the created rental retained", gotCreates, gotDestroys)
			}
			launched, err := db.GetLaunch(database, out.id)
			if err != nil || launched == nil {
				t.Fatalf("launch row: %+v, %v", launched, err)
			}
			if launched.Status != db.LaunchStatusLaunching || launched.ProviderInstanceID != "rental-live" {
				t.Fatalf("launch = status %q provider %q, want launching with its provider identity retained", launched.Status, launched.ProviderInstanceID)
			}
			attempts, err := db.ListRentalCreateAttempts(database, db.RentalCreateAttemptFilter{LaunchID: out.id})
			if err != nil {
				t.Fatal(err)
			}
			retained := false
			for _, attempt := range attempts {
				if attempt.ProviderInstanceID == "rental-live" && attempt.DestroySucceededAt.IsZero() {
					retained = true
				}
			}
			if !retained {
				t.Fatalf("rental create custody not retained: %+v", attempts)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.LaunchID == nil || *job.LaunchID != out.id {
				t.Fatalf("job launch = %v, want it to stay with launch %d", job.LaunchID, out.id)
			}
			batch, err := db.GetCampaign(database, campaignID)
			if err != nil || batch.Status != db.CampaignStatusRunning {
				t.Fatalf("campaign abandoned unknown rental custody: %+v, %v", batch, err)
			}

			// Another placement attempt for the same job must not admit a duplicate.
			store.setStall(nil)
			again := launchWithin(t, 30*time.Second, launch)
			if again.err == nil {
				t.Fatal("second placement of a job held by an unknown-outcome launch reported success")
			}
			mu.Lock()
			gotCreates, gotDestroys = creates, destroys
			mu.Unlock()
			if gotCreates != 1 || gotDestroys != 0 {
				t.Fatalf("after second placement creates=%d destroys=%d, want no duplicate rental and no cleanup", gotCreates, gotDestroys)
			}
			job, err = db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.LaunchID == nil || *job.LaunchID != out.id {
				t.Fatalf("job launch after second placement = %v, want launch %d", job.LaunchID, out.id)
			}
		})
	}
}
