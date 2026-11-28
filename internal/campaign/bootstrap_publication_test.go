package campaign

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/runpod"
	"github.com/osteele/weft/internal/vastai"
)

type bootstrapTestStore struct {
	client     *r2.Client
	mu         sync.Mutex
	objects    map[string][]byte
	failPrefix string
	afterPut   func(string)
}

func newBootstrapTestStore(t *testing.T, failPrefix string) *bootstrapTestStore {
	t.Helper()
	store := &bootstrapTestStore{objects: make(map[string][]byte), failPrefix: failPrefix}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/test/")
		if r.Method != http.MethodPut {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if store.failPrefix != "" && strings.HasPrefix(key, store.failPrefix) {
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `<Error><Code>AccessDenied</Code><Message>injected publication failure</Message></Error>`)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read publication: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		store.mu.Lock()
		store.objects[key] = body
		afterPut := store.afterPut
		store.mu.Unlock()
		if afterPut != nil {
			afterPut(key)
		}
		w.Header().Set("ETag", `"test-etag"`)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	var err error
	store.client, err = r2.New(r2.Config{Endpoint: server.URL, Bucket: "test", AccessKeyID: "test", SecretAccessKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func (s *bootstrapTestStore) object(key string) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.objects[key]
}

type bootstrapPublicationClient struct {
	*cloud.MockClient
}

func (c *bootstrapPublicationClient) SelfDestructCmd(id, rentalAPIKey string) string {
	if c.Provider() == cloud.ProviderRunpod {
		return runpod.NewCloudClient().SelfDestructCmd(id, rentalAPIKey)
	}
	return vastai.NewCloudClient(nil).SelfDestructCmd(id, rentalAPIKey)
}

func assertBootstrapRuntimeDestroyID(t *testing.T, command string, provider cloud.Provider) {
	t.Helper()
	dir := t.TempDir()
	logPath := filepath.Join(dir, "calls")
	stub := "#!/bin/bash\nprintf '%s\\n' \"$*\" >> \"$CALLS\"\nprintf 204\n"
	if err := os.WriteFile(filepath.Join(dir, "curl"), []byte(stub), 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("bash", "-c", command)
	cmd.Env = []string{"PATH=" + dir + ":/usr/bin:/bin", "CALLS=" + logPath,
		"CONTAINER_ID=runtime-vast-id", "CONTAINER_API_KEY=instance-key",
		"RUNPOD_POD_ID=runtime-pod-id", "RUNPOD_API_KEY=pod-key"}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("runtime self-destruct: %v: %s", err, out)
	}
	calls, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	want := "instances/runtime-vast-id/"
	if provider == cloud.ProviderRunpod {
		want = "pods/runtime-pod-id"
	}
	if !strings.Contains(string(calls), want) {
		t.Fatalf("self-destruct did not resolve injected ID: %s", calls)
	}
}

func TestLaunchInstancePublishesStartupBeforeEveryProviderCreate(t *testing.T) {
	for _, replacement := range []bool{false, true} {
		t.Run(fmt.Sprintf("replacement=%v", replacement), func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			database := setupTestDB(t)
			defer database.Close()
			store := newBootstrapTestStore(t, "")
			jobID := recordQueuedFixtureJob(t, database, testProjectDir(t), "echo startup", "startup", "")
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			var launchID int64
			creates := 0
			makeClient := func(provider cloud.Provider) *bootstrapPublicationClient {
				return &bootstrapPublicationClient{MockClient: &cloud.MockClient{
					ProviderVal: provider,
					CreateInstanceFunc: func(_ string, opts cloud.CreateOpts) (*cloud.Instance, error) {
						creates++
						if len(store.object(r2keys.InstanceStartupAccepted(launchID))) != 0 {
							t.Fatal("startup authorized before provider acceptance")
						}
						var manifest cloud.CampaignManifest
						if err := json.Unmarshal(store.object(r2keys.CampaignManifest(launchID)), &manifest); err != nil {
							t.Fatalf("manifest unavailable at provider create: %v", err)
						}
						if manifest.Provider != string(provider) || len(manifest.Jobs) != 1 || manifest.Jobs[0].ID != jobID {
							t.Fatalf("wrong manifest at create: %+v", manifest)
						}
						assertBootstrapRuntimeDestroyID(t, manifest.SelfDestructCmd, provider)
						if manifest.CostPerHourCents != creates*25 {
							t.Fatalf("cost = %d, want %d", manifest.CostPerHourCents, creates*25)
						}
						if len(store.object(r2keys.BootstrapScript(launchID))) == 0 {
							t.Fatal("bootstrap unavailable at provider create")
						}
						if provider == cloud.ProviderVastai && !strings.Contains(opts.OnStartCmd, r2keys.BootstrapScript(launchID)) {
							t.Fatal("Vast create missing OnStart bootstrap key")
						}
						if provider == cloud.ProviderRunpod && opts.OnStartCmd != "" {
							t.Fatal("RunPod create retained Vast OnStart")
						}
						if replacement && creates == 1 {
							return nil, &cloud.CreateError{Disposition: cloud.CreateAllocationNone, Err: fmt.Errorf("%w: unavailable", cloud.ErrOfferUnavailable)}
						}
						return &cloud.Instance{ProviderID: "created-instance", Provider: provider, Status: cloud.ProviderStatusRunning}, nil
					},
					ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
						if len(store.object(r2keys.InstanceStartupAccepted(launchID))) != 0 {
							t.Fatal("startup authorized before readback admission")
						}
						return &cloud.Instance{ProviderID: id, Provider: provider, Status: cloud.ProviderStatusRunning}, nil
					},
				}}
			}
			// Start with RunPod and replace with Vast: the successful provider
			// starts autonomously and must see its own manifest and OnStart.
			initialProvider := cloud.ProviderVastai
			if replacement {
				initialProvider = cloud.ProviderRunpod
			}
			initial := makeClient(initialProvider)
			vast := makeClient(cloud.ProviderVastai)
			var replace replacementOfferFunc
			if replacement {
				replace = func(map[string]struct{}) (*cloud.Offer, error) {
					return &cloud.Offer{Provider: cloud.ProviderVastai, ProviderID: "replacement", CostPerHour: .50}, nil
				}
			}
			_, err = LaunchInstance(context.Background(), initial, []cloud.Client{initial, vast}, database, nil,
				InstanceGroup{Jobs: []*db.Job{job}}, cloud.Offer{Provider: initialProvider, ProviderID: "initial", CostPerHour: .25},
				LaunchOpts{}, cloud.R2Config{Bucket: "test"}, cloud.CreateOpts{Image: cloud.DefaultImage},
				R2Assets{Client: store.client, AgentR2Key: "agents/test"}, replace, nil, func(id int64) { launchID = id })
			if err != nil {
				t.Fatalf("LaunchInstance: %v", err)
			}
			if got := string(store.object(r2keys.InstanceStartupAccepted(launchID))); got != "vastai:created-instance" {
				t.Fatalf("startup acceptance = %q", got)
			}
			wantCreates := 1
			if replacement {
				wantCreates = 2
			}
			if creates != wantCreates {
				t.Fatalf("creates = %d, want %d", creates, wantCreates)
			}
		})
	}
}

func TestLaunchInstanceCancelledDuringPublicationDoesNotCreateRental(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	store := newBootstrapTestStore(t, "")
	jobID := recordQueuedFixtureJob(t, database, testProjectDir(t), "echo startup", "startup", "")
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	store.mu.Lock()
	store.afterPut = func(key string) {
		if !strings.HasPrefix(key, "bootstrap/") {
			return
		}
		var id int64
		if _, err := fmt.Sscanf(key, "bootstrap/%d.sh", &id); err != nil {
			t.Errorf("parse bootstrap launch ID: %v", err)
			return
		}
		if err := db.SetRequestedStatus(database, jobID, db.StatusKilled); err != nil {
			t.Errorf("request kill: %v", err)
			return
		}
		if err := db.UpdateStatusAndLastSynced(database, jobID, db.StatusKilled); err != nil {
			t.Errorf("kill job: %v", err)
			return
		}
		if _, requested, err := db.RecordEmptyLaunchDestroyIntent(database, id, db.LaunchStatusCancelled, db.TerminationReasonCancelled, "all jobs stopped"); err != nil || !requested {
			t.Errorf("record stop during upload: requested=%v err=%v", requested, err)
		}
	}
	store.mu.Unlock()
	creates := 0
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		CreateInstanceFunc: func(string, cloud.CreateOpts) (*cloud.Instance, error) {
			creates++
			return &cloud.Instance{ProviderID: "must-not-create", Provider: cloud.ProviderVastai, Status: cloud.ProviderStatusRunning}, nil
		},
	}
	id, err := LaunchInstance(context.Background(), client, nil, database, nil, InstanceGroup{Jobs: []*db.Job{job}},
		cloud.Offer{Provider: cloud.ProviderVastai, ProviderID: "initial"}, LaunchOpts{}, cloud.R2Config{Bucket: "test"}, cloud.CreateOpts{},
		R2Assets{Client: store.client}, nil, nil, nil)
	if err != nil {
		t.Fatalf("LaunchInstance: %v", err)
	}
	if creates != 0 {
		t.Fatalf("created %d rentals after cancellation during publication", creates)
	}
	launch, err := db.GetLaunch(database, id)
	if err != nil {
		t.Fatal(err)
	}
	if launch.Status != db.LaunchStatusCancelled || launch.ProviderInstanceID != "" {
		t.Fatalf("launch = status %q provider ID %q", launch.Status, launch.ProviderInstanceID)
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != db.StatusKilled {
		t.Fatalf("cancelled job status = %q, want killed", job.Status)
	}
}

func TestLaunchInstancePublicationFailureDoesNotCreateRental(t *testing.T) {
	for _, prefix := range []string{"campaigns/", "bootstrap/"} {
		t.Run(prefix, func(t *testing.T) {
			database := setupTestDB(t)
			defer database.Close()
			store := newBootstrapTestStore(t, prefix)
			jobID := recordQueuedFixtureJob(t, database, testProjectDir(t), "echo startup", "startup", "")
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			client := &cloud.MockClient{
				ProviderVal: cloud.ProviderVastai,
				CreateInstanceFunc: func(string, cloud.CreateOpts) (*cloud.Instance, error) {
					t.Fatal("provider create called after publication failure")
					return nil, nil
				},
				DestroyInstanceFunc: func(string) error { t.Fatal("destroy called without a rental"); return nil },
			}
			id, err := LaunchInstance(context.Background(), client, nil, database, nil, InstanceGroup{Jobs: []*db.Job{job}},
				cloud.Offer{Provider: cloud.ProviderVastai, ProviderID: "initial"}, LaunchOpts{}, cloud.R2Config{Bucket: "test"}, cloud.CreateOpts{},
				R2Assets{Client: store.client}, nil, nil, nil)
			if err == nil || !strings.Contains(err.Error(), "upload") {
				t.Fatalf("error = %v, want upload failure", err)
			}
			launch, err := db.GetLaunch(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if launch.Status != db.LaunchStatusFailed || launch.ProviderInstanceID != "" {
				t.Fatalf("launch = %+v", launch)
			}
			reset, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if reset.LaunchID != nil || reset.Status != db.StatusQueued {
				t.Fatalf("job not released: %+v", reset)
			}
			attempts, err := db.GetLaunchAttempts(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if len(attempts) != 1 || attempts[0].Outcome != db.AttemptOutcomeOrphaned || attempts[0].EndedAt == nil {
				t.Fatalf("attempts not finalized: %+v", attempts)
			}
		})
	}
}

func TestLaunchInstanceWithholdsAcceptanceAfterDriverRejection(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	store := newBootstrapTestStore(t, "")
	jobID := recordQueuedFixtureJob(t, database, testProjectDir(t), "echo startup", "startup", "")
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	destroyed := ""
	client := &runpodDriverProbeMockClient{
		MockClient: &cloud.MockClient{
			ProviderVal: cloud.ProviderRunpod,
			CreateInstanceFunc: func(string, cloud.CreateOpts) (*cloud.Instance, error) {
				return &cloud.Instance{ProviderID: "rejected-pod", Provider: cloud.ProviderRunpod, Status: cloud.ProviderStatusRunning}, nil
			},
			ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
				return &cloud.Instance{ProviderID: id, Provider: cloud.ProviderRunpod, Status: cloud.ProviderStatusRunning}, nil
			},
			DestroyInstanceFunc: func(id string) error { destroyed = id; return nil },
		},
		probeOutput: "550.127.05\n",
	}
	id, err := LaunchInstance(context.Background(), client, nil, database, nil,
		InstanceGroup{Jobs: []*db.Job{job}, MinDriverVersion: 570},
		cloud.Offer{Provider: cloud.ProviderRunpod, ProviderID: "offer"}, LaunchOpts{}, cloud.R2Config{Bucket: "test"},
		cloud.CreateOpts{}, R2Assets{Client: store.client}, nil, nil, nil)
	if err == nil || destroyed != "rejected-pod" {
		t.Fatalf("rejection/cleanup: error=%v destroyed=%q", err, destroyed)
	}
	if len(store.object(r2keys.BootstrapScript(id))) == 0 {
		t.Fatal("prerequisite was not prepublished")
	}
	if len(store.object(r2keys.InstanceStartupAccepted(id))) != 0 {
		t.Fatal("rejected provider instance was authorized")
	}
}

func TestLaunchInstanceAdmissionPublicationFailureRetainsCreatedRental(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	// Other instance markers are best-effort. Denying their writes also
	// denies the required acceptance while leaving manifest/bootstrap intact.
	store := newBootstrapTestStore(t, "instance/")
	jobID := recordQueuedFixtureJob(t, database, testProjectDir(t), "echo startup", "startup", "")
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	destroyed := ""
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		CreateInstanceFunc: func(string, cloud.CreateOpts) (*cloud.Instance, error) {
			return &cloud.Instance{ProviderID: "unaccepted-rental", Provider: cloud.ProviderVastai, Status: cloud.ProviderStatusRunning}, nil
		},
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return &cloud.Instance{ProviderID: id, Provider: cloud.ProviderVastai, Status: cloud.ProviderStatusRunning}, nil
		},
		DestroyInstanceFunc: func(id string) error { destroyed = id; return nil },
	}
	id, err := LaunchInstance(context.Background(), client, nil, database, nil, InstanceGroup{Jobs: []*db.Job{job}},
		cloud.Offer{Provider: cloud.ProviderVastai, ProviderID: "offer"}, LaunchOpts{}, cloud.R2Config{Bucket: "test"},
		cloud.CreateOpts{}, R2Assets{Client: store.client}, nil, nil, nil)
	var unknown *launchOutcomeUnknownError
	if !errors.As(err, &unknown) || unknown.LaunchID != id || destroyed != "" {
		t.Fatalf("unconfirmed publication custody: error=%v destroyed=%q", err, destroyed)
	}
	if len(store.object(r2keys.InstanceStartupAccepted(id))) != 0 {
		t.Fatal("failed publication authorized startup")
	}
	launch, err := db.GetLaunch(database, id)
	if err != nil {
		t.Fatal(err)
	}
	if launch.Status != db.LaunchStatusLaunching || launch.ProviderInstanceID != "unaccepted-rental" {
		t.Fatalf("launch lost unconfirmed provider custody: %+v", launch)
	}
	reset, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if reset.LaunchID == nil || *reset.LaunchID != id {
		t.Fatalf("job lost its unconfirmed launch assignment: %+v", reset)
	}
}
