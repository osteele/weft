package daemonapi

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/narrate"
)

func TestActivityHTTPDisabledByDefault(t *testing.T) {
	if got := config.DefaultConfig().Daemon.ActivityHTTPListen; got != "" {
		t.Fatalf("default activity HTTP listener = %q, want disabled", got)
	}
}

func TestActivityHTTPAddressRequiresLoopbackLiteral(t *testing.T) {
	for _, address := range []string{"127.0.0.1:7477", "[::1]:7477"} {
		if !validActivityHTTPAddress(address) {
			t.Errorf("valid address rejected: %q", address)
		}
	}
	for _, address := range []string{"0.0.0.0:7477", "localhost:7477", "100.64.1.2:7477", "127.0.0.2:7477", "127.0.0.1", " 127.0.0.1:7477"} {
		if validActivityHTTPAddress(address) {
			t.Errorf("non-loopback/invalid address accepted: %q", address)
		}
	}
	var server Server
	if _, err := server.StartActivityHTTP(context.Background(), nil, "0.0.0.0:7477"); err == nil {
		t.Fatal("StartActivityHTTP accepted a non-loopback bind")
	}
}

func TestActivityHTTPRoutes(t *testing.T) {
	s := testActivityHTTPServer(true)
	server := httptest.NewServer(s.handler())
	defer server.Close()

	response, err := http.Get(server.URL + "/api/activity")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", response.StatusCode)
	}
	var got map[string]any
	if err := json.NewDecoder(response.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got["schema"] != ActivityHTTPSchema || got["snapshot_at"] != "2026-11-21T12:34:56Z" {
		t.Fatalf("snapshot identity = %#v", got)
	}
	for key, want := range map[string]float64{"running_jobs": 2, "queued_jobs": 1, "starting_jobs": 3, "active_instances": 4} {
		if got[key] != want {
			t.Errorf("%s = %v, want %v", key, got[key], want)
		}
	}
	if _, exists := got["jobs"]; exists {
		t.Fatal("jobs unexpectedly included without jobs=1")
	}

	response, err = http.Get(server.URL + "/api/activity?jobs=1")
	if err != nil {
		t.Fatal(err)
	}
	var withJobs map[string]any
	if err := json.NewDecoder(response.Body).Decode(&withJobs); err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	jobs, ok := withJobs["jobs"].([]any)
	if !ok || len(jobs) != 1 {
		t.Fatalf("jobs = %#v", withJobs["jobs"])
	}
	job := jobs[0].(map[string]any)
	if job["id"] != float64(42) || job["project"] != "sample" || job["status"] != "running" || job["host"] != "studio" || job["started_at"] != "2026-11-21T12:30:00Z" {
		t.Fatalf("job = %#v", job)
	}
	if _, exists := job["eta"]; exists {
		t.Fatal("invented ETA field included")
	}

	response, err = http.Post(server.URL+"/api/activity", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("POST status = %d, want 405", response.StatusCode)
	}
}

func TestActivityHTTPUnavailableBeforeSnapshot(t *testing.T) {
	s := testActivityHTTPServer(false)
	s.demand = make(chan struct{}, 1)
	server := httptest.NewServer(s.handler())
	defer server.Close()
	response, err := http.Get(server.URL + "/api/activity")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", response.StatusCode)
	}
	select {
	case <-s.demand:
	default:
		t.Fatal("first HTTP read did not request a refresh")
	}
}

func TestActivityHTTPStreamEmitsSnapshotAndCancels(t *testing.T) {
	s := testActivityHTTPServer(true)
	done := make(chan struct{})
	handler := s.handler()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(done)
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/api/activity/stream", nil)
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(response.Body)
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(line, "data: {") {
		t.Fatalf("SSE first line = %q", line)
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(strings.TrimPrefix(line, "data:"))), &doc); err != nil {
		t.Fatal(err)
	}
	if doc["schema"] != ActivityHTTPSchema {
		t.Fatalf("SSE snapshot = %#v", doc)
	}
	cancel()
	_ = response.Body.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("stream handler did not stop after client cancellation")
	}
	if got := len(s.streams); got != 0 {
		t.Fatalf("active streams after cancellation = %d, want 0", got)
	}
}

func TestActivityHTTPStreamLimit(t *testing.T) {
	s := testActivityHTTPServer(true)
	server := httptest.NewServer(s.handler())
	defer server.Close()
	type openStream struct {
		cancel context.CancelFunc
		body   io.ReadCloser
	}
	opened := make([]openStream, 0, activityHTTPStreamLimit)
	defer func() {
		for _, stream := range opened {
			stream.cancel()
			_ = stream.body.Close()
		}
	}()
	for i := 0; i < activityHTTPStreamLimit; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/api/activity/stream", nil)
		response, err := http.DefaultClient.Do(req)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		if response.StatusCode != http.StatusOK {
			cancel()
			t.Fatalf("stream %d status = %d", i, response.StatusCode)
		}
		reader := bufio.NewReader(response.Body)
		if _, err := reader.ReadString('\n'); err != nil {
			cancel()
			t.Fatal(err)
		}
		opened = append(opened, openStream{cancel, response.Body})
	}
	response, err := http.Get(server.URL + "/api/activity/stream")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("overflow stream status = %d, want 503", response.StatusCode)
	}
}

func testActivityHTTPServer(available bool) *activityHTTPServer {
	s := &activityHTTPServer{streams: make(chan struct{}, activityHTTPStreamLimit), updates: make(chan struct{}, 1)}
	if available {
		s.document = activityHTTPDocument{
			Schema: ActivityHTTPSchema, SnapshotAt: "2026-11-21T12:34:56Z",
			RunningJobs: 2, QueuedJobs: 1, StartingJobs: 3, ActiveInstances: 4,
			AutopilotState: "running", Projects: []string{"sample"},
		}
		s.jobs = activityHTTPJobs(&narrate.Snapshot{Jobs: map[int64]narrate.JobView{
			42: {
				ID: 42, Project: "sample", EffectiveStatus: "running", Host: "studio",
				StartTime: time.Date(2026, 11, 21, 12, 30, 0, 0, time.UTC).Unix(),
			},
		}})
		s.haveSnapshot = true
	}
	return s
}

func TestActivityHTTPViewUsesStatusLine(t *testing.T) {
	payload := &ActivityPayload{
		Snapshot: &narrate.Snapshot{Time: time.Date(2026, 11, 21, 12, 34, 56, 0, time.UTC)},
		StatusLine: &narrate.StatusLine{
			RunningJobs: 2, QueuedJobs: 1, StartingJobs: 3, ActiveInstances: 4,
			AutopilotState: "running", UnprocessedScope: narrate.UnprocessedScope{State: narrate.UnprocessedScopeUnscoped},
			UnprocessedCompleted: 5, UnprocessedFailed: 6,
			CompletedProjects: []string{"done"}, FailedProjects: []string{"broken"},
		},
	}
	view := activityHTTPView(payload)
	if view.Schema != ActivityHTTPSchema || view.RunningJobs != 2 || view.QueuedJobs != 1 || view.StartingJobs != 3 || view.ActiveInstances != 4 {
		t.Fatalf("activity view = %#v", view)
	}
	if view.UnprocessedScope.State != string(narrate.UnprocessedScopeUnscoped) || view.UnprocessedCompleted != 5 || view.UnprocessedFailed != 6 || len(view.CompletedProjects) != 1 || len(view.FailedProjects) != 1 {
		t.Fatalf("unprocessed activity view = %#v", view)
	}
}

// The HTTP view leaves this machine, so a session-scoped inbox must not carry
// its submitter session id into the published document.
func TestActivityHTTPViewOmitsSubmitterSession(t *testing.T) {
	payload := &ActivityPayload{
		Snapshot: &narrate.Snapshot{Time: time.Date(2026, 11, 21, 12, 34, 56, 0, time.UTC)},
		StatusLine: &narrate.StatusLine{
			UnprocessedScope: narrate.UnprocessedScope{State: "scoped_nonempty", SubmitterSession: "session-secret-id"},
		},
	}
	encoded, err := json.Marshal(activityHTTPView(payload))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "session-secret-id") || strings.Contains(string(encoded), "submitter_session") {
		t.Fatalf("activity view leaks submitter session: %s", encoded)
	}
	if !strings.Contains(string(encoded), `"unprocessed_scope":{"state":"scoped_nonempty"}`) {
		t.Fatalf("activity view lost the scope state: %s", encoded)
	}
}

func TestActivityHTTPRefresherWaitsForDemand(t *testing.T) {
	s := testActivityHTTPServer(false)
	s.demand = make(chan struct{}, 1)
	var builds atomic.Int32
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runActivityHTTPRefresherWithCadence(ctx, s, func(context.Context) (*ActivityPayload, error) {
			builds.Add(1)
			return nil, nil
		}, 5*time.Millisecond, 25*time.Millisecond)
	}()
	time.Sleep(40 * time.Millisecond)
	if got := builds.Load(); got != 0 {
		t.Fatalf("builds without demand = %d, want 0", got)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("refresher did not stop on cancellation")
	}
}

func TestActivityHTTPRefreshAdvancesSnapshotAtForUnchangedContent(t *testing.T) {
	s := testActivityHTTPServer(false)
	s.demand = make(chan struct{}, 1)
	var builds atomic.Int32
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runActivityHTTPRefresherWithCadence(ctx, s, func(context.Context) (*ActivityPayload, error) {
			n := builds.Add(1)
			return &ActivityPayload{Snapshot: &narrate.Snapshot{Time: time.Unix(int64(n), 0)}}, nil
		}, 5*time.Millisecond, time.Second)
	}()
	s.noteDemand()
	waitForActivityHTTP(t, func() bool {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return s.haveSnapshot && s.document.SnapshotAt == time.Unix(1, 0).UTC().Format(time.RFC3339)
	})
	waitForActivityHTTP(t, func() bool {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return s.document.SnapshotAt == time.Unix(2, 0).UTC().Format(time.RFC3339)
	})
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("refresher did not stop on cancellation")
	}
}

func TestActivityHTTPRefreshingSinceTracksSlowRefresh(t *testing.T) {
	s := testActivityHTTPServer(false)
	s.demand = make(chan struct{}, 1)
	release := make(chan struct{})
	var builds atomic.Int32
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runActivityHTTPRefresherWithCadence(ctx, s, func(context.Context) (*ActivityPayload, error) {
			if builds.Add(1) > 1 {
				<-release
			}
			return &ActivityPayload{Snapshot: &narrate.Snapshot{Time: time.Now()}}, nil
		}, 10*time.Millisecond, time.Second)
	}()
	s.noteDemand()
	waitForActivityHTTP(t, func() bool {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return s.haveSnapshot
	})
	waitForActivityHTTP(t, func() bool {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return s.document.RefreshingSince != ""
	})
	close(release)
	waitForActivityHTTP(t, func() bool {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return s.document.RefreshingSince == ""
	})
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("refresher did not stop on cancellation")
	}
}

func TestActivityHTTPDemandWindowStopsRefreshes(t *testing.T) {
	s := testActivityHTTPServer(false)
	s.demand = make(chan struct{}, 1)
	var builds atomic.Int32
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runActivityHTTPRefresherWithCadence(ctx, s, func(context.Context) (*ActivityPayload, error) {
			builds.Add(1)
			return &ActivityPayload{Snapshot: &narrate.Snapshot{Time: time.Now()}}, nil
		}, 5*time.Millisecond, 35*time.Millisecond)
	}()
	s.noteDemand()
	waitForActivityHTTP(t, func() bool { return builds.Load() > 0 })
	time.Sleep(80 * time.Millisecond)
	afterWindow := builds.Load()
	time.Sleep(25 * time.Millisecond)
	if got := builds.Load(); got != afterWindow {
		t.Fatalf("builds continued after demand window: %d -> %d", afterWindow, got)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("refresher did not stop on cancellation")
	}
}

func TestActivityHTTPRefreshSharesSubscriptionCaches(t *testing.T) {
	database := db.SetupTestDB(t)
	server := &Server{}
	refresh := activityHTTPRefreshForServer(server, database)
	includeFormatted := false
	type result struct {
		payload *ActivityPayload
		err     error
	}
	start := make(chan struct{})
	httpResult := make(chan result, 1)
	subResult := make(chan result, 1)
	go func() {
		<-start
		payload, err := refresh(t.Context())
		httpResult <- result{payload: payload, err: err}
	}()
	go func() {
		<-start
		payload, _, err := buildCachedActivityPayload(t.Context(), database, SubscriptionRequest{IncludeFormatted: &includeFormatted}, nil, true, server.budgetCentsPerHour, &server.runawayBreakers, &server.activityInputs)
		subResult <- result{payload: payload, err: err}
	}()
	close(start)
	http := <-httpResult
	sub := <-subResult
	if http.err != nil || sub.err != nil {
		t.Fatalf("HTTP refresh error %v; subscription error %v", http.err, sub.err)
	}
	if http.payload.Snapshot != sub.payload.Snapshot {
		t.Fatal("HTTP refresh and subscription did not share the cached snapshot")
	}
}

func waitForActivityHTTP(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		if condition() {
			return
		}
		select {
		case <-deadline.C:
			t.Fatal("timed out waiting for activity HTTP condition")
		case <-ticker.C:
		}
	}
}
