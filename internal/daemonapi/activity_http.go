package daemonapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/osteele/weft/internal/narrate"
)

const (
	ActivityHTTPSchema      = "weft.activity.v1"
	activityHTTPStreamLimit = 8
)

// activityScope projects the unprocessed-results inbox scope without its
// submitter session id: the HTTP view is published beyond this machine, and
// the scope state is all a status surface needs.
type activityScope struct {
	State string `json:"state"`
}

type activityHTTPJob struct {
	ID        int64  `json:"id"`
	Project   string `json:"project,omitempty"`
	Status    string `json:"status,omitempty"`
	Host      string `json:"host,omitempty"`
	StartedAt string `json:"started_at,omitempty"`
}

type activityHTTPDocument struct {
	Schema               string             `json:"schema"`
	SnapshotAt           string             `json:"snapshot_at"`
	RefreshingSince      string             `json:"refreshing_since,omitempty"`
	RunningJobs          int                `json:"running_jobs"`
	QueuedJobs           int                `json:"queued_jobs"`
	StartingJobs         int                `json:"starting_jobs"`
	PendingPlacement     int                `json:"pending_placement"`
	ActiveInstances      int                `json:"active_instances"`
	GraceInstances       int                `json:"grace_instances"`
	LaunchingInstances   int                `json:"launching_instances"`
	RunRateUSDPerHour    float64            `json:"run_rate_usd_per_hour"`
	BudgetUSDPerHour     float64            `json:"budget_usd_per_hour"`
	Projects             []string           `json:"projects"`
	AutopilotState       string             `json:"autopilot_state"`
	UnprocessedScope     activityScope      `json:"unprocessed_scope"`
	UnprocessedCompleted int                `json:"unprocessed_completed"`
	UnprocessedFailed    int                `json:"unprocessed_failed"`
	CompletedProjects    []string           `json:"completed_projects,omitempty"`
	FailedProjects       []string           `json:"failed_projects,omitempty"`
	Jobs                 *[]activityHTTPJob `json:"jobs,omitempty"`
}

type activityHTTPServer struct {
	mu           sync.RWMutex
	document     activityHTTPDocument
	jobs         []activityHTTPJob
	contentKey   string
	haveSnapshot bool
	streams      chan struct{}
	updates      chan struct{}
	demand       chan struct{}
	lastDemand   time.Time
	server       *http.Server
}

// StartActivityHTTP starts the optional daemon-owned, read-only activity API.
// The caller should only invoke it when configured; the address is independently
// validated here to keep accidental non-loopback listeners impossible.
func (s *Server) StartActivityHTTP(ctx context.Context, database *sql.DB, address string) (func(context.Context) error, error) {
	if !validActivityHTTPAddress(address) {
		return nil, fmt.Errorf("activity HTTP listen address must use a loopback IP literal")
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	buildCtx, cancelBuild := context.WithCancel(ctx)
	httpView := &activityHTTPServer{
		streams: make(chan struct{}, activityHTTPStreamLimit),
		updates: make(chan struct{}),
		demand:  make(chan struct{}, 1),
	}
	refresh := activityHTTPRefreshForServer(s, database)

	httpView.server = &http.Server{
		Handler:     httpView.handler(),
		BaseContext: func(net.Listener) context.Context { return buildCtx },
	}
	go func() {
		if err := httpView.server.Serve(listener); err != nil && err != http.ErrServerClosed {
			slog.Error("activity HTTP server stopped", "error", err)
		}
	}()
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		defer cancelBuild()
		runActivityHTTPRefresher(buildCtx, httpView, refresh)
	}()
	return func(shutdownCtx context.Context) error {
		cancelBuild()
		shutdownErr := httpView.server.Shutdown(shutdownCtx)
		select {
		case <-workerDone:
			return shutdownErr
		case <-shutdownCtx.Done():
			if shutdownErr != nil {
				return shutdownErr
			}
			return shutdownCtx.Err()
		}
	}, nil
}

func activityHTTPRefreshForServer(s *Server, database *sql.DB) activityHTTPRefreshFunc {
	noFormatted := false
	return func(ctx context.Context) (*ActivityPayload, error) {
		payload, _, err := buildCachedActivityPayload(ctx, database, SubscriptionRequest{IncludeFormatted: &noFormatted}, nil, true, s.budgetCentsPerHour, &s.runawayBreakers, &s.activityInputs)
		return payload, err
	}
}

type activityHTTPRefreshFunc func(context.Context) (*ActivityPayload, error)

type activityHTTPRefreshResult struct {
	payload *ActivityPayload
	err     error
}

const activityHTTPDemandWindow = 2 * activityHeartbeatInterval

func runActivityHTTPRefresher(ctx context.Context, s *activityHTTPServer, refresh activityHTTPRefreshFunc) {
	runActivityHTTPRefresherWithCadence(ctx, s, refresh, activitySubscriptionPollInterval, activityHTTPDemandWindow)
}

func runActivityHTTPRefresherWithCadence(ctx context.Context, s *activityHTTPServer, refresh activityHTTPRefreshFunc, cadence, demandWindow time.Duration) {
	var lastRefresh time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.demand:
		}
		for {
			s.mu.RLock()
			lastDemand := s.lastDemand
			s.mu.RUnlock()
			if time.Since(lastDemand) >= demandWindow {
				break
			}
			if !lastRefresh.IsZero() {
				wait := time.Until(lastRefresh.Add(cadence))
				if wait > 0 {
					timer := time.NewTimer(wait)
					select {
					case <-ctx.Done():
						timer.Stop()
						return
					case <-s.demand:
						timer.Stop()
						continue
					case <-timer.C:
					}
				}
			}
			started := time.Now()
			result := make(chan activityHTTPRefreshResult, 1)
			go func() {
				payload, err := refresh(ctx)
				result <- activityHTTPRefreshResult{payload: payload, err: err}
			}()
			timer := time.NewTimer(cadence)
			var outcome activityHTTPRefreshResult
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case outcome = <-result:
				timer.Stop()
			case <-timer.C:
				s.setRefreshingSince(started)
				select {
				case <-ctx.Done():
					return
				case outcome = <-result:
				}
			}
			lastRefresh = time.Now()
			s.setRefreshingSince(time.Time{})
			if outcome.err != nil {
				if ctx.Err() == nil {
					slog.Warn("activity HTTP snapshot unavailable", "error", outcome.err)
				}
			} else if outcome.payload != nil {
				s.publish(outcome.payload)
			}
		}
	}
}

func (s *activityHTTPServer) noteDemand() {
	s.mu.Lock()
	s.lastDemand = time.Now()
	s.mu.Unlock()
	select {
	case s.demand <- struct{}{}:
	default:
	}
}

func (s *activityHTTPServer) publish(payload *ActivityPayload) {
	key := activityPayloadKey(payload)
	doc := activityHTTPView(payload)
	jobs := activityHTTPJobs(payload.Snapshot)
	s.mu.Lock()
	changed := key != s.contentKey
	s.document, s.jobs, s.contentKey, s.haveSnapshot = doc, jobs, key, true
	if changed {
		close(s.updates)
		s.updates = make(chan struct{})
	}
	s.mu.Unlock()
}

func (s *activityHTTPServer) setRefreshingSince(started time.Time) {
	s.mu.Lock()
	if started.IsZero() {
		s.document.RefreshingSince = ""
	} else {
		s.document.RefreshingSince = started.UTC().Format(time.RFC3339)
	}
	close(s.updates)
	s.updates = make(chan struct{})
	s.mu.Unlock()
}

func validActivityHTTPAddress(address string) bool {
	host, port, err := net.SplitHostPort(address)
	if err != nil || port == "" || strings.TrimSpace(address) != address {
		return false
	}
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.IsLoopback() && (host == "127.0.0.1" || host == "::1")
}

func (s *activityHTTPServer) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/activity", s.handleActivity)
	mux.HandleFunc("/api/activity/stream", s.handleStream)
	return mux
}

func (s *activityHTTPServer) current(w http.ResponseWriter, r *http.Request) (activityHTTPDocument, bool) {
	s.noteDemand()
	s.mu.RLock()
	doc, jobs, ok := s.document, s.jobs, s.haveSnapshot
	s.mu.RUnlock()
	if !ok {
		writeActivityHTTPError(w, http.StatusServiceUnavailable, "activity snapshot is not yet available")
		return activityHTTPDocument{}, false
	}
	if r.URL.Query().Get("jobs") == "1" {
		doc.Jobs = &jobs
	}
	return doc, true
}

func (s *activityHTTPServer) handleActivity(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeActivityHTTPError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	doc, ok := s.current(w, r)
	if !ok {
		return
	}
	writeActivityJSON(w, doc)
}

func (s *activityHTTPServer) handleStream(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeActivityHTTPError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	s.noteDemand()
	s.mu.RLock()
	available := s.haveSnapshot
	s.mu.RUnlock()
	if !available {
		writeActivityHTTPError(w, http.StatusServiceUnavailable, "activity snapshot is not yet available")
		return
	}
	select {
	case s.streams <- struct{}{}:
		defer func() { <-s.streams }()
	default:
		writeActivityHTTPError(w, http.StatusServiceUnavailable, "activity stream limit reached")
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeActivityHTTPError(w, http.StatusInternalServerError, "streaming unavailable")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	flushActivity := func(doc activityHTTPDocument) bool {
		data, err := json.Marshal(doc)
		if err != nil {
			return false
		}
		if _, err = fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
			return false
		}
		flusher.Flush()
		return true
	}
	var last string
	heartbeat := time.NewTicker(45 * time.Second)
	defer heartbeat.Stop()
	for {
		s.mu.RLock()
		doc, available, updates := s.document, s.haveSnapshot, s.updates
		if r.URL.Query().Get("jobs") == "1" {
			jobs := s.jobs
			doc.Jobs = &jobs
		}
		s.mu.RUnlock()
		if !available {
			return
		}
		keyDoc := doc
		keyDoc.SnapshotAt = ""
		keyData, _ := json.Marshal(keyDoc)
		if string(keyData) != last {
			if !flushActivity(doc) {
				return
			}
			last = string(keyData)
		}
		select {
		case <-r.Context().Done():
			return
		case <-heartbeat.C:
			s.noteDemand()
			if _, err := fmt.Fprint(w, ": heartbeat\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case <-updates:
		}
	}
}

func writeActivityJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}

func writeActivityHTTPError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": message})
}

func activityHTTPView(payload *ActivityPayload) activityHTTPDocument {
	line := payload.StatusLine
	doc := activityHTTPDocument{Schema: ActivityHTTPSchema, SnapshotAt: payload.Snapshot.Time.UTC().Format(time.RFC3339)}
	if line != nil {
		doc.RunningJobs = line.RunningJobs
		doc.QueuedJobs = line.QueuedJobs
		doc.StartingJobs = line.StartingJobs
		doc.PendingPlacement = line.PendingPlacement
		doc.ActiveInstances = line.ActiveInstances
		doc.GraceInstances = line.GraceInstances
		doc.LaunchingInstances = line.LaunchingInst
		doc.RunRateUSDPerHour = line.RunRateUSDPerHour
		doc.BudgetUSDPerHour = line.BudgetUSDPerHour
		doc.Projects = line.Projects
		doc.AutopilotState = line.AutopilotState
		doc.UnprocessedScope = activityScope{State: string(line.UnprocessedScope.State)}
		doc.UnprocessedCompleted = line.UnprocessedCompleted
		doc.UnprocessedFailed = line.UnprocessedFailed
		doc.CompletedProjects = line.CompletedProjects
		doc.FailedProjects = line.FailedProjects
	}
	return doc
}

func activityHTTPJobs(snapshot *narrate.Snapshot) []activityHTTPJob {
	jobs := make([]activityHTTPJob, 0, len(snapshot.Jobs))
	for _, job := range snapshot.Jobs {
		view := activityHTTPJob{ID: job.ID, Project: job.Project, Status: job.EffectiveStatus, Host: job.Host}
		if job.StartTime > 0 {
			view.StartedAt = time.Unix(job.StartTime, 0).UTC().Format(time.RFC3339)
		}
		jobs = append(jobs, view)
	}
	sort.Slice(jobs, func(i, j int) bool { return jobs[i].ID < jobs[j].ID })
	return jobs
}
