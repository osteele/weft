package terminal

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"

	"github.com/charmbracelet/bubbles/spinner"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/osteele/weft/internal/app/dbwatch"
	"github.com/osteele/weft/internal/app/flash"
	"github.com/osteele/weft/internal/app/hostsync"
	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/orchestration"
	"github.com/osteele/weft/internal/queueblock"
	"github.com/osteele/weft/internal/r2"
)

// watchMode selects which watch variant is active.
type watchMode int

const (
	watchModeCampaign  watchMode = iota // fixed instance IDs, campaign header, retry
	watchModeInstances                  // same as campaign but instance-centric header
	watchModeSystem                     // discover from DB, on-prem + unplaced sections
	watchModeProject                    // discover from DB, grouped by project
)

func (m watchMode) isInstanceBased() bool {
	return m == watchModeCampaign || m == watchModeInstances
}

// initialInstanceInfo holds pre-fetched DB data for instances that haven't
// received a channel update yet, avoiding repeated queries in View().
type initialInstanceInfo struct {
	ci       *db.Launch
	jobs     []*db.Job
	outcomes map[int64]string
}

type projectLineMeta struct {
	job    *db.Job
	bucket string
}

// watchModel is the unified TUI model for campaign, instance, and system watch.
type watchModel struct {
	mode      watchMode
	database  *sql.DB
	appConfig *config.Config
	r2Client  *r2.Client
	ctx       context.Context
	cancel    context.CancelFunc
	spinner   spinner.Model
	done      bool
	err       error

	// --- Instance tracking (both modes) ---
	instanceIDs    []int64
	updates        map[int64]campaign.InstanceUpdate
	channels       map[int64]<-chan campaign.InstanceUpdate
	clients        map[int64]cloud.Client
	cloudClients   []cloud.Client // for orphan sweep
	jobProgressHWM map[int64]int
	syncWorker     *hostsync.Worker
	// Tracks instances where the view is showing preserved job attachment data
	// because snapshot/transition data was inconsistent.
	preservedJobAttachment map[int64]bool

	// --- Instance-based mode fields ---
	campaignID          int64
	launchedAt          time.Time
	estimateSummaryLine string // pre-formatted estimate line from launch; empty if unavailable
	initInfo            map[int64]initialInstanceInfo
	reconciler          *campaign.Reconciler
	launchPending       bool

	// Retry state (instance-based modes)
	retrying              bool
	retryResult           string
	retryAttempt          int
	retryExtraAttempts    int
	retryBudgetMultiplier map[int64]float64
	partialErrors         []string
	partialErrorJobs      []*db.Job
	partialErrorsRetried  bool
	failedReplaceReason   map[int64]string
	budgetBlockedFailed   map[int64]bool

	// --- System-mode fields ---
	cloudInstances []*db.Launch
	onPremHosts    []onPremHostSummary
	refreshing     bool
	cloudReason    string

	// --- DB watcher (project + instance modes) ---
	dbWatcher       *dbwatch.Source
	debounceActive  bool
	debouncePending bool

	// --- Project-mode fields ---
	projectGroups  []projectGroup
	projectFilter  string
	projectRecent  time.Duration
	projectLines   []string // cached render lines
	projectMeta    []projectLineMeta
	projectHelp    bool
	projectSyncing bool
	projectStatus  string
	projectOffset  int // top visible line (offset-based scroll)

	// --- Autopilot mode ---
	autoLaunching     bool // true while an auto-launch is in progress
	autoPlacing       bool // true while an auto-place is in progress
	autoPassInFlight  bool
	autoPassStartedAt time.Time // set when autoPassInFlight flips to true
	autoPassPhase     autoPilotPhaseHint
	// Singleton autopilot pause state, refreshed by runAutoPilot.
	autopilotPaused       bool
	autopilotPausedReason string
	// expandedBlocked records which unplaced job rows the user has opened for
	// an in-place structured launch/reuse disclosure.
	expandedBlocked map[int64]bool
	// Autopilot diagnostics and relaunch backoff.
	autoNoopReasons         map[int64]string
	autoLastUnplacedSig     string
	autoLaunchBackoffUntil  time.Time
	autoLaunchBackoffStep   int
	autoLaunchBackoffReason string
	autoLaunchBackoffArmed  bool
	autoPersistentError     string
	autoPersistentBlocked   string
	autoPersistentBlockedN  int
	autoRunRateTargetCents  int
	autoRunRateInputActive  bool
	autoRunRateInputValue   string
	autoRunRateInputPhase   autoBudgetPhase
	autoDailyCapCents       int

	// --- Move picker overlay ---
	movePicker          movePickerModel
	moveLookupPending   bool
	moveLookupRequestID int64
	moveLookupSeq       int64

	// --- Shared display state ---
	unplacedJobs []*db.Job
	flash        flash.State
	cursor       int // selectable row index; -1 when no selectable rows
	width        int
	height       int
	scrollOff    int // lines scrolled up from bottom (0 = pinned to bottom)
	focused      bool
	// planCache holds the plan from the most recent View(). Pointer so it survives bubbletea's
	// value-receiver copies. Hit testing reads it so a click resolves against the frame the user
	// actually saw, not one rebuilt from a database that may have moved between render and click.
	planCache *screenPlan

	// Replacement chain cache (both modes, recomputed when instanceIDs change)
	cachedHiddenIDs         map[int64]bool
	cachedReplacementChains map[int64][]*db.Launch
}

// Aliases for shared TUI styles used throughout the watch TUI.
var (
	watchTitleStyle     = tuiTitleStyle
	watchStatusStyle    = tuiAccentStyle
	watchRunningStyle   = tuiRunningStyle
	watchCompletedStyle = tuiDimStyle
	watchFailedStyle    = tuiFailedStyle
	watchDimStyle       = tuiDimStyle
)

var watchSelectedRowStyle = tuiSelectedRowStyle

// ---------------------------------------------------------------------------
// Constructors
// ---------------------------------------------------------------------------

func newInstanceWatchModel(database *sql.DB, instanceIDs []int64, r2Client *r2.Client, cfg *config.Config) watchModel {
	return newWatchModelWithMode(watchModeInstances, database, instanceIDs, r2Client, cfg)
}

func newCampaignWatchModel(database *sql.DB, instanceIDs []int64, r2Client *r2.Client, cfg *config.Config) watchModel {
	return newWatchModelWithMode(watchModeCampaign, database, instanceIDs, r2Client, cfg)
}

func newWatchModelWithMode(mode watchMode, database *sql.DB, instanceIDs []int64, r2Client *r2.Client, cfg *config.Config) watchModel {
	s := spinner.New()
	s.Spinner = spinner.Dot
	ctx, cancel := context.WithCancel(context.Background())

	allCloudClients, _ := buildCloudClients(cfg)

	clients := make(map[int64]cloud.Client)
	for _, id := range instanceIDs {
		clients[id] = clientForInstance(database, allCloudClients, id)
	}

	initInfo := make(map[int64]initialInstanceInfo)
	for _, id := range instanceIDs {
		ci, _ := db.GetLaunch(database, id)
		jobs, _ := db.GetLaunchJobsIncludingAttempts(database, id)
		outcomes, _ := db.GetAttemptOutcomesByLaunch(database, id)
		initInfo[id] = initialInstanceInfo{ci: ci, jobs: jobs, outcomes: outcomes}
	}

	campaignID, launchedAt := campaignInfoFromInstances(database, instanceIDs)

	var sw *hostsync.Worker
	if cfg != nil {
		workerR2, _ := buildR2Client(cfg)
		sw = hostsync.New(database, allCloudClients, workerR2, cfg)
		sw.Start()
		go func() { <-ctx.Done(); sw.Stop() }()
	}

	unplaced, _ := listUnplacedJobsWithRoots(database)
	orchestration.HydrateUnplacedBlockedReasons(ctx, database, unplaced)
	onPremJobs, _ := db.ListActiveOnPremJobs(database)
	queueblock.Apply(onPremJobs, queueblock.Fetch(onPremJobs, 5*time.Second))

	m := watchModel{
		mode:                   mode,
		database:               database,
		appConfig:              cfg,
		r2Client:               r2Client,
		ctx:                    ctx,
		cancel:                 cancel,
		spinner:                s,
		instanceIDs:            instanceIDs,
		updates:                make(map[int64]campaign.InstanceUpdate),
		channels:               make(map[int64]<-chan campaign.InstanceUpdate),
		clients:                clients,
		cloudClients:           allCloudClients,
		jobProgressHWM:         make(map[int64]int),
		syncWorker:             sw,
		preservedJobAttachment: map[int64]bool{},
		campaignID:             campaignID,
		launchedAt:             launchedAt,
		initInfo:               initInfo,
		reconciler:             campaign.NewReconciler(),
		onPremHosts:            groupOnPremHosts(onPremJobs),
		unplacedJobs:           unplaced,
		retryBudgetMultiplier:  map[int64]float64{},
		failedReplaceReason:    map[int64]string{},
		budgetBlockedFailed:    map[int64]bool{},
		autoNoopReasons:        map[int64]string{},
		autoRunRateTargetCents: cfg.AutoRunRateSoftTargetCents(),
		autoDailyCapCents:      cfg.AutoRunawaySpendDailyCapCents(),
		focused:                true,
		planCache:              new(screenPlan),
	}
	m.rebuildReplacementCache()
	return m
}

func newSystemWatchModel(database *sql.DB, cfg *config.Config, flashMessage string) watchModel {
	s := spinner.New()
	s.Spinner = spinner.Dot
	ctx, cancel := context.WithCancel(context.Background())
	r2Client, _ := buildR2Client(cfg)
	allCloudClients, _ := buildCloudClients(cfg)

	sw := hostsync.New(database, allCloudClients, r2Client, cfg)
	sw.Start()

	model := watchModel{
		mode:                   watchModeSystem,
		database:               database,
		appConfig:              cfg,
		r2Client:               r2Client,
		ctx:                    ctx,
		cancel:                 cancel,
		spinner:                s,
		updates:                map[int64]campaign.InstanceUpdate{},
		channels:               map[int64]<-chan campaign.InstanceUpdate{},
		clients:                map[int64]cloud.Client{},
		cloudClients:           allCloudClients,
		jobProgressHWM:         map[int64]int{},
		syncWorker:             sw,
		preservedJobAttachment: map[int64]bool{},
		flash:                  flash.State{Message: flashMessage},
		autoNoopReasons:        map[int64]string{},
		autoRunRateTargetCents: cfg.AutoRunRateSoftTargetCents(),
		autoDailyCapCents:      cfg.AutoRunawaySpendDailyCapCents(),
		focused:                true,
		planCache:              new(screenPlan),
	}

	snapshot, err := loadWatchSystemSnapshot(ctx, database, cfg, nil, false, nil)
	if err != nil {
		model.err = err
		return model
	}
	model.cloudInstances = snapshot.Launches
	model.updates = snapshot.InstanceUpdates
	model.onPremHosts = snapshot.OnPremHosts
	model.unplacedJobs = snapshot.UnplacedJobs
	model.cloudReason = snapshot.CloudReason

	// Derive instanceIDs from discovered instances
	model.instanceIDs = make([]int64, len(snapshot.Launches))
	for i, ci := range snapshot.Launches {
		model.instanceIDs[i] = ci.ID
	}

	model.rebuildReplacementCache()

	// Request initial syncs for on-prem hosts
	for _, host := range model.onPremHosts {
		sw.Request(hostsync.Request{
			Host: host.Name,
			Rate: hostsync.GetHostSyncRate(host.Jobs),
			Mode: hostsync.GetHostSyncMode(host.Jobs),
		})
	}

	return model
}

func newProjectWatchModel(database *sql.DB, cfg *config.Config, recentWindow time.Duration, syncEnabled bool, projectFilter string) watchModel {
	s := spinner.New()
	s.Spinner = spinner.Dot
	ctx, cancel := context.WithCancel(context.Background())

	var sw *hostsync.Worker
	var r2Client *r2.Client
	if syncEnabled && cfg != nil {
		cloudClients, _ := buildCloudClients(cfg)
		r2Client, _ = buildR2Client(cfg)
		sw = hostsync.New(database, cloudClients, r2Client, cfg)
		sw.Start()
		go func() { <-ctx.Done(); sw.Stop() }()
	}

	model := watchModel{
		mode:                   watchModeProject,
		database:               database,
		appConfig:              cfg,
		r2Client:               r2Client,
		ctx:                    ctx,
		cancel:                 cancel,
		spinner:                s,
		updates:                map[int64]campaign.InstanceUpdate{},
		channels:               map[int64]<-chan campaign.InstanceUpdate{},
		clients:                map[int64]cloud.Client{},
		jobProgressHWM:         map[int64]int{},
		syncWorker:             sw,
		projectFilter:          projectFilter,
		projectRecent:          recentWindow,
		projectSyncing:         syncEnabled,
		autoRunRateTargetCents: cfg.AutoRunRateSoftTargetCents(),
		autoDailyCapCents:      cfg.AutoRunawaySpendDailyCapCents(),
		focused:                true,
		planCache:              new(screenPlan),
	}

	// Load unplaced jobs so Init autopilot can act on them immediately.
	if unplaced, err := listUnplacedJobsWithRoots(database); err == nil {
		orchestration.HydrateUnplacedBlockedReasons(ctx, database, unplaced)
		model.unplacedJobs = filterInstanceModeUnplacedJobs(unplaced, projectFilter)
	}
	InstallProjectShortNames(cfg, model.unplacedJobs)

	return model
}

// ---------------------------------------------------------------------------
// Init
// ---------------------------------------------------------------------------

func (m watchModel) Init() tea.Cmd {
	cmds := []tea.Cmd{m.spinner.Tick}

	// Start watching all known instances
	for _, id := range m.instanceIDs {
		if cmd := m.startWatchingInstance(id); cmd != nil {
			cmds = append(cmds, cmd)
		}
	}

	switch {
	case m.mode.isInstanceBased():
		cmds = append(cmds, m.startDBWatcher(), m.scheduleSyncTick(), m.scheduleCheckDone())
		if m.syncWorker != nil {
			m.requestOnPremSyncs()
			cmds = append(cmds, m.syncWorker.WaitForResult(m.ctx, func(r hostsync.Result) tea.Msg {
				return watchInstanceSyncResultMsg{result: r}
			}))
		}
	case m.mode == watchModeSystem:
		cmds = append(cmds,
			m.scheduleWatchAllTick(),
			m.scheduleCheckDone(),
			m.syncWorker.WaitForResult(m.ctx, func(r hostsync.Result) tea.Msg {
				return watchSyncResultMsg{result: r}
			}),
		)
	case m.mode == watchModeProject:
		cmds = append(cmds, m.startDBWatcher(), m.reloadProjectGroups(), m.scheduleProjectSyncTick())
		if m.syncWorker != nil {
			m.requestProjectActiveSyncs()
			cmds = append(cmds, m.syncWorker.WaitForResult(m.ctx, func(r hostsync.Result) tea.Msg {
				return watchProjectSyncResultMsg{result: r}
			}))
		} else if m.projectSyncing {
			cmds = append(cmds, m.runProjectBackgroundSync(false))
		}
	}

	// Schedule an autopilot pass on startup; runAutoPilot self-gates on the
	// global enabled state.
	if len(m.unplacedJobs) > 0 {
		if cmd := m.runAutoPilot(); cmd != nil {
			cmds = append(cmds, cmd)
		}
	}

	return tea.Batch(cmds...)
}

// startWatchingInstance starts a WatchInstance channel if one isn't already running.
func (m *watchModel) startWatchingInstance(instanceID int64) tea.Cmd {
	if _, ok := m.channels[instanceID]; ok {
		return nil
	}
	client := clientForInstance(m.database, m.cloudClients, instanceID)
	ch := campaign.WatchInstance(m.ctx, client, m.database, instanceID, 2*time.Second, 10*time.Second, m.r2Client)
	m.clients[instanceID] = client
	m.channels[instanceID] = ch
	return waitForUpdate(instanceID, ch)
}

func (m *watchModel) addInstance(instanceID int64) tea.Cmd {
	for _, existing := range m.instanceIDs {
		if existing == instanceID {
			return nil
		}
	}
	m.instanceIDs = append(m.instanceIDs, instanceID)
	if m.initInfo == nil {
		m.initInfo = make(map[int64]initialInstanceInfo)
	}
	ci, _ := db.GetLaunch(m.database, instanceID)
	jobs, _ := db.GetLaunchJobsIncludingAttempts(m.database, instanceID)
	orchestration.HydrateCloudQueuedRetryBlockedReasons(m.ctx, m.database, jobs)
	outcomes, _ := db.GetAttemptOutcomesByLaunch(m.database, instanceID)
	m.initInfo[instanceID] = initialInstanceInfo{ci: ci, jobs: jobs, outcomes: outcomes}
	if m.campaignID == 0 {
		if campaignID, launchedAt := campaignInfoFromInstances(m.database, []int64{instanceID}); campaignID > 0 {
			m.campaignID = campaignID
			if m.launchedAt.IsZero() {
				m.launchedAt = launchedAt
			}
		}
	}
	m.rebuildReplacementCache()
	return m.startWatchingInstance(instanceID)
}

// waitForUpdate reads the next value from an instance watch channel.
func waitForUpdate(instanceID int64, ch <-chan campaign.InstanceUpdate) tea.Cmd {
	return func() tea.Msg {
		update, ok := <-ch
		return watchUpdateMsg{instanceID: instanceID, update: update, closed: !ok}
	}
}

// ---------------------------------------------------------------------------
// Update
// ---------------------------------------------------------------------------

func (m watchModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width = msg.Width
		m.height = msg.Height
		if m.mode == watchModeProject {
			m.projectLines, m.projectMeta = m.computeProjectLines()
			m.clampCursor()
			m.adjustProjectOffset()
		}
		return m, nil

	case tea.KeyMsg:
		return m.handleKey(msg)

	case tea.FocusMsg:
		m.focused = true
		return m, nil

	case tea.BlurMsg:
		m.focused = false
		return m, nil

	case tea.MouseMsg:
		return m.handleMouse(msg)

	case watchUpdateMsg:
		return m.handleWatchUpdate(msg)

	case spinner.TickMsg:
		var cmd tea.Cmd
		m.spinner, cmd = m.spinner.Update(msg)
		return m, cmd

	case moveLookupTickMsg:
		if !m.moveLookupPending || msg.requestID != m.moveLookupRequestID || !m.movePicker.active {
			return m, nil
		}
		m.movePicker.loadingFrame++
		return m, scheduleMoveLookupTick(msg.requestID)

	// --- Shared ---
	case flash.ExpiredMsg:
		m.flash.HandleExpired()
		return m, nil

	case clipboardCopiedMsg:
		text, isError := msg.flashText()
		return m, m.flash.Set(text, isError)

	case listDaemonRestartedMsg:
		if msg.err != nil {
			return m, m.flash.Set(fmt.Sprintf("Daemon restart failed: %v", msg.err), true)
		}
		if msg.action == daemoncontrol.EnsureNoop {
			return m, nil
		}
		return m, m.flash.Set(fmt.Sprintf("Daemon restarted (PID %d)", msg.pid), false)

	case listURLOpenedMsg:
		if msg.err != nil {
			return m, m.flash.Set(fmt.Sprintf("Open browser failed: %v", msg.err), true)
		}
		return m, m.flash.Set(fmt.Sprintf("Opened %s billing", providerNameForBillingURL(msg.url)), false)

	case watchCheckDoneMsg:
		return m.handleCheckDone()

	case watchCheckDoneResultMsg:
		return m.handleCheckDoneResult(msg)

	case watchUnplaceDoneMsg:
		return m.handleUnplaceDone(msg)

	case watchSubmitDoneMsg:
		return m.handleSubmitDone(msg)

	case watchKillDoneMsg:
		return m.handleActionDone("Kill", msg.message, msg.err)

	case watchTerminateDoneMsg:
		return m.handleActionDone("Terminate", msg.message, msg.err)

	// --- Move picker messages ---
	case moveOptionsReadyMsg:
		return m.handleMoveOptionsReady(msg)

	case moveExecuteDoneMsg:
		return m.handleMoveExecuteDone(msg)

	// --- Autopilot messages ---
	case autoPlaceDoneMsg:
		return m.handleAutoPlaceDone(msg)

	case autoLaunchDoneMsg:
		return m.handleAutoLaunchDone(msg)
	case autoPilotBackoffReadyMsg:
		m.autoLaunchBackoffArmed = false
		if len(m.unplacedJobs) > 0 {
			return m, m.runAutoPilot()
		}
		return m, nil

	// --- Campaign/instance-only messages ---
	case watchSyncTickMsg:
		if !m.mode.isInstanceBased() {
			return m, nil
		}
		return m.handleInstanceSyncTick()

	case watchSyncDoneMsg:
		if !m.mode.isInstanceBased() {
			return m, nil
		}
		return m.handleInstanceSyncDone()

	case watchJobsRefreshedMsg:
		return m.handleJobsRefreshed(msg)

	case watchInstanceSyncResultMsg:
		if !m.mode.isInstanceBased() || m.syncWorker == nil {
			return m, nil
		}
		cmds := []tea.Cmd{
			m.syncWorker.WaitForResult(m.ctx, func(r hostsync.Result) tea.Msg {
				return watchInstanceSyncResultMsg{result: r}
			}),
		}
		if cmd := m.requestMoveOptionsForActivePicker(); cmd != nil {
			cmds = append(cmds, cmd)
		}
		return m, tea.Batch(cmds...)

	case retryResultMsg:
		return m.handleRetryResult(msg)

	case retryBackoffMsg:
		m.retrying = true
		m.retryResult = ""
		return m, m.retryFailedInstances(m.retryExtraAttempts)

	// --- System-only messages ---
	case watchAllTickMsg:
		if m.mode != watchModeSystem {
			return m, nil
		}
		return m.handleSystemTick()

	case watchAllRefreshedMsg:
		if m.mode != watchModeSystem {
			return m, nil
		}
		return m.handleSystemRefreshed(msg)

	case watchSyncResultMsg:
		if m.mode != watchModeSystem {
			return m, nil
		}
		cmds := []tea.Cmd{
			refreshWatchOnPrem(m.ctx, m.database),
			m.syncWorker.WaitForResult(m.ctx, func(r hostsync.Result) tea.Msg {
				return watchSyncResultMsg{result: r}
			}),
		}
		if cmd := m.requestMoveOptionsForActivePicker(); cmd != nil {
			cmds = append(cmds, cmd)
		}
		return m, tea.Batch(cmds...)

	case watchOnPremRefreshedMsg:
		if msg.err != nil {
			if m.mode == watchModeSystem {
				m.err = msg.err
			}
			return m, nil
		}
		if (m.mode == watchModeSystem || m.mode.isInstanceBased()) && msg.updateOnPremHosts {
			m.onPremHosts = msg.onPremHosts
		}
		if msg.updateUnplacedJobs {
			m.unplacedJobs = filterInstanceModeUnplacedJobs(msg.unplacedJobs, m.projectFilter)
			m.clampCursor()
		}
		m.autoPassPhase = msg.autoPassPhase
		if m.mode.isInstanceBased() || m.mode == watchModeProject {
			return m, m.runAutoPilot()
		}
		return m, nil

	// --- Project-mode messages ---
	case watchProjectLoadedMsg:
		if m.mode != watchModeProject {
			return m, nil
		}
		return m.handleProjectLoaded(msg)

	case watchProjectSyncFinishedMsg:
		if m.mode != watchModeProject {
			return m, nil
		}
		return m.handleProjectSyncFinished(msg)

	case watchProjectSyncResultMsg:
		if m.mode != watchModeProject || m.syncWorker == nil {
			return m, nil
		}
		return m.handleProjectSyncWorkerResult(msg)

	case watchDBWatcherReadyMsg:
		if m.mode == watchModeProject || m.mode.isInstanceBased() {
			return m.handleDBWatcherReady(msg)
		}
		return m, nil

	case watchDBWatchEventMsg:
		switch {
		case m.mode == watchModeProject:
			return m.handleDBWatchEvent(msg, watchProjectDBRefreshTriggeredMsg{})
		case m.mode.isInstanceBased():
			return m.handleDBWatchEvent(msg, watchInstanceDBRefreshTriggeredMsg{})
		}
		return m, nil

	case watchProjectDBRefreshTriggeredMsg:
		if m.mode != watchModeProject {
			return m, nil
		}
		cmds := []tea.Cmd{
			m.reloadProjectGroups(),
			refreshWatchUnplacedJobs(m.ctx, m.database),
		}
		if m.debouncePending {
			m.debouncePending = false
			m.debounceActive = true
			cmds = append(cmds, tea.Tick(listDBChangeDebounce, func(time.Time) tea.Msg {
				return watchProjectDBRefreshTriggeredMsg{}
			}))
		} else {
			m.debounceActive = false
		}
		return m, tea.Batch(cmds...)

	case watchInstanceDBRefreshTriggeredMsg:
		if !m.mode.isInstanceBased() {
			return m, nil
		}
		// Lightweight refresh: sync on-prem hosts and refresh unplaced jobs,
		// but do NOT call handleInstanceSyncTick() which schedules another
		// scheduleSyncTick(). Doing so from the DB watcher (which fires every
		// ~200ms) causes exponential timer accumulation and 300%+ CPU.
		// The full sweep (reconcile campaigns, orphan sweep) already runs on
		// independent schedules via SyncWorker (10s) and the periodic tick (15s).
		m.requestOnPremSyncs()
		cmds := []tea.Cmd{
			refreshWatchUnplacedJobs(m.ctx, m.database),
			func() tea.Msg {
				if _, err := db.ResetJobsOnTerminalLaunches(m.database); err != nil {
					// log suppressed in TUI mode
				}
				return watchSyncDoneMsg{}
			},
		}
		if m.debouncePending {
			m.debouncePending = false
			m.debounceActive = true
			cmds = append(cmds, tea.Tick(listDBChangeDebounce, func(time.Time) tea.Msg {
				return watchInstanceDBRefreshTriggeredMsg{}
			}))
		} else {
			m.debounceActive = false
		}
		return m, tea.Batch(cmds...)

	case watchProjectSyncTickMsg:
		if m.mode != watchModeProject {
			return m, nil
		}
		return m.handleProjectSyncTick()
	}

	return m, nil
}

// ---------------------------------------------------------------------------
// Entry points (called from campaign_report.go and watch.go)
// ---------------------------------------------------------------------------

// watchInstances runs the interactive TUI watch for one or more cloud instances.
// Returns the final list of instance IDs (which may include auto-relaunched instances).
func watchInstances(ctx context.Context, database *sql.DB, mode watchMode, instanceIDs []int64, estimateSummary *campaign.CostEstimateSummary, projectFilter string) ([]int64, error) {
	cfg, _ := config.Load()
	InstallProjectShortNames(cfg, nil)
	r2Client, _ := buildR2Client(cfg)
	router := newInstanceWatchRouterModel(ctx, database, cfg, mode, instanceIDs, r2Client, projectFilter)
	// Joins any list view's --needs observations before the caller closes
	// the database.
	defer router.needs.Close()
	if estimateSummary != nil {
		if w, ok := router.active.(watchModel); ok {
			w.estimateSummaryLine = estimateSummary.FormatLine()
			router.active = w
		}
	}

	stdio := InstallTUIStdioCapture()

	p := tea.NewProgram(router, stdio.Option, tea.WithAltScreen(), tea.WithMouseCellMotion(), tea.WithReportFocus())
	finalModel, err := p.Run()
	stdio.Restore()
	if err != nil {
		return instanceIDs, err
	}

	// Extract the final watchModel from the router
	if r, ok := finalModel.(watchRouterModel); ok {
		if m, ok := r.active.(watchModel); ok {
			if m.done {
				fmt.Print(renderWatchExitSnapshot(m))
			}
			if m.syncWorker != nil {
				m.syncWorker.Stop()
			}
			return m.instanceIDs, nil
		}
	}
	return instanceIDs, nil
}

func renderWatchExitSnapshot(model tea.Model) string {
	m, ok := model.(watchModel)
	if !ok || !m.done {
		return ""
	}
	view := m.View()
	if m.mode.isInstanceBased() {
		// The instance view composes one line per row; the exit snapshot keeps
		// the trailing newline so the shell prompt starts on a fresh line.
		view += "\n"
	}
	return view
}

// listUnplacedJobsWithRoots loads unplaced jobs with their project roots, so
// a project filter can match a project-config short name. A failed root
// lookup degrades to real-name and user-config matching and is logged.
func listUnplacedJobsWithRoots(database *sql.DB) ([]*db.Job, error) {
	jobs, err := db.ListUnplacedJobs(context.Background(), database)
	if err != nil {
		return nil, err
	}
	if err := db.PopulateProjectRoots(database, jobs); err != nil {
		slog.Warn("load project roots for short names", "component", "ui.watch", "error", err)
	}
	return jobs, nil
}

func filterInstanceModeUnplacedJobs(jobs []*db.Job, projectFilter string) []*db.Job {
	if projectFilter == "" {
		return jobs
	}
	// Same matching as the list that handed over this filter: real or short
	// name.
	return FilterJobsByProjectDisplay(jobs, projectFilter)
}
