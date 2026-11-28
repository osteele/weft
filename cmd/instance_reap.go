package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/spf13/cobra"
)

var (
	reapApply          bool
	reapOnce           bool
	reapEvery          time.Duration
	reapNeverBooted    time.Duration
	reapBootstrapStuck time.Duration
	reapAgentGone      time.Duration
	reapLifetimeMargin time.Duration
	reapCompleteMargin time.Duration
	reapReadTimeout    time.Duration
	reapJSON           bool
)

var instanceReapCmd = &cobra.Command{
	Use:   "reap",
	Short: "Last-resort reaper: destroy weft rentals that outlived every other watchdog",
	Long: `Destroy weft-labeled provider instances that neither the reconciler nor
the on-instance supervisor saved — the backstop for when the laptop is off or
its reconciler starves, and for rentals that never booted far enough to
supervise themselves.

The reaper reads only the provider listing and R2. It never opens the SQLite
database, so it runs on hosts that have none (e.g. an always-on AWS node).
The launch id comes from the provider label/name ("weft/i<id>", "weft-i<id>");
an unlabeled instance is never touched. The launch time is the earliest R2
write time of the launch-requested marker (written just before the provider
create) and the campaign manifest (uploaded after it). Every
marker read is three-valued — present (with time), confirmed absent, or
unknown — and unknown on any marker a rule consults means that rule does not
fire this sweep.

Rules and defaults (each far above the reconciler's and supervisor's
thresholds so those act first):

  NeverBooted       launch age >= 45m and the onstart stage, bootstrap
                    stage, and heartbeat markers are all confirmed absent
  BootstrapStuck    no heartbeat (confirmed absent) and the later of the
                    onstart/bootstrap stage markers was last written >= 90m ago
  AgentGone         the heartbeat was last written >= 60m ago
  LifetimeExceeded  the manifest's supervisor max_lifetime_seconds is set,
                    the agent has been up (since its startup marker) longer
                    than that plus a 30m margin, and there is
                    no grace activity (extension or resubmission moves the
                    end to one only the instance knows)

An instance the provider lists as paused ("stopped" / "offline") waits 7h
before the age and heartbeat rules apply, longer than the reconciler's 6h
wait for an outbid interruptible to resume.
  SelfDestructFailed the campaign-complete marker was written >= 30m ago

Default is a dry run that prints each instance, the rule that would fire or
why it was skipped, and the evidence. --apply writes a termination intent
(reason "reaper:<rule>") and destroys; a failed intent write never blocks
the destroy. A provider whose listing fails is reported and skipped — the
reaper never destroys on a listing it could not complete.`,
	Args: cobra.NoArgs,
	RunE: runInstanceReap,
}

func init() {
	instanceCmd.AddCommand(instanceReapCmd)
	fs := instanceReapCmd.Flags()
	fs.BoolVar(&reapApply, "apply", false, "Write termination intents and destroy (default is a dry run)")
	fs.BoolVar(&reapOnce, "once", false, "Run a single sweep and exit (the default)")
	fs.DurationVar(&reapEvery, "every", 0, "Sweep repeatedly on this interval until interrupted")
	fs.DurationVar(&reapNeverBooted, "never-booted", campaign.DefaultReaperNeverBooted,
		"Launch age after which an instance with no bootstrap markers is reaped")
	fs.DurationVar(&reapBootstrapStuck, "bootstrap-stuck", campaign.DefaultReaperBootstrapStuck,
		"Age of the latest stage-marker write after which a heartbeat-less instance is reaped")
	fs.DurationVar(&reapAgentGone, "agent-gone", campaign.DefaultReaperAgentGone,
		"Heartbeat staleness after which the instance is reaped")
	fs.DurationVar(&reapLifetimeMargin, "lifetime-margin", campaign.DefaultReaperLifetimeMargin,
		"Margin past the manifest's max lifetime after which the instance is reaped")
	fs.DurationVar(&reapCompleteMargin, "complete-margin", campaign.DefaultReaperCompleteMargin,
		"Age of the campaign-complete marker after which the instance is reaped")
	fs.DurationVar(&reapReadTimeout, "read-timeout", campaign.DefaultReaperReadTimeout,
		"Bound for each individual R2 marker read")
	fs.BoolVar(&reapJSON, "json", false, "Emit machine-readable JSON")
}

func runInstanceReap(cmd *cobra.Command, _ []string) error {
	if reapOnce && reapEvery > 0 {
		return usageErrorf("--once and --every are mutually exclusive")
	}
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	clients, err := buildCloudClients(cfg)
	if err != nil {
		return err
	}
	if len(clients) == 0 {
		return fmt.Errorf("no cloud providers available")
	}
	// The reaper reads only the provider listing and R2; no SQLite database
	// is opened here or anywhere on this path.
	r2Client, err := buildR2Client(cfg)
	if err != nil {
		return fmt.Errorf("build R2 client: %w", err)
	}
	if r2Client == nil || !r2Client.IsConfigured() {
		return fmt.Errorf("R2 is not configured; the reaper reads only the provider listing and R2")
	}
	opts := campaign.ReaperSweepOptions{
		Thresholds:  reapThresholdsFromFlags(),
		ReadTimeout: reapReadTimeout,
		Apply:       reapApply,
	}
	out := cmd.OutOrStdout()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	for {
		reapSweepOnce(ctx, out, clients, r2Client, opts, reapJSON)
		if reapEvery <= 0 {
			return nil
		}
		timer := time.NewTimer(reapEvery)
		select {
		case <-ctx.Done():
			timer.Stop()
			fmt.Fprintln(out, "reap: interrupted")
			return nil
		case <-timer.C:
		}
	}
}

// reapSweepOnce runs one sweep and renders it. Split from runInstanceReap so
// command-level tests can drive the exact production sweep/print path with a
// fake cloud client and a fake R2 store.
func reapSweepOnce(ctx context.Context, out io.Writer, clients []cloud.Client, store campaign.ReaperStore, opts campaign.ReaperSweepOptions, jsonOut bool) {
	sweptAt := time.Now()
	result := campaign.RunReaperSweep(ctx, clients, store, opts)
	printReapResult(out, result, opts.Apply, jsonOut, sweptAt)
}

// printReapResult renders one sweep. Human output lists every weft-labeled
// instance with its outcome; JSON output is one machine-readable document.
func printReapResult(w io.Writer, result campaign.ReaperSweepResult, applied, jsonOut bool, sweptAt time.Time) {
	if jsonOut {
		printReapResultJSON(w, result, applied, sweptAt)
		return
	}
	for _, le := range result.ListingErrors {
		fmt.Fprintf(w, "reap: %s: listing failed: %v — provider skipped; never destroy on an incomplete listing\n",
			le.Provider, le.Err)
	}
	for _, r := range result.Reports {
		printReapInstanceReport(w, r, applied)
	}
	destroyed, wouldDestroy, ok := 0, 0, 0
	for _, r := range result.Reports {
		switch {
		case r.Destroyed:
			destroyed++
		case r.WouldDestroy:
			wouldDestroy++
		default:
			ok++
		}
	}
	fmt.Fprintf(w, "reap: %d instance(s): %d destroyed, %d would destroy, %d ok, %d unlabeled skipped, %d listing error(s)\n",
		len(result.Reports), destroyed, wouldDestroy, ok,
		result.SkippedUnlabeled, len(result.ListingErrors))
}

func printReapInstanceReport(w io.Writer, r campaign.ReaperInstanceReport, applied bool) {
	id := fmt.Sprintf("%s (%s %s)", r.Label, r.Provider, r.ProviderID)
	switch {
	case r.Decision.Rule != "" && r.Destroyed:
		fmt.Fprintf(w, "%s: destroyed — %s: %s\n", id, r.Decision.Rule, r.Decision.Evidence)
	case r.Decision.Rule != "" && applied:
		fmt.Fprintf(w, "%s: destroy FAILED — %s: %s (%v)\n", id, r.Decision.Rule, r.Decision.Evidence, r.DestroyErr)
	case r.Decision.Rule != "":
		fmt.Fprintf(w, "%s: would destroy — %s: %s\n", id, r.Decision.Rule, r.Decision.Evidence)
	case len(r.Decision.Skipped) > 0:
		fmt.Fprintf(w, "%s: skipped — %s\n", id, strings.Join(r.Decision.Skipped, "; "))
	default:
		fmt.Fprintf(w, "%s: ok\n", id)
	}
	if r.IntentErr != nil {
		fmt.Fprintf(w, "%s: warning: termination intent write failed: %v (destroy proceeded)\n", id, r.IntentErr)
	}
}

type reapListingErrorJSON struct {
	Provider string `json:"provider"`
	Error    string `json:"error"`
}

type reapReportJSON struct {
	Label        string   `json:"label"`
	Provider     string   `json:"provider"`
	ProviderID   string   `json:"provider_id"`
	LaunchID     int64    `json:"launch_id"`
	Status       string   `json:"status"` // destroyed, destroy_failed, would_destroy, skipped, ok
	Rule         string   `json:"rule,omitempty"`
	Evidence     string   `json:"evidence,omitempty"`
	Skipped      []string `json:"skipped,omitempty"`
	IntentError  string   `json:"intent_error,omitempty"`
	DestroyError string   `json:"destroy_error,omitempty"`
}

type reapSweepJSON struct {
	SweptAt       time.Time              `json:"swept_at"`
	Applied       bool                   `json:"applied"`
	Instances     []reapReportJSON       `json:"instances"`
	ListingErrors []reapListingErrorJSON `json:"listing_errors,omitempty"`
}

func printReapResultJSON(w io.Writer, result campaign.ReaperSweepResult, applied bool, sweptAt time.Time) {
	out := reapSweepJSON{
		SweptAt:       sweptAt.UTC(),
		Applied:       applied,
		Instances:     make([]reapReportJSON, 0, len(result.Reports)),
		ListingErrors: make([]reapListingErrorJSON, 0, len(result.ListingErrors)),
	}
	for _, le := range result.ListingErrors {
		out.ListingErrors = append(out.ListingErrors, reapListingErrorJSON{Provider: string(le.Provider), Error: le.Err.Error()})
	}
	for _, r := range result.Reports {
		jr := reapReportJSON{
			Label:      r.Label,
			Provider:   string(r.Provider),
			ProviderID: r.ProviderID,
			LaunchID:   r.LaunchID,
			Rule:       r.Decision.Rule,
			Evidence:   r.Decision.Evidence,
			Skipped:    r.Decision.Skipped,
		}
		switch {
		case r.Decision.Rule != "" && r.Destroyed:
			jr.Status = "destroyed"
		case r.Decision.Rule != "" && applied:
			jr.Status = "destroy_failed"
			jr.DestroyError = r.DestroyErr.Error()
		case r.Decision.Rule != "":
			jr.Status = "would_destroy"
		case len(r.Decision.Skipped) > 0:
			jr.Status = "skipped"
		default:
			jr.Status = "ok"
		}
		if r.IntentErr != nil {
			jr.IntentError = r.IntentErr.Error()
		}
		out.Instances = append(out.Instances, jr)
	}
	enc := json.NewEncoder(w)
	_ = enc.Encode(out)
}

// reapThresholdsFromFlags starts from the spec defaults so a threshold with
// no flag (the paused hold) keeps its default rather than zero.
func reapThresholdsFromFlags() campaign.ReaperThresholds {
	th := campaign.DefaultReaperThresholds()
	th.NeverBooted = reapNeverBooted
	th.BootstrapStuck = reapBootstrapStuck
	th.AgentGone = reapAgentGone
	th.LifetimeMargin = reapLifetimeMargin
	th.CompleteMargin = reapCompleteMargin
	return th
}
