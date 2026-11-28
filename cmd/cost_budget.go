package cmd

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

var costBudgetsJSON, costBudgetsSync bool

var costBudgetsCmd = &cobra.Command{
	Use:   "budgets [budget-id]",
	Short: "Show cumulative rental authorization, exposure, and provider charges",
	Args:  cobra.MaximumNArgs(1),
	RunE:  runCostBudgets,
}

func init() {
	costBudgetsCmd.Flags().BoolVar(&costBudgetsJSON, "json", false, "Print the versioned cumulative-budget report")
	costBudgetsCmd.Flags().BoolVar(&costBudgetsSync, "sync", false, "Reconcile abandoned owned creates and refresh provider billing before reporting")
	costCmd.AddCommand(costBudgetsCmd)
}

// Dollar flags are parsed as decimals, not binary floats; allowance and target
// arithmetic must not silently round an authorization upward.
func parseRentalMoneyMicros(raw string) (int64, error) {
	value := strings.TrimSpace(raw)
	value = strings.TrimPrefix(value, "$")
	whole, fraction, hasPoint := strings.Cut(value, ".")
	if whole == "" && fraction == "" {
		return 0, fmt.Errorf("invalid USD amount %q", raw)
	}
	if whole == "" && hasPoint {
		whole = "0"
	}
	if whole == "" || len(fraction) > 6 || strings.Contains(fraction, ".") {
		return 0, fmt.Errorf("invalid USD amount %q; use a nonnegative decimal with at most six fractional digits", raw)
	}
	for _, part := range []string{whole, fraction} {
		for _, digit := range part {
			if digit < '0' || digit > '9' {
				return 0, fmt.Errorf("invalid USD amount %q", raw)
			}
		}
	}
	dollars, err := strconv.ParseInt(whole, 10, 64)
	if err != nil || dollars > math.MaxInt64/1_000_000 {
		return 0, fmt.Errorf("USD amount %q exceeds the supported range", raw)
	}
	var subdollar int64
	if fraction != "" {
		subdollar, err = strconv.ParseInt(fraction, 10, 64)
		if err != nil {
			return 0, err
		}
		for i := len(fraction); i < 6; i++ {
			subdollar *= 10
		}
	}
	micros := dollars * 1_000_000
	if micros > math.MaxInt64-subdollar {
		return 0, fmt.Errorf("USD amount %q exceeds the supported range", raw)
	}
	return micros + subdollar, nil
}

// Planning only annotates in-memory groups. The actual selected jobs are bound
// atomically inside LaunchCampaign after confirmation; dry runs create no grant.
func prepareRequestedRentalBudget(cmd *cobra.Command, database *sql.DB, cfg *config.Config, groups []campaign.InstanceGroup, opts *campaign.LaunchOpts) error {
	budgetRequested := instanceLaunchBudget != "" || cmd.Flags().Changed("budget")
	slopRequested := instanceLaunchBillingSlop != "" || cmd.Flags().Changed("billing-slop")
	if !budgetRequested {
		if slopRequested {
			return fmt.Errorf("--billing-slop requires --budget")
		}
		return nil
	}
	target, err := parseRentalMoneyMicros(instanceLaunchBudget)
	if err != nil {
		return fmt.Errorf("--budget: %w", err)
	}
	if target <= 0 {
		return fmt.Errorf("--budget must be a positive USD admission target")
	}
	slop, err := cfg.RentalBillingSlopMicros()
	if err != nil {
		return err
	}
	if slopRequested {
		slop, err = parseRentalMoneyMicros(instanceLaunchBillingSlop)
		if err != nil {
			return fmt.Errorf("--billing-slop: %w", err)
		}
	}
	if target > math.MaxInt64-slop {
		return fmt.Errorf("budget target plus billing tolerance exceeds the supported range")
	}
	var existingID int64
	unbound := false
	for _, group := range groups {
		for _, job := range group.Jobs {
			if job.RentalBudgetID <= 0 {
				unbound = true
				continue
			}
			if existingID != 0 && existingID != job.RentalBudgetID {
				return fmt.Errorf("%w: selected jobs have different cumulative budgets", db.ErrRentalBudgetConflict)
			}
			existingID = job.RentalBudgetID
		}
	}
	if existingID > 0 && unbound {
		return fmt.Errorf("%w: selected jobs mix an existing budget with unbudgeted work", db.ErrRentalBudgetConflict)
	}
	plannedID := int64(-1)
	if existingID > 0 {
		budget, err := db.GetRentalBudget(database, existingID)
		if err != nil {
			return err
		}
		if budget == nil || budget.TargetMicros != target || budget.BillingSlopMicros != slop {
			return fmt.Errorf("%w: existing budget %d cannot be reset by another launch", db.ErrRentalBudgetConflict, existingID)
		}
		plannedID = existingID
	}
	opts.BudgetTargetMicros, opts.BillingSlopMicros = target, slop
	for i := range groups {
		groups[i].RentalBudgetID = plannedID
		for _, job := range groups[i].Jobs {
			job.RentalBudgetID = plannedID
		}
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Cumulative budget: %s normal admissions + %s shared billing tolerance = %s total authorization\n", rentalUSD(target), rentalUSD(slop), rentalUSD(target+slop))
	return nil
}

func rentalUSD(micros int64) string {
	sign := ""
	magnitude := uint64(micros)
	if micros < 0 {
		sign = "-"
		magnitude = uint64(-(micros + 1)) + 1
	}
	return fmt.Sprintf("%s$%d.%06d", sign, magnitude/1_000_000, magnitude%1_000_000)
}

type rentalAttemptReport struct {
	ID                 int64      `json:"id"`
	LaunchID           int64      `json:"launch_id"`
	Provider           string     `json:"provider"`
	ProviderInstanceID string     `json:"provider_instance_id,omitempty"`
	Label              string     `json:"label"`
	State              string     `json:"state"`
	ReservationMicros  int64      `json:"reservation_micros"`
	CreatedAt          time.Time  `json:"created_at"`
	DispatchedAt       *time.Time `json:"dispatched_at"`
	DestroySucceededAt *time.Time `json:"destroy_succeeded_at"`
	AbsentObservedAt   *time.Time `json:"absent_observed_at"`
	ProvisionalMicros  *int64     `json:"provisional_micros"`
	ActualMicros       *int64     `json:"actual_micros"`
	ActualFinal        bool       `json:"actual_final"`
	BillingSource      string     `json:"billing_source,omitempty"`
	BillingObservedAt  *time.Time `json:"billing_observed_at"`
	Error              string     `json:"error,omitempty"`
}

type rentalBudgetReport struct {
	ID                      int64                 `json:"id"`
	JobIDs                  []int64               `json:"job_ids"`
	TargetMicros            int64                 `json:"target_micros"`
	BillingSlopMicros       int64                 `json:"billing_slop_micros"`
	AuthorizedTotalMicros   int64                 `json:"authorized_total_micros"`
	ReservedMicros          int64                 `json:"reserved_micros"`
	KnownActualMicros       *int64                `json:"known_actual_micros"`
	AdmissionUsedMicros     int64                 `json:"admission_used_micros"`
	BillingCorrectionMicros int64                 `json:"billing_correction_micros"`
	ExposureMicros          int64                 `json:"exposure_micros"`
	AvailableMicros         int64                 `json:"available_micros"`
	Attempts                []rentalAttemptReport `json:"attempts"`
}

type rentalBudgetEnvelope struct {
	APIVersion  string               `json:"api_version"`
	Budgets     []rentalBudgetReport `json:"budgets"`
	Diagnostics []string             `json:"diagnostics"`
}

func runCostBudgets(cmd *cobra.Command, args []string) error {
	var selected int64
	if len(args) == 1 {
		var err error
		selected, err = strconv.ParseInt(args[0], 10, 64)
		if err != nil || selected <= 0 {
			return fmt.Errorf("budget ID must be a positive integer")
		}
	}
	var database *sql.DB
	var err error
	if costBudgetsSync {
		database, err = db.Open()
	} else {
		database, err = db.OpenReadOnlyForReading()
	}
	if err != nil {
		return err
	}
	defer database.Close()
	report := rentalBudgetEnvelope{APIVersion: "weft.cost.budgets.v1", Budgets: []rentalBudgetReport{}, Diagnostics: []string{}}
	if costBudgetsSync {
		cfg, err := config.Load()
		if err != nil {
			report.Diagnostics = append(report.Diagnostics, err.Error())
		} else {
			clients, providerErr := buildCloudClients(cfg)
			if providerErr != nil {
				report.Diagnostics = append(report.Diagnostics, providerErr.Error())
			}
			if err := campaign.ReconcileRentalBudgets(cmd.Context(), database, clients, selected); err != nil {
				report.Diagnostics = append(report.Diagnostics, err.Error())
			}
		}
	}
	budgets, err := db.ListRentalBudgets(database)
	if err != nil {
		return err
	}
	for _, budget := range budgets {
		if selected > 0 && budget.ID != selected {
			continue
		}
		snapshot, err := db.GetRentalBudgetSnapshot(database, budget.ID)
		if err != nil {
			return err
		}
		if snapshot == nil || snapshot.Balance == nil {
			return fmt.Errorf("rental budget %d disappeared during reporting", budget.ID)
		}
		balance := snapshot.Balance
		row := rentalBudgetReport{ID: budget.ID, TargetMicros: budget.TargetMicros, BillingSlopMicros: budget.BillingSlopMicros,
			AuthorizedTotalMicros: budget.TargetMicros + budget.BillingSlopMicros, ReservedMicros: balance.ReservedMicros,
			AdmissionUsedMicros:     balance.AdmissionUsedMicros,
			BillingCorrectionMicros: balance.BillingCorrectionMicros, ExposureMicros: balance.ExposureMicros,
			AvailableMicros: balance.AvailableMicros, JobIDs: snapshot.JobIDs, Attempts: []rentalAttemptReport{}}
		for _, attempt := range snapshot.Attempts {
			if attempt.ActualMicros != nil {
				row.KnownActualMicros = &balance.ActualMicros
			}
			entry := rentalAttemptReport{ID: attempt.ID, LaunchID: attempt.LaunchID, Provider: attempt.Provider,
				ProviderInstanceID: attempt.ProviderInstanceID, Label: attempt.Label, State: attempt.State,
				ReservationMicros: attempt.ReservationMicros, CreatedAt: attempt.CreatedAt, ProvisionalMicros: attempt.ProvisionalMicros,
				ActualMicros: attempt.ActualMicros, ActualFinal: attempt.ActualFinal, BillingSource: attempt.ActualSource, Error: attempt.LastError}
			if !attempt.DispatchedAt.IsZero() {
				dispatched := attempt.DispatchedAt
				entry.DispatchedAt = &dispatched
			}
			if !attempt.DestroySucceededAt.IsZero() {
				destroyed := attempt.DestroySucceededAt
				entry.DestroySucceededAt = &destroyed
			}
			if !attempt.AbsentObservedAt.IsZero() {
				absent := attempt.AbsentObservedAt
				entry.AbsentObservedAt = &absent
			}
			if !attempt.ActualObservedAt.IsZero() {
				observed := attempt.ActualObservedAt
				entry.BillingObservedAt = &observed
			}
			row.Attempts = append(row.Attempts, entry)
		}
		report.Budgets = append(report.Budgets, row)
	}
	if selected > 0 && len(report.Budgets) == 0 {
		return fmt.Errorf("rental budget %d not found", selected)
	}
	if costBudgetsJSON {
		return json.NewEncoder(cmd.OutOrStdout()).Encode(report)
	}
	w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "Budget\tAdmission target\tBilling tolerance\tReserved\tKnown actual\tExposure\tAvailable\tBilling corrections")
	for _, row := range report.Budgets {
		actual := "unreported"
		if row.KnownActualMicros != nil {
			actual = rentalUSD(*row.KnownActualMicros)
		}
		fmt.Fprintf(w, "%d\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", row.ID,
			rentalUSD(row.TargetMicros), rentalUSD(row.BillingSlopMicros), rentalUSD(row.ReservedMicros), actual,
			rentalUSD(row.ExposureMicros), rentalUSD(row.AvailableMicros), rentalUSD(row.BillingCorrectionMicros))
	}
	if err := w.Flush(); err != nil {
		return err
	}
	for _, diagnostic := range report.Diagnostics {
		fmt.Fprintln(cmd.ErrOrStderr(), diagnostic)
	}
	return nil
}
