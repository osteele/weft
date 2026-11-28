package orchestration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/osteele/weft/internal/db"
)

// maxAutomaticMoveStepsPerRecovery bounds how many consecutive advancing
// steps one recovery pass takes for a single handoff. Every step that
// depends on a receiver applying a publication stops the run as pending, so
// the bound only limits purely local progress.
const maxAutomaticMoveStepsPerRecovery = 8

// RecoveryReport summarizes one RecoverAutomaticMoves pass. Handoffs counts
// the handoffs examined. Advanced counts handoffs whose durable state
// changed at least once in the pass. Waiting, Terminal and Conflicted
// classify each handoff by the last step taken; a handoff still advancing
// when the per-handoff bound ran out is counted only as Advanced.
// WaitBoundExceeded counts waiting handoffs that need operator attention.
type RecoveryReport struct {
	Handoffs          int
	Advanced          int
	Waiting           int
	Terminal          int
	Conflicted        int
	WaitBoundExceeded int
	// Steps holds the last step taken for each handoff, in intent order.
	Steps []AutomaticMoveStep
}

// RecoverAutomaticMoves resumes every automatic handoff that still owes an
// action, from the durable ledger alone: open pre-cutover handoffs,
// confirmed destinations still held, and outstanding destination
// cancellations on every target host. Each is advanced with
// AdvanceAutomaticMove until it waits, ends, or conflicts. A conflict is
// escalated by AdvanceAutomaticMove and left exactly as it is. Failures of
// one handoff are reported and do not stop the others.
func RecoverAutomaticMoves(ctx context.Context, deps AutomaticMoveDeps) (RecoveryReport, error) {
	var report RecoveryReport
	if err := deps.validate(); err != nil {
		return report, err
	}
	intentIDs, err := automaticMoveRecoverySet(ctx, deps.DB)
	if err != nil {
		return report, err
	}
	var errs []error
	for _, intentID := range intentIDs {
		if err := ctx.Err(); err != nil {
			return report, errors.Join(append(errs, err)...)
		}
		report.Handoffs++
		advanced := false
		var last AutomaticMoveStep
		var stepErr error
		for i := 0; i < maxAutomaticMoveStepsPerRecovery; i++ {
			last, stepErr = AdvanceAutomaticMove(ctx, deps, intentID)
			if stepErr != nil || last.Kind != AutomaticMoveStepAdvanced {
				break
			}
			advanced = true
		}
		if advanced {
			report.Advanced++
		}
		if stepErr != nil {
			errs = append(errs, fmt.Errorf("automatic move intent %d: %w", intentID, stepErr))
		}
		switch last.Kind {
		case AutomaticMoveStepPending:
			report.Waiting++
			if last.WaitBoundExceeded {
				report.WaitBoundExceeded++
			}
		case AutomaticMoveStepTerminal:
			report.Terminal++
		case AutomaticMoveStepConflict:
			report.Conflicted++
		}
		if last.Kind != "" {
			report.Steps = append(report.Steps, last)
		}
	}
	return report, errors.Join(errs...)
}

// automaticMoveRecoverySet lists, once each and in intent order within each
// obligation, every handoff that owes an action: pending pre-cutover
// handoffs, then confirmed destinations still held, then destination
// cancellations, each across all target hosts.
func automaticMoveRecoverySet(ctx context.Context, database *sql.DB) ([]int64, error) {
	pending, err := db.ListPendingAutomaticMoveHandoffs(ctx, database)
	if err != nil {
		return nil, fmt.Errorf("list pending automatic move handoffs: %w", err)
	}
	confirmed, err := db.ListConfirmedUnreleasedAutomaticMoveTargets(ctx, database, "")
	if err != nil {
		return nil, fmt.Errorf("list confirmed automatic move targets: %w", err)
	}
	cancellations, err := db.ListAutomaticMoveTargetCancellations(ctx, database, "")
	if err != nil {
		return nil, fmt.Errorf("list automatic move target cancellations: %w", err)
	}
	total := len(pending) + len(confirmed) + len(cancellations)
	seen := make(map[int64]struct{}, total)
	intentIDs := make([]int64, 0, total)
	add := func(intentID int64) {
		if _, ok := seen[intentID]; ok {
			return
		}
		seen[intentID] = struct{}{}
		intentIDs = append(intentIDs, intentID)
	}
	for _, handoff := range pending {
		add(handoff.IntentID)
	}
	for _, handoff := range confirmed {
		add(handoff.IntentID)
	}
	for _, cancellation := range cancellations {
		add(cancellation.IntentID)
	}
	return intentIDs, nil
}
