package migrations

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

func applyBoundLaunchMembership(ctx context.Context, tx *sql.Tx) error {
	return rewriteCurrentMembershipDistinct(ctx, tx, false)
}

func undoBoundLaunchMembership(ctx context.Context, tx *sql.Tx) error {
	return rewriteCurrentMembershipDistinct(ctx, tx, true)
}

func rewriteCurrentMembershipDistinct(ctx context.Context, tx *sql.Tx, distinct bool) error {
	var definition string
	if err := tx.QueryRowContext(ctx, `SELECT sql FROM sqlite_schema WHERE type = 'view' AND name = 'launch_job_membership'`).Scan(&definition); err != nil {
		return err
	}
	const withDistinct = "WITH current_memberships AS (\n\tSELECT DISTINCT\n"
	const withoutDistinct = "WITH current_memberships AS (\n\tSELECT\n"
	from, to := withDistinct, withoutDistinct
	if distinct {
		from, to = to, from
	}
	if strings.Count(definition, to) == 1 {
		return nil
	}
	if strings.Count(definition, from) != 1 {
		return fmt.Errorf("unexpected current_memberships definition")
	}
	// job_status has one authoritative row per job, so DISTINCT removes no
	// rows. It does prevent SQLite from pushing indexed candidate IDs into
	// this CTE. Preserve all other membership projections and precedence.
	definition = strings.Replace(definition, from, to, 1)
	if _, err := tx.ExecContext(ctx, `DROP VIEW launch_job_membership`); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, definition)
	return err
}
