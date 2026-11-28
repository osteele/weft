package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// HostAdmissionObservation classifies the latest attempt to read a queue
// runner's persisted admission policy. Only HostAdmissionObservationObserved
// carries receiver evidence; the other values never prove a drain.
type HostAdmissionObservation string

const (
	HostAdmissionObservationNone        HostAdmissionObservation = "none"
	HostAdmissionObservationObserved    HostAdmissionObservation = "observed"
	HostAdmissionObservationUnknown     HostAdmissionObservation = "unknown"
	HostAdmissionObservationUnsupported HostAdmissionObservation = "unsupported"
)

// HostAdmissionDelivery summarizes how far the current policy generation has
// reached the receiver. Only HostAdmissionDeliveryAcknowledged is application
// evidence; a published command may still be unread, and unknown or
// unsupported receivers are not enforcing anything this ledger can prove.
type HostAdmissionDelivery string

const (
	HostAdmissionDeliveryAcknowledged HostAdmissionDelivery = "acknowledged"
	HostAdmissionDeliveryPublished    HostAdmissionDelivery = "published"
	HostAdmissionDeliveryPending      HostAdmissionDelivery = "pending"
	HostAdmissionDeliveryUnknown      HostAdmissionDelivery = "unknown"
	HostAdmissionDeliveryUnsupported  HostAdmissionDelivery = "unsupported"
)

// InventoryHostAdmission is the durable per-host admission policy and the
// controller's evidence about its delivery. Generation and Cordoned always
// change together in the native cordon transaction, so one row read is one
// consistent policy. Database placement eligibility remains the
// execution_targets cordon flag; this record only describes whether the
// remote runner was observed enforcing the matching drain.
//
// Observation, ObservationDetail and ObservedAt describe the latest attempt
// to read the receiver, whatever its outcome. ObservedGeneration and
// ObservedCordoned are the values of the latest well-formed read; they
// describe the receiver at ObservedAt only while Observation is observed.
type InventoryHostAdmission struct {
	Host                   string
	Generation             int64
	Cordoned               bool
	ChangedAt              int64
	PublishedGeneration    int64
	PublishedAt            *int64
	AcknowledgedGeneration int64
	AcknowledgedAt         *int64
	ObservedGeneration     int64
	ObservedCordoned       *bool
	ObservedAt             *int64
	Observation            HostAdmissionObservation
	ObservationDetail      string
}

// Delivery reports the current generation's delivery state. An earlier exact
// acknowledgment stays the latest evidence until a fresh observation
// contradicts it; an unreadable receiver does not erase or replace it.
func (a *InventoryHostAdmission) Delivery() HostAdmissionDelivery {
	switch {
	case a == nil:
		return HostAdmissionDeliveryUnknown
	case a.AcknowledgedGeneration == a.Generation:
		return HostAdmissionDeliveryAcknowledged
	case a.Observation == HostAdmissionObservationUnsupported:
		return HostAdmissionDeliveryUnsupported
	case a.Observation == HostAdmissionObservationUnknown:
		return HostAdmissionDeliveryUnknown
	case a.PublishedGeneration == a.Generation:
		return HostAdmissionDeliveryPublished
	default:
		return HostAdmissionDeliveryPending
	}
}

// RemoteDrainAcknowledged reports whether the receiver was freshly observed
// holding exactly this cordon. It is false for any open policy and for every
// state short of exact acknowledgment.
func (a *InventoryHostAdmission) RemoteDrainAcknowledged() bool {
	return a != nil && a.Cordoned && a.Delivery() == HostAdmissionDeliveryAcknowledged
}

// HostAdmissionEnforcementState is the operator- and script-facing summary of
// whether a host's runner enforces its current admission policy.
type HostAdmissionEnforcementState string

const (
	// HostAdmissionEnforcementAcknowledged: the latest receiver read was fresh
	// and showed exactly the current generation and policy.
	HostAdmissionEnforcementAcknowledged HostAdmissionEnforcementState = "acknowledged"
	// HostAdmissionEnforcementPublished: the current generation was appended
	// to the runner's command transport and not yet seen applied.
	HostAdmissionEnforcementPublished HostAdmissionEnforcementState = "published"
	// HostAdmissionEnforcementPending: the current generation has not been
	// appended to the runner's command transport.
	HostAdmissionEnforcementPending HostAdmissionEnforcementState = "pending"
	// HostAdmissionEnforcementUnknown: the latest receiver read failed or was
	// stale or malformed, or the policy record cannot be trusted.
	HostAdmissionEnforcementUnknown HostAdmissionEnforcementState = "unknown"
	// HostAdmissionEnforcementNotEnforced: the runner was freshly observed
	// below queue protocol 7 and cannot enforce any admission policy.
	HostAdmissionEnforcementNotEnforced HostAdmissionEnforcementState = "not_enforced"
)

// HostAdmissionEnforcement is a host's enforcement state with its evidence.
// Timestamps are Unix seconds and nil when the event never happened for the
// current generation.
type HostAdmissionEnforcement struct {
	State HostAdmissionEnforcementState
	// Cordoned and Generation name the policy the runner must enforce.
	// Generation is zero when no policy is recorded.
	Cordoned   bool
	Generation int64
	// ObservedGeneration is the generation the latest receiver read showed;
	// nil unless that read was fresh and well formed.
	ObservedGeneration *int64
	// CheckedAt is when the receiver was last read, whatever the outcome.
	CheckedAt      *int64
	PublishedAt    *int64
	AcknowledgedAt *int64
	// Reason explains an unknown, not enforced or pending state.
	Reason string
}

// ClassifyHostAdmissionEnforcement derives the enforcement state from the
// persisted policy and the execution target's placement cordon flag. It
// returns nil only for an open host with no recorded policy, where the
// runner's default open admission already matches and nothing is enforced.
//
// Acknowledged comes only from the foundation's exact-observation evidence
// (Delivery) and only while the latest receiver read was itself a fresh
// observation: an earlier acknowledgment followed by an unreadable receiver is
// unknown, with the acknowledgment time kept as evidence.
func ClassifyHostAdmissionEnforcement(admission *InventoryHostAdmission, placementCordoned bool) *HostAdmissionEnforcement {
	if admission == nil {
		if !placementCordoned {
			return nil
		}
		return &HostAdmissionEnforcement{
			State:    HostAdmissionEnforcementUnknown,
			Cordoned: true,
			Reason:   "no admission policy is recorded for this cordon",
		}
	}
	enforcement := &HostAdmissionEnforcement{
		Cordoned:   admission.Cordoned,
		Generation: admission.Generation,
		CheckedAt:  admission.ObservedAt,
	}
	if admission.Observation == HostAdmissionObservationObserved && admission.ObservedCordoned != nil {
		observed := admission.ObservedGeneration
		enforcement.ObservedGeneration = &observed
	}
	if admission.PublishedGeneration == admission.Generation {
		enforcement.PublishedAt = admission.PublishedAt
	}
	if admission.AcknowledgedGeneration == admission.Generation {
		enforcement.AcknowledgedAt = admission.AcknowledgedAt
	}
	detail := admission.ObservationDetail
	if admission.Cordoned != placementCordoned {
		enforcement.State = HostAdmissionEnforcementUnknown
		enforcement.Reason = fmt.Sprintf("admission policy generation %d (cordoned=%t) disagrees with the placement cordon (cordoned=%t)",
			admission.Generation, admission.Cordoned, placementCordoned)
		return enforcement
	}
	switch admission.Delivery() {
	case HostAdmissionDeliveryAcknowledged:
		if admission.Observation == HostAdmissionObservationUnknown {
			enforcement.State = HostAdmissionEnforcementUnknown
			enforcement.Reason = "latest runner read failed after the acknowledgment"
			if detail != "" {
				enforcement.Reason += ": " + detail
			}
			return enforcement
		}
		enforcement.State = HostAdmissionEnforcementAcknowledged
	case HostAdmissionDeliveryUnsupported:
		enforcement.State = HostAdmissionEnforcementNotEnforced
		enforcement.Reason = detail
		if enforcement.Reason == "" {
			enforcement.Reason = "runner predates queue protocol 7"
		}
	case HostAdmissionDeliveryUnknown:
		enforcement.State = HostAdmissionEnforcementUnknown
		enforcement.Reason = detail
		if enforcement.Reason == "" {
			enforcement.Reason = "runner state could not be read"
		}
	case HostAdmissionDeliveryPublished:
		enforcement.State = HostAdmissionEnforcementPublished
	default:
		enforcement.State = HostAdmissionEnforcementPending
		enforcement.Reason = "not yet appended to the runner's command transport"
	}
	return enforcement
}

const inventoryHostAdmissionColumns = `host, generation, cordoned, changed_at,
	published_generation, published_at, acknowledged_generation, acknowledged_at,
	observed_generation, observed_cordoned, observed_at, observation, observation_detail`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanInventoryHostAdmission(row rowScanner) (*InventoryHostAdmission, error) {
	var a InventoryHostAdmission
	var cordoned int
	var publishedAt, acknowledgedAt, observedAt, observedCordoned sql.NullInt64
	var observation string
	if err := row.Scan(&a.Host, &a.Generation, &cordoned, &a.ChangedAt,
		&a.PublishedGeneration, &publishedAt, &a.AcknowledgedGeneration, &acknowledgedAt,
		&a.ObservedGeneration, &observedCordoned, &observedAt, &observation, &a.ObservationDetail); err != nil {
		return nil, err
	}
	a.Cordoned = cordoned != 0
	a.Observation = HostAdmissionObservation(observation)
	if publishedAt.Valid {
		a.PublishedAt = &publishedAt.Int64
	}
	if acknowledgedAt.Valid {
		a.AcknowledgedAt = &acknowledgedAt.Int64
	}
	if observedAt.Valid {
		a.ObservedAt = &observedAt.Int64
	}
	if observedCordoned.Valid {
		value := observedCordoned.Int64 != 0
		a.ObservedCordoned = &value
	}
	return &a, nil
}

// GetInventoryHostAdmission returns the host's policy, or nil when no policy
// was ever issued (the host has not been cordoned since the policy ledger
// existed, so a receiver's default open admission already matches).
func GetInventoryHostAdmission(ctx context.Context, database *sql.DB, host string) (*InventoryHostAdmission, error) {
	host = strings.TrimSpace(host)
	if database == nil || host == "" {
		return nil, nil
	}
	admission, err := scanInventoryHostAdmission(database.QueryRowContext(ctx,
		`SELECT `+inventoryHostAdmissionColumns+` FROM inventory_host_admission WHERE host = ?`, host))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return admission, err
}

// ListInventoryHostAdmissions returns every recorded policy keyed by host.
func ListInventoryHostAdmissions(ctx context.Context, database *sql.DB) (map[string]*InventoryHostAdmission, error) {
	rows, err := database.QueryContext(ctx, `SELECT `+inventoryHostAdmissionColumns+` FROM inventory_host_admission`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	admissions := make(map[string]*InventoryHostAdmission)
	for rows.Next() {
		admission, err := scanInventoryHostAdmission(rows)
		if err != nil {
			return nil, err
		}
		admissions[admission.Host] = admission
	}
	return admissions, rows.Err()
}

// ListCordonedInventoryHostAdmissions returns the policies of inventory hosts
// whose placement cordon and admission policy are both cordoned. A host whose
// two records disagree is left out; its next sync for any other reason
// delivers whatever policy is recorded.
func ListCordonedInventoryHostAdmissions(ctx context.Context, database *sql.DB) ([]*InventoryHostAdmission, error) {
	rows, err := database.QueryContext(ctx, `
		SELECT `+inventoryHostAdmissionColumns+`
		  FROM inventory_host_admission
		 WHERE cordoned = 1
		   AND EXISTS (SELECT 1 FROM execution_targets t
		                WHERE t.kind = 'inventory_host'
		                  AND t.host = inventory_host_admission.host
		                  AND t.cordoned = 1)
		 ORDER BY host`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var admissions []*InventoryHostAdmission
	for rows.Next() {
		admission, err := scanInventoryHostAdmission(rows)
		if err != nil {
			return nil, err
		}
		admissions = append(admissions, admission)
	}
	return admissions, rows.Err()
}

// recordInventoryHostAdmissionPolicy runs inside the native cordon
// transaction that writes execution_targets, so a concurrent change can never
// pair one call's policy with another call's generation. Only a real flip
// advances the generation: a retried or routine call with the policy already
// recorded leaves it unchanged. The next generation also exceeds any
// generation a receiver was observed holding, so a ledger restored from an
// older copy cannot issue a generation the receiver would discard as stale.
func recordInventoryHostAdmissionPolicy(tx *sql.Tx, host string, cordoned, priorCordoned bool, now int64) error {
	var generation, observedGeneration int64
	var current int
	err := tx.QueryRow(
		`SELECT generation, cordoned, observed_generation FROM inventory_host_admission WHERE host = ?`,
		host).Scan(&generation, &current, &observedGeneration)
	if errors.Is(err, sql.ErrNoRows) {
		// No policy was ever issued and the host was and stays open: the
		// receiver's default admission already matches.
		if !cordoned && !priorCordoned {
			return nil
		}
		_, err = tx.Exec(
			`INSERT INTO inventory_host_admission (host, generation, cordoned, changed_at) VALUES (?, 1, ?, ?)`,
			host, boolToInt(cordoned), now)
		return err
	}
	if err != nil {
		return err
	}
	if (current != 0) == cordoned {
		return nil
	}
	_, err = tx.Exec(
		`UPDATE inventory_host_admission SET generation = ?, cordoned = ?, changed_at = ? WHERE host = ?`,
		max(generation, observedGeneration)+1, boolToInt(cordoned), now, host)
	return err
}

// RecordInventoryHostAdmissionObservation stores one fresh, well-formed
// receiver observation. The acknowledgment is decided in the same statement
// against the row's current policy, so an observation that raced a policy flip
// can never acknowledge the newer generation. A fresh mismatch withdraws an
// earlier acknowledgment: the receiver is no longer observed enforcing it.
// It returns whether the current generation is now acknowledged.
func RecordInventoryHostAdmissionObservation(ctx context.Context, database *sql.DB, host string, observedGeneration int64, observedCordoned bool, now time.Time) (bool, error) {
	if observedGeneration < 0 {
		return false, fmt.Errorf("host %s admission observation has negative generation %d", host, observedGeneration)
	}
	flag, observedAt := boolToInt(observedCordoned), now.Unix()
	// SQLite evaluates every SET expression against the pre-update row, so an
	// acknowledgment that already held keeps its original time.
	var acknowledged int
	err := database.QueryRowContext(ctx, `
		UPDATE inventory_host_admission
		   SET observed_generation = ?,
		       observed_cordoned = ?,
		       observed_at = ?,
		       observation = 'observed',
		       observation_detail = '',
		       acknowledged_at = CASE WHEN generation = ? AND cordoned = ?
		                              THEN CASE WHEN acknowledged_generation = generation THEN acknowledged_at ELSE ? END
		                              ELSE NULL END,
		       acknowledged_generation = CASE WHEN generation = ? AND cordoned = ? THEN generation ELSE 0 END
		 WHERE host = ?
		RETURNING CASE WHEN acknowledged_generation = generation THEN 1 ELSE 0 END`,
		observedGeneration, flag, observedAt,
		observedGeneration, flag, observedAt,
		observedGeneration, flag,
		host).Scan(&acknowledged)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return acknowledged == 1, err
}

// RecordInventoryHostAdmissionUnobserved records a failed or unusable receiver
// read and when it was attempted. An unknown read keeps the latest exact
// acknowledgment and the latest well-formed observed values as the newest
// evidence; only the attempt time moves, so a receiver that stays unreadable
// is not re-read before the republish interval. An unsupported receiver was
// freshly observed unable to enforce any policy, which withdraws it.
func RecordInventoryHostAdmissionUnobserved(ctx context.Context, database *sql.DB, host string, observation HostAdmissionObservation, detail string, now time.Time) error {
	switch observation {
	case HostAdmissionObservationUnknown:
		_, err := database.ExecContext(ctx,
			`UPDATE inventory_host_admission SET observation = 'unknown', observation_detail = ?, observed_at = ? WHERE host = ?`,
			detail, now.Unix(), host)
		return err
	case HostAdmissionObservationUnsupported:
		_, err := database.ExecContext(ctx, `
			UPDATE inventory_host_admission
			   SET observation = 'unsupported', observation_detail = ?,
			       observed_generation = 0, observed_cordoned = NULL, observed_at = ?,
			       acknowledged_generation = 0, acknowledged_at = NULL
			 WHERE host = ?`, detail, now.Unix(), host)
		return err
	default:
		return fmt.Errorf("host %s admission observation %q is not an unobserved state", host, observation)
	}
}

// RecordInventoryHostAdmissionPublished records that the exact policy was
// appended to the receiver's command transport. It is not an acknowledgment.
// A policy flipped since the caller read it is left unrecorded.
func RecordInventoryHostAdmissionPublished(ctx context.Context, database *sql.DB, host string, generation int64, cordoned bool, now time.Time) (bool, error) {
	res, err := database.ExecContext(ctx, `
		UPDATE inventory_host_admission
		   SET published_generation = ?, published_at = ?
		 WHERE host = ? AND generation = ? AND cordoned = ?`,
		generation, now.Unix(), host, generation, boolToInt(cordoned))
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// AdvanceInventoryHostAdmissionPastReceiver re-issues the unchanged policy at
// a generation above one the receiver was freshly observed holding. That can
// only happen when this ledger lost generations it issued (for example after
// a restore), and without it the receiver would discard the current policy as
// stale forever. The policy value never changes here, so this is not a flip.
// It returns the current row and whether this call advanced it.
func AdvanceInventoryHostAdmissionPastReceiver(ctx context.Context, database *sql.DB, host string, generation int64, cordoned bool, receiverGeneration int64, now time.Time) (*InventoryHostAdmission, bool, error) {
	res, err := database.ExecContext(ctx, `
		UPDATE inventory_host_admission
		   SET generation = ?, changed_at = ?
		 WHERE host = ? AND generation = ? AND cordoned = ? AND ? >= generation`,
		receiverGeneration+1, now.Unix(), host, generation, boolToInt(cordoned), receiverGeneration)
	if err != nil {
		return nil, false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return nil, false, err
	}
	current, err := GetInventoryHostAdmission(ctx, database, host)
	return current, n == 1, err
}
