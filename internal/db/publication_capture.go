package db

// Durable original-origin capture custody (weft.publication-use/v1).
//
// A PublicationCaptureRef is an opaque durable origin proof — not a path and
// never a permission bypass. It is minted only by
// (*PublicationUseLease).SealCapture after the capture's original reads
// completed, and it retains the capture's canonical original root and file
// scope in publication_capture_seals forever, together with the origin
// generation its lease was bound to at Begin (before the first original
// read, publication_lease_generations -> publication_capture_generations).
// The proof survives capture completion and the lease's Close, so a
// sealed-but-unadmitted packet cannot become unrelated by being submitted
// later from a private tmp directory or worktree: the admission boundary
// matches presented tokens against the sealed original roots and validates
// their bound generation against the monotonic publication history — a
// successful target release of an overlapping changed file makes the older
// seal stale, while positively nonmatching paths and BASE releases stay
// valid.
//
// PublicationAdmissionMetadata is the complete-provenance declaration a
// native source (or native external packet producer) carries with a
// submission: OriginsKnown says the listed captures fully cover the packet's
// original origins, including supplemental original-origin external
// captures. It is carried on the jobs INSERT itself, and the insertion
// boundary validates every referenced token — unknown, withdrawn,
// wrong-authority, and stale-generation tokens refuse, for raw SQL writers
// exactly as for the native path — and binds the sealed canonical roots to
// the admitted job inside the same SQLite transaction as admission. An
// unknown or mixed origin closure is never an empty complete origin set.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// PublicationUseSchemaVersion is the wire schema of the native external
// reader ownership session (`weft fence use`) begin/seal/close receipts.
const PublicationUseSchemaVersion = "weft.publication-use/v1"

// PublicationCaptureRef is an opaque durable original-origin proof. Token is
// minted by SealCapture; it identifies the sealed record, not a path.
type PublicationCaptureRef struct {
	Token string `json:"token"`
}

// PublicationAdmissionMetadata is the publication admission evidence carried
// at JobMetadata.Publication and at SubmissionIdentity /
// PreparedSubmissionIdentity.Publication. OriginsKnown is a complete
// provenance declaration by the source side — never inferred merely from a
// working directory — and Captures lists every sealed original-origin proof
// the submission depends on, including supplemental external captures.
type PublicationAdmissionMetadata struct {
	OriginsKnown bool                    `json:"origins_known"`
	Captures     []PublicationCaptureRef `json:"captures,omitempty"`
}

// Sealed capture record states. sealed: the origin proof is durable and is
// the only presentable state at admission. withdrawn: the capture's ticket
// was explicitly closed without sealing; presenting it refuses forever.
const (
	PublicationCaptureStateSealed    = "sealed"
	PublicationCaptureStateWithdrawn = "withdrawn"
)

// sealPublicationCaptureTx durably retains one capture's canonical original
// root and file scope under a fresh opaque token, copying the origin
// generation the lease bound at Begin onto the token. Idempotent by lease:
// an already-sealed lease returns its original token.
func sealPublicationCaptureTx(ctx context.Context, database *sql.DB, leaseID int64, project, projectRoot string, paths []string) (string, error) {
	if strings.TrimSpace(projectRoot) == "" {
		return "", newPublicationRefusal(PublicationRefusalScopeUnknown,
			"a capture lease has no proven canonical original root; unknown origin is never sealed as a proof", nil, nil)
	}
	var token string
	err := RunWriteTxContext(ctx, database, "seal publication capture origin", func(tx *sql.Tx) error {
		err := tx.QueryRowContext(ctx,
			`SELECT token FROM publication_capture_seals WHERE lease_id = ? AND state = ?`,
			leaseID, PublicationCaptureStateSealed).Scan(&token)
		if err == nil {
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("read sealed capture origin for lease %d: %w", leaseID, err)
		}
		// The Begin-time scope binding is what makes the seal honest: a
		// capture without it never read against a known generation and can
		// never prove current origin.
		var bound int64
		if err := tx.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM publication_lease_generations WHERE lease_id = ?`,
			leaseID).Scan(&bound); err != nil {
			return fmt.Errorf("read bound origin generation for lease %d: %w", leaseID, err)
		}
		if bound == 0 {
			return newPublicationRefusal(PublicationRefusalScopeUnknown,
				"the capture lease has no bound origin generation; a capture that never began against a known generation cannot be sealed", nil, nil)
		}
		authorityID, err := ensurePublicationAuthorityTx(tx)
		if err != nil {
			return err
		}
		random, err := publicationRandomHex(16)
		if err != nil {
			return err
		}
		now := time.Now().Unix()
		token = "wc-" + random
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO publication_capture_seals
				(token, lease_id, project, project_root, paths, kind, authority_id, state, sealed_at, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			token, leaseID, project, projectRoot, marshalPublicationJSON(paths),
			PublicationUseKindCapture, authorityID, PublicationCaptureStateSealed, now, now, now); err != nil {
			return fmt.Errorf("seal publication capture origin for lease %d: %w", leaseID, err)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO publication_capture_generations (token, path, watermark)
			SELECT ?, path, watermark FROM publication_lease_generations WHERE lease_id = ?`,
			token, leaseID); err != nil {
			return fmt.Errorf("retain bound origin generation for %q: %w", token, err)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return token, nil
}

// withdrawPublicationCaptureTx durably withdraws an unsealed capture's
// ticket inside the caller's transaction. The withdrawn token is never
// returned to any caller; the record exists so the custody trail is honest
// and any attempt to present it refuses rather than appearing unknown.
func withdrawPublicationCaptureTx(tx *sql.Tx, leaseID int64, project, projectRoot string, paths []string) error {
	authorityID, err := ensurePublicationAuthorityTx(tx)
	if err != nil {
		return err
	}
	random, err := publicationRandomHex(16)
	if err != nil {
		return err
	}
	now := time.Now().Unix()
	token := "wc-" + random
	if _, err := tx.ExecContext(context.Background(), `
		INSERT INTO publication_capture_seals
			(token, lease_id, project, project_root, paths, kind, authority_id, state, sealed_at, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		token, leaseID, project, projectRoot, marshalPublicationJSON(paths),
		PublicationUseKindCapture, authorityID, PublicationCaptureStateWithdrawn, now, now, now); err != nil {
		return fmt.Errorf("withdraw publication capture ticket for lease %d: %w", leaseID, err)
	}
	return nil
}

// validatePublicationCaptureRefsTx validates every sealed origin proof a
// submission presents, inside the caller's transaction — the same
// transaction the jobs INSERT (the admission boundary) commits in. Unknown,
// withdrawn, wrong-authority, malformed, and stale-generation tokens refuse;
// a token already durably bound to THIS job id keeps its genuine prior
// custody (a retained same-ID retry), while no other job's binding can admit
// new stale work. The migration-00104 trigger enforces the same rule for
// every writer inside SQLite; this typed check gives the native path its
// refusal envelope.
func validatePublicationCaptureRefsTx(tx *sql.Tx, jobID int64, publication *PublicationAdmissionMetadata) error {
	if publication == nil {
		return nil
	}
	if tx == nil {
		return fmt.Errorf("publication admission evidence for job %d cannot be validated outside the admitting transaction", jobID)
	}
	authorityID, err := ensurePublicationAuthorityTx(tx)
	if err != nil {
		return err
	}
	for _, ref := range publication.Captures {
		token := strings.TrimSpace(ref.Token)
		if token == "" || len(token) > 200 || strings.ContainsAny(token, "\r\n") {
			return newPublicationRefusal(PublicationRefusalScopeInvalid,
				"a publication capture reference must be a non-empty token of at most 200 characters with no newlines", nil, nil)
		}
		var sealRoot, sealState, sealAuthority string
		err := tx.QueryRowContext(context.Background(),
			`SELECT project_root, state, authority_id FROM publication_capture_seals WHERE token = ?`,
			token).Scan(&sealRoot, &sealState, &sealAuthority)
		if errors.Is(err, sql.ErrNoRows) {
			return newPublicationRefusal(PublicationRefusalTokenUnknown,
				fmt.Sprintf("capture token %q is unknown; origin proof must come from a sealed weft fence capture", token), nil, nil)
		}
		if err != nil {
			return fmt.Errorf("read publication capture seal %q: %w", token, err)
		}
		if sealState != PublicationCaptureStateSealed {
			return newPublicationRefusal(PublicationRefusalTokenUnknown,
				fmt.Sprintf("capture token %q was %s before admission and cannot prove origin", token, sealState), nil, nil)
		}
		if sealAuthority != authorityID {
			return newPublicationRefusal(PublicationRefusalTokenUnknown,
				fmt.Sprintf("capture token %q was sealed under a different publication authority; it cannot prove origin here", token), nil, nil)
		}
		var retained int64
		if err := tx.QueryRowContext(context.Background(),
			`SELECT COUNT(*) FROM publication_capture_admissions WHERE capture_token = ? AND job_id = ?`,
			token, jobID).Scan(&retained); err != nil {
			return fmt.Errorf("read retained custody for capture %q and job %d: %w", token, jobID, err)
		}
		if retained > 0 {
			continue
		}
		stale, err := publicationCaptureGenerationStaleTx(tx, token, sealRoot)
		if err != nil {
			return err
		}
		if stale {
			return newPublicationRefusal(PublicationRefusalScopeUnknown,
				fmt.Sprintf("capture token %q predates a target release of %q; its original bytes are stale and can no longer prove current origin", token, sealRoot), nil, nil)
		}
	}
	if !publication.OriginsKnown || len(publication.Captures) == 0 {
		var held bool
		if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM publication_fences WHERE state IN ('held','ready'))`).Scan(&held); err != nil {
			return err
		}
		if held {
			return newPublicationRefusal(PublicationRefusalScopeUnknown, "held publication fences require a complete proven original-origin closure", nil, nil)
		}
	}
	return nil
}

// publicationCaptureGenerationStaleTx reports whether the seal token's bound
// origin generation has been superseded by the monotonic publication
// history: any target release of a path the seal's scope covers, after the
// Begin-time watermark, makes the seal stale. A seal with no retained scope
// binding is stale by construction (fail closed).
func publicationCaptureGenerationStaleTx(tx *sql.Tx, token, sealRoot string) (bool, error) {
	rows, err := tx.QueryContext(context.Background(),
		`SELECT path, watermark FROM publication_capture_generations WHERE token = ?`, token)
	if err != nil {
		return true, fmt.Errorf("read bound origin generations for %q: %w", token, err)
	}
	defer rows.Close()
	type scopeBind struct {
		path      string
		watermark int64
	}
	var binds []scopeBind
	for rows.Next() {
		var bind scopeBind
		if err := rows.Scan(&bind.path, &bind.watermark); err != nil {
			return true, fmt.Errorf("scan bound origin generation for %q: %w", token, err)
		}
		binds = append(binds, bind)
	}
	if err := rows.Err(); err != nil {
		return true, fmt.Errorf("iterate bound origin generations for %q: %w", token, err)
	}
	if len(binds) == 0 {
		return true, nil
	}
	for _, bind := range binds {
		var current int64
		if bind.path == "" {
			err = tx.QueryRowContext(context.Background(),
				publicationHistoryWithinRootSQL,
				sealRoot, sealRoot).Scan(&current)
		} else {
			err = tx.QueryRowContext(context.Background(),
				publicationHistoryAtPathSQL,
				sealRoot, bind.path).Scan(&current)
		}
		if err != nil {
			return true, fmt.Errorf("read publication history for %q: %w", sealRoot, err)
		}
		if current > bind.watermark {
			return true, nil
		}
	}
	return false, nil
}

// decodeStoredPublication decodes a row's stored job_metadata publication
// namespace. A nil or unparseable value is unknown custody — a nil legacy
// value remains unknown and is never silently completed.
func decodeStoredPublication(raw string) *PublicationAdmissionMetadata {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var wrapper struct {
		Publication *PublicationAdmissionMetadata `json:"publication"`
	}
	if err := json.Unmarshal([]byte(raw), &wrapper); err != nil {
		return nil
	}
	return wrapper.Publication
}

// mergePublicationAdmissionEvidence validates newly supplied publication
// evidence and retains target, inherited job and canonical admitted origins.
// An attempt without a publication namespace inherits the job's namespace.
// Stored tokens remain historical custody; genuinely new proofs must be sealed,
// current and owned by this authority. The canonical SQL write appends verified
// bindings atomically for native and legacy writers. Missing evidence never
// silently becomes complete.
func mergePublicationAdmissionEvidence(tx *sql.Tx, jobID int64, storedRaw string, supplied *PublicationAdmissionMetadata) (*PublicationAdmissionMetadata, error) {
	stored := decodeStoredPublication(storedRaw)
	if stored == nil {
		var inherited sql.NullString
		if err := tx.QueryRowContext(context.Background(), `SELECT job_metadata FROM jobs WHERE id = ?`, jobID).Scan(&inherited); err != nil {
			return nil, fmt.Errorf("read inherited publication evidence for job %d: %w", jobID, err)
		}
		stored = decodeStoredPublication(inherited.String)
	}
	if supplied == nil {
		return stored, nil
	}
	merged := &PublicationAdmissionMetadata{}
	if stored != nil {
		merged.OriginsKnown = stored.OriginsKnown
		for _, ref := range stored.Captures {
			token := strings.TrimSpace(ref.Token)
			if token == "" {
				continue
			}
			merged.Captures = append(merged.Captures, PublicationCaptureRef{Token: token})
		}
	}
	seen := make(map[string]struct{}, len(merged.Captures))
	for _, ref := range merged.Captures {
		seen[ref.Token] = struct{}{}
	}
	rows, err := tx.QueryContext(context.Background(),
		`SELECT capture_token FROM publication_capture_admissions WHERE job_id = ? ORDER BY id`, jobID)
	if err != nil {
		return nil, fmt.Errorf("read admitted publication origins for job %d: %w", jobID, err)
	}
	defer rows.Close()
	for rows.Next() {
		var token string
		if err := rows.Scan(&token); err != nil {
			return nil, err
		}
		if _, exists := seen[token]; !exists {
			merged.Captures = append(merged.Captures, PublicationCaptureRef{Token: token})
			seen[token] = struct{}{}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// Only genuinely new tokens are new evidence: they must validate before
	// anything is written, and they are the only tokens that become custody.
	var newTokens []string
	for _, ref := range supplied.Captures {
		token := strings.TrimSpace(ref.Token)
		if token == "" {
			continue
		}
		if _, dup := seen[token]; dup {
			continue
		}
		newTokens = append(newTokens, token)
	}
	if len(newTokens) > 0 {
		if err := validatePublicationCaptureRefsTx(tx, jobID, &PublicationAdmissionMetadata{
			OriginsKnown: supplied.OriginsKnown,
			Captures:     captureRefsOf(newTokens),
		}); err != nil {
			return nil, err
		}
	}
	appended := false
	for _, token := range newTokens {
		seen[token] = struct{}{}
		merged.Captures = append(merged.Captures, PublicationCaptureRef{Token: token})
		appended = true
	}
	if supplied.OriginsKnown && (appended || merged.OriginsKnown) {
		merged.OriginsKnown = true
	}
	return merged, nil
}

func captureRefsOf(tokens []string) []PublicationCaptureRef {
	refs := make([]PublicationCaptureRef, 0, len(tokens))
	for _, token := range tokens {
		refs = append(refs, PublicationCaptureRef{Token: token})
	}
	return refs
}

// publicationAdmissionWatermarkTx returns the current monotonic admission
// sequence watermark. A fence's cutoff is watermark+1: every durable
// admission strictly below it predates the fence, and the next admission —
// and everything after — does not.
func publicationAdmissionWatermarkTx(tx *sql.Tx) (int64, error) {
	var value int64
	if err := tx.QueryRowContext(context.Background(),
		`SELECT value FROM publication_admission_sequence WHERE id = 1`).Scan(&value); err != nil {
		return 0, fmt.Errorf("read publication admission sequence: %w", err)
	}
	return value, nil
}
