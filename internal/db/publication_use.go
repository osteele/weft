package db

// Non-bypassable scoped publication use admission and original-origin
// custody.
//
// BeginPublicationUse is the store boundary a scoped consumer crosses before
// reading or capturing project files: it registers a durable use lease under
// a kernel-owned lock file, atomically with fence registration (both are
// single serialized SQLite write transactions), so a stop can never compute
// readiness from a snapshot that misses a lease that then slips past the
// fence. A missing job is refused. An unproven dependency is new unbound
// work, not permission to borrow a job's pre-cutoff ordering. A held fence
// admits job-bound work only with both ordering and positive containment by
// its primary root or its durable canonical origin bindings.
//
// Scope matching uses physical original roots and file identities, never
// display labels or a copied packet's working directory.
//
// Custody is durable and honest. The lease row IS the observation: only an
// explicit Close completes a read, or completes a capture after its origin
// proof was sealed. A crash, EOF, or a freed kernel lock is unknown custody —
// never treated as an explicit Close, and never silently removed during
// fence observation. Begin binds the lease's canonical origin scope to the
// current durable publication history BEFORE its first original read;
// SealCapture positively completes a capture and retains the canonical
// original root, file scope, and that bound generation in a durable sealed
// record (publication_capture_seals + publication_capture_generations) under
// an opaque token; the proof survives the lease's Close and is what later
// admission presents, and a successful target release of an overlapping
// changed file makes the older seal stale. Close of an unsealed capture
// withdraws its ticket durably, and a withdrawn or unknown token refuses at
// admission.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

// PublicationUseRequest is one scoped file-use admission request. Kind is
// PublicationUseKindRead or PublicationUseKindCapture. Paths are positively
// known relative file paths; empty means the unknown scope (the whole
// project), never "no dependencies". JobID 0 is new unbound work; nonzero
// names an existing job whose recorded identity the request must match.
// ProjectRoot is the canonical physical absolute original root of the files
// the request touches — never a basename and never a copied packet's
// working directory. Unbound requests must pass it; job-bound requests may
// omit it only when the job row has a proven primary root.
type PublicationUseRequest struct {
	Project     string
	Paths       []string
	Kind        string
	JobID       int64
	ProjectRoot string
}

// PublicationUseKind values.
const (
	PublicationUseKindRead    = "read"
	PublicationUseKindCapture = "capture"
)

// PublicationUseLease is a real cross-process ownership handle. The kernel
// lock on the exact retained lease file is acquired before the lease row is
// registered and the file is retained until explicit Close, so registration
// is serialized and the retained custody evidence stays inspectable. The
// durable row — not the lock — is the liveness observation: only Close
// completes the lease, and a freed lock or a dead process is unknown
// custody. Close is idempotent.
type PublicationUseLease struct {
	database    *sql.DB
	id          int64
	project     string
	projectRoot string
	kind        string
	paths       []string
	jobID       int64
	leasePath   string
	file        *os.File

	mu        sync.Mutex
	closed    bool
	sealed    bool
	sealToken string
}

// BeginPublicationUse refuses while a matching fence is held and otherwise
// registers a durable, lock-backed lease in one serialized write transaction
// — the same writer the fence registration must take, so the two order
// operations atomically.
func BeginPublicationUse(ctx context.Context, database *sql.DB, request PublicationUseRequest) (*PublicationUseLease, error) {
	kind := strings.TrimSpace(request.Kind)
	if kind != PublicationUseKindRead && kind != PublicationUseKindCapture {
		return nil, newPublicationRefusal(PublicationRefusalScopeInvalid,
			fmt.Sprintf("publication use kind must be %q or %q", PublicationUseKindRead, PublicationUseKindCapture), nil, nil)
	}
	paths := make([]string, 0, len(request.Paths))
	pathSeen := make(map[string]struct{}, len(request.Paths))
	for _, raw := range request.Paths {
		rel, err := normalizePublicationRelPath(raw)
		if err != nil {
			return nil, newPublicationRefusal(PublicationRefusalScopeInvalid, err.Error(), nil, nil)
		}
		if _, dup := pathSeen[rel]; dup {
			continue
		}
		pathSeen[rel] = struct{}{}
		paths = append(paths, rel)
	}
	sort.Strings(paths)

	// The store validates the canonical original root: it must resolve to an
	// existing directory exactly the way a fence's root does, so a copied
	// packet's working directory can never masquerade as the original origin.
	requestRoot := strings.TrimSpace(request.ProjectRoot)
	if requestRoot != "" {
		canonical, err := workdirCanonicalExistingDir(requestRoot)
		if err != nil {
			return nil, newPublicationRefusal(PublicationRefusalScopeInvalid, err.Error(), nil, nil)
		}
		requestRoot = canonical
	}

	var (
		scopeProject = strings.TrimSpace(request.Project)
		scopeRoot    string
	)
	scopeRoot = requestRoot
	if request.JobID == 0 && scopeRoot == "" {
		return nil, newPublicationRefusal(PublicationRefusalScopeInvalid,
			"an unbound publication use request must name its canonical project root", nil, nil)
	}

	leasePath, err := publicationUseLeasePath()
	if err != nil {
		return nil, err
	}
	leaseFile, err := acquirePublicationLeaseLock(leasePath)
	if err != nil {
		return nil, fmt.Errorf("acquire publication use lease lock: %w", err)
	}
	lease := &PublicationUseLease{
		database:    database,
		project:     scopeProject,
		projectRoot: scopeRoot,
		kind:        kind,
		paths:       paths,
		jobID:       request.JobID,
		leasePath:   leasePath,
		file:        leaseFile,
	}
	abandon := func() {
		_ = unlockPublicationLeaseFile(leaseFile.Fd())
		_ = leaseFile.Close()
		_ = os.Remove(leasePath)
	}

	var refused *PublicationFenceRefusalError
	err = RunWriteTxContext(ctx, database, "begin publication use", func(tx *sql.Tx) error {
		refused = nil
		// The job's durable admission ordering is read inside the same
		// serialized transaction that checks the fences, so the acceptance
		// decision can never rest on a snapshot that a concurrent fence
		// registration invalidates.
		admissionSeq, admissionKnown, owned := int64(0), false, false
		lease.project, lease.projectRoot, lease.jobID = scopeProject, requestRoot, request.JobID
		if request.JobID != 0 {
			var seq sql.NullInt64
			var jobProject, jobRoot string
			err := tx.QueryRowContext(ctx, `
				SELECT COALESCE(j.project, ''), COALESCE(j.project_root, ''), a.admission_seq
				FROM jobs j LEFT JOIN publication_job_admissions a ON a.job_id = j.id
				WHERE j.id = ? AND j.tombstoned = 0`, request.JobID).Scan(&jobProject, &jobRoot, &seq)
			if errors.Is(err, sql.ErrNoRows) || request.JobID < 0 {
				return newPublicationRefusal(PublicationRefusalJobUnknown, fmt.Sprintf("job %d does not exist", request.JobID), nil, nil)
			}
			if err != nil {
				return fmt.Errorf("read job %d identity: %w", request.JobID, err)
			}
			jobProject, jobRoot = strings.TrimSpace(jobProject), strings.TrimSpace(jobRoot)
			if jobRoot != "" {
				canonical, err := workdirCanonicalExistingDir(jobRoot)
				if err != nil || canonical != jobRoot {
					jobRoot = ""
				}
			}
			if scopeProject != "" && jobProject != "" && scopeProject != jobProject {
				return newPublicationRefusal(PublicationRefusalScopeConflict, fmt.Sprintf("job %d belongs to project %q", request.JobID, jobProject), nil, nil)
			}
			if lease.project == "" {
				lease.project = jobProject
			}
			if lease.projectRoot == "" {
				lease.projectRoot = jobRoot
			}
			if lease.projectRoot == "" {
				return newPublicationRefusal(PublicationRefusalScopeUnknown, "a rootless job must name the original root it will read", nil, nil)
			}
			admissionKnown, admissionSeq = seq.Valid, seq.Int64
			owned = publicationPhysicalScopeContains(jobRoot, nil, lease.projectRoot, paths)
			if !owned {
				var covered []bool
				markCovered := func(root string, captured []string) {
					for i, path := range paths {
						if covered != nil && covered[i] {
							continue
						}
						if publicationPhysicalScopeContains(root, captured, lease.projectRoot, []string{path}) {
							if covered == nil {
								covered = make([]bool, len(paths))
							}
							covered[i] = true
						}
					}
				}
				if jobRoot != "" {
					markCovered(jobRoot, nil)
				}
				rows, err := tx.QueryContext(ctx, `SELECT COALESCE(s.project_root, ''), s.paths
					FROM publication_capture_admissions ca JOIN publication_capture_seals s ON s.token = ca.capture_token
					WHERE ca.job_id = ? AND s.state = ?`, request.JobID, PublicationCaptureStateSealed)
				if err != nil {
					return fmt.Errorf("read job origin bindings: %w", err)
				}
				for rows.Next() {
					var root, raw string
					if err := rows.Scan(&root, &raw); err != nil {
						rows.Close()
						return fmt.Errorf("read job origin scope: %w", err)
					}
					var captured []string
					if root == "" || json.Unmarshal([]byte(raw), &captured) != nil || captured == nil {
						continue
					}
					valid := true
					for _, path := range captured {
						if _, err := normalizePublicationRelPath(path); err != nil {
							valid = false
							break
						}
					}
					if !valid {
						continue
					}
					if publicationPhysicalScopeContains(root, captured, lease.projectRoot, paths) {
						owned = true
						break
					}
					markCovered(root, captured)
				}
				readErr := rows.Err()
				closeErr := rows.Close()
				if err := errors.Join(readErr, closeErr); err != nil {
					return fmt.Errorf("finish job origin scope observation: %w", err)
				}
				if !owned && covered != nil {
					owned = true
					for _, present := range covered {
						if !present {
							owned = false
							break
						}
					}
				}
			}
			// Unproven dependencies are new work, not a loan of the job's cutoff.
			if !owned {
				lease.jobID = 0
			}
		}
		fences, err := heldPublicationFencesTx(tx)
		if err != nil {
			return err
		}
		for i := range fences {
			fence := &fences[i]
			if !publicationFenceMatchesUse(fence, lease.projectRoot, paths) {
				continue
			}
			if lease.jobID == 0 {
				r, err := fence.storedReceipt()
				if err != nil {
					return err
				}
				refused = newPublicationRefusal(PublicationRefusalScopeHeld,
					fmt.Sprintf("a publication fence (%s) holds this project scope; new unbound work is refused until it is explicitly released", fence.Token), nil, r)
				return refused
			}
			// A held fence admits only positively accepted pre-cutoff work
			// whose physical read scope is owned by that retained job.
			// Unknown durable admission ordering never passes.
			if !admissionKnown || admissionSeq >= fence.Cutoff {
				r, err := fence.storedReceipt()
				if err != nil {
					return err
				}
				refused = newPublicationRefusal(PublicationRefusalScopeHeld,
					fmt.Sprintf("a publication fence (%s) holds this project scope; job %d is not positively accepted pre-cutoff work", fence.Token, request.JobID), nil, r)
				return refused
			}
		}
		result, err := tx.ExecContext(context.Background(), `
			INSERT INTO publication_use_leases (project, project_root, kind, paths, job_id, lease_path, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?)`,
			lease.project, lease.projectRoot, lease.kind, marshalPublicationJSON(lease.paths),
			lease.jobID, lease.leasePath, time.Now().Unix())
		if err != nil {
			return fmt.Errorf("register publication use lease: %w", err)
		}
		lease.id, err = result.LastInsertId()
		if err != nil {
			return fmt.Errorf("register publication use lease id: %w", err)
		}
		// Bind the lease's canonical origin scope to the current durable
		// publication history BEFORE its first original read: the watermark
		// is taken inside this same serialized transaction, retained by
		// SealCapture, and validated at admission, so a token can never prove
		// origin for bytes a later target release has already changed.
		if err := bindPublicationLeaseGenerationsTx(tx, lease.id, lease.projectRoot, lease.paths); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		abandon()
		if refused != nil {
			return nil, refused
		}
		return nil, err
	}
	return lease, nil
}

// SealCapture positively completes the capture reading and retains the
// lease's canonical original root and file scope in a durable sealed capture
// record under an opaque token. The token is a durable origin proof, not a
// path and not a permission bypass: it survives the lease's eventual Close
// and is what a later admission presents so the sealed-but-unadmitted
// packet cannot become unrelated. SealCapture is idempotent — every call
// returns the same token — and the reading lease remains open until an
// explicit Close. Callers must seal only after every original reader
// descendant has completed.
func (l *PublicationUseLease) SealCapture(ctx context.Context) (PublicationCaptureRef, error) {
	if l == nil {
		return PublicationCaptureRef{}, errors.New("publication use lease is nil")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return PublicationCaptureRef{}, newPublicationRefusal(PublicationRefusalScopeInvalid,
			"the publication use lease is already completed; a capture can only seal while its lease is open", nil, nil)
	}
	if l.kind != PublicationUseKindCapture {
		return PublicationCaptureRef{}, newPublicationRefusal(PublicationRefusalScopeInvalid,
			fmt.Sprintf("only a %q lease seals an original-origin proof; this lease is a %q", PublicationUseKindCapture, l.kind), nil, nil)
	}
	if l.sealed {
		return PublicationCaptureRef{Token: l.sealToken}, nil
	}
	token, err := sealPublicationCaptureTx(ctx, l.database, l.id, l.project, l.projectRoot, l.paths)
	if err != nil {
		return PublicationCaptureRef{}, err
	}
	l.sealed = true
	l.sealToken = token
	return PublicationCaptureRef{Token: token}, nil
}

// Close completes the lease: the durable row is removed inside one
// serialized transaction — which also withdraws an unsealed capture's
// ticket, so nothing from that capture can ever prove origin later — and
// only then are the kernel lock dropped and the retained lease file removed.
// A sealed capture's origin proof is retained across Close. If the row
// removal fails, the lock and file stay with this process — the durable row
// remains provably ours until a later Close succeeds or the process dies
// (its row then stays as unknown custody). Close is safe to call more than
// once.
func (l *PublicationUseLease) Close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	err := RunWriteTxContext(context.Background(), l.database, "complete publication use lease", func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(context.Background(),
			`DELETE FROM publication_use_leases WHERE id = ?`, l.id); err != nil {
			return fmt.Errorf("complete publication use lease %d: %w", l.id, err)
		}
		// A sealed capture's scope generation was copied onto its token at
		// Seal and survives there; the lease's own Begin binding is complete
		// once the lease is.
		if _, err := tx.ExecContext(context.Background(),
			`DELETE FROM publication_lease_generations WHERE lease_id = ?`, l.id); err != nil {
			return fmt.Errorf("complete publication use lease %d generation binding: %w", l.id, err)
		}
		if l.kind == PublicationUseKindCapture && !l.sealed {
			if err := withdrawPublicationCaptureTx(tx, l.id, l.project, l.projectRoot, l.paths); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if l.file != nil {
		_ = unlockPublicationLeaseFile(l.file.Fd())
		_ = l.file.Close()
	}
	_ = os.Remove(l.leasePath)
	l.closed = true
	return nil
}

// OriginalRoot returns the lease's canonical physical absolute original root
// directory — the origin this session owns, never a basename or a copied
// packet's working directory.
func (l *PublicationUseLease) OriginalRoot() string {
	if l == nil {
		return ""
	}
	return l.projectRoot
}

// DeclaredPaths returns the lease's positively known relative file paths;
// empty means the unknown scope (the whole project), never "no dependencies".
func (l *PublicationUseLease) DeclaredPaths() []string {
	if l == nil {
		return []string{}
	}
	if l.paths == nil {
		return []string{}
	}
	return l.paths
}

// bindPublicationLeaseGenerationsTx records, for the lease's canonical
// original root, the durable publication history watermark each scoped path
// was at when the lease began — before its first original read. An empty
// path list is the unknown whole-root scope and binds the root-wide
// watermark, so any later target release of any file under the root
// invalidates the seal this lease produces.
func bindPublicationLeaseGenerationsTx(tx *sql.Tx, leaseID int64, projectRoot string, paths []string) error {
	if len(paths) == 0 {
		var watermark int64
		if err := tx.QueryRowContext(context.Background(),
			publicationHistoryWithinRootSQL,
			projectRoot, projectRoot).Scan(&watermark); err != nil {
			return fmt.Errorf("read publication history for %q: %w", projectRoot, err)
		}
		if _, err := tx.ExecContext(context.Background(),
			`INSERT INTO publication_lease_generations (lease_id, path, watermark) VALUES (?, '', ?)`,
			leaseID, watermark); err != nil {
			return fmt.Errorf("bind publication generation for lease %d: %w", leaseID, err)
		}
		return nil
	}
	for _, path := range paths {
		var watermark int64
		if err := tx.QueryRowContext(context.Background(),
			publicationHistoryAtPathSQL,
			projectRoot, path).Scan(&watermark); err != nil {
			return fmt.Errorf("read publication history for %q %q: %w", projectRoot, path, err)
		}
		if _, err := tx.ExecContext(context.Background(),
			`INSERT INTO publication_lease_generations (lease_id, path, watermark) VALUES (?, ?, ?)`,
			leaseID, path, watermark); err != nil {
			return fmt.Errorf("bind publication generation for lease %d: %w", leaseID, err)
		}
	}
	return nil
}

// heldPublicationFencesTx returns every fence currently gating admission.
func heldPublicationFencesTx(tx *sql.Tx) ([]publicationFenceRow, error) {
	rows, err := tx.QueryContext(context.Background(), `SELECT `+publicationFenceColumns+`
		FROM publication_fences WHERE state IN (?, ?) ORDER BY id`,
		PublicationFenceStateHeld, PublicationFenceStateReady)
	if err != nil {
		return nil, fmt.Errorf("list held publication fences: %w", err)
	}
	defer rows.Close()
	var fences []publicationFenceRow
	for rows.Next() {
		row, err := scanPublicationFenceRow(rows)
		if err != nil {
			return nil, fmt.Errorf("scan held publication fence: %w", err)
		}
		fences = append(fences, *row)
	}
	return fences, rows.Err()
}

// publicationFenceMatchesUse reports whether the fence covers the request's
// canonical root and file set. Leases are always bound to a proven canonical
// root — unbound requests must pass one and job-bound requests inherit their
// job's — so a display-name match alone can never admit or refuse a use. A
// fence with no path list covers the whole project; a request with no
// positively known paths may touch anything; otherwise the sets must
// intersect.
func publicationFenceMatchesUse(fence *publicationFenceRow, scopeRoot string, usePaths []string) bool {
	return publicationPhysicalScopeOverlaps(scopeRoot, usePaths, fence.ProjectRoot, fence.decodePaths())
}
