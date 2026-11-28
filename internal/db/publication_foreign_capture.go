package db

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"path"
	"slices"
	"strings"
	"time"
)

var ErrForeignPublicationScopeInvalid = errors.New("invalid foreign publication origin")

// ForeignPublicationOrigin names physical source read by an authenticated edge.
// Root is canonical on that host, not a path the hub may inspect locally.
type ForeignPublicationOrigin struct {
	Root  string
	Paths []string
}

type VerifiedForeignPublicationCapture struct {
	Publication *PublicationAdmissionMetadata
	ProjectRoot string
}

// RegisterVerifiedForeignPublicationCapture records completed foreign capture,
// not a hub-local reader lease. The caller must first authenticate the signing
// host, authorize the request, and verify the signed closure's exact digest.
// Host-qualified roots cannot alias hub-local roots merely by sharing a path.
// Earlier hub-original capture tokens must still be carried by the submission;
// this receipt never replaces or validates them.
func RegisterVerifiedForeignPublicationCapture(ctx context.Context, database *sql.DB, signingHost, sourceDigest string, origins []ForeignPublicationOrigin) (*VerifiedForeignPublicationCapture, error) {
	if database == nil {
		return nil, fmt.Errorf("foreign capture requires the hub database")
	}
	if signingHost == "" || strings.TrimSpace(signingHost) != signingHost || strings.ContainsAny(signingHost, "/\\?#\x00\r\n") || len(origins) == 0 {
		return nil, fmt.Errorf("%w: signing host and nonempty original scope required", ErrForeignPublicationScopeInvalid)
	}
	if !strings.HasPrefix(sourceDigest, "sha256:") || len(sourceDigest) != 71 {
		return nil, fmt.Errorf("%w: exact SHA-256 source digest required", ErrForeignPublicationScopeInvalid)
	}
	if _, err := hex.DecodeString(strings.TrimPrefix(sourceDigest, "sha256:")); err != nil {
		return nil, fmt.Errorf("%w: source digest: %v", ErrForeignPublicationScopeInvalid, err)
	}
	type scope struct {
		root, paths string
		files       []string
	}
	scopes := make([]scope, 0, len(origins))
	for _, origin := range origins {
		if !path.IsAbs(origin.Root) || path.Clean(origin.Root) != origin.Root || strings.ContainsRune(origin.Root, 0) {
			return nil, fmt.Errorf("%w: root %q is not canonical absolute", ErrForeignPublicationScopeInvalid, origin.Root)
		}
		paths := append([]string{}, origin.Paths...)
		for _, file := range paths {
			if file == "" || file == "." || path.IsAbs(file) || path.Clean(file) != file || file == ".." || strings.HasPrefix(file, "../") || strings.ContainsAny(file, "\\\x00") {
				return nil, fmt.Errorf("%w: file scope %q is not canonical relative", ErrForeignPublicationScopeInvalid, file)
			}
		}
		slices.Sort(paths)
		paths = slices.Compact(paths)
		namespaced := (&url.URL{Scheme: "weft-origin", Host: signingHost, Path: origin.Root}).String()
		scopes = append(scopes, scope{root: namespaced, paths: marshalPublicationJSON(paths), files: paths})
	}
	result := &VerifiedForeignPublicationCapture{Publication: &PublicationAdmissionMetadata{OriginsKnown: true}, ProjectRoot: scopes[0].root}
	err := RunWriteTxContext(ctx, database, "register verified foreign publication capture", func(tx *sql.Tx) error {
		authority, err := ensurePublicationAuthorityTx(tx)
		if err != nil {
			return err
		}
		for _, origin := range scopes {
			var token string
			err := tx.QueryRowContext(ctx, `SELECT token FROM publication_capture_seals WHERE origin_host=? AND source_digest=? AND project_root=? AND paths=? AND kind='foreign_capture' AND authority_id=? AND state='sealed' ORDER BY id LIMIT 1`, signingHost, sourceDigest, origin.root, origin.paths, authority).Scan(&token)
			if errors.Is(err, sql.ErrNoRows) {
				random, err := publicationRandomHex(16)
				if err != nil {
					return err
				}
				token = "wc-" + random
				now := time.Now().Unix()
				_, err = tx.ExecContext(ctx, `INSERT INTO publication_capture_seals (token,lease_id,project,project_root,paths,kind,origin_host,source_digest,authority_id,state,sealed_at,created_at,updated_at) VALUES (?,NULL,'',?,?,'foreign_capture',?,?,?,'sealed',?,?,?)`, token, origin.root, origin.paths, signingHost, sourceDigest, authority, now, now, now)
				if err != nil {
					return err
				}
				// Hub target releases cannot address this foreign physical namespace.
				// Each scoped path starts at its genuine local-history watermark zero.
				generationPaths := origin.files
				if len(generationPaths) == 0 {
					generationPaths = []string{""}
				}
				for _, file := range generationPaths {
					if _, err = tx.ExecContext(ctx, `INSERT INTO publication_capture_generations (token,path,watermark) VALUES (?,?,0)`, token, file); err != nil {
						return err
					}
				}
			} else if err != nil {
				return err
			}
			result.Publication.Captures = append(result.Publication.Captures, PublicationCaptureRef{Token: token})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}
