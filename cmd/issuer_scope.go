package cmd

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/osteele/weft/internal/issuer"
	"github.com/osteele/weft/internal/secrets"
)

// observeLedgerIssuer observes this process's own control-plane scope once for
// one document (or one publication). host names the issuing control plane as
// its producer already names itself; empty means os.Hostname. Only a hub-side
// producer holding the ledger handle calls this: an edge never observes its own
// host as an issuer.
//
// Failure returns nil, which every carrier omits and consumers read as
// unknown. An in-memory ledger is documented unknown and stays quiet; any
// other failure is reported on warn so a hub misconfiguration is visible
// without changing the document's existing semantics.
func observeLedgerIssuer(ctx context.Context, database *sql.DB, host string, warn io.Writer) *issuer.Envelope {
	if database == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var env *issuer.Envelope
	var err error
	if host == "" {
		env, err = issuer.ObserveLocalLedger(ctx, database, time.Now())
	} else {
		env, err = issuer.ObserveLedger(ctx, database, host, time.Now())
	}
	if err != nil {
		if warn != nil && !errors.Is(err, issuer.ErrNoFileBackedLedger) {
			fmt.Fprintf(warn, "warning: issuer scope unknown: %s\n", secrets.RedactText(err.Error()))
		}
		return nil
	}
	return env
}

// mirroredIssuer keeps a hub-produced envelope exactly as published. A
// malformed envelope is dropped to unknown rather than repaired; an absent one
// (a legacy publisher) stays absent. Nothing here consults the edge's host.
func mirroredIssuer(env *issuer.Envelope, warn io.Writer, section string) *issuer.Envelope {
	if env == nil {
		return nil
	}
	if err := env.Validate(); err != nil {
		if warn != nil {
			fmt.Fprintf(warn, "warning: hub view section %s carries a malformed issuer; treating issuer scope as unknown: %s\n", section, err)
		}
		return nil
	}
	return env
}
