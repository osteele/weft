package cmd

// `weft fence use` — the native external-reader ownership session over the
// durable scoped publication fence store in internal/db.
//
// The command is a long-lived stdio JSON-lines session: Begin registers the
// original-root lease atomically in the ledger BEFORE its first stdout
// receipt, and every later line on stdout is protocol JSON
// (weft.publication-use/v1). The owner drives it with one-line JSON
// operations on stdin:
//
//	{"op":"seal"}   capture only: positively completes the capture reading
//	                and returns the durable original-origin proof
//	                (capture_ref.token); idempotent — the same token is
//	                returned again.
//	{"op":"close"}  completes a read, or completes a capture (an unsealed
//	                capture's ticket is withdrawn durably and can never
//	                prove origin).
//	{"op":"abort"}  explicitly withdraws unfinished capture/read ownership
//	                once the caller has joined all of its reader descendants.
//
// EOF, a killed owner, or a failed observation does NOT call Close or Abort
// and does NOT establish that all original readers are gone: the process
// exits truthfully (non-zero) and the durable lease remains as unknown
// custody — there is no TTL, no PID-only absence proof, no force override,
// and no fake receipt. Public fence stop/status/release are unchanged.
//
// Cooperative reader requirement: send seal/close only after every reader
// descendant of this session has completed.

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

var (
	fenceUseProject string
	fenceUsePaths   []string
	fenceUseKind    string
	fenceUseJSON    bool
)

// fenceUseReceipt is one protocol line. state is one of reading, sealed,
// closed, aborted, refused; refused lines carry op/code/message. capture_ref
// is present only on sealed replies; withdrawn is true when a capture
// session was closed or aborted without sealing (its ticket is withdrawn).
type fenceUseReceipt struct {
	SchemaVersion string                    `json:"schema_version"`
	State         string                    `json:"state"`
	Handle        string                    `json:"handle,omitempty"`
	Project       string                    `json:"project"`
	Paths         []string                  `json:"paths"`
	Kind          string                    `json:"kind"`
	CaptureRef    *db.PublicationCaptureRef `json:"capture_ref,omitempty"`
	Withdrawn     bool                      `json:"withdrawn,omitempty"`
	Op            string                    `json:"op,omitempty"`
	Code          string                    `json:"code,omitempty"`
	Message       string                    `json:"message,omitempty"`
}

var fenceUseCmd = &cobra.Command{
	Use:   "use --project ROOT [--path REL]... --kind read|capture --json",
	Short: "Own an original-root file scope as a long-lived stdio JSON-lines session",
	Long: `Open a long-lived ownership session over one canonical original project root.

Begin registers the read or capture lease atomically in the ledger before the
first stdout receipt; every stdout line is protocol JSON with schema_version
weft.publication-use/v1. The owner sends one-line JSON operations on stdin:
{"op":"seal"} (capture only — returns the durable original-origin capture
token), {"op":"close"} (completes a read, or completes a capture — an
unsealed capture's ticket is withdrawn), and {"op":"abort"} (withdraws
unfinished ownership once every reader descendant has completed).

Seal and close only after all reader descendants have completed. EOF, a
killed owner, or a failed observation never closes or aborts: the process
exits truthfully and the durable lease remains as unknown custody — no TTL,
no PID-only absence proof, no force override. The origin proof sealed by a
capture persists for later admission (weft run --publication-capture-token);
it is evidence of origin, never a bypass of a held fence.`,
	Args: usageArgs(cobra.NoArgs),
	RunE: runFenceUse,
}

func init() {
	fenceUseCmd.Flags().StringVar(&fenceUseProject, "project", "", "Canonical original project root directory this session reads or captures")
	fenceUseCmd.Flags().StringSliceVar(&fenceUsePaths, "path", nil,
		"Regular relative file path this session touches (repeatable; omit for the whole project)")
	fenceUseCmd.Flags().StringVar(&fenceUseKind, "kind", "", "Session kind: read or capture")
	fenceUseCmd.Flags().BoolVar(&fenceUseJSON, "json", false, "Protocol JSON is the only stdout format; accepted for consistency")
	_ = fenceUseCmd.MarkFlagRequired("project")
	_ = fenceUseCmd.MarkFlagRequired("kind")
	fenceCmd.AddCommand(fenceUseCmd)
}

func runFenceUse(cmd *cobra.Command, _ []string) error {
	kind := strings.TrimSpace(fenceUseKind)
	if kind != db.PublicationUseKindRead && kind != db.PublicationUseKindCapture {
		return usageErrorf("--kind must be %q or %q", db.PublicationUseKindRead, db.PublicationUseKindCapture)
	}
	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()
	lease, err := db.BeginPublicationUse(cmd.Context(), database, db.PublicationUseRequest{
		ProjectRoot: fenceUseProject,
		Paths:       fenceUsePaths,
		Kind:        kind,
	})
	if err != nil {
		// Typed fence refusals print their weft.fence-refusal/v2 envelope and
		// exit non-zero, exactly like stop/status/release.
		return renderFenceResult(cmd, nil, err)
	}
	return runFenceUseSession(lease, kind, cmd.InOrStdin(), cmd.OutOrStdout(), cmd.ErrOrStderr())
}

// runFenceUseSession drives the protocol loop for one registered lease. It
// emits the reading receipt first (the lease is already durably registered
// by Begin), then answers one stdin operation per line. Every stdout line is
// protocol JSON; errors go to errOut or to typed protocol refusals. The
// session completes only via close or abort: EOF exits truthfully without
// completing the lease.
func runFenceUseSession(lease *db.PublicationUseLease, kind string, in io.Reader, out io.Writer, errOut io.Writer) error {
	enc := json.NewEncoder(out)
	// The session handle is a secure random value, never a placeholder: if
	// generation fails the session exits truthfully and the durable lease
	// remains as unknown custody instead of emitting a fake handle.
	handle, err := fenceUseRandomHex(12)
	if err != nil {
		fmt.Fprintf(errOut, "weft fence use: could not generate the session handle; "+
			"the durable %s lease remains as unknown custody (no TTL, no force override): %v\n", kind, err)
		return err
	}
	emit := func(state, op, code, message string, captureRef *db.PublicationCaptureRef, withdrawn bool) error {
		return enc.Encode(fenceUseReceipt{
			SchemaVersion: db.PublicationUseSchemaVersion,
			State:         state,
			Handle:        handle,
			Project:       lease.OriginalRoot(),
			Paths:         lease.DeclaredPaths(),
			Kind:          kind,
			Op:            op,
			Code:          code,
			Message:       message,
			CaptureRef:    captureRef,
			Withdrawn:     withdrawn,
		})
	}
	if err := emit("reading", "", "", "", nil, false); err != nil {
		// The receipt could not be written; leave the durable lease as
		// unknown custody rather than guessing at completion.
		fmt.Fprintf(errOut, "weft fence use: begin receipt could not be written: %v\n", err)
		return err
	}

	sealed := false
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 0, 4096), 1<<16)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var op struct {
			Op string `json:"op"`
		}
		if err := json.Unmarshal([]byte(line), &op); err != nil {
			if emitErr := emit("refused", "", "invalid_input",
				fmt.Sprintf("input must be one JSON object with an op field: %v", err), nil, false); emitErr != nil {
				return emitErr
			}
			continue
		}
		switch op.Op {
		case "seal":
			if kind != db.PublicationUseKindCapture {
				if emitErr := emit("refused", op.Op, db.PublicationRefusalScopeInvalid,
					fmt.Sprintf("only a %q session can seal an original-origin proof", db.PublicationUseKindCapture), nil, false); emitErr != nil {
					return emitErr
				}
				continue
			}
			ref, err := lease.SealCapture(context.Background())
			if err != nil {
				return fenceUseOpFailure(errOut, emit, op.Op, err)
			}
			sealed = true
			if emitErr := emit("sealed", op.Op, "", "", &ref, false); emitErr != nil {
				return emitErr
			}
		case "close", "abort":
			if err := lease.Close(); err != nil {
				// The durable row remains; exit truthfully without a receipt.
				fmt.Fprintf(errOut, "weft fence use: %s failed; the durable lease remains (unknown custody): %v\n", op.Op, err)
				return err
			}
			state := "closed"
			if op.Op == "abort" {
				state = "aborted"
			}
			withdrawn := kind == db.PublicationUseKindCapture && !sealed
			if err := emit(state, op.Op, "", "", nil, withdrawn); err != nil {
				fmt.Fprintf(errOut, "weft fence use: completion receipt could not be written: %v\n", err)
				return err
			}
			return nil
		default:
			if emitErr := emit("refused", op.Op, "invalid_op",
				fmt.Sprintf("unknown op %q; valid ops are seal, close, abort", op.Op), nil, false); emitErr != nil {
				return emitErr
			}
		}
	}
	if err := scanner.Err(); err != nil {
		fmt.Fprintf(errOut, "weft fence use: stdin failed; the durable lease remains (unknown custody): %v\n", err)
		return err
	}
	fmt.Fprintf(errOut, "weft fence use: session ended by EOF without close or abort; "+
		"the durable %s lease remains as unknown custody (no TTL, no force override) "+
		"and keeps a matching fence held\n", kind)
	return fmt.Errorf("publication use session ended without close or abort")
}

// fenceUseOpFailure reports a failed op truthfully: a typed fence refusal
// becomes a refused protocol line (the session stays alive and the caller
// decides), while any other failure leaves the durable lease untouched and
// exits non-zero — never a fake receipt, never an implicit close.
func fenceUseOpFailure(errOut io.Writer, emit func(state, op, code, message string, captureRef *db.PublicationCaptureRef, withdrawn bool) error, op string, opErr error) error {
	var refusal *db.PublicationFenceRefusalError
	if errors.As(opErr, &refusal) {
		if err := emit("refused", op, refusal.Refusal.Code, refusal.Refusal.Message, nil, false); err != nil {
			return err
		}
		return nil
	}
	fmt.Fprintf(errOut, "weft fence use: %s failed; the durable lease remains (unknown custody): %v\n", op, opErr)
	return opErr
}

// fenceUseRandomRead is the secure randomness seam. The session handle is
// never degraded to a placeholder value: generation failure surfaces as an
// honest error.
var fenceUseRandomRead = rand.Read

func fenceUseRandomHex(n int) (string, error) {
	b := make([]byte, n)
	if _, err := fenceUseRandomRead(b); err != nil {
		return "", fmt.Errorf("generate session handle: %w", err)
	}
	return "wu-" + hex.EncodeToString(b), nil
}
