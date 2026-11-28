package db

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/osteele/weft/internal/hosttelemetry"
)

// ErrMalformedTelemetryJSONL marks a telemetry stream with a record that is
// not valid JSON for its schema. The stream is refused as a whole: a record
// that looks like JSONL and fails to decode is never silently dropped.
var ErrMalformedTelemetryJSONL = errors.New("malformed telemetry JSONL")

// JSONLMode states what a telemetry JSONL stream is known to be.
type JSONLMode int

const (
	// JSONLComplete is a finished stream (a producer file read after its
	// attempt was proven complete, or a registered raw object). Every
	// non-blank line, including an unterminated final line, must decode.
	JSONLComplete JSONLMode = iota
	// JSONLCheckpoint is a snapshot of a still-growing append-only stream.
	// Every newline-terminated line must decode. An unterminated final line
	// that does not decode is an append in progress: it is not imported, and
	// the next read (whose watermark has not advanced past it) sees it whole.
	JSONLCheckpoint
)

// decodeTelemetryJSONL decodes every non-blank record of r in one streaming
// pass and keeps those keep accepts (keep may adjust the value). On success
// it has read r to EOF, so a caller hashing r has seen every byte the values
// came from.
func decodeTelemetryJSONL[T any](r io.Reader, mode JSONLMode, keep func(*T) bool) ([]T, error) {
	lines := hosttelemetry.NewJSONLLines(r)
	var values []T
	for {
		record, terminated, err := lines.Next()
		if errors.Is(err, io.EOF) {
			return values, nil
		}
		if err != nil {
			return nil, fmt.Errorf("read telemetry JSONL: %w", err)
		}
		if len(bytes.TrimSpace(record)) == 0 {
			continue
		}
		var value T
		if err := json.Unmarshal(record, &value); err != nil {
			if !terminated && mode == JSONLCheckpoint {
				// The unterminated final record of a growing stream.
				return values, nil
			}
			return nil, fmt.Errorf("%w: line %d: %v", ErrMalformedTelemetryJSONL, lines.Line(), err)
		}
		if keep == nil || keep(&value) {
			values = append(values, value)
		}
	}
}
