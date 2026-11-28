package hosttelemetry

import (
	"bufio"
	"errors"
	"fmt"
	"io"
)

// MaxJSONLLineBytes bounds one telemetry record in any of Weft's raw
// telemetry streams (host, basic and rich). Records can carry many GPUs or
// processes, so the bound is generous, but a longer record fails the read
// instead of being truncated or skipped.
const MaxJSONLLineBytes = 8 << 20

// JSONLLines reads a newline-delimited telemetry stream record by record
// without loading it. Each returned record is valid until the next call.
type JSONLLines struct {
	r    *bufio.Reader
	buf  []byte
	line int
}

// NewJSONLLines reads records from r.
func NewJSONLLines(r io.Reader) *JSONLLines {
	return &JSONLLines{r: bufio.NewReaderSize(r, 64<<10)}
}

// Line is the 1-based number of the record most recently returned.
func (l *JSONLLines) Line() int { return l.line }

// Next returns the next record without its newline and whether a newline
// terminated it. It returns io.EOF once the stream is exhausted; any other
// error, including an over-long record, is a failed read.
func (l *JSONLLines) Next() (record []byte, terminated bool, err error) {
	l.buf = l.buf[:0]
	for {
		chunk, err := l.r.ReadSlice('\n')
		if len(l.buf)+len(chunk) > MaxJSONLLineBytes+1 {
			return nil, false, fmt.Errorf("line %d exceeds the %d-byte record bound", l.line+1, MaxJSONLLineBytes)
		}
		switch {
		case err == nil:
			l.line++
			if len(l.buf) == 0 {
				// The whole record is in the reader's buffer; no copy.
				return chunk[:len(chunk)-1], true, nil
			}
			l.buf = append(l.buf, chunk...)
			return l.buf[:len(l.buf)-1], true, nil
		case errors.Is(err, bufio.ErrBufferFull):
			l.buf = append(l.buf, chunk...)
		case errors.Is(err, io.EOF):
			l.buf = append(l.buf, chunk...)
			if len(l.buf) == 0 {
				return nil, false, io.EOF
			}
			l.line++
			return l.buf, false, nil
		default:
			return nil, false, err
		}
	}
}
