package hosttelemetry

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

// ParseJSONL reads a complete host telemetry stream from r in one streaming
// pass. Malformed, incomplete, or unsupported-version records are errors;
// callers must not treat them as an empty observation set. A stream that is
// entirely blank has no observations. Otherwise every record must be
// present: a blank line is an error, except for whitespace after the final
// newline. On success r has been read to EOF.
func ParseJSONL(r io.Reader) ([]Sample, error) {
	lines := NewJSONLLines(r)
	samples := []Sample{}
	blankLine := 0
	for {
		record, terminated, err := lines.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read host telemetry: %w", err)
		}
		i := lines.Line() - 1
		if len(bytes.TrimSpace(record)) == 0 {
			if terminated && blankLine == 0 {
				blankLine = lines.Line()
			}
			continue
		}
		if blankLine != 0 {
			return nil, fmt.Errorf("host telemetry line %d: blank record", blankLine)
		}
		sample, err := parseRecord(record, i)
		if err != nil {
			return nil, err
		}
		samples = append(samples, sample)
	}
	if blankLine != 0 && len(samples) > 0 {
		return nil, fmt.Errorf("host telemetry line %d: blank record", blankLine)
	}
	return samples, nil
}

// parseRecord validates one record; i is its zero-based line index.
func parseRecord(line []byte, i int) (Sample, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(line, &fields); err != nil {
		return Sample{}, fmt.Errorf("host telemetry line %d: %w", i+1, err)
	}
	for _, key := range []string{"version", "ts", "ts_unix_nano", "elapsed_s", "elapsed_clock", "collection_duration_s", "host", "cgroup", "processes", "observations"} {
		value, ok := fields[key]
		if !ok {
			return Sample{}, fmt.Errorf("host telemetry line %d: missing required field %q", i+1, key)
		}
		if bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return Sample{}, fmt.Errorf("host telemetry line %d: required field %q is null", i+1, key)
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(line))
	decoder.DisallowUnknownFields()
	var sample Sample
	if err := decoder.Decode(&sample); err != nil {
		return Sample{}, fmt.Errorf("host telemetry line %d: %w", i+1, err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		if err == nil {
			err = fmt.Errorf("multiple JSON values")
		}
		return Sample{}, fmt.Errorf("host telemetry line %d: %w", i+1, err)
	}
	if sample.Version != Version {
		return Sample{}, fmt.Errorf("host telemetry line %d: unsupported version %d", i+1, sample.Version)
	}
	if sample.ElapsedClock != "monotonic" && sample.ElapsedClock != "wall_recovered" {
		return Sample{}, fmt.Errorf("host telemetry line %d: invalid elapsed clock %q", i+1, sample.ElapsedClock)
	}
	if sample.Ts <= 0 || sample.TsUnixNano <= 0 || sample.Ts != sample.TsUnixNano/1_000_000_000 || sample.ElapsedS < 0 || sample.CollectionDurationS < 0 {
		return Sample{}, fmt.Errorf("host telemetry line %d: invalid timestamp or duration", i+1)
	}
	for j, observation := range sample.Observations {
		if strings.TrimSpace(observation.Source) == "" || strings.TrimSpace(observation.Scope) == "" {
			return Sample{}, fmt.Errorf("host telemetry line %d: observation %d lacks source or scope", i+1, j)
		}
		switch observation.Status {
		case "observed", "partial", "unavailable", "unsupported":
		default:
			return Sample{}, fmt.Errorf("host telemetry line %d: observation %d has invalid status %q", i+1, j, observation.Status)
		}
		if observation.Status == "observed" && observation.Error != "" {
			return Sample{}, fmt.Errorf("host telemetry line %d: observed source %q has an error", i+1, observation.Source)
		}
		if observation.Status != "observed" && observation.Error == "" {
			return Sample{}, fmt.Errorf("host telemetry line %d: observation %d missing diagnostic", i+1, j)
		}
	}
	return sample, nil
}
