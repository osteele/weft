package logging

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	censusMaxLine   = 1 << 20
	censusMaxWindow = 1_000_000
)

type CensusCount struct {
	Site    string     `json:"site"`
	Subject string     `json:"subject,omitempty"`
	Count   int64      `json:"count"`
	First   *time.Time `json:"first_time,omitempty"`
	Last    *time.Time `json:"last_time,omitempty"`
}
type Census struct {
	Kind              string        `json:"kind"`
	Version           int           `json:"version"`
	Scope             string        `json:"scope"`
	RequestedLines    int           `json:"requested_lines"`
	WindowLines       int           `json:"window_lines"`
	WindowStart       *int64        `json:"window_start_offset"`
	WindowEnd         *int64        `json:"window_end_offset"`
	Source            string        `json:"source"`
	SourceSize        *int64        `json:"source_size_bytes"`
	SourceModified    *time.Time    `json:"source_modified"`
	SourceAgeSeconds  *float64      `json:"source_age_seconds"`
	AsOf              time.Time     `json:"as_of"`
	Complete          bool          `json:"complete"`
	Diagnostic        string        `json:"diagnostic,omitempty"`
	ScannedLines      int           `json:"scanned_lines"`
	WarningErrorLines int64         `json:"warning_error_lines"`
	Unclassified      int64         `json:"unclassified_warning_error_lines"`
	Malformed         int64         `json:"malformed_lines"`
	Counts            []CensusCount `json:"counts"`
}
type censusKey struct{ site, subject string }

// ReadCensus counts a recent-line window bounded by the source's initial size.
// Reverse scanning finds its exact physical offset without storing all lines.
func ReadCensus(ctx context.Context, path string, lines int) (Census, error) {
	if lines < 1 || lines > censusMaxWindow {
		return Census{}, fmt.Errorf("lines must be between 1 and %d", censusMaxWindow)
	}
	out := newCensus(path, lines, time.Now().UTC())
	if err := ctx.Err(); err != nil {
		out.incomplete("census canceled before reading")
		return out, err
	}
	f, err := os.Open(path)
	if err != nil {
		out.incomplete("source could not be opened")
		return out, err
	}
	defer f.Close()
	before, err := f.Stat()
	if err != nil {
		out.incomplete("source metadata unavailable")
		return out, err
	}
	return readCensusSnapshot(ctx, f, before, out)
}

func newCensus(path string, lines int, asOf time.Time) Census {
	return Census{
		Kind: "weft.daemon.error-census", Version: 1, Scope: "recent_lines",
		RequestedLines: lines, Source: path, AsOf: asOf,
		Complete: true, Counts: []CensusCount{},
	}
}

func (c *Census) incomplete(diagnostic string) {
	c.Complete = false
	if c.Diagnostic == "" {
		c.Diagnostic = diagnostic
	} else if !strings.Contains(c.Diagnostic, diagnostic) {
		c.Diagnostic += "; " + diagnostic
	}
}

func readCensusSnapshot(ctx context.Context, f *os.File, before os.FileInfo, out Census) (Census, error) {
	size, modified := before.Size(), before.ModTime().UTC()
	out.SourceSize, out.SourceModified, out.WindowEnd = &size, &modified, &size
	if modified.After(out.AsOf) {
		out.Diagnostic = "source modification time is after as-of; source age unknown"
	} else {
		age := out.AsOf.Sub(modified).Seconds()
		out.SourceAgeSeconds = &age
	}
	if !before.Mode().IsRegular() {
		out.incomplete("source is not a regular file")
		return out, fmt.Errorf("census requires a regular file")
	}
	start, selected, err := censusWindowStart(ctx, f, size, out.RequestedLines)
	if err != nil {
		out.incomplete("source window could not be read")
		return out, err
	}
	out.WindowStart, out.WindowLines = &start, selected
	sc := bufio.NewScanner(io.NewSectionReader(f, start, size-start))
	sc.Buffer(make([]byte, 64*1024), censusMaxLine+2)
	counts := map[censusKey]int{}
	var readErr error
	for sc.Scan() {
		if err := ctx.Err(); err != nil {
			out.incomplete("census canceled while scanning")
			readErr = err
			break
		}
		out.ScannedLines++
		raw := sc.Bytes()
		if len(raw) == 0 {
			continue
		}
		if len(raw) > censusMaxLine {
			out.Malformed++
			out.incomplete("line exceeds 1 MiB scan limit")
			continue
		}
		msg, level, fields, ts, valid := censusRecord(raw)
		warning, levelValid := censusSeverity(level)
		if !valid || !levelValid {
			out.Malformed++
			out.incomplete("malformed log records in selected window")
			continue
		}
		if !warning {
			continue
		}
		out.WarningErrorLines++
		site, subject := classifyCensus(msg, fields)
		if site == "" {
			site = "unclassified"
			out.Unclassified++
		}
		if subject == "" {
			subject = "unknown"
		}
		key := censusKey{site, subject}
		index, found := counts[key]
		if !found {
			// Retain only the subject instead of its complete text record.
			if subject != "unknown" {
				key.subject = strings.Clone(subject)
			}
			index = len(out.Counts)
			counts[key] = index
			out.Counts = append(out.Counts, CensusCount{Site: site, Subject: key.subject})
		}
		c := &out.Counts[index]
		c.Count++
		if ts != nil {
			if c.First == nil || ts.Before(*c.First) {
				c.First = ts
			}
			if c.Last == nil || ts.After(*c.Last) {
				c.Last = ts
			}
		}
	}
	if err := sc.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			out.Malformed++
			out.incomplete("line exceeds 1 MiB scan limit")
		} else {
			out.incomplete("source read failed")
		}
		readErr = err
	}
	if out.ScannedLines != selected {
		out.incomplete("selected window was not fully scanned")
	}
	sort.Slice(out.Counts, func(i, j int) bool {
		if out.Counts[i].Site == out.Counts[j].Site {
			return out.Counts[i].Subject < out.Counts[j].Subject
		}
		return out.Counts[i].Site < out.Counts[j].Site
	})
	if err := ctx.Err(); err != nil {
		out.incomplete("census canceled")
		if readErr == nil {
			readErr = err
		}
	}
	current, err := os.Stat(out.Source)
	if err != nil {
		out.incomplete("source pathname is unavailable after census")
		if readErr == nil {
			readErr = err
		}
	} else if !os.SameFile(before, current) {
		out.incomplete("source pathname was replaced during census")
	}
	after, err := f.Stat()
	if err != nil {
		out.incomplete("source metadata unavailable after census")
		if readErr == nil {
			readErr = err
		}
	} else if after.Size() != size || !after.ModTime().Equal(before.ModTime()) {
		out.incomplete("source changed during census; initial byte boundary retained")
	}
	return out, readErr
}

func censusWindowStart(ctx context.Context, f *os.File, size int64, lines int) (int64, int, error) {
	if size == 0 {
		return 0, 0, nil
	}
	buffer := make([]byte, 64*1024)
	found := 0
	for end := size; end > 0; {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		start := max(int64(0), end-int64(len(buffer)))
		block := buffer[:end-start]
		n, err := f.ReadAt(block, start)
		if err != nil {
			return 0, 0, fmt.Errorf("read source window: %w", err)
		}
		if n != len(block) {
			return 0, 0, io.ErrUnexpectedEOF
		}
		for i := n - 1; i >= 0; i-- {
			offset := start + int64(i)
			if block[i] != '\n' || offset == size-1 {
				continue
			}
			found++
			if found == lines {
				return offset + 1, lines, nil
			}
		}
		end = start
	}
	return 0, found + 1, nil
}

// Validate checks the versioned output's provenance and count invariants.
func (c Census) Validate() error {
	if c.Kind != "weft.daemon.error-census" || c.Version != 1 || c.Scope != "recent_lines" || c.Source == "" || c.AsOf.IsZero() {
		return fmt.Errorf("invalid census provenance")
	}
	if c.RequestedLines < 1 || c.RequestedLines > censusMaxWindow || c.WindowLines < 0 || c.WindowLines > c.RequestedLines ||
		c.ScannedLines < 0 || c.ScannedLines > c.WindowLines || c.WarningErrorLines < 0 || c.WarningErrorLines > int64(c.ScannedLines) ||
		c.Unclassified < 0 || c.Unclassified > c.WarningErrorLines || c.Malformed < 0 {
		return fmt.Errorf("invalid census window or counters")
	}
	if c.SourceSize != nil && (*c.SourceSize < 0 || c.SourceModified == nil) {
		return fmt.Errorf("invalid census source metadata")
	}
	if c.WindowStart != nil && (c.SourceSize == nil || c.WindowEnd == nil || *c.WindowStart < 0 || *c.WindowStart > *c.WindowEnd || *c.WindowEnd != *c.SourceSize) {
		return fmt.Errorf("invalid census byte boundary")
	}
	if c.SourceAgeSeconds != nil && (c.SourceModified == nil || c.SourceModified.After(c.AsOf) ||
		*c.SourceAgeSeconds < 0 || math.IsNaN(*c.SourceAgeSeconds) || math.IsInf(*c.SourceAgeSeconds, 0)) {
		return fmt.Errorf("invalid census source age")
	}
	if c.Complete && (c.SourceSize == nil || c.SourceModified == nil || c.WindowStart == nil || c.WindowEnd == nil ||
		c.ScannedLines != c.WindowLines || c.Malformed != 0) {
		return fmt.Errorf("complete census lacks full source coverage")
	}
	if !c.Complete && c.Diagnostic == "" {
		return fmt.Errorf("incomplete census lacks diagnostic")
	}
	var total, unclassified int64
	for _, count := range c.Counts {
		if count.Site == "" || count.Count <= 0 || !safeCensusSubject(count.Subject) || count.Subject == "" {
			return fmt.Errorf("invalid census group")
		}
		if (count.First == nil) != (count.Last == nil) || count.First != nil && (count.First.IsZero() || count.Last.IsZero() || count.First.After(*count.Last)) {
			return fmt.Errorf("invalid census group time bounds")
		}
		total += count.Count
		if count.Site == "unclassified" {
			unclassified += count.Count
		}
		if total > c.WarningErrorLines {
			return fmt.Errorf("census group totals exceed observed warnings")
		}
	}
	if total != c.WarningErrorLines || unclassified != c.Unclassified {
		return fmt.Errorf("census group totals do not match observed warnings")
	}
	return nil
}

type censusScalar string

func (s *censusScalar) UnmarshalJSON(raw []byte) error {
	if len(raw) > 0 && raw[0] == '"' {
		var value string
		if err := json.Unmarshal(raw, &value); err != nil {
			return err
		}
		*s = censusScalar(value)
		return nil
	}
	// JSON integer identifiers retain their exact digits, including values
	// above float64's integer range. Other value shapes remain unknown.
	for _, c := range raw {
		if c < '0' || c > '9' {
			*s = ""
			return nil
		}
	}
	*s = censusScalar(raw)
	return nil
}

type censusFields struct {
	Instance censusScalar `json:"instance"`
	JobID    censusScalar `json:"job_id"`
	Job      censusScalar `json:"job"`
	Host     censusScalar `json:"host"`
	Source   censusScalar `json:"source"`
	Error    censusScalar `json:"error"`
	Detail   censusScalar `json:"detail"`
	// CoalescedSite and Subject are written by the daemon coalescer on its
	// summary records (emitRepeat). They are used only after validation.
	CoalescedSite censusScalar `json:"coalesced_site"`
	Subject       censusScalar `json:"subject"`
}

type censusTextRecord struct {
	message, level, timestamp string
	fields                    censusFields
}

const (
	censusProviderMessage       = "cannot destroy instance without provider instance ID; deferring terminal status"
	censusPrepareProviderID     = "cannot prepare terminal action without provider instance ID; deferring"
	censusPrepareProviderClient = "cannot prepare terminal action without provider client; deferring"
	censusFinalizeMessage       = "failed to finalize stuck jobs"
	censusTelemetryMessage      = "failed to sync host telemetry"
	censusHostMessage           = "daemon host status unknown"
	// censusHostSyncMessage/censusHostSyncBudgetSource are the structured
	// host-sync budget emitter in cmd/daemon_host_sync.go; the exceeded-budget
	// text travels in its detail attribute.
	censusHostSyncMessage      = "daemon host sync"
	censusHostSyncBudgetSource = "host-sync-budget"
)

func censusRecord(raw []byte) (string, string, censusFields, *time.Time, bool) {
	text := strings.TrimSpace(string(raw))
	if strings.HasPrefix(text, "{") {
		var record struct {
			Time    string `json:"time"`
			TS      string `json:"ts"`
			Level   string `json:"level"`
			Msg     string `json:"msg"`
			Message string `json:"message"`
			censusFields
		}
		if err := json.Unmarshal(raw, &record); err != nil {
			return "", "", censusFields{}, nil, false
		}
		if record.Msg == "" {
			record.Msg = record.Message
		}
		ts := censusTime(record.Time)
		if ts == nil {
			ts = censusTime(record.TS)
		}
		return record.Msg, strings.ToUpper(record.Level), record.censusFields, ts, record.Msg != "" && record.Level != ""
	}
	if strings.HasPrefix(text, "[") && json.Valid(raw) {
		return "", "", censusFields{}, nil, false
	}
	if strings.HasPrefix(text, "time=") || strings.HasPrefix(text, "level=") {
		var record censusTextRecord
		valid := censusTextAttributes(text, &record)
		return record.message, strings.ToUpper(record.level), record.fields, censusTime(record.timestamp), valid && record.message != "" && record.level != ""
	}
	// The standard slog default handler prefixes a zone-less log timestamp.
	// It establishes severity, but cannot establish an absolute event time.
	defaultSlog := false
	prefix := strings.TrimPrefix(text, "SDK ")
	if len(prefix) > 20 && prefix[19] == ' ' {
		if _, err := time.Parse("2006/01/02 15:04:05", prefix[:19]); err == nil {
			text = prefix[20:]
			defaultSlog = true
		}
	}
	token, message, _ := strings.Cut(text, " ")
	level := strings.ToUpper(strings.TrimSuffix(token, ":"))
	if _, valid := censusSeverity(level); !valid {
		return text, "INFO", censusFields{}, nil, true
	}
	fields := censusFields{}
	if defaultSlog {
		// Only known source-owned literal messages delimit default-handler
		// attributes. A host= fragment inside arbitrary prose is not identity.
		for _, known := range [...]string{censusProviderMessage, censusPrepareProviderID, censusPrepareProviderClient, censusFinalizeMessage, censusTelemetryMessage, censusHostMessage} {
			if message == known {
				break
			}
			if rest, ok := strings.CutPrefix(message, known+" "); ok {
				record := censusTextRecord{message: known, level: level}
				if !censusTextAttributes(rest, &record) {
					return "", "", censusFields{}, nil, false
				}
				message, fields = record.message, record.fields
				break
			}
		}
	}
	return message, level, fields, nil, true
}

func censusTextAttributes(text string, record *censusTextRecord) bool {
	for text = strings.TrimLeft(text, " \t"); text != ""; text = strings.TrimLeft(text, " \t") {
		at := strings.IndexByte(text, '=')
		if at <= 0 || strings.ContainsAny(text[:at], " \t") {
			return false
		}
		key, value := text[:at], ""
		text = text[at+1:]
		if strings.HasPrefix(text, "\"") {
			quoted, err := strconv.QuotedPrefix(text)
			if err != nil {
				return false
			}
			value, err = strconv.Unquote(quoted)
			if err != nil {
				return false
			}
			text = text[len(quoted):]
			if text != "" && text[0] != ' ' && text[0] != '\t' {
				return false
			}
		} else {
			at = strings.IndexAny(text, " \t")
			if at < 0 {
				value, text = text, ""
			} else {
				value, text = text[:at], text[at:]
			}
		}
		switch key {
		case "msg", "message":
			record.message = value
		case "level":
			record.level = value
		case "time", "ts":
			record.timestamp = value
		case "instance":
			record.fields.Instance = censusScalar(value)
		case "job_id":
			record.fields.JobID = censusScalar(value)
		case "job":
			record.fields.Job = censusScalar(value)
		case "host":
			record.fields.Host = censusScalar(value)
		case "source":
			record.fields.Source = censusScalar(value)
		case "error":
			record.fields.Error = censusScalar(value)
		case "detail":
			record.fields.Detail = censusScalar(value)
		case "coalesced_site":
			record.fields.CoalescedSite = censusScalar(value)
		case "subject":
			record.fields.Subject = censusScalar(value)
		}
	}
	return true
}

func censusSeverity(level string) (warning, valid bool) {
	switch level {
	case "WARN", "WARNING", "ERROR":
		return true, true
	case "INFO", "DEBUG":
		return false, true
	}
	var parsed slog.Level
	if err := parsed.UnmarshalText([]byte(level)); err != nil {
		return false, false
	}
	return parsed >= slog.LevelWarn, true
}

func censusTime(value string) *time.Time {
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return nil
	}
	utc := parsed.UTC()
	return &utc
}

// classifyCensus assigns one physical record to a site. A coalesced summary
// record (one carrying the coalescer's coalesced_site attribute) belongs to
// that site when it names a known coalesced site; its subject is the one the
// same message would yield on a first emission, falling back to the
// coalescer's validated subject. Unknown or forged site names are ignored.
func classifyCensus(msg string, f censusFields) (string, string) {
	site, subject := classifyCensusMessage(msg, f)
	coalesced := string(f.CoalescedSite)
	if coalesced == "" || !isCoalescedSite(coalesced) {
		return site, subject
	}
	if site == coalesced && subject != "" && subject != "unknown" {
		return site, subject
	}
	return coalesced, firstField(f, "subject")
}

func isHostSyncBudgetText(text string) bool {
	return strings.HasPrefix(text, "daemon host sync exceeded ") && strings.HasSuffix(text, "; state remains unknown")
}

func classifyCensusMessage(msg string, f censusFields) (string, string) {
	detail := string(f.Error)
	switch {
	case strings.HasPrefix(msg, "poll edge inbox") && (strings.Contains(msg, "SignatureDoesNotMatch") || strings.Contains(detail, "SignatureDoesNotMatch")):
		return SiteEdgeInboxSignature, firstField(f, "host", "source")
	case msg == censusProviderMessage, msg == censusPrepareProviderID:
		return SiteCampaignMissingProviderID, firstField(f, "instance", "job_id", "job")
	case msg == censusPrepareProviderClient:
		return SiteCampaignMissingProviderClient, firstField(f, "instance", "job_id", "job")
	case isHostSyncBudgetText(msg), msg == censusHostMessage:
		return SiteDaemonHostUnknown, firstField(f, "host", "source")
	case msg == censusHostSyncMessage && (string(f.Source) == censusHostSyncBudgetSource || isHostSyncBudgetText(string(f.Detail))):
		// The structured budget emitter: subject is its source, never prose.
		return SiteDaemonHostUnknown, firstField(f, "source")
	case (strings.Contains(msg, "wake job projection") || strings.Contains(detail, "wake job projection")) &&
		(strings.Contains(msg, "context deadline exceeded") || strings.Contains(detail, "context deadline exceeded")):
		return SiteWakeProjectionDeadline, firstField(f, "job_id", "job", "instance")
	case msg == censusFinalizeMessage:
		return SiteFinalizeStuckJobs, firstField(f, "job_id", "job")
	case msg == censusTelemetryMessage:
		return SiteHostTelemetry, firstField(f, "job_id", "job", "instance")
	}
	return "", ""
}

func firstField(f censusFields, keys ...string) string {
	for _, key := range keys {
		var value censusScalar
		switch key {
		case "instance":
			value = f.Instance
		case "job_id":
			value = f.JobID
		case "job":
			value = f.Job
		case "host":
			value = f.Host
		case "source":
			value = f.Source
		case "subject":
			value = f.Subject
		}
		if value != "" {
			if safeCensusSubject(string(value)) {
				return string(value)
			}
			return "unknown"
		}
	}
	return "unknown"
}
func safeCensusSubject(v string) bool {
	if len(v) > 128 {
		return false
	}
	for i := 0; i < len(v); i++ {
		c := v[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.' || c == ':') {
			return false
		}
	}
	return true
}
