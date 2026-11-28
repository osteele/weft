package logging

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/osteele/weft/internal/secrets"
)

const (
	SiteEdgeInboxSignature            = "edge.inbox.signature_does_not_match"
	SiteCampaignMissingProviderID     = "campaign.destroy.missing_provider_instance_id"
	SiteCampaignMissingProviderClient = "campaign.destroy.missing_provider_client"
	SiteDaemonHostUnknown             = "daemon.host_sync.state_unknown"
	SiteWakeProjectionDeadline        = "daemon.wake_job_projection.deadline"
	SiteFinalizeStuckJobs             = "sync.finalize_stuck_jobs.failed"
	SiteHostTelemetry                 = "sync.host_telemetry.failed"
	coalesceMaxKeys                   = 4096
	coalesceIdleTTL                   = 10 * time.Minute
	coalesceMaxAttrs                  = 8
	coalesceMaxText                   = 1024
)

func isCoalescedSite(site string) bool {
	switch site {
	case SiteEdgeInboxSignature, SiteCampaignMissingProviderID, SiteCampaignMissingProviderClient, SiteDaemonHostUnknown,
		SiteWakeProjectionDeadline, SiteFinalizeStuckJobs, SiteHostTelemetry:
		return true
	default:
		return false
	}
}

type repeatKey struct {
	site, subject string
	number        int64
	numeric       bool
}

type repeatState struct {
	first, last, emitted time.Time
	seen, pending        uint64
	interval             time.Duration
	message              string
	attrs                [coalesceMaxAttrs]slog.Attr
	attrCount            int
	truncated            bool
	contextAttrs         [coalesceMaxAttrs]slog.Attr
	contextAttrCount     int
	contextGroups        [coalesceMaxAttrs]string
	contextGroupCount    int
}

type repeatEmission struct {
	key    repeatKey
	state  repeatState
	reason string
}

// Coalescer bounds identities and retained diagnostic text. It owns no timers.
type Coalescer struct {
	emitMu    sync.Mutex
	mu        sync.Mutex
	states    map[repeatKey]*repeatState
	now       func() time.Time
	nextSweep time.Time
	closed    bool
}

func NewCoalescer() *Coalescer {
	return &Coalescer{states: make(map[repeatKey]*repeatState), now: time.Now}
}

func boundedRepeatText(text string) (string, bool) {
	text = secrets.RedactText(text)
	truncated := len(text) > coalesceMaxText
	if truncated {
		text = text[:coalesceMaxText]
	}
	// A short substring must not retain a much larger caller-owned allocation.
	return strings.Clone(text), truncated
}

func snapshotContextAttr(attr slog.Attr) (slog.Attr, bool) {
	key, clipped := boundedRepeatText(attr.Key)
	if clipped {
		return slog.Attr{}, false
	}
	attr.Key = key
	value := attr.Value.Resolve()
	switch value.Kind() {
	case slog.KindString:
		text, _ := boundedRepeatText(value.String())
		attr.Value = slog.StringValue(text)
	case slog.KindBool:
		attr.Value = slog.BoolValue(value.Bool())
	case slog.KindInt64:
		attr.Value = slog.Int64Value(value.Int64())
	case slog.KindUint64:
		attr.Value = slog.Uint64Value(value.Uint64())
	case slog.KindFloat64:
		attr.Value = slog.Float64Value(value.Float64())
	case slog.KindDuration:
		attr.Value = slog.DurationValue(value.Duration())
	case slog.KindTime:
		attr.Value = slog.TimeValue(value.Time())
	default:
		return slog.Attr{}, false
	}
	return attr, true
}

func (s *repeatState) retain(logger *slog.Logger, message string, args []any) {
	s.message, s.truncated = boundedRepeatText(message)
	handler, supported := logger.Handler().(redactingHandler)
	s.contextAttrs = [coalesceMaxAttrs]slog.Attr{}
	s.contextGroups = [coalesceMaxAttrs]string{}
	s.contextAttrCount, s.contextGroupCount = 0, 0
	if supported && handler.contextOK {
		s.contextAttrCount = min(len(handler.contextAttrs), len(s.contextAttrs))
		copy(s.contextAttrs[:], handler.contextAttrs[:s.contextAttrCount])
		s.contextGroupCount = min(len(handler.groups), len(s.contextGroups))
		copy(s.contextGroups[:], handler.groups[:s.contextGroupCount])
	} else {
		s.truncated = true
	}
	s.attrs = [coalesceMaxAttrs]slog.Attr{}
	s.attrCount = 0
	if len(args) > 2*coalesceMaxAttrs {
		args = args[:2*coalesceMaxAttrs]
		s.truncated = true
	}
	record := slog.NewRecord(time.Time{}, slog.LevelWarn, "", 0)
	record.Add(args...)
	record.Attrs(func(attr slog.Attr) bool {
		if s.attrCount == len(s.attrs) {
			s.truncated = true
			return false
		}
		var clipped bool
		attr.Key, clipped = boundedRepeatText(attr.Key)
		s.truncated = s.truncated || clipped
		value := attr.Value.Resolve()
		switch value.Kind() {
		case slog.KindString:
			text, clipped := boundedRepeatText(value.String())
			attr.Value = slog.StringValue(text)
			s.truncated = s.truncated || clipped
		case slog.KindAny:
			var text string
			switch v := value.Any().(type) {
			case error:
				text = v.Error()
			case fmt.Stringer:
				text = v.String()
			default:
				text = fmt.Sprintf("<%T omitted from retained summary>", v)
				s.truncated = true
			}
			text, clipped = boundedRepeatText(text)
			attr.Value = slog.StringValue(text)
			s.truncated = s.truncated || clipped
		case slog.KindGroup:
			// Selected emitters supply scalar fields. Never retain an arbitrary
			// nested graph merely because it arrived at an approved site.
			attr.Value = slog.StringValue("<group omitted from retained summary>")
			s.truncated = true
		default:
			attr.Value = value
		}
		s.attrs[s.attrCount] = attr
		s.attrCount++
		return true
	})
}

func (s *repeatState) clearEvidence() {
	s.message = ""
	s.attrs = [coalesceMaxAttrs]slog.Attr{}
	s.attrCount = 0
	s.truncated = false
}

func emitRepeat(e repeatEmission, logger *slog.Logger) {
	s := &e.state
	if logger == nil {
		logger = slog.Default()
	}
	if e.reason == "cleanup" {
		if s.contextAttrCount > 0 {
			attrs := make([]any, 0, s.contextAttrCount)
			for _, attr := range s.contextAttrs[:s.contextAttrCount] {
				attrs = append(attrs, attr)
			}
			logger = logger.With(attrs...)
		}
		for i := 0; i < s.contextGroupCount; i++ {
			logger = logger.WithGroup(s.contextGroups[i])
		}
	}
	attrs := make([]slog.Attr, 0, s.attrCount+8)
	attrs = append(attrs, s.attrs[:s.attrCount]...)
	attrs = append(attrs, slog.String("coalesced_site", e.key.site))
	if e.key.numeric {
		attrs = append(attrs, slog.Int64("subject", e.key.number))
	} else {
		attrs = append(attrs, slog.String("subject", e.key.subject))
	}
	attrs = append(attrs,
		slog.Uint64("repeat_count_since_last_emission", s.pending),
		slog.Uint64("repeat_count_cumulative", s.seen-1),
		slog.Time("first_observed", s.first), slog.Time("last_observed", s.last))
	if s.truncated {
		attrs = append(attrs, slog.Bool("coalesced_details_truncated", true))
	}
	if e.reason != "" {
		attrs = append(attrs, slog.String("coalesced_flush_reason", e.reason))
	}
	logger.LogAttrs(context.Background(), slog.LevelWarn, s.message, attrs...)
}

// Warn emits first observations immediately, then summaries after 1,2,4,...,60s
// since the previous emission. Counts describe observations, not census lines.
func (c *Coalescer) Warn(logger *slog.Logger, site, subject, message string, attrs ...any) {
	c.warn(logger, repeatKey{site: site, subject: subject}, message, attrs...)
}

func (c *Coalescer) warn(logger *slog.Logger, key repeatKey, message string, attrs ...any) {
	c.emitMu.Lock()
	defer c.emitMu.Unlock()
	if logger == nil {
		logger = slog.Default()
	}
	if !logger.Enabled(context.Background(), slog.LevelWarn) {
		return
	}
	validSubject := key.numeric && key.number > 0 || !key.numeric && key.subject != "" && key.subject != "unknown" && safeCensusSubject(key.subject)
	handler, inspectable := logger.Handler().(redactingHandler)
	if !isCoalescedSite(key.site) || !validSubject || !inspectable || !handler.contextOK {
		logger.Warn(message, attrs...)
		return
	}
	now := c.now()
	var evicted []repeatEmission
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		logger.Warn(message, attrs...)
		return
	}
	if !now.Before(c.nextSweep) {
		for k, s := range c.states {
			if now.Sub(s.last) >= coalesceIdleTTL {
				if s.pending > 0 {
					evicted = append(evicted, repeatEmission{k, *s, "idle"})
				}
				delete(c.states, k)
			}
		}
		c.nextSweep = now.Add(time.Minute)
	}
	s := c.states[key]
	first := s == nil
	if first {
		if len(c.states) >= coalesceMaxKeys {
			var oldest repeatKey
			var when time.Time
			for k, candidate := range c.states {
				if when.IsZero() || candidate.last.Before(when) {
					oldest, when = k, candidate.last
				}
			}
			prior := c.states[oldest]
			if prior.pending > 0 {
				evicted = append(evicted, repeatEmission{oldest, *prior, "capacity"})
			}
			delete(c.states, oldest)
		}
		c.states[key] = &repeatState{first: now, last: now, emitted: now, seen: 1, interval: time.Second}
	} else {
		s.seen++
		s.pending++
		s.last = now
		s.retain(logger, message, attrs)
		if now.Sub(s.emitted) >= s.interval {
			evicted = append(evicted, repeatEmission{key, *s, ""})
			s.pending = 0
			s.emitted = now
			if s.interval < time.Minute {
				s.interval = min(s.interval*2, time.Minute)
			}
			s.clearEvidence()
		}
	}
	c.mu.Unlock()
	if first {
		logger.Warn(message, attrs...)
	}
	for _, e := range evicted {
		emitRepeat(e, logger)
	}
}

// Flush emits pending bounded evidence through the explicitly supplied logger.
// Source logger graphs are never retained by the coalescer.
func (c *Coalescer) Flush(logger *slog.Logger) {
	c.flush(logger, false)
}

func (c *Coalescer) flush(logger *slog.Logger, close bool) {
	c.emitMu.Lock()
	defer c.emitMu.Unlock()
	if logger == nil {
		logger = slog.Default()
	}
	c.mu.Lock()
	if close {
		c.closed = true
	}
	var items []repeatEmission
	for key, s := range c.states {
		if s.pending > 0 {
			items = append(items, repeatEmission{key, *s, "cleanup"})
			s.pending = 0
			s.clearEvidence()
		}
	}
	c.mu.Unlock()
	for _, item := range items {
		emitRepeat(item, logger)
	}
}

var daemonCoalescer struct {
	sync.RWMutex
	current *Coalescer
}

// EnableDaemonCoalescing applies only during the owning daemon's lifetime.
func EnableDaemonCoalescing(logger *slog.Logger) func() {
	c := NewCoalescer()
	daemonCoalescer.Lock()
	daemonCoalescer.current = c
	daemonCoalescer.Unlock()
	return func() {
		daemonCoalescer.Lock()
		if daemonCoalescer.current == c {
			daemonCoalescer.current = nil
		}
		daemonCoalescer.Unlock()
		c.flush(logger, true)
	}
}

func currentDaemonCoalescer() *Coalescer {
	daemonCoalescer.RLock()
	c := daemonCoalescer.current
	daemonCoalescer.RUnlock()
	return c
}

// WarnDaemonCoalesced leaves ordinary CLI and unselected observations immediate.
func WarnDaemonCoalesced(logger *slog.Logger, site, subject, message string, attrs ...any) {
	if logger == nil {
		logger = slog.Default()
	}
	if c := currentDaemonCoalescer(); c != nil {
		c.Warn(logger, site, subject, message, attrs...)
		return
	}
	logger.Warn(message, attrs...)
}

// WarnDaemonCoalescedID avoids formatting numeric identities on suppressed calls.
func WarnDaemonCoalescedID(logger *slog.Logger, site string, subject int64, message string, attrs ...any) {
	if logger == nil {
		logger = slog.Default()
	}
	if c := currentDaemonCoalescer(); c != nil {
		c.warn(logger, repeatKey{site: site, number: subject, numeric: true}, message, attrs...)
		return
	}
	logger.Warn(message, attrs...)
}
