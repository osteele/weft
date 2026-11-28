package r2upload

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
)

// statsLineRE matches the bytes-transferred section of rclone's "--stats-one-line"
// summary, e.g. "Transferred: 1.234 MiB / 100.000 MiB, 1%". Capture group 1
// is the count, group 2 is the unit (possibly empty for bare bytes).
var statsLineRE = regexp.MustCompile(`Transferred:\s+([\d.]+)\s*([KMGT]i?B|B)?\s*/`)

// jsonStatsLine is the subset of an rclone --use-json-log line we consume.
type jsonStatsLine struct {
	Msg   string     `json:"msg"`
	Stats *jsonStats `json:"stats"`
}

type jsonStats struct {
	Raw            json.RawMessage `json:"bytes"`
	Checks         int64           `json:"checks"`
	Transfers      int64           `json:"transfers"`
	TotalChecks    int64           `json:"totalChecks"`
	TotalTransfers int64           `json:"totalTransfers"`
}

type transferProgress struct {
	bytes, checks, transfers, totalChecks, totalTransfers int64
}

// observe keeps high-water marks across rclone retries. Discovery of more work
// extends the size estimate but only completed work resets the stall watchdog.
func (p *transferProgress) observe(next transferProgress) bool {
	advanced := next.bytes > p.bytes || next.checks > p.checks || next.transfers > p.transfers
	p.bytes = max(p.bytes, next.bytes)
	p.checks = max(p.checks, next.checks)
	p.transfers = max(p.transfers, next.transfers)
	p.totalChecks = max(p.totalChecks, next.totalChecks, p.checks)
	p.totalTransfers = max(p.totalTransfers, next.totalTransfers, p.transfers)
	return advanced
}

// extractProgress reads cumulative byte and completed-file counters. Structured
// stats.bytes is authoritative when present; legacy display text supplies only
// bytes when structured counters are unavailable.
func extractProgress(line string) (p transferProgress, ok bool) {
	line = strings.TrimSpace(line)
	if line == "" {
		return p, false
	}
	if line[0] == '{' {
		var m jsonStatsLine
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			return p, false
		}
		if s := m.Stats; s != nil {
			if s.Checks < 0 || s.Transfers < 0 || s.TotalChecks < 0 || s.TotalTransfers < 0 {
				return p, false
			}
			p.checks, p.transfers = s.Checks, s.Transfers
			p.totalChecks, p.totalTransfers = s.TotalChecks, s.TotalTransfers
			raw := bytes.TrimSpace(s.Raw)
			if len(raw) > 0 && !bytes.Equal(raw, []byte("null")) {
				v, err := strconv.ParseInt(string(raw), 10, 64)
				if err != nil || v < 0 {
					return transferProgress{}, false
				}
				p.bytes = v
				return p, true
			}
		}
		line = m.Msg
	}
	match := statsLineRE.FindStringSubmatch(line)
	if len(match) < 2 {
		return p, p.checks > 0 || p.transfers > 0 || p.totalChecks > 0 || p.totalTransfers > 0
	}
	val, err := strconv.ParseFloat(match[1], 64)
	if err != nil {
		return transferProgress{}, false
	}
	unit := ""
	if len(match) >= 3 {
		unit = match[2]
	}
	multiplier, ok := unitMultiplier(unit)
	if !ok {
		return transferProgress{}, false
	}
	p.bytes = int64(val * multiplier)
	return p, true
}

// unitMultiplier returns the bytes-multiplier for an rclone size suffix.
// rclone uses IEC binary units (KiB, MiB, GiB, TiB); the "B" / "" form means
// bare bytes. We tolerate both "KB" and "KiB" since older rclone versions
// occasionally elide the "i".
func unitMultiplier(unit string) (float64, bool) {
	switch strings.ToUpper(unit) {
	case "", "B":
		return 1, true
	case "KIB", "KB":
		return 1 << 10, true
	case "MIB", "MB":
		return 1 << 20, true
	case "GIB", "GB":
		return 1 << 30, true
	case "TIB", "TB":
		return float64(int64(1) << 40), true
	}
	return 0, false
}
