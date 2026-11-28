package dataloc

import (
	"strings"
	"testing"
)

func scriptWithWeftTable(lines ...string) string {
	var b strings.Builder
	b.WriteString("# /// script\n# [tool.weft]\n")
	for _, line := range lines {
		b.WriteString("# " + line + "\n")
	}
	b.WriteString("# ///\nprint('hi')\n")
	return b.String()
}

func TestParseScriptMetaReadsDuplicateRunRisk(t *testing.T) {
	for _, tc := range []struct {
		name string
		line string
		want string
	}{
		{name: "accept", line: `duplicate-run-risk = "accept"`, want: "accept"},
		{name: "avoid", line: `duplicate-run-risk = "avoid"`, want: "avoid"},
		{name: "case and spacing are canonicalized", line: `duplicate-run-risk = " Avoid "`, want: "avoid"},
		{name: "underscore spelling", line: `duplicate_run_risk = "accept"`, want: "accept"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta, err := ParseScriptMeta(scriptWithWeftTable(tc.line))
			if err != nil {
				t.Fatalf("ParseScriptMeta: %v", err)
			}
			if meta == nil {
				t.Fatal("a [tool.weft] table that only sets duplicate-run-risk parsed as empty")
			}
			if meta.DuplicateRunRisk != tc.want {
				t.Fatalf("DuplicateRunRisk = %q, want %q", meta.DuplicateRunRisk, tc.want)
			}
		})
	}
}

func TestParseScriptMetaOmitsAbsentDuplicateRunRisk(t *testing.T) {
	meta, err := ParseScriptMeta(scriptWithWeftTable(`gpu = "a100"`))
	if err != nil {
		t.Fatalf("ParseScriptMeta: %v", err)
	}
	if meta == nil || meta.DuplicateRunRisk != "" {
		t.Fatalf("meta = %+v, want no duplicate-run-risk", meta)
	}
}

// Any value but accept or avoid fails the parse, which fails submission.
func TestParseScriptMetaRejectsInvalidDuplicateRunRisk(t *testing.T) {
	for _, tc := range []struct {
		name string
		line string
	}{
		{name: "unknown word", line: `duplicate-run-risk = "sometimes"`},
		{name: "empty string", line: `duplicate-run-risk = ""`},
		{name: "boolean", line: `duplicate-run-risk = true`},
		{name: "number", line: `duplicate-run-risk = 1`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta, err := ParseScriptMeta(scriptWithWeftTable(tc.line))
			if err == nil {
				t.Fatalf("ParseScriptMeta accepted %s: %+v", tc.line, meta)
			}
			if !strings.Contains(err.Error(), "duplicate-run-risk") || !strings.Contains(err.Error(), "accept") || !strings.Contains(err.Error(), "avoid") {
				t.Fatalf("error %q does not name the key and its accepted values", err)
			}
		})
	}
}
