package hosttelemetry

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestParseJSONLRoundTripAndRejectsInvalidRecords(t *testing.T) {
	zero := uint64(0)
	sample := Sample{
		Version: Version, Ts: 1_800_000_000, TsUnixNano: 1_800_000_000_000_000_000,
		ElapsedS: 0, ElapsedClock: "wall_recovered", CollectionDurationS: 0,
		Host:         HostObservation{CPUTicks: &CPUTicks{User: zero}},
		Observations: []Observation{{Source: "proc_stat", Scope: "observer-visible proc", Status: "observed"}},
	}
	encoded, err := json.Marshal(sample)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParseJSONL(strings.NewReader(string(encoded) + "\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(parsed) != 1 || parsed[0].Host.CPUTicks == nil || parsed[0].Host.CPUTicks.User != 0 {
		t.Fatalf("measured zero was not preserved: %#v", parsed)
	}
	for name, raw := range map[string]string{
		"malformed":             "{not-json}\n",
		"unknown version":       strings.Replace(string(encoded), `"version":1`, `"version":2`, 1),
		"unknown field":         strings.TrimSuffix(string(encoded), "}") + `,"surprise":true}`,
		"missing elapsed clock": strings.Replace(string(encoded), `,"elapsed_clock":"wall_recovered"`, "", 1),
		"blank line":            string(encoded) + "\n\n",
		"leading blank line":    "\n" + string(encoded) + "\n",
		"trailing value":        string(encoded) + ` {}`,
		"truncated final line":  string(encoded) + "\n" + string(encoded[:len(encoded)/2]),
		"over-long record":      string(encoded) + "\n" + `{"pad":"` + strings.Repeat("x", MaxJSONLLineBytes) + "\"}\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseJSONL(strings.NewReader(raw)); err == nil {
				t.Fatal("expected invalid stream to be rejected")
			}
		})
	}
}
