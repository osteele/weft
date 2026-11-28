package r2upload

import "testing"

func TestExtractBytes(t *testing.T) {
	cases := []struct {
		line string
		want int64
		ok   bool
	}{
		{`{"level":"notice","msg":"Transferred: 1.234 MiB / 10.000 MiB, 12%, 1.2 MiB/s, ETA 1m13s"}`, 1293942, true}, // 1.234 * 1<<20 = 1293942.78... truncated to int64
		{`{"level":"notice","msg":"Transferred: 12 GiB / 100 GiB, 12%, 100 MiB/s"}`, 12 * (1 << 30), true},
		{`Transferred: 100 B / 200 B, 50%`, 100, true},
		{`Transferred: 1.5 KB / 10 KB, 15%`, 1536, true}, // 1.5 * 1024
		// non-stats lines:
		{`{"level":"info","msg":"Copying file foo.txt"}`, 0, false},
		{`Some unrelated line`, 0, false},
		{``, 0, false},
		{`{"level":"notice","msg":"Transferred: 0 / 5, 0%"}`, 0, true}, // bare-bytes form with no unit
		{`{"level":"notice","msg":"    5.871 MiB / 20.288 MiB, 29%, 29.461 KiB/s, ETA 8m21s\n","stats":{"bytes":6156288,"totalBytes":21273029,"errors":0}}`, 6156288, true},
		{`{"level":"notice","msg":"    0 B / 1.500 GiB, 0%, 0 B/s, ETA -","stats":{"bytes":0,"totalBytes":1610612736,"errors":0}}`, 0, true},
		{`{"level":"notice","msg":"    0 B / 1.500 GiB, 0%, 0 B/s, ETA -","stats":{"totalBytes":1610612736,"errors":0}}`, 0, false},
		{`{"level":"notice","msg":"Transferred: 1 MiB / 10 MiB, 10%","stats":{"bytes":7340032}}`, 7340032, true},
		{`{"level":"notice","msg":"Transferred: 3 MiB / 10 MiB, 30%","stats":{"errors":0}}`, 3 << 20, true},
		{`{"level":"notice","msg":"Transferred: 2 MiB / 10 MiB, 20%","stats":{"bytes":null}}`, 2 << 20, true},
		{`{"level":"notice","msg":"Transferred: 4 MiB / 10 MiB, 40%","stats":{"bytes":-1}}`, 0, false},
		{`{"level":"notice","msg":"Transferred: 4 MiB / 10 MiB, 40%","stats":{"bytes":1.5}}`, 0, false},
		{`{"level":"notice","msg":"Transferred: 4 MiB / 10 MiB, 40%","stats":{"bytes":"6156288"}}`, 0, false},
		{`{"level":"notice","msg":"Transferred: 4 MiB / 10 MiB, 40%","stats":5}`, 0, false},
		{`{"level":"notice","msg":"Transferred: 9 MiB / 10 MiB","stats":{"bytes":`, 0, false},
		{`{"level":"info","msg":"Copying file foo.txt","stats":{"errors":0}}`, 0, false},
		{`{"level":"notice"}`, 0, false},
		{`{"level":"notice","msg":"8589934.592 B / 16 EiB","stats":{"bytes":9007199254740993,"totalBytes":9223372036854775807}}`, 9007199254740993, true},
	}
	for _, c := range cases {
		got, ok := extractProgress(c.line)
		if ok != c.ok {
			t.Errorf("line=%q: ok=%v want %v", c.line, ok, c.ok)
			continue
		}
		if ok && got.bytes != c.want {
			t.Errorf("line=%q: got=%d want=%d", c.line, got.bytes, c.want)
		}
	}
}

func TestExtractFileProgress(t *testing.T) {
	for _, tc := range []struct {
		line string
		want transferProgress
		ok   bool
	}{
		{`{"stats":{"bytes":0,"checks":3453,"totalChecks":10344,"transfers":0,"totalTransfers":0}}`,
			transferProgress{checks: 3453, totalChecks: 10344}, true},
		{`{"stats":{"bytes":47818,"checks":0,"listed":7,"totalChecks":0,"totalTransfers":7,"transfers":7}}`,
			transferProgress{bytes: 47818, transfers: 7, totalTransfers: 7}, true},
		{`{"stats":{"checks":2}}`, transferProgress{checks: 2}, true},
		{`{"stats":{"bytes":0,"checks":-1}}`, transferProgress{}, false},
		{`{"stats":{"bytes":0,"totalChecks":1.5}}`, transferProgress{}, false},
		{`{"stats":{"bytes":0,"transfers":"7"}}`, transferProgress{}, false},
		{`{"stats":{"bytes":0,"totalTransfers":-2}}`, transferProgress{}, false},
	} {
		got, ok := extractProgress(tc.line)
		if ok != tc.ok || got != tc.want {
			t.Errorf("line %s: got %+v/%v, want %+v/%v", tc.line, got, ok, tc.want, tc.ok)
		}
	}
}

func TestFileProgressHighWaterMarks(t *testing.T) {
	var p transferProgress
	if !p.observe(transferProgress{bytes: 100, checks: 3, transfers: 2}) {
		t.Fatal("completed work did not advance progress")
	}
	if p.observe(transferProgress{bytes: 50, checks: 2, transfers: 1, totalChecks: 100}) {
		t.Fatal("discovery or retry counter reset counted as completed work")
	}
	want := transferProgress{bytes: 100, checks: 3, transfers: 2, totalChecks: 100, totalTransfers: 2}
	if p != want {
		t.Fatalf("progress regressed: got %+v, want %+v", p, want)
	}
	if p.observe(transferProgress{bytes: 100, checks: 3, transfers: 2}) {
		t.Fatal("repeated counters counted as new progress")
	}
}
