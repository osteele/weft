package progress

import "testing"

func TestProgressBracketedPrefixes(t *testing.T) {
	tests := []struct {
		name string
		line string
		want *Progress
	}{
		{"timestamp explicit fraction", "[2026-10-29 12:00:01] Progress: 3/10",
			&Progress{Percent: -1, Current: 3, Total: 10, RawLine: "Progress: 3/10", Source: SourceExplicit}},
		{"level explicit percent", "[INFO] Progress: 50%",
			&Progress{Percent: 50, RawLine: "Progress: 50%", Source: SourceExplicit}},
		{"rank epoch", "[rank0]: Epoch 3/10",
			&Progress{Percent: -1, Current: 3, Total: 10, RawLine: "[rank0]: Epoch 3/10", Source: SourceEpoch}},
		{"arbitrary label tqdm beats epoch", "[worker/custom] Epoch 3/10: 45%|bar",
			&Progress{Percent: 45, RawLine: "[worker/custom] Epoch 3/10: 45%|bar", Source: SourceTqdm}},
		{"explicit beats epoch and tqdm on same line", "[INFO] Epoch 3/10 45%|bar Progress: 20%",
			&Progress{Percent: 20, RawLine: "Progress: 20%", Source: SourceExplicit}},
		{"last live explicit wins", "[INFO] Progress: 10% Progress: 20%",
			&Progress{Percent: 20, RawLine: "Progress: 20%", Source: SourceExplicit}},
		{"explicit before escaped historical explicit", `[INFO] Progress: 3/10\nProgress: 100%`,
			&Progress{Percent: -1, Current: 3, Total: 10, RawLine: "Progress: 3/10", Source: SourceExplicit}},
		{"epoch before escaped historical explicit", `[rank0]: Epoch 3/10\rProgress: 100%`,
			&Progress{Percent: -1, Current: 3, Total: 10, RawLine: "[rank0]: Epoch 3/10", Source: SourceEpoch}},
		{"tqdm before escaped historical explicit", `[worker] 45%|bar\nProgress: 100%`,
			&Progress{Percent: 45, RawLine: "[worker] 45%|bar", Source: SourceTqdm}},
		{"only escaped history behind live prefix", `[INFO] transcript\nProgress: 100%\rEpoch 9/10 99%|bar`, nil},
		{"array of explicit strings", ` ["Progress: 100%"] `, nil},
		{"array receipt with epoch", `[{"stdout":"Epoch 9/10"}]`, nil},
		{"nested array with tqdm and primitives", `[null, true, 1, ["99%|bar"], {"stdout":"Progress: 100%"}]`, nil},
		{"escaped quote and bracket in JSON string", `["old \" ] Progress: 100%", {"log":["Epoch 9/10","99%|bar"]}]`, nil},
		{"array escaped transcript", `[{"stdout":"old\nProgress: 100%\rEpoch 9/10"}]`, nil},
		{"object without escaped break", `{"stdout":"Progress: 100%"}`, nil},
		{"current epoch outside historical array prefix", `["Progress: 100%"] [rank0]: Epoch 3/10`,
			&Progress{Percent: -1, Current: 3, Total: 10, RawLine: "[rank0]: Epoch 3/10", Source: SourceEpoch}},
		{"current tqdm outside escaped JSON prefix", `[{"stdout":"old\nProgress: 100%"}] [worker] 45%|bar`,
			&Progress{Percent: 45, RawLine: "[worker] 45%|bar", Source: SourceTqdm}},
		{"current explicit outside object prefix", `{"stdout":"Progress: 100%"} [INFO] Progress: 20%`,
			&Progress{Percent: 20, RawLine: "Progress: 20%", Source: SourceExplicit}},
		{"numeric bracket prefix is not whole document", "[0] Progress: 20%",
			&Progress{Percent: 20, RawLine: "Progress: 20%", Source: SourceExplicit}},
		{"multiple JSON prefixes then live and historical markers", `[] {"stdout":"Progress: 100%"} [INFO] Progress: 20%\nProgress: 90%`,
			&Progress{Percent: 20, RawLine: "Progress: 20%", Source: SourceExplicit}},
		{"real carriage return selects current bracketed update", "[INFO] Progress: 10%\r[INFO] Progress: 20%",
			&Progress{Percent: 20, RawLine: "Progress: 20%", Source: SourceExplicit}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for name, parse := range map[string]func(string) *Progress{
				"parser":   ParseProgress,
				"consumer": FindLastProgressPreferExplicit,
			} {
				t.Run(name, func(t *testing.T) {
					got := parse(tt.line)
					if tt.want == nil {
						if got != nil {
							t.Fatalf("got %+v, want nil", got)
						}
						return
					}
					if got == nil || *got != *tt.want {
						t.Fatalf("got %+v, want %+v", got, tt.want)
					}
				})
			}
		})
	}
}

func TestLastProgressBracketedPrefixesWithHistory(t *testing.T) {
	const history = "\n" + `["Progress: 100%"]` + "\n" +
		`[{"stdout":"Epoch 9/10"}, {"stdout":"99%|bar"}]` + "\n" +
		`[INFO] old transcript\nProgress: 100%`
	tests := []struct {
		name    string
		content string
		want    Progress
	}{
		{"last live explicit survives later arrays", "Progress: 10%\n[INFO] Progress: 50%" + history,
			Progress{Percent: 50, RawLine: "Progress: 50%", Source: SourceExplicit}},
		{"epoch not superseded by historical explicit", "Epoch 1/10\n[rank0]: Epoch 3/10" + history,
			Progress{Percent: -1, Current: 3, Total: 10, RawLine: "[rank0]: Epoch 3/10", Source: SourceEpoch}},
		{"tqdm not superseded by historical explicit", "Epoch 1/10\n[worker] 45%|bar" + history,
			Progress{Percent: 45, RawLine: "[worker] 45%|bar", Source: SourceTqdm}},
		{"earlier bracketed explicit beats later live fallbacks", "[INFO] Progress: 20%\n[worker] 45%|bar\n[rank0]: Epoch 9/10" + history,
			Progress{Percent: 20, RawLine: "Progress: 20%", Source: SourceExplicit}},
		{"live epoch after JSON beats earlier fallback", "[worker] 45%|bar\n" + `["Progress: 100%"] [rank0]: Epoch 3/10` + history,
			Progress{Percent: -1, Current: 3, Total: 10, RawLine: "[rank0]: Epoch 3/10", Source: SourceEpoch}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := FindLastProgressPreferExplicit(tt.content)
			if got == nil || *got != tt.want {
				t.Fatalf("got %+v, want %+v", got, tt.want)
			}
		})
	}
	if got := FindLastProgressPreferExplicit(history); got != nil {
		t.Fatalf("history-only output = %+v, want nil", got)
	}
}
