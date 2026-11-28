package blockkind

import "testing"

func TestReasonKindTaxonomy(t *testing.T) {
	cases := []struct {
		reason string
		want   Kind
	}{
		{"planner: offer fetch unavailable", KindWaiting},
		{"inventory-tagged: waiting for on-prem host", KindWaiting},
		{"offer unavailable: pod create --gpu-id: requested instance type is no longer available; Weft will retry with fresh offers", KindWaiting},
		{"provider rejected request (vastai create-instance) (contract 43292019); Weft will retry with fresh offers", KindWaiting},
		{"Vast.ai unreachable (network or provider outage); Weft will retry", KindWaiting},
		{"cloud providers unreachable (Vast.ai, RunPod; network or provider outage); Weft will retry", KindWaiting},
		{`waiting for "output/model.pt" from wj1570 (queued)`, KindWaiting},
		{`waiting for "output/model.pt" from wj1570 (running)`, KindWaiting},
		{`waiting for "output/model.pt" from wj1570 (running); could not reuse wi42: image incompatible`, KindWaiting},
		{`waiting for "output/model.pt" from wj1570 (failed)`, KindBlocked},
		{`waiting for "output/model.pt" from wj1570 (producer not found)`, KindBlocked},
		{"planner: search offers: provider rejected request: 400 invalid filter", KindBlocked},
		{"new-instance retry blocked: paused: repeated launch failures without progress", KindPaused},
		{"gpu gate: no GPU with 26GB free", KindBlocked},
		{"", KindNone},
	}
	for _, tc := range cases {
		t.Run(tc.reason, func(t *testing.T) {
			if got := ReasonKind(tc.reason); got != tc.want {
				t.Fatalf("ReasonKind = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestJobDependencyReasonProtocolSeparatesOrderingFromOtherBlockers(t *testing.T) {
	for _, reason := range []string{
		"waiting for wj42 to succeed (status: queued)",
		"waiting for wj42 to finish (status: running)",
		"dependency wj42 not found",
		"dependency wj42 status unknown: database is closed",
		"dependency wj42 exited non-zero; re-queue or switch to --after-any",
		"dependency wj42 canceled; re-queue or switch to --after-any",
		"new-instance retry blocked: waiting for wj42 to succeed (status: queued)",
	} {
		if !IsJobDependencyReason(reason) {
			t.Errorf("ordering blocker was not recognized: %q", reason)
		}
	}
	for _, reason := range []string{
		`waiting for "output/model.pt" from wj42 (queued)`,
		"planner: provider offer fetch unavailable; market unknown",
		"waiting for host capacity",
		"waiting for wj0 to succeed (status: queued)",
		"waiting for wj-1 to succeed (status: queued)",
		"waiting for wj9223372036854775808 to succeed (status: queued)",
		"waiting for wj42 to succeed (status: )",
		"waiting for wj42 to succeed (status:  )",
		"waiting for wj42 to succeed (status: queued",
		"waiting for wj42 to succeed (status: queued)\nprovider failure",
		"dependency wj42 GPU market unavailable",
	} {
		if IsJobDependencyReason(reason) {
			t.Errorf("unrelated or malformed blocker was classified as ordering: %q", reason)
		}
	}
}
