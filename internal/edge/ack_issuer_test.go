package edge

import (
	"encoding/json"
	"testing"
)

// A malformed optional issuer must not hide the rest of an acknowledgement:
// an accepted job ID stays usable and the issuer becomes unknown.
func TestAckDecodeIsolatesMalformedIssuer(t *testing.T) {
	const base = `{"version":1,"nonce":"n1","accepted":true,"job_id":42,"phase":"placed","hub_host":"hub-a","acked_at":"2026-11-18T00:00:00Z"`
	for _, tt := range []struct {
		name     string
		issuer   string
		wantErr  bool
		wantNull bool
	}{
		{"absent", "", false, true},
		{"null", `,"issuer":null`, false, true},
		{"non-object", `,"issuer":"bad"`, true, true},
		{"numeric observed_at", `,"issuer":{"api_version":"weft.issuer.v1","control_plane_host":"hub-a","state_namespace":"weft.jobs.path-sha256.v1:` + hex64 + `","observed_at":12,"coverage":"local_ledger"}`, true, true},
		{"invalid envelope", `,"issuer":{"api_version":"weft.issuer.v0","control_plane_host":"hub-a","state_namespace":"weft.jobs.path-sha256.v1:` + hex64 + `","observed_at":"2026-11-18T00:00:00Z","coverage":"local_ledger"}`, true, true},
		{"valid", `,"issuer":{"api_version":"weft.issuer.v1","control_plane_host":"hub-a","state_namespace":"weft.jobs.path-sha256.v1:` + hex64 + `","observed_at":"2026-11-18T00:00:00Z","coverage":"local_ledger"}`, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var ack Ack
			if err := json.Unmarshal([]byte(base+tt.issuer+"}"), &ack); err != nil {
				t.Fatalf("acknowledgement rejected: %v", err)
			}
			if !ack.Accepted || ack.JobID != 42 || ack.HubHost != "hub-a" {
				t.Fatalf("acknowledgement fields lost: %+v", ack)
			}
			if (ack.Issuer == nil) != tt.wantNull {
				t.Fatalf("issuer = %+v, want nil=%t", ack.Issuer, tt.wantNull)
			}
			if (ack.IssuerError() != nil) != tt.wantErr {
				t.Fatalf("IssuerError = %v, want error=%t", ack.IssuerError(), tt.wantErr)
			}
		})
	}
}

const hex64 = "2b7c1f301b90ae12c388ec1676d7f9c6a07a56d400a21c1203926263e9100ad3"
