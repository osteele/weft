package vastai

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
)

func TestParseChargeMicrosExactSignedAmounts(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  int64
	}{
		{"1.234", 1_234_000},
		{"-0.125", -125_000},
		{"0", 0},
		{"1e-6", 1},
		{"1e01", 10_000_000},
		{"12.34e-2", 123_400},
		{"-12.345678e0", -12_345_678},
		{"9223372036854.775807", 1<<63 - 1},
		{"-9223372036854.775808", -1 << 63},
	} {
		got, err := parseChargeMicros(json.Number(tc.value))
		if err != nil || got != tc.want {
			t.Errorf("parseChargeMicros(%q) = %d, %v; want %d", tc.value, got, err, tc.want)
		}
	}
	for _, value := range []string{
		"0.0000001", "1e-7", "9223372036854.775808", "-9223372036854.775809",
		"1e999999999", "01", "1.", "1e+", "+1", "1 2",
	} {
		if _, err := parseChargeMicros(json.Number(value)); err == nil {
			t.Errorf("parseChargeMicros(%q) unexpectedly succeeded", value)
		}
	}
}

func TestGetInstanceBillingPagesAndJoinsExactIdentity(t *testing.T) {
	dir := t.TempDir()
	stub := filepath.Join(dir, "vastai")
	script := `#!/bin/sh
case " $* " in
  *" --next-token next "*) printf '%s\n' '{"success":true,"results":[{"type":"instance","source":"instance-42","amount":-0.125}],"next_token":null}' ;;
  *) printf '%s\n' '{"success":true,"results":[{"type":"instance","source":"instance-42","amount":1.234},{"type":"instance","source":"instance-420","amount":90.0}],"next_token":"next"}' ;;
esac
`
	writeExecutableStub(t, stub, script)
	got, err := (&Client{CLIPath: stub}).GetInstanceBilling(context.Background(), []string{"42"}, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("GetInstanceBilling: %v", err)
	}
	bill, ok := got["42"]
	if !ok || bill.ProviderInstanceID != "42" || bill.TotalMicros != 1_109_000 || bill.Final {
		t.Fatalf("billing = %+v, present=%v; expected exact two-page total and non-final observation", bill, ok)
	}
}

func TestGetInstanceBillingMissingChargeIsUnknown(t *testing.T) {
	dir := t.TempDir()
	stub := filepath.Join(dir, "vastai")
	writeExecutableStub(t, stub, "#!/bin/sh\nprintf '%s\\n' '{\"success\":true,\"results\":[],\"next_token\":null}'\n")

	got, err := (&Client{CLIPath: stub}).GetInstanceBilling(context.Background(), []string{"42"}, time.Now().Add(-time.Hour))
	if !errors.Is(err, errInvoicesNoCharges) || len(got) != 0 {
		t.Fatalf("billing = %#v, err = %v; want empty unknown result", got, err)
	}
}

func TestGetInstanceBillingRejectsMalformedSchema(t *testing.T) {
	dir := t.TempDir()
	stub := filepath.Join(dir, "vastai")
	writeExecutableStub(t, stub, "#!/bin/sh\nprintf '%s\\n' '{\"success\":true,\"results\":[{\"source\":\"instance-42\",\"amount\":1.0}]}'\n")
	if _, err := (&Client{CLIPath: stub}).GetInstanceBilling(context.Background(), []string{"42"}, time.Now().Add(-time.Hour)); err == nil {
		t.Fatal("malformed charge schema accepted")
	}
}

func TestGetInstanceBillingRejectsTrailingOutput(t *testing.T) {
	for _, trailing := range []string{"garbage", `{"success":true,"results":[]}`} {
		dir := t.TempDir()
		stub := filepath.Join(dir, "vastai")
		payload := `{"success":true,"results":[],"next_token":null}` + trailing
		script := "#!/bin/sh\nprintf '%s\\n' '" + payload + "'\n"
		writeExecutableStub(t, stub, script)
		if _, err := (&Client{CLIPath: stub}).GetInstanceBilling(context.Background(), []string{"42"}, time.Now().Add(-time.Hour)); err == nil {
			t.Errorf("trailing output %q was accepted", trailing)
		}
	}
}

var _ cloud.BillingClient = (*Client)(nil)
