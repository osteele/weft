//go:build darwin

package sysload

import (
	"encoding/binary"
	"os/exec"
	"strconv"
	"strings"
	"testing"
)

func TestDecodeDarwinLoadAvgUsesFirstAverageAndScale(t *testing.T) {
	raw := make([]byte, 24)
	binary.NativeEndian.PutUint32(raw[0:4], 3*2048+1024) // 3.5 at fscale 2048
	binary.NativeEndian.PutUint32(raw[4:8], 9*2048)
	binary.NativeEndian.PutUint64(raw[16:24], 2048)
	if got := decodeDarwinLoadAvg(raw); got != 3.5 {
		t.Fatalf("decodeDarwinLoadAvg = %v, want 3.5", got)
	}
	if got := decodeDarwinLoadAvg(raw[:16]); got != 0 {
		t.Fatalf("short buffer decoded to %v, want 0 (unknown)", got)
	}
}

// The in-process read must agree with sysctl(8) on the struct layout. Both are
// sampled back to back; the 1-minute average moves slowly, so they agree to
// well within the tolerance unless the layout is wrong (which yields garbage
// or zero).
func TestPlatformLoadAvg1MatchesSysctlCommand(t *testing.T) {
	out, err := exec.Command("sysctl", "-n", "vm.loadavg").Output()
	if err != nil {
		t.Skipf("sysctl unavailable: %v", err)
	}
	fields := strings.Fields(strings.Trim(strings.TrimSpace(string(out)), "{}"))
	want, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		t.Fatalf("parse sysctl output %q: %v", out, err)
	}
	got := platformLoadAvg1()
	if diff := got - want; diff > 0.25+want*0.1 || diff < -(0.25+want*0.1) {
		t.Fatalf("platformLoadAvg1 = %v, sysctl reports %v", got, want)
	}
}
