//go:build darwin

package sysload

import (
	"encoding/binary"

	"golang.org/x/sys/unix"
)

// platformLoadAvg1 reads vm.loadavg in process, without forking sysctl(8), so
// callers holding locks on an oversubscribed machine pay a syscall, not a
// process launch. The value is struct loadavg { fixpt_t ldavg[3]; long
// fscale; }: three uint32 fixed-point averages, padding to 8-byte alignment,
// then the int64 scale.
func platformLoadAvg1() float64 {
	raw, err := unix.SysctlRaw("vm.loadavg")
	if err != nil {
		return 0
	}
	return decodeDarwinLoadAvg(raw)
}

func decodeDarwinLoadAvg(raw []byte) float64 {
	if len(raw) < 24 {
		return 0
	}
	ldavg := binary.NativeEndian.Uint32(raw[0:4])
	fscale := int64(binary.NativeEndian.Uint64(raw[16:24]))
	if fscale <= 0 {
		return 0
	}
	return float64(ldavg) / float64(fscale)
}
