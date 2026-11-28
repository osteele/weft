package runner

import "testing"

func TestGPUMemoryRejectionClassification(t *testing.T) {
	for _, tc := range []struct {
		name              string
		memory            *DeviceMemInfo
		request, reserved int
		want              gpuMemoryRejection
	}{
		{"reservation exceeds observed total", &DeviceMemInfo{TotalMiB: 24 * 1024}, 16, 12, gpuMemoryReservationExceeded},
		{"observed usage leaves too little free", &DeviceMemInfo{TotalMiB: 24 * 1024, UsedMiB: 16 * 1024}, 10, 0, gpuMemoryFreeInsufficient},
		{"snapshot absent", nil, 10, 0, gpuMemoryObservationUnknown},
		{"snapshot absent above nameplate", nil, 30, 0, gpuMemoryObservationUnknown},
		{"total unavailable in snapshot", &DeviceMemInfo{}, 10, 0, gpuMemoryObservationUnknown},
		{"free plus allowance exactly fits", &DeviceMemInfo{TotalMiB: 12 * 1024, UsedMiB: 2*1024 + 512}, 10, 0, gpuMemoryFits},
		{"free plus allowance one MiB short", &DeviceMemInfo{TotalMiB: 12 * 1024, UsedMiB: 2*1024 + 513}, 10, 0, gpuMemoryFreeInsufficient},
		{"reservation plus allowance exactly fits", &DeviceMemInfo{TotalMiB: 12*1024 - 512}, 10, 2, gpuMemoryFits},
		{"reservation plus allowance one MiB short", &DeviceMemInfo{TotalMiB: 12*1024 - 513}, 10, 2, gpuMemoryReservationExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inv := &GPUInventory{Devices: []GPUInfo{{Index: "0", Name: "NVIDIA GeForce RTX 3090", TotalMemGB: 24}}, hasNvidiaSmi: true}
			if tc.memory != nil {
				inv.DeviceMemSnapshot = map[string]DeviceMemInfo{"0": *tc.memory}
			}
			state := NewState()
			if tc.reserved > 0 {
				state.AddRunning("existing", RunningJobState{GPUDevices: []string{"0"}, GPUMemGB: tc.reserved})
			}
			_, rejection := inv.deviceMemCheck(state, "0", tc.request)
			if rejection != tc.want {
				t.Fatalf("memory rejection = %d, want %d", rejection, tc.want)
			}
		})
	}
}
