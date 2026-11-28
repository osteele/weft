//go:build linux && cgo

package runner

import (
	"time"

	"github.com/NVIDIA/go-nvml/pkg/nvml"
	"github.com/osteele/weft/internal/hosttelemetry"
)

func gpuHardwareObservation(sample *TelemetryGPUSample, source string, ret nvml.Return) {
	status := "observed"
	detail := ""
	if ret != nvml.SUCCESS {
		status = "unavailable"
		if ret == nvml.ERROR_NOT_SUPPORTED || ret == nvml.ERROR_FUNCTION_NOT_FOUND {
			status = "unsupported"
		}
		detail = nvml.ErrorString(ret)
	}
	sample.GPUObservations = append(sample.GPUObservations, hosttelemetry.Observation{
		Source: source, Scope: "gpu_device", Path: "nvml://gpu/" + sample.GPUIndex,
		Status: status, Error: detail,
	})
}

func collectGPUHardwareCounters(device nvml.Device, sample *TelemetryGPUSample) {
	value, ret := device.GetCurrentClocksEventReasons()
	if ret == nvml.ERROR_FUNCTION_NOT_FOUND {
		// Drivers exposing the original symbol still provide the same bitmask.
		value, ret = device.GetCurrentClocksThrottleReasons() //nolint:staticcheck // Older NVIDIA drivers expose this symbol only.
	}
	if ret == nvml.SUCCESS {
		sample.GPUThrottleReasonsActive = &value
	}
	gpuHardwareObservation(sample, "gpu_throttle_reasons_active", ret)
	corrected, ret := device.GetTotalEccErrors(nvml.MEMORY_ERROR_TYPE_CORRECTED, nvml.VOLATILE_ECC)
	if ret == nvml.SUCCESS {
		sample.GPUECCCorrected = &corrected
	}
	gpuHardwareObservation(sample, "gpu_ecc_corrected_volatile", ret)
	uncorrected, ret := device.GetTotalEccErrors(nvml.MEMORY_ERROR_TYPE_UNCORRECTED, nvml.VOLATILE_ECC)
	if ret == nvml.SUCCESS {
		sample.GPUECCUncorrected = &uncorrected
	}
	gpuHardwareObservation(sample, "gpu_ecc_uncorrected_volatile", ret)
	replays, ret := device.GetPcieReplayCounter()
	if ret == nvml.SUCCESS {
		value := uint64(replays)
		sample.GPUPCIeReplayCounter = &value
	}
	gpuHardwareObservation(sample, "gpu_pcie_replay_counter", ret)
}

type gpuXidWatch struct {
	status nvml.Return
	since  int64
	count  uint64
	last   *uint64
}

// Xid counts cover this agent's registered event-observation window, not the
// device's lifetime. Event draining is nonblocking and bounded per GPU sample.
type gpuXidEvents struct {
	set       nvml.EventSet
	attempted bool
	createRet nvml.Return
	pollRet   nvml.Return
	watches   map[int]*gpuXidWatch
}

func (e *gpuXidEvents) register(index int, device nvml.Device) {
	if e.watches == nil {
		e.watches = make(map[int]*gpuXidWatch)
	}
	if _, exists := e.watches[index]; exists {
		return
	}
	watch := &gpuXidWatch{}
	e.watches[index] = watch
	supported, ret := device.GetSupportedEventTypes()
	if ret != nvml.SUCCESS {
		watch.status = ret
		return
	}
	if supported&nvml.EventTypeXidCriticalError == 0 {
		watch.status = nvml.ERROR_NOT_SUPPORTED
		return
	}
	if !e.attempted {
		e.set, e.createRet = nvml.EventSetCreate()
		e.attempted = true
	}
	if e.createRet != nvml.SUCCESS {
		watch.status = e.createRet
		return
	}
	watch.status = device.RegisterEvents(nvml.EventTypeXidCriticalError, e.set)
	if watch.status == nvml.SUCCESS {
		watch.since = time.Now().UnixNano()
	}
}

func (e *gpuXidEvents) poll() {
	e.pollRet = nvml.SUCCESS
	if e.set == nil || !e.attempted || e.createRet != nvml.SUCCESS {
		return
	}
	for range 64 {
		event, ret := e.set.Wait(0)
		if ret == nvml.ERROR_TIMEOUT {
			return
		}
		if ret != nvml.SUCCESS {
			e.pollRet = ret
			return
		}
		if event.Device == nil {
			e.pollRet = nvml.ERROR_UNKNOWN
			return
		}
		index, ret := event.Device.GetIndex()
		if ret != nvml.SUCCESS {
			e.pollRet = ret
			return
		}
		if watch := e.watches[index]; watch != nil && event.EventType&nvml.EventTypeXidCriticalError != 0 {
			watch.count++
			last := event.EventData
			watch.last = &last
		}
	}
	// More queued events may exist; retain observed counts but label coverage.
	e.pollRet = nvml.ERROR_INSUFFICIENT_SIZE
}

func (e *gpuXidEvents) annotate(index int, sample *TelemetryGPUSample) {
	watch := e.watches[index]
	if watch == nil {
		gpuHardwareObservation(sample, "gpu_xid_events", nvml.ERROR_UNKNOWN)
		return
	}
	if watch.status != nvml.SUCCESS {
		gpuHardwareObservation(sample, "gpu_xid_events", watch.status)
		return
	}
	if e.pollRet != nvml.SUCCESS && e.pollRet != nvml.ERROR_INSUFFICIENT_SIZE {
		gpuHardwareObservation(sample, "gpu_xid_events", e.pollRet)
		return
	}
	count, since := watch.count, watch.since
	sample.GPUXidErrorsObserved = &count
	sample.GPULastXid = watch.last
	sample.GPUXidObservedSinceNano = &since
	gpuHardwareObservation(sample, "gpu_xid_events", nvml.SUCCESS)
	if e.pollRet == nvml.ERROR_INSUFFICIENT_SIZE {
		last := &sample.GPUObservations[len(sample.GPUObservations)-1]
		last.Status = "partial"
		last.Error = "Xid event drain reached its per-sample bound; further events may remain queued"
	}
}
