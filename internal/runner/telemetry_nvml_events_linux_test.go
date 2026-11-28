//go:build linux && cgo

package runner

import (
	"testing"

	"github.com/NVIDIA/go-nvml/pkg/nvml"
	"github.com/NVIDIA/go-nvml/pkg/nvml/mock"
)

type queuedGPUEvents struct {
	events []nvml.EventData
	ret    nvml.Return
	calls  int
}

func (q *queuedGPUEvents) Wait(timeout uint32) (nvml.EventData, nvml.Return) {
	q.calls++
	if timeout != 0 {
		panic("telemetry event drain must not block")
	}
	if len(q.events) == 0 {
		return nvml.EventData{}, q.ret
	}
	event := q.events[0]
	q.events = q.events[1:]
	return event, nvml.SUCCESS
}

func (q *queuedGPUEvents) Free() nvml.Return { return nvml.SUCCESS }

func TestGPUXidEventsKeepDeviceIdentityAndObservationWindow(t *testing.T) {
	device := func(index int) nvml.Device {
		return &mock.Device{GetIndexFunc: func() (int, nvml.Return) { return index, nvml.SUCCESS }}
	}
	events := &queuedGPUEvents{
		ret: nvml.ERROR_TIMEOUT,
		events: []nvml.EventData{
			{Device: device(0), EventType: nvml.EventTypeXidCriticalError, EventData: 79},
			{Device: device(1), EventType: nvml.EventTypeXidCriticalError, EventData: 31},
		},
	}
	collector := gpuXidEvents{
		set: events, attempted: true, createRet: nvml.SUCCESS,
		watches: map[int]*gpuXidWatch{0: {since: 123}, 1: {since: 456}, 2: {since: 789}},
	}
	collector.poll()
	for _, row := range []struct {
		index int
		count uint64
		last  uint64
		since int64
	}{
		{0, 1, 79, 123}, {1, 1, 31, 456}, {2, 0, 0, 789},
	} {
		sample := TelemetryGPUSample{}
		collector.annotate(row.index, &sample)
		if sample.GPUXidErrorsObserved == nil || *sample.GPUXidErrorsObserved != row.count || sample.GPUXidObservedSinceNano == nil || *sample.GPUXidObservedSinceNano != row.since {
			t.Fatalf("GPU %d event window: %+v", row.index, sample)
		}
		if row.count == 0 && sample.GPULastXid != nil {
			t.Fatalf("quiet device acquired another GPU's Xid: %+v", sample)
		}
		if row.count > 0 && (sample.GPULastXid == nil || *sample.GPULastXid != row.last) {
			t.Fatalf("wrong GPU event attribution: %+v", sample)
		}
	}
	events.ret = nvml.ERROR_NO_PERMISSION
	collector.poll()
	sample := TelemetryGPUSample{}
	collector.annotate(0, &sample)
	if sample.GPUXidErrorsObserved != nil || sample.GPUObservations[0].Status != "unavailable" {
		t.Fatalf("failed observer asserted event coverage: %+v", sample)
	}
}

func TestGPUXidEventDrainIsBoundedAndLabelsPartialCoverage(t *testing.T) {
	device := &mock.Device{GetIndexFunc: func() (int, nvml.Return) { return 0, nvml.SUCCESS }}
	queue := &queuedGPUEvents{ret: nvml.ERROR_TIMEOUT}
	for range 65 {
		queue.events = append(queue.events, nvml.EventData{Device: device, EventType: nvml.EventTypeXidCriticalError, EventData: 31})
	}
	collector := gpuXidEvents{set: queue, attempted: true, createRet: nvml.SUCCESS, watches: map[int]*gpuXidWatch{0: {since: 1}}}
	collector.poll()
	sample := TelemetryGPUSample{}
	collector.annotate(0, &sample)
	if queue.calls != 64 || *sample.GPUXidErrorsObserved != 64 || sample.GPUObservations[0].Status != "partial" {
		t.Fatalf("unbounded or falsely complete event drain: calls=%d sample=%+v", queue.calls, sample)
	}
}

func TestGPUHardwareCountersDistinguishMeasuredZeroAndUnavailable(t *testing.T) {
	device := &mock.Device{
		GetCurrentClocksEventReasonsFunc: func() (uint64, nvml.Return) { return 0, nvml.SUCCESS },
		GetTotalEccErrorsFunc: func(kind nvml.MemoryErrorType, _ nvml.EccCounterType) (uint64, nvml.Return) {
			if kind == nvml.MEMORY_ERROR_TYPE_CORRECTED {
				return 0, nvml.SUCCESS
			}
			return 0, nvml.ERROR_NOT_SUPPORTED
		},
		GetPcieReplayCounterFunc: func() (int, nvml.Return) { return 0, nvml.ERROR_NO_PERMISSION },
	}
	sample := TelemetryGPUSample{}
	collectGPUHardwareCounters(device, &sample)
	if sample.GPUThrottleReasonsActive == nil || *sample.GPUThrottleReasonsActive != 0 || sample.GPUECCCorrected == nil || *sample.GPUECCCorrected != 0 {
		t.Fatalf("measured zero was erased: %+v", sample)
	}
	if sample.GPUECCUncorrected != nil || sample.GPUPCIeReplayCounter != nil || sample.GPUObservations[2].Status != "unsupported" || sample.GPUObservations[3].Status != "unavailable" {
		t.Fatalf("missing counters fabricated readings: %+v", sample)
	}
}
