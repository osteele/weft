package queuerunner

import (
	"encoding/base64"
	"reflect"
	"testing"
	"time"
)

func TestParseStatusDecodesPersistedAdmissionReason(t *testing.T) {
	const reason = "cpu gate: load 5|wait\nthen retry"
	encoded := base64.StdEncoding.EncodeToString([]byte(reason))
	got := ParseStatus("DEPTH:1\nBLOCKED_B64:42:" + encoded + "\n")
	if got.BlockedReasons[42] != reason {
		t.Fatalf("blocked reason = %q, want %q", got.BlockedReasons[42], reason)
	}
}

func TestParseStatus(t *testing.T) {
	tests := []struct {
		name   string
		output string
		want   StatusInfo
	}{
		{
			name: "all fields present",
			output: `RUNNER:yes
STATE:yes
STATE_READABLE:yes
AGENT_VERSION:abc123def456
QUEUE_PROTOCOL:1
STATE_UPDATED:1720000000
CURRENT:123
DEPTH:5
ACTIVE:2
PREPARING:1
STOP:no`,
			want: StatusInfo{
				RunnerActive:         true,
				CurrentJob:           "123",
				QueuedJobCount:       5,
				ActiveJobCount:       2,
				PreparingJobCount:    1,
				ActivityKnown:        true,
				StopPending:          false,
				StatePresent:         true,
				StateReadable:        true,
				AgentVersion:         "abc123def456",
				QueueProtocolVersion: 1,
				StateUpdatedAt:       1720000000,
			},
		},
		{
			name: "runner inactive",
			output: `RUNNER:no
CURRENT:
DEPTH:0
STOP:no`,
			want: StatusInfo{
				RunnerActive:   false,
				CurrentJob:     "",
				QueuedJobCount: 0,
				StopPending:    false,
			},
		},
		{
			name: "runner active with stop pending",
			output: `RUNNER:yes
CURRENT:456
DEPTH:3
STOP:yes`,
			want: StatusInfo{
				RunnerActive:   true,
				CurrentJob:     "456",
				QueuedJobCount: 3,
				StopPending:    true,
			},
		},
		{
			name: "blocked reasons",
			output: `RUNNER:yes
CURRENT:
DEPTH:2
BLOCKED:554:benchmark gate: cpu=9%>5%
BLOCKED:555:gpu gate: all a100 GPUs are in use
STOP:no`,
			want: StatusInfo{
				RunnerActive:   true,
				QueuedJobCount: 2,
				BlockedReasons: map[int64]string{
					554: "benchmark gate: cpu=9%>5%",
					555: "gpu gate: all a100 GPUs are in use",
				},
				StopPending: false,
			},
		},
		{
			name:   "empty output",
			output: "",
			want: StatusInfo{
				RunnerActive:   false,
				CurrentJob:     "",
				QueuedJobCount: 0,
				StopPending:    false,
			},
		},
		{
			name: "whitespace handling",
			output: `  RUNNER:yes
  CURRENT:  789
  DEPTH:  10
  STOP:no  `,
			want: StatusInfo{
				RunnerActive:   true,
				CurrentJob:     "789",
				QueuedJobCount: 10,
				StopPending:    false,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ParseStatus(tt.output)
			if got.RunnerActive != tt.want.RunnerActive {
				t.Errorf("RunnerActive = %v, want %v", got.RunnerActive, tt.want.RunnerActive)
			}
			if got.StatePresent != tt.want.StatePresent {
				t.Errorf("StatePresent = %v, want %v", got.StatePresent, tt.want.StatePresent)
			}
			if got.StateReadable != tt.want.StateReadable {
				t.Errorf("StateReadable = %v, want %v", got.StateReadable, tt.want.StateReadable)
			}
			if got.AgentVersion != tt.want.AgentVersion {
				t.Errorf("AgentVersion = %q, want %q", got.AgentVersion, tt.want.AgentVersion)
			}
			if got.QueueProtocolVersion != tt.want.QueueProtocolVersion {
				t.Errorf("QueueProtocolVersion = %d, want %d", got.QueueProtocolVersion, tt.want.QueueProtocolVersion)
			}
			if got.StateUpdatedAt != tt.want.StateUpdatedAt {
				t.Errorf("StateUpdatedAt = %d, want %d", got.StateUpdatedAt, tt.want.StateUpdatedAt)
			}
			if got.CurrentJob != tt.want.CurrentJob {
				t.Errorf("CurrentJob = %q, want %q", got.CurrentJob, tt.want.CurrentJob)
			}
			if got.QueuedJobCount != tt.want.QueuedJobCount {
				t.Errorf("QueuedJobCount = %d, want %d", got.QueuedJobCount, tt.want.QueuedJobCount)
			}
			if got.StopPending != tt.want.StopPending {
				t.Errorf("StopPending = %v, want %v", got.StopPending, tt.want.StopPending)
			}
			if !reflect.DeepEqual(got.BlockedReasons, tt.want.BlockedReasons) {
				t.Errorf("BlockedReasons = %#v, want %#v", got.BlockedReasons, tt.want.BlockedReasons)
			}
		})
	}
}

func TestActiveOrPreparingCountRequiresFreshCompleteSnapshot(t *testing.T) {
	now := time.Unix(1000, 0)
	for _, tc := range []struct {
		name  string
		info  *StatusInfo
		want  int
		known bool
	}{
		{"idle", &StatusInfo{StateReadable: true, StateUpdatedAt: 1000, ActivityKnown: true}, 0, true},
		{"active", &StatusInfo{StateReadable: true, StateUpdatedAt: 1000, ActivityKnown: true, ActiveJobCount: 2, PreparingJobCount: 1}, 3, true},
		{"state unreadable", &StatusInfo{StateUpdatedAt: 1000, ActivityKnown: true}, 0, false},
		{"partial counts", &StatusInfo{StateReadable: true, StateUpdatedAt: 1000}, 0, false},
		{"stale", &StatusInfo{StateReadable: true, StateUpdatedAt: 900, ActivityKnown: true}, 0, false},
		{"missing timestamp", &StatusInfo{StateReadable: true, ActivityKnown: true}, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, known := ActiveOrPreparingCount(tc.info, now)
			if got != tc.want || known != tc.known {
				t.Fatalf("got %d/%v want %d/%v", got, known, tc.want, tc.known)
			}
		})
	}
}
