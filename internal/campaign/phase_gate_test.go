package campaign

import (
	"testing"
)

func TestParsePhaseJobIDToleratesGateDetailSegment(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		phase       string
		wantVerb    string
		wantJobID   int64
		wantOK      bool
		description string
	}{
		{"setup:42", "setup", 42, true, "plain setup phase"},
		{"running:7", "running", 7, true, "plain running phase"},
		{"setup:42:benchmark_gpu_idle|77|1794123456|GPU 0 utilization=100%>5%", "setup", 42, true, "gate detail keeps attribution"},
		{"setup:42:benchmark_gpu_idle|77|1794123456|GPU idle status unknown (incomplete telemetry)", "setup", 42, true, "unknown-telemetry detail keeps attribution"},
		{"running:99:benchmark_gpu_idle|77|1|x", "running", 99, true, "detail on other verbs"},
		{"setup:", "", 0, false, "missing job id"},
		{"setup", "", 0, false, "no attribution"},
		{"setup:notanumber", "", 0, false, "non-numeric job id"},
		{"setup:notanumber:benchmark_gpu_idle|77|1|x", "", 0, false, "non-numeric job id with detail"},
		{"setup:42:", "setup", 42, true, "empty detail tail"},
	} {
		t.Run(tt.description, func(t *testing.T) {
			verb, jobID, ok := ParsePhaseJobID(tt.phase)
			if ok != tt.wantOK || verb != tt.wantVerb || jobID != tt.wantJobID {
				t.Fatalf("ParsePhaseJobID(%q) = (%q, %d, %t), want (%q, %d, %t)", tt.phase, verb, jobID, ok, tt.wantVerb, tt.wantJobID, tt.wantOK)
			}
		})
	}
}

func TestParsePhaseGateWaitFailsClosed(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		phase       string
		description string
		wantOK      bool
	}{
		{"setup:42:benchmark_gpu_idle|77|1794123456|GPU busy", "valid owned observation", true},
		{"setup:42", "no detail segment", false},
		{"grace", "bare verb", false},
		{"setup:42:benchmark_gpu_idle", "missing run and deadline", false},
		{"setup:42:benchmark_gpu_idle|77|1794123456", "missing observation segment", false},
		{"setup:42:benchmark_gpu_idle|77|notatime|GPU busy", "non-numeric deadline", false},
		{"setup:42:benchmark_gpu_idle|77|0|GPU busy", "zero deadline", false},
		{"setup:42:benchmark_gpu_idle|77|-5|GPU busy", "negative deadline", false},
		{"setup:42:benchmark_gpu_idle|notarun|1794123456|GPU busy", "non-numeric run", false},
		{"setup:42:benchmark_gpu_idle|0|1794123456|GPU busy", "zero run", false},
		{"setup:42:benchmark_gpu_idle|-1|1794123456|GPU busy", "negative run", false},
		{"setup:42:|77|1794123456|GPU busy", "empty gate identity", false},
		{"", "empty phase", false},
	} {
		t.Run(tt.description, func(t *testing.T) {
			wait, ok := ParsePhaseGateWait(tt.phase)
			if ok != tt.wantOK {
				t.Fatalf("ParsePhaseGateWait(%q) = (%+v, %t), want valid=%t", tt.phase, wait, ok, tt.wantOK)
			}
			if ok && wait.RunID != 77 {
				t.Fatalf("physical run identity lost: %+v", wait)
			}
		})
	}
}
