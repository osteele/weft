package db

import (
	"context"
	"testing"
)

func TestClassifyInfraFailure(t *testing.T) {
	tests := []struct {
		name       string
		phase      FailurePhase
		exitCode   int
		logTail    string
		wantReason string
		wantInfra  bool
	}{
		{
			name:       "prewarm download failure is infra regardless of exit code",
			phase:      PhasePrewarmDownload,
			exitCode:   1,
			wantReason: FailureReasonInfraPrewarmDownloadFailed,
			wantInfra:  true,
		},
		{
			name:       "prewarm download timeout is infra",
			phase:      PhasePrewarmDownload,
			exitCode:   ExitCodeSetupTimeout,
			wantReason: FailureReasonInfraPrewarmDownloadFailed,
			wantInfra:  true,
		},
		{
			// A gated/private/renamed HF repo fails identically on any
			// rental: job-attributed, not infrastructure.
			name:       "prewarm gated repo is job attributed",
			phase:      PhasePrewarmDownload,
			exitCode:   1,
			logTail:    "\nprewarm log tail:\nhuggingface_hub.utils._errors.GatedRepoError: 401 Client Error: Unauthorized for url: https://huggingface.co/api/models/org/gated",
			wantReason: FailureReasonInputUnavailable,
		},
		{
			name:       "prewarm repository not found is job attributed",
			phase:      PhasePrewarmDownload,
			exitCode:   1,
			logTail:    "\nprewarm log tail:\nhuggingface_hub.utils._errors.RepositoryNotFoundError: 404 Client Error: Not Found for url: https://huggingface.co/api/models/org/typo",
			wantReason: FailureReasonInputUnavailable,
		},
		{
			name:       "prewarm invalid credentials is job attributed",
			phase:      PhasePrewarmDownload,
			exitCode:   1,
			logTail:    "\nprewarm log tail:\nrequests.exceptions.HTTPError: 403 Client Error: Forbidden for url: https://huggingface.co/api/models/org/private — Invalid username or password",
			wantReason: FailureReasonInputUnavailable,
		},
		{
			name:       "prewarm transport failure stays infra",
			phase:      PhasePrewarmDownload,
			exitCode:   1,
			logTail:    "\nprewarm log tail:\nhuggingface_hub.errors.ConnectionError: Network error: Connection reset by peer",
			wantReason: FailureReasonInfraPrewarmDownloadFailed,
			wantInfra:  true,
		},
		{
			name:       "prewarm hub 503 stays infra",
			phase:      PhasePrewarmDownload,
			exitCode:   1,
			logTail:    "\nprewarm log tail:\nrequests.exceptions.HTTPError: 503 Client Error: Service Unavailable for url: https://huggingface.co/api/models/org/model",
			wantReason: FailureReasonInfraPrewarmDownloadFailed,
			wantInfra:  true,
		},
		{
			name:       "prewarm download timeout log stays infra",
			phase:      PhasePrewarmDownload,
			exitCode:   ExitCodeSetupTimeout,
			logTail:    "\nprewarm log tail:\nDownloading shards: 0%| | 0/8 [10:00<?, ?it/s]",
			wantReason: FailureReasonInfraPrewarmDownloadFailed,
			wantInfra:  true,
		},
		{
			name:       "cloud artifact staging is infra",
			phase:      PhaseCloudArtifactStaging,
			exitCode:   1,
			logTail:    "r2 timeout",
			wantReason: FailureReasonInfraCloudArtifactStageFailed,
			wantInfra:  true,
		},
		{
			name:       "gpu count shortfall is infra",
			phase:      PhaseGPUCountPreflight,
			wantReason: FailureReasonGPUCountPreflightFailed,
			wantInfra:  true,
		},
		{
			name:       "torch preflight environment failure is user attributed",
			phase:      PhaseTorchPreflightEnvironment,
			exitCode:   1,
			wantReason: FailureReasonTorchPreflightEnvironmentFailed,
		},
		{
			name:       "environment exit 124 alone remains job attributed",
			phase:      PhaseTorchPreflightEnvironment,
			exitCode:   ExitCodeSetupTimeout,
			wantReason: FailureReasonTorchPreflightEnvironmentFailed,
		},
		{
			name:       "runner-owned environment deadline is infra not hardware diagnosis",
			phase:      PhaseTorchPreflightEnvironmentTimeout,
			exitCode:   ExitCodeSetupTimeout,
			wantReason: FailureReasonInfraTorchEnvironmentTimeout,
			wantInfra:  true,
		},
		{
			name:       "torch import failure is user attributed",
			phase:      PhaseTorchPreflightImport,
			exitCode:   1,
			wantReason: FailureReasonTorchPreflightImportFailed,
		},
		{
			name:       "torch CUDA probe failure is infra",
			phase:      PhaseTorchPreflightCUDA,
			exitCode:   1,
			logTail:    "cuda error: unknown error",
			wantReason: FailureReasonInfraTorchPreflightFailed,
			wantInfra:  true,
		},
		{
			name:      "setup timeout exit 124 is infra without reason override",
			phase:     PhaseSetup,
			exitCode:  ExitCodeSetupTimeout,
			wantInfra: true,
		},
		{
			name:     "setup generic failure stays user-attributed",
			phase:    PhaseSetup,
			exitCode: 1,
		},
		{
			name:       "runtime nvlink fault is infra",
			phase:      PhaseRuntime,
			exitCode:   1,
			logTail:    "invalid access of peer gpu memory over nvlink",
			wantReason: FailureReasonInfraCUDAHardwareFault,
			wantInfra:  true,
		},
		{
			name:       "runtime uncorrectable ecc fault is infra",
			phase:      PhaseRuntime,
			exitCode:   1,
			logTail:    "cuda error: uncorrectable ecc error encountered",
			wantReason: FailureReasonInfraCUDAHardwareFault,
			wantInfra:  true,
		},
		{
			name:       "runtime xid report is infra",
			phase:      PhaseRuntime,
			exitCode:   1,
			logTail:    "nvrm: xid (pci:0000:81:00): 79, gpu has fallen off the bus",
			wantReason: FailureReasonInfraCUDAHardwareFault,
			wantInfra:  true,
		},
		{
			name:     "runtime ordinary xid substring stays user-attributed",
			phase:    PhaseRuntime,
			exitCode: 1,
			logTail:  "the coin may have oxidized",
		},
		{
			name:     "runtime bare nvlink topic stays user-attributed",
			phase:    PhaseRuntime,
			exitCode: 1,
			logTail:  "benchmark compares nvlink bandwidth",
		},
		{
			name:     "runtime plain failure stays user-attributed",
			phase:    PhaseRuntime,
			exitCode: 1,
			logTail:  "traceback (most recent call last): valueerror",
		},
		{
			name:     "runtime setup-timeout exit code alone is not infra",
			phase:    PhaseRuntime,
			exitCode: ExitCodeSetupTimeout,
		},
		{
			name:     "unknown phase stays user-attributed",
			phase:    FailurePhase("bogus"),
			exitCode: ExitCodeSetupTimeout,
			logTail:  "nvlink",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reason, infra := ClassifyInfraFailure(tt.phase, tt.exitCode, tt.logTail)
			if reason != tt.wantReason || infra != tt.wantInfra {
				t.Fatalf("ClassifyInfraFailure(%q, %d, %q) = (%q, %v), want (%q, %v)",
					tt.phase, tt.exitCode, tt.logTail, reason, infra, tt.wantReason, tt.wantInfra)
			}
		})
	}
}

func TestHFInputUnavailableText(t *testing.T) {
	jobAttributed := []string{
		"401 Client Error: Unauthorized for url: https://huggingface.co/api/models/org/gated",
		"403 Client Error: Forbidden for url: https://huggingface.co/api/models/org/private",
		"404 Client Error: Not Found for url: https://huggingface.co/api/models/org/typo",
		"Repository Not Found for url: https://huggingface.co/api/datasets/org/missing",
		"huggingface_hub.utils._errors.RepositoryNotFoundError: 404 Client Error",
		"huggingface_hub.utils._errors.GatedRepoError: 401 Client Error",
		"Cannot access gated repo https://huggingface.co/org/gated",
		"Invalid username or password.",
	}
	for _, text := range jobAttributed {
		if !hfInputUnavailableText(text) {
			t.Errorf("hfInputUnavailableText(%q) = false, want true", text)
		}
	}

	infraSymptoms := []string{
		"Connection reset by peer",
		"503 Client Error: Service Unavailable",
		"ReadTimeoutError: HTTPSConnectionPool(host='huggingface.co')",
		"Network is unreachable",
		"",
	}
	for _, text := range infraSymptoms {
		if hfInputUnavailableText(text) {
			t.Errorf("hfInputUnavailableText(%q) = true, want false", text)
		}
	}
}

func TestIsInfraFailureReason(t *testing.T) {
	for reason, want := range map[string]bool{
		FailureReasonGPUCountPreflightFailed:       true,
		FailureReasonGPUPreflightFailed:            false,
		FailureReasonInfraPrewarmDownloadFailed:    true,
		FailureReasonInfraCloudArtifactStageFailed: true,
		FailureReasonInfraCUDAHardwareFault:        true,
		FailureReasonInfraTorchPreflightFailed:     true,
		FailureReasonInputUnavailable:              false,
		FailureReasonRentalLifetimeTimeout:         false,
		"setup_timeout":                            false,
		"error":                                    false,
		"":                                         false,
	} {
		if got := IsInfraFailureReason(reason); got != want {
			t.Errorf("IsInfraFailureReason(%q) = %v, want %v", reason, got, want)
		}
	}
}

func TestInfraFailureReasonsMatchesClassifier(t *testing.T) {
	reasons := InfraFailureReasons()
	if len(reasons) == 0 {
		t.Fatal("InfraFailureReasons returned no reasons")
	}
	reasons[0] = "mutated"
	if IsInfraFailureReason("mutated") {
		t.Fatal("InfraFailureReasons returned mutable backing storage")
	}
	for _, reason := range InfraFailureReasons() {
		if !IsInfraFailureReason(reason) {
			t.Fatalf("InfraFailureReasons includes %q, but IsInfraFailureReason rejects it", reason)
		}
	}
}

func TestClassifyFailureMode(t *testing.T) {
	tests := []struct {
		name          string
		failureReason string
		diagnosis     string
		message       string
		exitCode      int
		want          string
	}{
		{name: "diagnosis pattern wins", diagnosis: `{"pattern":"gpu_oom"}`, want: "gpu_oom"},
		{name: "module text", message: "ModuleNotFoundError: No module named transformers", want: "module_not_found"},
		{name: "cuda fault text", message: "CUDA error: an illegal memory access was encountered", want: "cuda_fault"},
		{name: "cuda hardware text", message: "torch.AcceleratorError: CUDA error: Invalid access of peer GPU memory over nvlink or a hardware error", want: "cuda_hardware_fault"},
		{name: "cuda hardware reason", failureReason: FailureReasonInfraCUDAHardwareFault, want: "cuda_hardware_fault"},
		{name: "exit 137", exitCode: 137, want: "oom"},
		{name: "success empty", want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ClassifyFailureMode(tt.failureReason, tt.diagnosis, tt.message, tt.exitCode)
			if got != tt.want {
				t.Fatalf("ClassifyFailureMode = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestPredictFailureModesUsesSpecificScope(t *testing.T) {
	database := setupTestDB(t)

	for i := 0; i < 3; i++ {
		jobID, err := RecordQueuedWithGPU(database, "host-a", "/tmp/test", "python train.py", "test", "a100")
		if err != nil {
			t.Fatalf("insert failed job: %v", err)
		}
		if _, err := database.Exec(
			`UPDATE job_attempts
			 SET error_diagnosis = ?, exit_code = 1, end_time = 2000
			 WHERE job_id = ? AND end_time IS NULL`,
			`{"pattern":"module_not_found"}`,
			jobID,
		); err != nil {
			t.Fatalf("update failed job: %v", err)
		}
	}
	jobID, err := RecordQueuedWithGPU(database, "host-a", "/tmp/test", "python train.py", "test", "a100")
	if err != nil {
		t.Fatalf("insert successful job: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET exit_code = 0, end_time = 2000 WHERE job_id = ? AND end_time IS NULL`,
		jobID,
	); err != nil {
		t.Fatalf("update successful job: %v", err)
	}

	preds, err := PredictFailureModes(context.Background(), database, "python train.py", "host-a", "a100")
	if err != nil {
		t.Fatalf("PredictFailureModes: %v", err)
	}
	if len(preds) == 0 {
		t.Fatal("expected a failure mode prediction")
	}
	if preds[0].Mode != "module_not_found" {
		t.Fatalf("top mode = %q, want module_not_found", preds[0].Mode)
	}
	if preds[0].Scope != "command+host" {
		t.Fatalf("scope = %q, want command+host", preds[0].Scope)
	}
	if preds[0].Failures != 3 || preds[0].Total != 4 {
		t.Fatalf("counts = %d/%d, want 3/4", preds[0].Failures, preds[0].Total)
	}
}

func TestFailureModeScopeFiltersPreserveHistory(t *testing.T) {
	database := setupTestDB(t)
	dir := t.TempDir()
	for commandIndex, command := range []string{"python alpha.py", "python beta.py"} {
		for hostIndex, host := range []string{"host-alpha", "host-beta"} {
			for gpuIndex, gpu := range []string{"A100", "H100"} {
				samples := commandIndex*4 + hostIndex*2 + gpuIndex + 1
				for sample := range samples {
					jobID, err := RecordQueuedWithGPU(database, host, dir, command, "scope history", gpu)
					if err != nil {
						t.Fatal(err)
					}
					if _, err := database.Exec(`UPDATE jobs SET gpu_class = ? WHERE id = ?`, gpu, jobID); err != nil {
						t.Fatal(err)
					}
					diagnosis, exitCode := "", 0
					if sample > 0 {
						diagnosis, exitCode = `{"pattern":"module_not_found"}`, 1
					}
					if _, err := database.Exec(`
						UPDATE job_attempts SET error_diagnosis = ?, exit_code = ?, end_time = 2000
						WHERE job_id = ? AND end_time IS NULL`, diagnosis, exitCode, jobID); err != nil {
						t.Fatal(err)
					}
				}
			}
		}
	}
	openID, err := RecordQueuedWithGPU(database, "host-alpha", dir, "python alpha.py", "still open", "a100")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET gpu_class = 'A100' WHERE id = ?`, openID); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name         string
		scope        failureModeScope
		wantTotal    int
		wantFailures int
	}{
		{"global", failureModeScope{}, 36, 28},
		{"command", failureModeScope{command: "python alpha.py"}, 10, 6},
		{"host", failureModeScope{host: "host-alpha"}, 14, 10},
		{"gpu", failureModeScope{gpuClass: "a100"}, 16, 12},
		{"command-host", failureModeScope{command: "python alpha.py", host: "host-alpha"}, 3, 1},
		{"command-gpu", failureModeScope{command: "python alpha.py", gpuClass: "a100"}, 4, 2},
		{"host-gpu", failureModeScope{host: "host-alpha", gpuClass: "a100"}, 6, 4},
		{"command-host-gpu", failureModeScope{command: "python alpha.py", host: "host-alpha", gpuClass: "a100"}, 1, 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			predictions, total, err := queryFailureModeScope(t.Context(), database, test.scope)
			if err != nil {
				t.Fatal(err)
			}
			if total != test.wantTotal {
				t.Fatalf("closed history total = %d, want %d", total, test.wantTotal)
			}
			if test.wantFailures == 0 {
				if len(predictions) != 0 {
					t.Fatalf("successful history produced failures: %+v", predictions)
				}
				return
			}
			if len(predictions) != 1 || predictions[0].Mode != "module_not_found" ||
				predictions[0].Failures != test.wantFailures || predictions[0].Total != test.wantTotal {
				t.Fatalf("failure history = %+v, want module_not_found %d/%d",
					predictions, test.wantFailures, test.wantTotal)
			}
		})
	}
}
