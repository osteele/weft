package cmd

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/placement"
	"github.com/spf13/cobra"
)

func TestExtractGPUFromEnvVars(t *testing.T) {
	tests := []struct {
		name    string
		envVars []string
		want    string
	}{
		{
			name:    "no env vars",
			envVars: nil,
			want:    "",
		},
		{
			name:    "empty env vars",
			envVars: []string{},
			want:    "",
		},
		{
			name:    "no CUDA var",
			envVars: []string{"FOO=bar", "BATCH_SIZE=32"},
			want:    "",
		},
		{
			name:    "CUDA var only",
			envVars: []string{"CUDA_VISIBLE_DEVICES=0"},
			want:    "0",
		},
		{
			name:    "CUDA var with others",
			envVars: []string{"FOO=bar", "CUDA_VISIBLE_DEVICES=2", "BATCH_SIZE=32"},
			want:    "2",
		},
		{
			name:    "multiple GPUs",
			envVars: []string{"CUDA_VISIBLE_DEVICES=0,1,2"},
			want:    "0,1,2",
		},
		{
			name:    "CUDA var first",
			envVars: []string{"CUDA_VISIBLE_DEVICES=5", "OTHER=value"},
			want:    "5",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := extractGPUFromEnvVars(tt.envVars)
			if got != tt.want {
				t.Errorf("extractGPUFromEnvVars(%v) = %q, want %q", tt.envVars, got, tt.want)
			}
		})
	}
}

func TestRunDescribeUpdatesDraftLocally(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordDraftJob(database, "", "/tmp/project", "echo old", "draft", "", "")
	if err != nil {
		t.Fatalf("record draft job: %v", err)
	}

	resetDescribeState()
	cmd := newDescribeTestCommand()
	if err := cmd.Flags().Set("message", "edited draft"); err != nil {
		t.Fatalf("set message flag: %v", err)
	}
	if err := cmd.Flags().Set("command", "echo new"); err != nil {
		t.Fatalf("set command flag: %v", err)
	}

	out := captureStdout(t, func() {
		if err := runDescribe(cmd, []string{fmt.Sprintf("%d", jobID)}); err != nil {
			t.Fatalf("runDescribe: %v", err)
		}
	})
	if !strings.Contains(out, fmt.Sprintf("Updated job %s", ids.FormatJobID(jobID))) {
		t.Fatalf("output missing update, got %q", out)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.EffectiveStatus() != db.StatusDraft {
		t.Fatalf("status = %q, want draft", job.EffectiveStatus())
	}
	if job.Command != "echo new" || job.Description != "edited draft" {
		t.Fatalf("job fields = command %q description %q", job.Command, job.Description)
	}
}

func TestRunDescribeClearsScriptGPUMemMaxOverride(t *testing.T) {
	database := db.SetupTestDB(t)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte("# /// script\n# [tool.weft]\n# gpu-mem-max = 80\n# ///\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueued(database, "", dir, "python train.py", "test")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	resetDescribeState()
	t.Cleanup(resetDescribeState)
	cmd := newDescribeTestCommand()
	if err := cmd.Flags().Set("gpu-mem-max", "0"); err != nil {
		t.Fatalf("set gpu-mem-max flag: %v", err)
	}
	captureStdout(t, func() {
		if err := runDescribe(cmd, []string{fmt.Sprintf("%d", jobID)}); err != nil {
			t.Fatalf("runDescribe: %v", err)
		}
	})
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("reload job: %v", err)
	}
	if job.GPUMemMaxGB != nil || job.CLIResourceOverrides == nil ||
		job.CLIResourceOverrides.GPUMemMaxGB == nil || *job.CLIResourceOverrides.GPUMemMaxGB != 0 {
		t.Fatalf("cleared ceiling state = persisted %v, overrides %#v; want nil persisted and explicit zero override", job.GPUMemMaxGB, job.CLIResourceOverrides)
	}
	if got := placement.ConstraintsFromJob(job).GPUMemMaxGB; got != 0 {
		t.Fatalf("resolved GPUMemMaxGB = %d, want cleared despite script metadata", got)
	}
}

func TestRunDescribeRejectsExternalExecutionFieldMutation(t *testing.T) {
	database := db.SetupTestDB(t)
	binding, _, err := db.UpsertExternalJobFromObservation(database, db.ExternalJobObservation{
		Executor: db.ExternalExecutorSkyPilot, ExternalJobID: "42",
		RawStatus: "PENDING", NormalizedStatus: db.StatusQueued, Command: "echo original",
	})
	if err != nil {
		t.Fatalf("create external job: %v", err)
	}
	t.Cleanup(resetDescribeState)
	for _, flag := range [][2]string{{"command", "echo changed"}, {"gpu-mem-max", "80"}} {
		t.Run(flag[0], func(t *testing.T) {
			resetDescribeState()
			cmd := newDescribeTestCommand()
			if err := cmd.Flags().Set(flag[0], flag[1]); err != nil {
				t.Fatal(err)
			}
			if err := runDescribe(cmd, []string{ids.FormatJobID(binding.JobID)}); err == nil {
				t.Fatal("external execution edit was accepted")
			}
			job, err := db.GetJobByID(database, binding.JobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.Command != "echo original" || job.GPUMemMaxGB != nil {
				t.Fatalf("external execution fields mutated: command=%q GPU ceiling=%v", job.Command, job.GPUMemMaxGB)
			}
		})
	}
}

func TestRunDescribeUpdatesCPUResourceEdits(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordDraftJob(database, "", "/tmp/project", "echo old", "draft", "", "")
	if err != nil {
		t.Fatalf("record draft job: %v", err)
	}

	resetDescribeState()
	t.Cleanup(resetDescribeState)
	cmd := newDescribeTestCommand()
	for flag, value := range map[string]string{"cpu-cores": "8", "cpu-mem": "32", "host-mem": "32", "cpu-reserve": "2"} {
		if err := cmd.Flags().Set(flag, value); err != nil {
			t.Fatalf("set %s flag: %v", flag, err)
		}
	}
	captureStdout(t, func() {
		if err := runDescribe(cmd, []string{fmt.Sprintf("%d", jobID)}); err != nil {
			t.Fatalf("runDescribe: %v", err)
		}
	})

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.RequestedCPUCores() != 8 {
		t.Fatalf("RequestedCPUCores = %d, want 8", job.RequestedCPUCores())
	}
	if job.RequestedCPUMemGB() != 32+db.CPUMemHeadroomGB {
		t.Fatalf("RequestedCPUMemGB = %d, want %d", job.RequestedCPUMemGB(), 32+db.CPUMemHeadroomGB)
	}
	if job.RequestedCPUWorkloadMemGB() != 32+db.CPUMemHeadroomGB {
		t.Fatalf("RequestedCPUWorkloadMemGB = %d, want %d", job.RequestedCPUWorkloadMemGB(), 32+db.CPUMemHeadroomGB)
	}
	if job.RequestedHostMemGB() != 32 {
		t.Fatalf("RequestedHostMemGB = %d, want 32", job.RequestedHostMemGB())
	}
	if job.CPUReserveCores == nil || *job.CPUReserveCores != 2 {
		t.Fatalf("CPUReserveCores = %#v, want 2", job.CPUReserveCores)
	}

	// A zero value clears the reservation.
	resetDescribeState()
	cmd = newDescribeTestCommand()
	if err := cmd.Flags().Set("host-mem", "0"); err != nil {
		t.Fatalf("set host-mem clear flag: %v", err)
	}
	captureStdout(t, func() {
		if err := runDescribe(cmd, []string{fmt.Sprintf("%d", jobID)}); err != nil {
			t.Fatalf("runDescribe clear host-mem: %v", err)
		}
	})
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job after host-mem clear: %v", err)
	}
	if job.RequestedHostMemGB() != 0 || job.RequestedCPUWorkloadMemGB() != 32+db.CPUMemHeadroomGB {
		t.Fatalf("clearing host-mem changed independent RAM requests: host=%d workload=%d", job.RequestedHostMemGB(), job.RequestedCPUWorkloadMemGB())
	}
	resetDescribeState()
	cmd = newDescribeTestCommand()
	if err := cmd.Flags().Set("cpu-reserve", "0"); err != nil {
		t.Fatalf("set cpu-reserve flag: %v", err)
	}
	captureStdout(t, func() {
		if err := runDescribe(cmd, []string{fmt.Sprintf("%d", jobID)}); err != nil {
			t.Fatalf("runDescribe clear: %v", err)
		}
	})
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job after clear: %v", err)
	}
	if job.CPUReserveCores != nil {
		t.Fatalf("CPUReserveCores after clear = %#v, want nil", job.CPUReserveCores)
	}
}

func resetDescribeState() {
	describeMessage = ""
	describeProject = ""
	describeDirectory = ""
	describeCommand = ""
	describeGPU = ""
	describeGPUs = ""
	describeGPUMem = 0
	describeGPUMemMax = 0
	describeCPU = 0
	describeCPUCores = 0
	describeCPUMem = 0
	describeHostMem = 0
	describeCPUReserve = 0
	describeGPUClass = ""
	describeProvider = ""
}

func newDescribeTestCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "describe <job-id>"}
	cmd.Flags().StringVarP(&describeMessage, "message", "m", "", "Set job description")
	cmd.Flags().StringVar(&describeProject, "project", "", "Set project name")
	cmd.Flags().StringVarP(&describeDirectory, "directory", "C", "", "Set working directory")
	cmd.Flags().StringVar(&describeCommand, "command", "", "Set command")
	cmd.Flags().StringVar(&describeGPU, "gpu", "", "Set GPU")
	cmd.Flags().StringVar(&describeGPUs, "gpus", "", "Set GPUs")
	cmd.Flags().IntVar(&describeGPUMem, "gpu-mem", 0, "Set GPU memory reservation in GB per device")
	cmd.Flags().IntVar(&describeGPUMemMax, "gpu-mem-max", 0, "Set maximum GPU memory in GB per device (0 clears)")
	cmd.Flags().IntVar(&describeCPU, "cpu", 0, "Set CPU allotment percent")
	cmd.Flags().IntVar(&describeCPUCores, "cpu-cores", 0, "Set minimum CPU cores/vCPUs for rental placement")
	cmd.Flags().IntVar(&describeCPUMem, "cpu-mem", 0, "Set host/system RAM floor in GB")
	cmd.Flags().IntVar(&describeHostMem, "host-mem", 0, "Set reported host RAM capacity floor in GiB")
	cmd.Flags().IntVar(&describeCPUReserve, "cpu-reserve", 0, "Set per-job CPU reservation in cores")
	cmd.Flags().StringVar(&describeGPUClass, "gpu-class", "", "GPU class or generation")
	cmd.Flags().StringVar(&describeProvider, "provider", "", "Cloud provider preference for rental placement")
	return cmd
}

func TestUpdateCudaVisibleDevices(t *testing.T) {
	tests := []struct {
		name     string
		cmd      string
		gpuValue string
		want     string
	}{
		{
			name:     "add GPU to simple command",
			cmd:      "python train.py",
			gpuValue: "0",
			want:     "CUDA_VISIBLE_DEVICES=0 python train.py",
		},
		{
			name:     "add multiple GPUs",
			cmd:      "python train.py",
			gpuValue: "0,1,2",
			want:     "CUDA_VISIBLE_DEVICES=0,1,2 python train.py",
		},
		{
			name:     "replace existing GPU at start",
			cmd:      "CUDA_VISIBLE_DEVICES=0 python train.py",
			gpuValue: "1",
			want:     "CUDA_VISIBLE_DEVICES=1 python train.py",
		},
		{
			name:     "replace existing GPU with export",
			cmd:      "export CUDA_VISIBLE_DEVICES=0 && python train.py",
			gpuValue: "2",
			want:     "CUDA_VISIBLE_DEVICES=2 python train.py",
		},
		{
			name:     "replace multiple GPUs",
			cmd:      "CUDA_VISIBLE_DEVICES=0,1 python train.py",
			gpuValue: "2,3",
			want:     "CUDA_VISIBLE_DEVICES=2,3 python train.py",
		},
		{
			name:     "command with cd prefix",
			cmd:      "cd /foo && python train.py",
			gpuValue: "0",
			want:     "CUDA_VISIBLE_DEVICES=0 cd /foo && python train.py",
		},
		{
			name:     "replace GPU with cd prefix",
			cmd:      "CUDA_VISIBLE_DEVICES=1 cd /foo && python train.py",
			gpuValue: "0",
			want:     "CUDA_VISIBLE_DEVICES=0 cd /foo && python train.py",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := updateCudaVisibleDevices(tt.cmd, tt.gpuValue)
			if got != tt.want {
				t.Errorf("updateCudaVisibleDevices(%q, %q) = %q, want %q", tt.cmd, tt.gpuValue, got, tt.want)
			}
		})
	}
}

func TestRunDescribeDeferredUpdateReportsRunnerAcknowledgmentPending(t *testing.T) {
	database := db.SetupTestDB(t)
	job := recordPinnedInventoryJob(t, database, []string{"exp-7"})
	host := installQueuedDescriptorHost(t, job)
	host.suppressAcknowledgment = true
	resetDescribeState()
	t.Cleanup(resetDescribeState)
	cmd := newDescribeTestCommand()
	if err := cmd.Flags().Set("message", "edited description"); err != nil {
		t.Fatal(err)
	}
	out := captureStdout(t, func() {
		if err := runDescribe(cmd, []string{strconv.FormatInt(job.ID, 10)}); err != nil {
			t.Fatalf("runDescribe: %v", err)
		}
	})
	if !strings.Contains(out, "update published; awaiting runner acknowledgement") {
		t.Fatalf("output did not report actual deferral cause: %q", out)
	}
	if strings.Contains(out, "not reachable") {
		t.Fatalf("reachable runner was reported unreachable: %q", out)
	}
}
