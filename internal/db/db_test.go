package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func setupRawInitSchemaDB(t *testing.T) *sql.DB {
	t.Helper()

	tmpFile, err := os.CreateTemp(t.TempDir(), "weft-db-init-*.db")
	if err != nil {
		t.Fatalf("create temp file: %v", err)
	}
	tmpFile.Close()
	t.Cleanup(func() { os.Remove(tmpFile.Name()) })

	database, err := sql.Open("sqlite", fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(30000)", tmpFile.Name()))
	if err != nil {
		t.Fatalf("open raw database: %v", err)
	}
	t.Cleanup(func() { database.Close() })
	return database
}

func TestParseCdCommand(t *testing.T) {
	tests := []struct {
		name       string
		command    string
		wantCmd    string
		wantDir    string
		wantParsed bool
	}{
		{
			name:       "simple cd with &&",
			command:    "cd /foo/bar && python train.py",
			wantCmd:    "python train.py",
			wantDir:    "/foo/bar",
			wantParsed: true,
		},
		{
			name:       "cd with tilde",
			command:    "cd ~/code/project && make build",
			wantCmd:    "make build",
			wantDir:    "~/code/project",
			wantParsed: true,
		},
		{
			name:       "cd with quoted dir",
			command:    "cd '/path/with spaces' && ./run.sh",
			wantCmd:    "./run.sh",
			wantDir:    "/path/with spaces",
			wantParsed: true,
		},
		{
			name:       "cd with double-quoted dir",
			command:    `cd "/path/with spaces" && ./run.sh`,
			wantCmd:    "./run.sh",
			wantDir:    "/path/with spaces",
			wantParsed: true,
		},
		{
			name:       "no cd prefix",
			command:    "python train.py",
			wantCmd:    "",
			wantDir:    "",
			wantParsed: false,
		},
		{
			name:       "cd without &&",
			command:    "cd /foo/bar",
			wantCmd:    "",
			wantDir:    "",
			wantParsed: false,
		},
		{
			name:       "command with && but no cd",
			command:    "make build && make test",
			wantCmd:    "",
			wantDir:    "",
			wantParsed: false,
		},
		{
			name:       "whitespace handling",
			command:    "  cd /foo/bar  &&  python train.py  ",
			wantCmd:    "python train.py",
			wantDir:    "/foo/bar",
			wantParsed: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &Job{Command: tt.command}
			gotCmd, gotDir := job.ParseCdCommand()

			if tt.wantParsed {
				if gotCmd != tt.wantCmd {
					t.Errorf("ParseCdCommand() cmd = %q, want %q", gotCmd, tt.wantCmd)
				}
				if gotDir != tt.wantDir {
					t.Errorf("ParseCdCommand() dir = %q, want %q", gotDir, tt.wantDir)
				}
			} else {
				if gotCmd != "" || gotDir != "" {
					t.Errorf("ParseCdCommand() = (%q, %q), want empty strings", gotCmd, gotDir)
				}
			}
		})
	}
}

func TestEffectiveCommand(t *testing.T) {
	tests := []struct {
		name    string
		command string
		want    string
	}{
		{
			name:    "cd pattern returns command after &&",
			command: "cd /foo && python train.py",
			want:    "python train.py",
		},
		{
			name:    "no cd pattern returns original",
			command: "python train.py",
			want:    "python train.py",
		},
		{
			name:    "export prefix is stripped",
			command: "export TMPDIR=/tmp && python train.py",
			want:    "python train.py",
		},
		{
			name:    "multiple export prefixes are stripped",
			command: "export A=1 && export B=2 && python train.py",
			want:    "python train.py",
		},
		{
			name:    "cd then export is stripped",
			command: "cd /foo && export TMPDIR=/tmp && python train.py",
			want:    "python train.py",
		},
		{
			name:    "export without && is preserved",
			command: "export FOO=bar",
			want:    "export FOO=bar",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &Job{Command: tt.command}
			got := job.EffectiveCommand()
			if got != tt.want {
				t.Errorf("EffectiveCommand() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestParseExportVars(t *testing.T) {
	tests := []struct {
		name    string
		command string
		want    []string
	}{
		{
			name:    "no exports",
			command: "python train.py",
			want:    nil,
		},
		{
			name:    "single export",
			command: "export TMPDIR=/tmp && python train.py",
			want:    []string{"TMPDIR=/tmp"},
		},
		{
			name:    "multiple exports",
			command: "export A=1 && export B=2 && python train.py",
			want:    []string{"A=1", "B=2"},
		},
		{
			name:    "cd then export",
			command: "cd /foo && export TMPDIR=/tmp && python train.py",
			want:    []string{"TMPDIR=/tmp"},
		},
		{
			name:    "export without && returns nothing",
			command: "export FOO=bar",
			want:    nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &Job{Command: tt.command}
			got := job.ParseExportVars()
			if len(got) != len(tt.want) {
				t.Errorf("ParseExportVars() = %v, want %v", got, tt.want)
				return
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Errorf("ParseExportVars()[%d] = %q, want %q", i, got[i], tt.want[i])
				}
			}
		})
	}
}

func TestEffectiveWorkingDir(t *testing.T) {
	tests := []struct {
		name       string
		command    string
		workingDir string
		want       string
	}{
		{
			name:       "cd pattern returns dir from cd",
			command:    "cd /foo && python train.py",
			workingDir: "~/original",
			want:       "/foo",
		},
		{
			name:       "no cd pattern returns workingDir",
			command:    "python train.py",
			workingDir: "~/original",
			want:       "~/original",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &Job{Command: tt.command, WorkingDir: tt.workingDir}
			got := job.EffectiveWorkingDir()
			if got != tt.want {
				t.Errorf("EffectiveWorkingDir() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestFormatDuration(t *testing.T) {
	tests := []struct {
		seconds  int64
		expected string
	}{
		{0, "0s"},
		{1, "1s"},
		{59, "59s"},
		{60, "1m"},
		{61, "1m 1s"},
		{119, "1m 59s"},
		{120, "2m"},
		{3600, "1h"},
		{3601, "1h 1s"},
		{3661, "1h 1m 1s"},
		{7200, "2h"},
		{7325, "2h 2m 5s"},
		{86400, "24h"},
	}

	for _, tt := range tests {
		t.Run(tt.expected, func(t *testing.T) {
			got := FormatDuration(tt.seconds)
			if got != tt.expected {
				t.Errorf("FormatDuration(%d) = %q, want %q", tt.seconds, got, tt.expected)
			}
		})
	}
}

func TestParseEnvPrefix(t *testing.T) {
	tests := []struct {
		name    string
		command string
		wantCmd string
		wantEnv []string
	}{
		{
			name:    "no env prefix",
			command: "python train.py",
			wantCmd: "python train.py",
			wantEnv: nil,
		},
		{
			name:    "single env var",
			command: "env CUDA_VISIBLE_DEVICES=0 python train.py",
			wantCmd: "python train.py",
			wantEnv: []string{"CUDA_VISIBLE_DEVICES=0"},
		},
		{
			name:    "multiple env vars",
			command: "env CUDA_VISIBLE_DEVICES=0 FOO=bar python train.py",
			wantCmd: "python train.py",
			wantEnv: []string{"CUDA_VISIBLE_DEVICES=0", "FOO=bar"},
		},
		{
			name:    "env without vars",
			command: "env python train.py",
			wantCmd: "env python train.py",
			wantEnv: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotCmd, gotEnv := ParseEnvPrefix(tt.command)
			if gotCmd != tt.wantCmd {
				t.Errorf("ParseEnvPrefix() cmd = %q, want %q", gotCmd, tt.wantCmd)
			}
			if len(gotEnv) != len(tt.wantEnv) {
				t.Errorf("ParseEnvPrefix() env = %v, want %v", gotEnv, tt.wantEnv)
				return
			}
			for i := range gotEnv {
				if gotEnv[i] != tt.wantEnv[i] {
					t.Errorf("ParseEnvPrefix() env[%d] = %q, want %q", i, gotEnv[i], tt.wantEnv[i])
				}
			}
		})
	}
}

func TestGetGPU(t *testing.T) {
	tests := []struct {
		name    string
		command string
		want    string
	}{
		{
			name:    "no GPU",
			command: "python train.py",
			want:    "",
		},
		{
			name:    "env prefix",
			command: "env CUDA_VISIBLE_DEVICES=0 python train.py",
			want:    "0",
		},
		{
			name:    "export prefix",
			command: "export CUDA_VISIBLE_DEVICES=1 && python train.py",
			want:    "1",
		},
		{
			name:    "cd then env",
			command: "cd /foo && env CUDA_VISIBLE_DEVICES=2 python train.py",
			want:    "2",
		},
		{
			name:    "cd then export",
			command: "cd /foo && export CUDA_VISIBLE_DEVICES=3 && python train.py",
			want:    "3",
		},
		{
			name:    "inline assignment",
			command: "CUDA_VISIBLE_DEVICES=4 python train.py",
			want:    "4",
		},
		{
			name:    "multiple GPUs",
			command: "env CUDA_VISIBLE_DEVICES=0,1,2 python train.py",
			want:    "0,1,2",
		},
		{
			name:    "quoted empty inline is no device",
			command: `CUDA_VISIBLE_DEVICES="" python train.py`,
			want:    "",
		},
		{
			name:    "quoted empty export is no device",
			command: `export CUDA_VISIBLE_DEVICES="" && python train.py`,
			want:    "",
		},
		{
			name:    "cd then export quoted empty is no device",
			command: `cd /foo && export CUDA_VISIBLE_DEVICES='' && python train.py`,
			want:    "",
		},
		{
			name:    "cd then env quoted device",
			command: `cd /foo && env CUDA_VISIBLE_DEVICES="7" python train.py`,
			want:    "7",
		},
		{
			name:    "export quoted device",
			command: `export CUDA_VISIBLE_DEVICES="2" && python train.py`,
			want:    "2",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &Job{Command: tt.command}
			got := job.GetGPU()
			if got != tt.want {
				t.Errorf("GetGPU() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestParseGPUFromCommandString(t *testing.T) {
	tests := []struct {
		name    string
		command string
		want    string
	}{
		{"no GPU", "python train.py", ""},
		{"env prefix", "env CUDA_VISIBLE_DEVICES=0 python train.py", "0"},
		{"inline assignment", "CUDA_VISIBLE_DEVICES=4 python train.py", "4"},
		{"multiple GPUs", "env CUDA_VISIBLE_DEVICES=0,1,2 python train.py", "0,1,2"},
		{"other env vars only", "env FOO=bar python train.py", ""},
		{"quoted empty double", `CUDA_VISIBLE_DEVICES="" python train.py`, ""},
		{"quoted empty single", `CUDA_VISIBLE_DEVICES='' python train.py`, ""},
		{"quoted device double", `CUDA_VISIBLE_DEVICES="0" python train.py`, "0"},
		{"quoted device list single", `CUDA_VISIBLE_DEVICES='0,1' python train.py`, "0,1"},
		{"env prefix quoted empty", `env CUDA_VISIBLE_DEVICES="" python train.py`, ""},
		{"env prefix quoted uuid", `env CUDA_VISIBLE_DEVICES="GPU-abcdef12-3456" python train.py`, "GPU-abcdef12-3456"},
		{"dynamic value stays raw", `CUDA_VISIBLE_DEVICES="$CV_LIST" python train.py`, `"$CV_LIST"`},
		{"escaped value stays raw", `CUDA_VISIBLE_DEVICES="0\1" python train.py`, `"0\1"`},
		{"unbalanced trailing quote stays raw", `CUDA_VISIBLE_DEVICES="0 python train.py`, `"0`},
		{"embedded double quote stays raw", `CUDA_VISIBLE_DEVICES="0"1" python train.py`, `"0"1"`},
		{"embedded single quote stays raw", `CUDA_VISIBLE_DEVICES='0'1' python train.py`, `'0'1'`},
		{"python string literal not inferred", `python -c 'print("CUDA_VISIBLE_DEVICES=0")'`, ""},
		{"leading comment not inferred", "# CUDA_VISIBLE_DEVICES=7 tune hyperparams\npython train.py", ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ParseGPUFromCommandString(tt.command)
			if got != tt.want {
				t.Errorf("ParseGPUFromCommandString(%q) = %q, want %q", tt.command, got, tt.want)
			}
		})
	}
}

func TestRecordQueuedAutoPopulatesGPU(t *testing.T) {
	database := SetupTestDB(t)

	// Insert a job with CUDA_VISIBLE_DEVICES in the command but no explicit GPU
	jobID, err := RecordQueuedWithGPU(database, "hostA", "/tmp", "CUDA_VISIBLE_DEVICES=0 python train.py", "test", "")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}

	if job.GPU != "0" {
		t.Errorf("GPU = %q, want %q", job.GPU, "0")
	}
}

func TestRecordDraftAutoPopulatesGPU(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordDraftJob(database, "hostA", "/tmp", "env CUDA_VISIBLE_DEVICES=1,2 python train.py", "test", "", "")
	if err != nil {
		t.Fatalf("record draft: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}

	if job.GPU != "1,2" {
		t.Errorf("GPU = %q, want %q", job.GPU, "1,2")
	}
}

// An explicitly empty shell assignment is a CPU job, not a physical GPU ID.
func TestRecordQueuedQuotedEmptyCUDAVisibleDevicesStoresNoDevice(t *testing.T) {
	for _, tt := range []struct {
		name    string
		command string
	}{
		{"double quoted empty", `CUDA_VISIBLE_DEVICES="" python train.py`},
		{"single quoted empty", `CUDA_VISIBLE_DEVICES='' python train.py`},
		{"env prefix quoted empty", `env CUDA_VISIBLE_DEVICES="" python train.py`},
		{"export prefix quoted empty", `export CUDA_VISIBLE_DEVICES="" && python train.py`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			database := SetupTestDB(t)

			jobID, err := RecordQueuedWithGPU(database, "hostA", t.TempDir(), tt.command, "quoted-empty regression", "")
			if err != nil {
				t.Fatalf("record queued: %v", err)
			}

			job, err := GetJobByID(database, jobID)
			if err != nil {
				t.Fatalf("get job: %v", err)
			}

			if job.GPU != "" {
				t.Errorf("jobs.gpu = %q, want empty (quoted-empty shell value is not a device)", job.GPU)
			}
			if got := job.GetGPU(); got != "" {
				t.Errorf("GetGPU() = %q, want empty", got)
			}
			if job.UsesGPU() {
				t.Error("UsesGPU() = true, want false: an explicitly empty CUDA_VISIBLE_DEVICES is a CPU job")
			}
		})
	}
}

// Same quoted-empty regression through the draft insertion path.
func TestRecordDraftQuotedEmptyCUDAVisibleDevicesStoresNoDevice(t *testing.T) {
	command := `env CUDA_VISIBLE_DEVICES="" python train.py`
	database := SetupTestDB(t)

	jobID, err := RecordDraftJob(database, "hostA", t.TempDir(), command, "quoted-empty draft regression", "", "")
	if err != nil {
		t.Fatalf("record draft: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}

	if job.GPU != "" {
		t.Errorf("jobs.gpu = %q, want empty (quoted-empty shell value is not a device)", job.GPU)
	}
	if got := job.GetGPU(); got != "" {
		t.Errorf("GetGPU() = %q, want empty", got)
	}
	if job.UsesGPU() {
		t.Error("UsesGPU() = true, want false: an explicitly empty CUDA_VISIBLE_DEVICES is a CPU job")
	}
}

// Nonempty shell literals retain the selected device, list, or UUID.
func TestRecordQueuedQuotedCUDAVisibleDevicesRetainValue(t *testing.T) {
	for _, tt := range []struct {
		name          string
		command       string
		wantStored    string
		wantEffective string
		wantUsesGPU   bool
	}{
		{"double quoted device", `CUDA_VISIBLE_DEVICES="0" python train.py`, "0", "0", true},
		{"single quoted device list", `CUDA_VISIBLE_DEVICES='0,1' python train.py`, "0,1", "0,1", true},
		{"env prefix quoted uuid", `env CUDA_VISIBLE_DEVICES="GPU-abcdef12-3456" python train.py`, "GPU-abcdef12-3456", "GPU-abcdef12-3456", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			database := SetupTestDB(t)

			jobID, err := RecordQueuedWithGPU(database, "hostA", t.TempDir(), tt.command, "quoted-device regression", "")
			if err != nil {
				t.Fatalf("record queued: %v", err)
			}

			job, err := GetJobByID(database, jobID)
			if err != nil {
				t.Fatalf("get job: %v", err)
			}

			if job.GPU != tt.wantStored {
				t.Errorf("jobs.gpu = %q, want %q", job.GPU, tt.wantStored)
			}
			if got := job.GetGPU(); got != tt.wantEffective {
				t.Errorf("GetGPU() = %q, want %q", got, tt.wantEffective)
			}
			if job.UsesGPU() != tt.wantUsesGPU {
				t.Errorf("UsesGPU() = %v, want %v", job.UsesGPU(), tt.wantUsesGPU)
			}
		})
	}
}

// Dynamic values must not be silently turned into a confirmed-empty CPU
// requirement, and nothing is evaluated: the raw text is preserved verbatim,
// so the job still counts as GPU-associated.
func TestRecordQueuedDynamicCUDAVisibleDevicesStaysRaw(t *testing.T) {
	command := `CUDA_VISIBLE_DEVICES="$CV_LIST" python train.py`
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "hostA", t.TempDir(), command, "dynamic regression", "")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}

	if job.GPU != `"$CV_LIST"` {
		t.Errorf("jobs.gpu = %q, want raw %q (dynamic value is preserved, not evaluated or dropped)", job.GPU, `"$CV_LIST"`)
	}
	if got := job.GetGPU(); got != `"$CV_LIST"` {
		t.Errorf("GetGPU() = %q, want raw %q", got, `"$CV_LIST"`)
	}
	if !job.UsesGPU() {
		t.Error("UsesGPU() = false, want true: an undecodable dynamic value must not silently become a confirmed-empty CPU requirement")
	}
}

// CUDA_VISIBLE_DEVICES text that is shell data rather than an assignment —
// inside a quoted Python program or a leading comment — must not be inferred
// as a GPU request.
func TestRecordQueuedNoGPUInferredFromNonAssignmentText(t *testing.T) {
	for _, tt := range []struct {
		name    string
		command string
	}{
		{"python string literal", `python -c 'print("CUDA_VISIBLE_DEVICES=0")'`},
		{"leading comment", "# CUDA_VISIBLE_DEVICES=7 tune hyperparams\npython train.py"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			database := SetupTestDB(t)

			jobID, err := RecordQueuedWithGPU(database, "hostA", t.TempDir(), tt.command, "negative control", "")
			if err != nil {
				t.Fatalf("record queued: %v", err)
			}

			job, err := GetJobByID(database, jobID)
			if err != nil {
				t.Fatalf("get job: %v", err)
			}

			if job.GPU != "" {
				t.Errorf("jobs.gpu = %q, want empty: %s must not imply a GPU device", job.GPU, tt.name)
			}
			if got := job.GetGPU(); got != "" {
				t.Errorf("GetGPU() = %q, want empty", got)
			}
			if job.UsesGPU() {
				t.Errorf("UsesGPU() = true, want false: %s must not imply a GPU request", tt.name)
			}
		})
	}
}

// --env values arrive as shell argv: the shell already removed one layer of
// quoting, so an argv value containing quote characters is an intentional
// literal value and must not be decoded a second time.
func TestGetGPUEnvVarValuesAreNotDoubleDecoded(t *testing.T) {
	job := &Job{EnvVars: []string{`CUDA_VISIBLE_DEVICES="0"`}}
	if got := job.GetGPU(); got != `"0"` {
		t.Errorf("GetGPU() = %q, want the literal argv value %q", got, `"0"`)
	}

	job = &Job{EnvVars: []string{"CUDA_VISIBLE_DEVICES="}}
	if got := job.GetGPU(); got != "" {
		t.Errorf("GetGPU() = %q, want empty for a real empty argv value", got)
	}
}

func TestRecordDraftPreservesIntentUntilActivation(t *testing.T) {
	for _, host := range []string{"", "host-alpha"} {
		t.Run("host="+host, func(t *testing.T) {
			database := SetupTestDB(t)
			jobID, err := RecordDraftJob(database, host, t.TempDir(), "true", "draft", "", "")
			if err != nil {
				t.Fatal(err)
			}
			job, err := GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if got := job.EffectiveStatus(); got != StatusDraft {
				t.Fatalf("new draft status = %q, want %q", got, StatusDraft)
			}
			if err := RequeueByID(database, jobID); err != nil {
				t.Fatal(err)
			}
			job, err = GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if got := job.EffectiveStatus(); got != StatusQueued {
				t.Fatalf("activated draft status = %q, want %q", got, StatusQueued)
			}
		})
	}
}

func TestRecordQueuedExplicitGPUNotOverridden(t *testing.T) {
	database := SetupTestDB(t)

	// Explicit GPU should not be overridden by command parsing
	jobID, err := RecordQueuedWithGPU(database, "hostA", "/tmp", "CUDA_VISIBLE_DEVICES=0 python train.py", "test", "3")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}

	if job.GPU != "3" {
		t.Errorf("GPU = %q, want %q (explicit GPU should not be overridden)", job.GPU, "3")
	}
}

func TestRecordUnplacedJob(t *testing.T) {
	database := SetupTestDB(t)

	// An unplaced job is a queued job with host=""
	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "GPU training", "")
	if err != nil {
		t.Fatalf("record unplaced: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}

	if job.Status != StatusQueued {
		t.Errorf("Status = %q, want %q", job.Status, StatusQueued)
	}
	if job.Host != "" {
		t.Errorf("Host = %q, want empty", job.Host)
	}
	if job.Command != "python train.py" {
		t.Errorf("Command = %q, want %q", job.Command, "python train.py")
	}
	if job.Description != "GPU training" {
		t.Errorf("Description = %q, want %q", job.Description, "GPU training")
	}
	if job.WorkingDir != "/tmp/project" {
		t.Errorf("WorkingDir = %q, want %q", job.WorkingDir, "/tmp/project")
	}
}

func TestRecordQueuedNormalizesRelativeWorkingDir(t *testing.T) {
	database := SetupTestDB(t)

	root := t.TempDir()
	subdir := filepath.Join(root, "project")
	t.Chdir(root)

	jobID, err := RecordQueuedWithGPU(database, "hostA", "./project", "python train.py", "test", "")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}

	if job.WorkingDir != subdir {
		t.Fatalf("WorkingDir = %q, want %q", job.WorkingDir, subdir)
	}
}

func TestAssignJobHost(t *testing.T) {
	database := SetupTestDB(t)

	// Create an unplaced job (queued with host="")
	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "GPU training", "")
	if err != nil {
		t.Fatalf("record unplaced: %v", err)
	}

	// Assign a host
	assigned, err := AssignJobHost(database, jobID, "host-beta")
	if err != nil {
		t.Fatalf("assign: %v", err)
	}
	if !assigned {
		t.Error("expected assignment to succeed")
	}

	// Verify job now has host
	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Status != StatusQueued {
		t.Errorf("Status = %q, want %q", job.Status, StatusQueued)
	}
	if job.Host != "host-beta" {
		t.Errorf("Host = %q, want %q", job.Host, "host-beta")
	}

	// Second assignment should be a no-op (host already set)
	assigned, err = AssignJobHost(database, jobID, "host-alpha")
	if err != nil {
		t.Fatalf("second assign: %v", err)
	}
	if assigned {
		t.Error("second assignment should fail (host already set)")
	}

	// Host should remain host-beta
	job, err = GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job after second assign: %v", err)
	}
	if job.Host != "host-beta" {
		t.Errorf("Host = %q, want %q (should not change)", job.Host, "host-beta")
	}
}

func TestAssignJobHost_FailedJob(t *testing.T) {
	queued := StatusQueued
	tests := []struct {
		name         string
		pending      *string
		wantAssigned bool
	}{
		{"with pending_status=queued", &queued, true},
		{"without pending_status", nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			database := SetupTestDB(t)

			// Create an unplaced job, give it an attempt, then fail it.
			jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "GPU training", "")
			if err != nil {
				t.Fatalf("record unplaced: %v", err)
			}
			// Create an attempt and mark it failed.
			if _, err := CreateAttempt(database, jobID, "", nil, StatusQueued); err != nil {
				t.Fatalf("create attempt: %v", err)
			}
			if err := CloseAttempt(database, jobID, StatusFailed, nil, 1000); err != nil {
				t.Fatalf("close attempt: %v", err)
			}
			// Clear requested_status so the view derives status from the attempt.
			if _, err := database.Exec(`UPDATE jobs SET requested_status = NULL WHERE id = ?`, jobID); err != nil {
				t.Fatalf("clear requested_status: %v", err)
			}
			if tt.pending != nil {
				if err := SetPendingStatus(database, jobID, *tt.pending); err != nil {
					t.Fatalf("set pending: %v", err)
				}
			}

			assigned, err := AssignJobHost(database, jobID, "host-beta")
			if err != nil {
				t.Fatalf("assign: %v", err)
			}
			if assigned != tt.wantAssigned {
				t.Errorf("assigned = %v, want %v", assigned, tt.wantAssigned)
			}

			if tt.wantAssigned {
				job, err := GetJobByID(database, jobID)
				if err != nil {
					t.Fatalf("get job: %v", err)
				}
				if job.Host != "host-beta" {
					t.Errorf("Host = %q, want %q", job.Host, "host-beta")
				}
			}
		})
	}
}

func TestListUnplacedJobs(t *testing.T) {
	database := SetupTestDB(t)

	// Create an unplaced job (queued, host="")
	unplacedID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "unplaced", "")
	if err != nil {
		t.Fatalf("record unplaced: %v", err)
	}

	// Create a placed job (queued, host="host-beta")
	_, err = RecordQueuedWithGPU(database, "host-beta", "/tmp/project", "echo hello", "placed", "")
	if err != nil {
		t.Fatalf("record placed: %v", err)
	}

	jobs, err := ListUnplacedJobs(context.Background(), database)
	if err != nil {
		t.Fatalf("list unplaced: %v", err)
	}

	if len(jobs) != 1 {
		t.Fatalf("expected 1 unplaced job, got %d", len(jobs))
	}
	if jobs[0].ID != unplacedID {
		t.Errorf("expected job ID %d, got %d", unplacedID, jobs[0].ID)
	}
	if jobs[0].Host != "" {
		t.Errorf("expected empty host, got %q", jobs[0].Host)
	}
}

// TestListUnplacedJobsIncludesPendingPlacement verifies that fresh unplaced
// jobs with requested_status='pending_placement' (the transient state
// orchestration.markJobsPendingPlacement applies during a relaunch pass) are
// still returned. Excluding them previously made the relaunch path
// structurally blind to the jobs it was invoked for.
func TestListUnplacedJobsIncludesPendingPlacement(t *testing.T) {
	database := SetupTestDB(t)

	queuedID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}
	pendingID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "pending", "")
	if err != nil {
		t.Fatalf("record pending: %v", err)
	}
	if err := SetPendingStatus(database, pendingID, StatusPendingPlacement); err != nil {
		t.Fatalf("mark pending_placement: %v", err)
	}

	jobs, err := ListUnplacedJobs(context.Background(), database)
	if err != nil {
		t.Fatalf("list unplaced: %v", err)
	}
	ids := make(map[int64]bool, len(jobs))
	for _, j := range jobs {
		ids[j.ID] = true
	}
	if !ids[queuedID] {
		t.Errorf("queued job %d missing from ListUnplacedJobs", queuedID)
	}
	if !ids[pendingID] {
		t.Errorf("pending_placement job %d missing from ListUnplacedJobs", pendingID)
	}
}

func TestListUnplacedJobsExcludesAssignedCloudJobs(t *testing.T) {
	database := SetupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "cloud assigned", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	jobs, err := ListUnplacedJobs(context.Background(), database)
	if err != nil {
		t.Fatalf("ListUnplacedJobs: %v", err)
	}
	if len(jobs) != 0 {
		t.Fatalf("expected no unplaced jobs, got %d", len(jobs))
	}
}

func TestListUnplacedJobsExcludesOpenAttemptsOnRunningInstances(t *testing.T) {
	database := SetupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "open attempt", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	jobs, err := ListUnplacedJobs(context.Background(), database)
	if err != nil {
		t.Fatalf("ListUnplacedJobs: %v", err)
	}
	if len(jobs) != 0 {
		t.Fatalf("expected no unplaced jobs, got %d", len(jobs))
	}
}

func TestListUnplacedJobsIncludesJobsResetFromTerminalInstances(t *testing.T) {
	database := SetupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "stale open attempt", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := NormalizeTerminalLaunchJobs(database, instanceID); err != nil {
		t.Fatalf("NormalizeTerminalLaunchJobs: %v", err)
	}

	jobs, err := ListUnplacedJobs(context.Background(), database)
	if err != nil {
		t.Fatalf("ListUnplacedJobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("expected 1 unplaced job, got %d", len(jobs))
	}
	if jobs[0].ID != jobID {
		t.Fatalf("expected job ID %d, got %d", jobID, jobs[0].ID)
	}
}

func TestListUnplacedJobsIncludesLatestOrphanedRentalAttempt(t *testing.T) {
	database := SetupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX 3080",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := EnsureRentalExecutionTarget(database, instanceID); err != nil {
		t.Fatalf("EnsureRentalExecutionTarget: %v", err)
	}

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "orphaned rental", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	now := time.Now().Unix()
	if _, err := database.Exec(`UPDATE job_attempts
		SET status = ?, end_time = ?, cloud_outcome = ?
		WHERE job_id = ?`,
		StatusCanceled, now, AttemptOutcomeOrphaned, jobID); err != nil {
		t.Fatalf("mark orphaned attempt: %v", err)
	}
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusQueued, jobID); err != nil {
		t.Fatalf("set requested status: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != StatusQueued {
		t.Fatalf("status = %q, want %q", job.Status, StatusQueued)
	}
	if got := job.TargetKind(); got != JobTargetUnplaced {
		t.Fatalf("target kind = %q, want %q", got, JobTargetUnplaced)
	}

	jobs, err := ListUnplacedJobs(context.Background(), database)
	if err != nil {
		t.Fatalf("ListUnplacedJobs: %v", err)
	}
	if len(jobs) != 1 || jobs[0].ID != jobID {
		t.Fatalf("ListUnplacedJobs = %#v, want only job %d", jobs, jobID)
	}
}

func TestJobStatusViewTargetKind(t *testing.T) {
	database := SetupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	// Job with cloud instance should be rental_instance
	var targetKind string
	err = database.QueryRow(`SELECT effective_target_kind FROM job_status WHERE id = ?`, jobID).Scan(&targetKind)
	if err != nil {
		t.Fatalf("QueryRow(job_status): %v", err)
	}
	if targetKind != string(JobTargetRentalInstance) {
		t.Fatalf("effective_target_kind = %q, want %q", targetKind, JobTargetRentalInstance)
	}

	// Unplaced job
	unplacedID, err := RecordQueuedWithGPU(database, "", "/tmp/project2", "python eval.py", "unplaced", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU unplaced: %v", err)
	}
	err = database.QueryRow(`SELECT effective_target_kind FROM job_status WHERE id = ?`, unplacedID).Scan(&targetKind)
	if err != nil {
		t.Fatalf("QueryRow(job_status unplaced): %v", err)
	}
	if targetKind != string(JobTargetUnplaced) {
		t.Fatalf("effective_target_kind = %q, want %q", targetKind, JobTargetUnplaced)
	}
}

func TestJobStatusViewTargetKind_PlannedLaunchIsUnplaced(t *testing.T) {
	database := SetupTestDB(t)

	// A launch that never progressed past "planned" should not claim jobs.
	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusPlanned,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	var targetKind string
	err = database.QueryRow(`SELECT effective_target_kind FROM job_status WHERE id = ?`, jobID).Scan(&targetKind)
	if err != nil {
		t.Fatalf("QueryRow: %v", err)
	}
	if targetKind != string(JobTargetUnplaced) {
		t.Fatalf("effective_target_kind = %q, want %q (planned launch should not claim jobs)", targetKind, JobTargetUnplaced)
	}

	// The job should appear in ListUnplacedJobs.
	jobs, err := ListUnplacedJobs(context.Background(), database)
	if err != nil {
		t.Fatalf("ListUnplacedJobs: %v", err)
	}
	found := false
	for _, j := range jobs {
		if j.ID == jobID {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("job %d not found in ListUnplacedJobs (launch is planned)", jobID)
	}
}

func TestJobStatusViewTargetKind_FailedLaunchIsUnplaced(t *testing.T) {
	database := SetupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	// Transition launch to failed — job should become unplaced in the view.
	if err := UpdateLaunchStatus(database, instanceID, LaunchStatusFailed, TerminationReasonInfraFailure, "test failure"); err != nil {
		t.Fatalf("UpdateLaunchStatus: %v", err)
	}

	var targetKind string
	err = database.QueryRow(`SELECT effective_target_kind FROM job_status WHERE id = ?`, jobID).Scan(&targetKind)
	if err != nil {
		t.Fatalf("QueryRow: %v", err)
	}
	if targetKind != string(JobTargetUnplaced) {
		t.Fatalf("effective_target_kind = %q, want %q (failed launch should not claim jobs)", targetKind, JobTargetUnplaced)
	}
}

func TestSetJobLaunchID_RejectsActiveClaimReturnsError(t *testing.T) {
	database := SetupTestDB(t)

	// Create a running launch and assign a job to it.
	instanceA, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch A: %v", err)
	}
	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceA); err != nil {
		t.Fatalf("SetJobLaunchID (first claim): %v", err)
	}

	// A second launch trying to claim the same job should get ErrJobAlreadyClaimed.
	instanceB, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusPlanned,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch B: %v", err)
	}
	err = SetJobLaunchID(database, jobID, instanceB)
	if !errors.Is(err, ErrJobAlreadyClaimed) {
		t.Fatalf("expected ErrJobAlreadyClaimed, got: %v", err)
	}
}

func TestSetJobLaunchID_IgnoresAbandonedActiveClaim(t *testing.T) {
	database := SetupTestDB(t)

	instanceA, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch A: %v", err)
	}
	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceA); err != nil {
		t.Fatalf("SetJobLaunchID (first claim): %v", err)
	}
	attemptA, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatalf("GetLatestAttemptID: %v", err)
	}
	if err := AbandonAttempt(database, attemptA, AttemptAbandonedMoveTargetAccepted, nil); err != nil {
		t.Fatalf("AbandonAttempt: %v", err)
	}

	instanceB, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusPlanned,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch B: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceB); err != nil {
		t.Fatalf("SetJobLaunchID (reclaim from abandoned active claim): %v", err)
	}

	var launchID sql.NullInt64
	err = database.QueryRow(`SELECT launch_id FROM job_attempts WHERE job_id = ? AND end_time IS NULL AND abandoned_at IS NULL ORDER BY attempt_number DESC LIMIT 1`, jobID).Scan(&launchID)
	if err != nil {
		t.Fatalf("QueryRow: %v", err)
	}
	if !launchID.Valid || launchID.Int64 != instanceB {
		t.Fatalf("launch_id = %v, want %d", launchID, instanceB)
	}
}

func TestSetJobLaunchID_AllowsReclaimFromStaleLaunch(t *testing.T) {
	database := SetupTestDB(t)

	// Create a planned (stale) launch and assign a job to it.
	instanceA, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusPlanned,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch A: %v", err)
	}
	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceA); err != nil {
		t.Fatalf("SetJobLaunchID (first): %v", err)
	}

	// A second launch should be able to reclaim since instanceA is planned (not active).
	instanceB, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusPlanned,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch B: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceB); err != nil {
		t.Fatalf("SetJobLaunchID (reclaim from stale): %v", err)
	}

	// Verify the job is now assigned to instanceB.
	var launchID sql.NullInt64
	err = database.QueryRow(`SELECT launch_id FROM job_attempts WHERE job_id = ? AND end_time IS NULL ORDER BY attempt_number DESC LIMIT 1`, jobID).Scan(&launchID)
	if err != nil {
		t.Fatalf("QueryRow: %v", err)
	}
	if !launchID.Valid || launchID.Int64 != instanceB {
		t.Fatalf("launch_id = %v, want %d", launchID, instanceB)
	}
}

func TestListUnplacedJobsIncludesHostlessQueued(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "hostless queued", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}

	jobs, err := ListUnplacedJobs(context.Background(), database)
	if err != nil {
		t.Fatalf("list unplaced: %v", err)
	}

	if len(jobs) != 1 {
		t.Fatalf("expected 1 unplaced job, got %d", len(jobs))
	}
	if jobs[0].ID != jobID {
		t.Fatalf("expected job ID %d, got %d", jobID, jobs[0].ID)
	}
	if jobs[0].EffectiveStatus() != StatusQueued {
		t.Fatalf("effective status = %q, want %q", jobs[0].EffectiveStatus(), StatusQueued)
	}
}

func TestSetJobPlacementReasonsRoundTrip(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "unplaced", "")
	if err != nil {
		t.Fatalf("record unplaced: %v", err)
	}
	reasons := []string{"no local host matched gpu-class=L40s, gpu-mem>=20GB", "2 hosts: no L40s GPU"}
	if err := SetJobPlacementReasons(database, jobID, reasons); err != nil {
		t.Fatalf("SetJobPlacementReasons: %v", err)
	}

	jobs, err := ListUnplacedJobs(context.Background(), database)
	if err != nil {
		t.Fatalf("ListUnplacedJobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("expected 1 unplaced job, got %d", len(jobs))
	}
	if got := jobs[0].PlacementReasons; strings.Join(got, "\n") != strings.Join(reasons, "\n") {
		t.Fatalf("placement reasons = %v, want %v", got, reasons)
	}
}

func TestSetJobPlacementBlockedRoundTrip(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "unplaced", "")
	if err != nil {
		t.Fatalf("record unplaced: %v", err)
	}
	encoded := `{"summary":"no rental headroom","launch":"no rental headroom","reuse":[{"instance":"wi1023","reason":"disk insufficient"}]}`
	if err := SetJobPlacementBlocked(database, jobID, encoded); err != nil {
		t.Fatalf("SetJobPlacementBlocked: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.PlacementBlockedJSON != encoded {
		t.Fatalf("PlacementBlockedJSON = %q, want %q", job.PlacementBlockedJSON, encoded)
	}

	// An empty string clears the column.
	if err := SetJobPlacementBlocked(database, jobID, ""); err != nil {
		t.Fatalf("SetJobPlacementBlocked clear: %v", err)
	}
	job, err = GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID after clear: %v", err)
	}
	if job.PlacementBlockedJSON != "" {
		t.Fatalf("PlacementBlockedJSON after clear = %q, want empty", job.PlacementBlockedJSON)
	}
}

func TestMoveQueuedJobToUnplaced(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "host-beta", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}
	if err := UpdateLastSyncedStatus(database, jobID, StatusQueued); err != nil {
		t.Fatalf("set last synced status: %v", err)
	}
	if err := SetQueuedAtNow(database, jobID); err != nil {
		t.Fatalf("set queued_at: %v", err)
	}

	if err := MoveQueuedJobToUnplaced(database, jobID); err != nil {
		t.Fatalf("MoveQueuedJobToUnplaced: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Host != "" {
		t.Errorf("Host = %q, want empty", job.Host)
	}
	if job.Status != StatusQueued {
		t.Errorf("Status = %q, want %q", job.Status, StatusQueued)
	}
	if job.LastSyncedStatus != "" {
		t.Errorf("LastSyncedStatus = %q, want empty", job.LastSyncedStatus)
	}
	if job.QueuedAt != 0 {
		t.Errorf("QueuedAt = %d, want 0", job.QueuedAt)
	}
	if !job.HasTag(TagCloud) {
		t.Errorf("expected cloud tag after move to unplaced, got %v", job.Tags)
	}
	if got := strings.Join(job.PlacementReasons, "\n"); got != "manually moved to unplaced queue" {
		t.Errorf("PlacementReasons = %v, want manual unplaced reason", job.PlacementReasons)
	}
}

func TestMoveQueuedJobToUnplaced_FreshQueuedHostAttemptOverTerminalHistory(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "cool100", "/tmp/project", "python train.py", "completed but requeued", "")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}
	end := time.Now().Unix()
	if err := CloseAttempt(database, jobID, StatusCompleted, intPtr(0), end); err != nil {
		t.Fatalf("CloseAttempt: %v", err)
	}
	if _, err := CreateAttempt(database, jobID, "cool100", nil, StatusQueued); err != nil {
		t.Fatalf("CreateAttempt retry: %v", err)
	}
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusQueued, jobID); err != nil {
		t.Fatalf("set requested_status queued: %v", err)
	}
	before, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID before: %v", err)
	}
	if before.EffectiveStatus() != StatusQueued || before.Host != "cool100" {
		t.Fatalf("setup job status/host = %q/%q, want queued/cool100", before.EffectiveStatus(), before.Host)
	}

	if err := MoveQueuedJobToUnplaced(database, jobID); err != nil {
		t.Fatalf("MoveQueuedJobToUnplaced: %v", err)
	}

	after, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID after: %v", err)
	}
	if after.EffectiveStatus() != StatusQueued {
		t.Fatalf("status = %q, want queued", after.EffectiveStatus())
	}
	if after.Host != "" {
		t.Fatalf("host = %q, want empty", after.Host)
	}
	if after.LatestRunID == nil {
		t.Fatal("LatestRunID is nil, want fresh unplaced attempt")
	}

	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("attempt count = %d, want 2", attempts)
	}
}

func TestJobPriorityPersistsAndOrdersQueuedJobs(t *testing.T) {
	database := SetupTestDB(t)

	normalID, err := RecordQueued(database, "host-beta", "/tmp/project", "python normal.py", "normal")
	if err != nil {
		t.Fatalf("record normal: %v", err)
	}
	priorityID, err := RecordQueued(database, "host-beta", "/tmp/project", "python priority.py", "priority")
	if err != nil {
		t.Fatalf("record priority: %v", err)
	}
	if err := SetJobPriority(database, priorityID, 1); err != nil {
		t.Fatalf("SetJobPriority: %v", err)
	}

	job, err := GetJobByID(database, priorityID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Priority != 1 {
		t.Fatalf("Priority = %d, want 1", job.Priority)
	}

	jobs, err := ListQueued(database, "host-beta")
	if err != nil {
		t.Fatalf("ListQueued: %v", err)
	}
	if len(jobs) != 2 {
		t.Fatalf("queued jobs = %d, want 2", len(jobs))
	}
	if jobs[0].ID != priorityID || jobs[1].ID != normalID {
		t.Fatalf("queued order = [%d %d], want [%d %d]", jobs[0].ID, jobs[1].ID, priorityID, normalID)
	}
}

func TestMoveQueuedJobToUnplacedKeepsInventoryTag(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "host-beta", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}
	if err := SetJobTags(database, jobID, []string{TagInventory}); err != nil {
		t.Fatalf("set inventory tag: %v", err)
	}

	if err := MoveQueuedJobToUnplaced(database, jobID); err != nil {
		t.Fatalf("MoveQueuedJobToUnplaced: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if !job.HasTag(TagInventory) {
		t.Fatalf("expected inventory tag to remain, got %v", job.Tags)
	}
	if job.HasTag(TagRental) {
		t.Fatalf("inventory job should not gain rental tag, got %v", job.Tags)
	}
}

func TestMoveQueuedJobToUnplacedWithReason(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "host-beta", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}

	reason := "re-placed from host-beta: source sync wedged (host filesystem unresponsive)"
	if err := MoveQueuedJobToUnplacedWithReason(database, jobID, reason); err != nil {
		t.Fatalf("MoveQueuedJobToUnplacedWithReason: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Host != "" {
		t.Errorf("Host = %q, want empty", job.Host)
	}
	if job.HasTag(TagRental) {
		t.Errorf("neutral move must not promote an on-prem job to rental, got %v", job.Tags)
	}
	if got := strings.Join(job.PlacementReasons, "\n"); got != reason {
		t.Errorf("PlacementReasons = %v, want %q", job.PlacementReasons, reason)
	}
}

func TestMoveQueuedJobToUnplacedAbandonsOpenMoveIntent(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "host-beta", "/tmp/project", "python train.py", "queued", "A100")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}
	target, err := CreateLaunch(database, &Launch{Status: LaunchStatusLaunching})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	intent, err := CreateMoveIntent(database, CreateMoveIntentParams{
		JobID:          jobID,
		TargetKind:     MoveTargetNew,
		TargetLaunchID: &target,
	})
	if err != nil {
		t.Fatalf("CreateMoveIntent: %v", err)
	}
	targetAttemptID, err := CreateMoveTargetAttempt(database, intent.ID, jobID, "", &target, StatusQueued)
	if err != nil {
		t.Fatalf("CreateMoveTargetAttempt: %v", err)
	}

	if err := MoveQueuedJobToUnplaced(database, jobID); err != nil {
		t.Fatalf("MoveQueuedJobToUnplaced: %v", err)
	}

	got, err := GetMoveIntent(database, intent.ID)
	if err != nil {
		t.Fatalf("GetMoveIntent: %v", err)
	}
	if got.State != MoveIntentStateCanceled {
		t.Fatalf("intent state = %s, want canceled", got.State)
	}
	if got.Resolution != "job unplaced; move abandoned" {
		t.Fatalf("resolution = %q, want unplace reason", got.Resolution)
	}
	var abandonedReason string
	if err := database.QueryRow(`SELECT COALESCE(abandoned_reason, '') FROM job_attempts WHERE id = ?`, targetAttemptID).Scan(&abandonedReason); err != nil {
		t.Fatalf("target attempt abandoned reason: %v", err)
	}
	if abandonedReason != AttemptAbandonedMoveDestinationRejected {
		t.Fatalf("abandoned reason = %q, want %q", abandonedReason, AttemptAbandonedMoveDestinationRejected)
	}
}

func TestMoveQueuedJobToUnplacedCancelsOpenPlacementIntent(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "host-beta", "/tmp/project", "python train.py", "queued", "A100")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}
	intent, err := CreatePlacementIntent(database, jobID, "test placement")
	if err != nil {
		t.Fatalf("CreatePlacementIntent: %v", err)
	}

	if err := MoveQueuedJobToUnplaced(database, jobID); err != nil {
		t.Fatalf("MoveQueuedJobToUnplaced: %v", err)
	}

	got, err := GetPlacementIntent(database, intent.ID)
	if err != nil {
		t.Fatalf("GetPlacementIntent: %v", err)
	}
	if got.State != PlacementIntentStateCanceled {
		t.Fatalf("placement intent state = %s, want canceled", got.State)
	}
	if got.Resolution != "job unplaced; placement abandoned" {
		t.Fatalf("resolution = %q, want unplace reason", got.Resolution)
	}
}

func TestHasTagHostConflict(t *testing.T) {
	database := SetupTestDB(t)

	// Queued on inventory host with rental tag → conflict
	jobID, err := RecordQueuedWithGPU(database, "host-beta", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}
	if err := SetJobTags(database, jobID, []string{TagRental}); err != nil {
		t.Fatalf("set tags: %v", err)
	}
	job, _ := GetJobByID(database, jobID)
	if !job.HasTagHostConflict() {
		t.Error("expected HasTagHostConflict=true for rental-tagged job on inventory host")
	}

	// Queued on inventory host without rental tag → no conflict
	jobID2, err := RecordQueuedWithGPU(database, "host-beta", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}
	job2, _ := GetJobByID(database, jobID2)
	if job2.HasTagHostConflict() {
		t.Error("expected HasTagHostConflict=false for job without rental tag")
	}

	// Queued on inventory host with provider tag → conflict
	jobIDProvider, err := RecordQueuedWithGPU(database, "host-beta", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}
	if err := SetJobTags(database, jobIDProvider, []string{TagProviderRunpod}); err != nil {
		t.Fatalf("set provider tag: %v", err)
	}
	jobProvider, _ := GetJobByID(database, jobIDProvider)
	if !jobProvider.HasTagHostConflict() {
		t.Error("expected HasTagHostConflict=true for provider-tagged job on inventory host")
	}

	// Unplaced job with rental tag → no conflict (already unplaced)
	jobID3, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}
	if err := SetJobTags(database, jobID3, []string{TagRental}); err != nil {
		t.Fatalf("set tags: %v", err)
	}
	job3, _ := GetJobByID(database, jobID3)
	if job3.HasTagHostConflict() {
		t.Error("expected HasTagHostConflict=false for unplaced job")
	}
}

func TestResetJobToUnplacedSetsReason(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}
	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	// Place the job on the launch via SetJobLaunchID (creates the attempt).
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	// Mark the attempt as running.
	if err := UpdateAttemptRunning(database, jobID); err != nil {
		t.Fatalf("UpdateAttemptRunning: %v", err)
	}
	var beforeAttemptNumber int
	if err := database.QueryRow(`SELECT MAX(attempt_number) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&beforeAttemptNumber); err != nil {
		t.Fatalf("query pre-reset max attempt number: %v", err)
	}

	if err := ResetJobToUnplaced(database, jobID); err != nil {
		t.Fatalf("ResetJobToUnplaced: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if got := strings.Join(job.PlacementReasons, "\n"); got != fmt.Sprintf("cloud instance %d unavailable; job reset to unplaced queue", launchID) {
		t.Fatalf("PlacementReasons = %v", job.PlacementReasons)
	}

	var latestAttemptNumber int
	var latestStatus string
	var latestHost string
	var latestLaunchID any
	var latestEndTime any
	err = database.QueryRow(`
		SELECT attempt_number, status, host, launch_id, end_time
		FROM job_attempts
		WHERE job_id = ?
		ORDER BY attempt_number DESC
		LIMIT 1`, jobID).Scan(&latestAttemptNumber, &latestStatus, &latestHost, &latestLaunchID, &latestEndTime)
	if err != nil {
		t.Fatalf("query latest attempt: %v", err)
	}
	if latestAttemptNumber != beforeAttemptNumber+1 {
		t.Fatalf("latest attempt number = %d, want %d", latestAttemptNumber, beforeAttemptNumber+1)
	}
	if latestStatus != StatusQueued {
		t.Fatalf("latest status = %q, want %q", latestStatus, StatusQueued)
	}
	if latestHost != "" {
		t.Fatalf("latest host = %q, want empty", latestHost)
	}
	if latestLaunchID != nil {
		t.Fatalf("latest launch_id = %v, want nil", latestLaunchID)
	}
	if latestEndTime != nil {
		t.Fatalf("latest end_time = %v, want nil", latestEndTime)
	}
}

func TestUpdateJobHostRejectsLaunchOwnedAttempt(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueued(database, "", "/tmp/project", "python train.py", "queued")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}
	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "runpod",
		GPUSpec:  "RTX A6000",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	err = UpdateJobHost(database, jobID, "cool100")
	if !errors.Is(err, ErrJobAlreadyClaimed) {
		t.Fatalf("UpdateJobHost error = %v, want ErrJobAlreadyClaimed", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Host != "" {
		t.Fatalf("host = %q, want empty for launch-owned attempt", job.Host)
	}
	if job.LaunchID == nil || *job.LaunchID != launchID {
		t.Fatalf("launch_id = %v, want %d", job.LaunchID, launchID)
	}
}

func TestListActiveJobsExcludesLaunchOwnedHostCorruption(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueued(database, "", "/tmp/project", "python train.py", "queued")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}
	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "runpod",
		GPUSpec:  "RTX A6000",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET host = ?, status = ?, start_time = ?
		 WHERE job_id = ? AND end_time IS NULL`,
		"cool100", StatusRunning, time.Now().Unix(), jobID,
	); err == nil {
		t.Fatal("seed corrupt mixed target succeeded; want invariant failure")
	}
}

func TestResetJobToUnplaced_FromClosedFailedCloudAttemptCreatesFreshQueuedAttempt(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}
	launchID, err := CreateLaunch(database, &Launch{
		Status:            LaunchStatusFailed,
		TerminationReason: TerminationReasonJobFailure,
		Provider:          "vastai",
		GPUSpec:           "H200",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	if _, err := AssignJobHost(database, jobID, "cloud"); err != nil {
		t.Fatalf("assign host: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("set launch id: %v", err)
	}
	if err := UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("update queued->running: %v", err)
	}

	exitCode := 1
	endTime := time.Now().Unix()
	if err := CloseAttempt(database, jobID, StatusFailed, &exitCode, endTime); err != nil {
		t.Fatalf("close attempt failed: %v", err)
	}
	if err := CloseLaunchAttempt(database, jobID, AttemptOutcomeFailed); err != nil {
		t.Fatalf("set cloud outcome failed: %v", err)
	}

	var beforeAttemptNumber int
	if err := database.QueryRow(`SELECT MAX(attempt_number) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&beforeAttemptNumber); err != nil {
		t.Fatalf("query pre-reset max attempt number: %v", err)
	}

	before, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get pre-reset job: %v", err)
	}
	if before.Status != StatusFailed {
		t.Fatalf("pre-reset status = %q, want %q", before.Status, StatusFailed)
	}

	if err := ResetJobToUnplaced(database, jobID); err != nil {
		t.Fatalf("ResetJobToUnplaced: %v", err)
	}

	after, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get post-reset job: %v", err)
	}
	if after.Status != StatusQueued {
		t.Fatalf("post-reset status = %q, want %q", after.Status, StatusQueued)
	}
	if after.Host != "" {
		t.Fatalf("post-reset host = %q, want empty", after.Host)
	}
	if after.LaunchID != nil {
		t.Fatalf("post-reset launch_id = %v, want nil", after.LaunchID)
	}

	var latestAttemptNumber int
	var latestStatus string
	var latestHost string
	var latestLaunchID any
	var latestEndTime any
	err = database.QueryRow(`
		SELECT attempt_number, status, host, launch_id, end_time
		FROM job_attempts
		WHERE job_id = ?
		ORDER BY attempt_number DESC
		LIMIT 1`, jobID).Scan(&latestAttemptNumber, &latestStatus, &latestHost, &latestLaunchID, &latestEndTime)
	if err != nil {
		t.Fatalf("query latest attempt: %v", err)
	}
	if latestAttemptNumber != beforeAttemptNumber+1 {
		t.Fatalf("latest attempt number = %d, want %d", latestAttemptNumber, beforeAttemptNumber+1)
	}
	if latestStatus != StatusQueued {
		t.Fatalf("latest status = %q, want %q", latestStatus, StatusQueued)
	}
	if latestHost != "" {
		t.Fatalf("latest host = %q, want empty", latestHost)
	}
	if latestLaunchID != nil {
		t.Fatalf("latest launch_id = %v, want nil", latestLaunchID)
	}
	if latestEndTime != nil {
		t.Fatalf("latest end_time = %v, want nil", latestEndTime)
	}

	var priorStatus string
	var priorOutcome string
	if err := database.QueryRow(`
		SELECT status, COALESCE(cloud_outcome, '')
		FROM job_attempts
		WHERE job_id = ? AND launch_id IS NOT NULL AND end_time IS NOT NULL
		ORDER BY attempt_number DESC
		LIMIT 1`, jobID).Scan(&priorStatus, &priorOutcome); err != nil {
		t.Fatalf("query prior attempt: %v", err)
	}
	if priorStatus != StatusFailed {
		t.Fatalf("prior status = %q, want %q", priorStatus, StatusFailed)
	}
	if priorOutcome != AttemptOutcomeFailed {
		t.Fatalf("prior cloud_outcome = %q, want %q", priorOutcome, AttemptOutcomeFailed)
	}
}

func TestListActiveOnPremJobs(t *testing.T) {
	database := SetupTestDB(t)

	onPremRunningID, err := RecordJobStarting(database, "cool30", "/tmp/project-alpha", "python train.py", "train")
	if err != nil {
		t.Fatalf("record running on-prem job: %v", err)
	}

	onPremQueuedID, err := RecordQueuedWithGPU(database, "cool30", "/tmp/project-beta", "python eval.py", "eval", "")
	if err != nil {
		t.Fatalf("record queued on-prem job: %v", err)
	}

	cloudJobID, err := RecordQueuedWithGPU(database, "vastai:17", "/tmp/project-cloud", "python cloud.py", "cloud", "")
	if err != nil {
		t.Fatalf("record cloud job: %v", err)
	}
	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A100",
	})
	if err != nil {
		t.Fatalf("create cloud instance: %v", err)
	}
	if err := SetJobLaunchID(database, cloudJobID, instanceID); err != nil {
		t.Fatalf("set cloud instance on job: %v", err)
	}

	if _, err := RecordQueuedWithGPU(database, "", "/tmp/project-unplaced", "python wait.py", "unplaced", ""); err != nil {
		t.Fatalf("record unplaced job: %v", err)
	}

	jobs, err := ListActiveOnPremJobs(database)
	if err != nil {
		t.Fatalf("ListActiveOnPremJobs: %v", err)
	}

	if len(jobs) != 2 {
		t.Fatalf("expected 2 on-prem jobs, got %d", len(jobs))
	}
	if jobs[0].ID != onPremRunningID {
		t.Fatalf("first job ID = %d, want %d", jobs[0].ID, onPremRunningID)
	}
	if jobs[1].ID != onPremQueuedID {
		t.Fatalf("second job ID = %d, want %d", jobs[1].ID, onPremQueuedID)
	}
	for _, job := range jobs {
		if job.LaunchID != nil {
			t.Fatalf("unexpected cloud job in on-prem list: %+v", job)
		}
		if job.Host == "" {
			t.Fatalf("unexpected unplaced job in on-prem list: %+v", job)
		}
	}
}

func TestListActiveCloudJobsIncludesOpenLiveAttemptJobs(t *testing.T) {
	database := SetupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A40",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "cloud", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	jobs, err := ListActiveCloudJobs(database)
	if err != nil {
		t.Fatalf("ListActiveCloudJobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("expected 1 active cloud job, got %d", len(jobs))
	}
	if jobs[0].ID != jobID {
		t.Fatalf("job ID = %d, want %d", jobs[0].ID, jobID)
	}
	if jobs[0].LaunchID == nil || *jobs[0].LaunchID != instanceID {
		t.Fatalf("cloud_instance_id = %v, want %d", jobs[0].LaunchID, instanceID)
	}
}

func TestListUnprocessedJobsExcludesProcessedDraftAndTombstoned(t *testing.T) {
	database := SetupTestDB(t)

	keepID, err := RecordQueued(database, "cool30", "/tmp/project-alpha", "python train.py", "keep")
	if err != nil {
		t.Fatalf("record keep job: %v", err)
	}

	processedID, err := RecordQueued(database, "cool30", "/tmp/project-beta", "python eval.py", "processed")
	if err != nil {
		t.Fatalf("record processed job: %v", err)
	}
	if err := AddJobTag(database, processedID, ProcessedTag); err != nil {
		t.Fatalf("add processed tag: %v", err)
	}

	draftID, err := RecordQueued(database, "cool30", "/tmp/project-gamma", "python draft.py", "draft")
	if err != nil {
		t.Fatalf("record draft job: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ? WHERE job_id = ? AND end_time IS NULL`, StatusDraft, draftID); err != nil {
		t.Fatalf("mark draft: %v", err)
	}

	tombstonedID, err := RecordQueued(database, "cool30", "/tmp/project-delta", "python old.py", "old")
	if err != nil {
		t.Fatalf("record tombstoned job: %v", err)
	}
	if _, err := database.Exec(`UPDATE jobs SET tombstoned = 1 WHERE id = ?`, tombstonedID); err != nil {
		t.Fatalf("mark tombstoned: %v", err)
	}

	jobs, err := ListUnprocessedJobs(database)
	if err != nil {
		t.Fatalf("ListUnprocessedJobs: %v", err)
	}

	if len(jobs) != 1 {
		t.Fatalf("expected 1 unprocessed job, got %d", len(jobs))
	}
	if jobs[0].ID != keepID {
		t.Fatalf("unprocessed job ID = %d, want %d", jobs[0].ID, keepID)
	}
}

func TestListRecentTerminalJobsIncludesRequestedStatusesAndCutoff(t *testing.T) {
	database := SetupTestDB(t)
	now := time.Now().Unix()
	cutoff := now - 3600

	completedOKID, err := RecordJobStarting(database, "cool30", "/tmp/project-alpha", "python ok.py", "ok")
	if err != nil {
		t.Fatalf("record completed ok: %v", err)
	}
	if err := RecordCompletionByID(database, completedOKID, 0, now-10); err != nil {
		t.Fatalf("complete ok: %v", err)
	}

	completedFailID, err := RecordJobStarting(database, "cool30", "/tmp/project-beta", "python fail.py", "fail")
	if err != nil {
		t.Fatalf("record completed fail: %v", err)
	}
	if err := RecordCompletionByID(database, completedFailID, 3, now-20); err != nil {
		t.Fatalf("complete fail: %v", err)
	}

	deadID, err := RecordJobStarting(database, "cool30", "/tmp/project-gamma", "python dead.py", "dead")
	if err != nil {
		t.Fatalf("record dead: %v", err)
	}
	if err := MarkDeadByID(database, deadID); err != nil {
		t.Fatalf("mark dead: %v", err)
	}
	// Set a specific end_time on the attempt (not the jobs table)
	if _, err := database.Exec(`UPDATE job_attempts SET end_time = ? WHERE job_id = ?`, now-30, deadID); err != nil {
		t.Fatalf("set dead end_time: %v", err)
	}

	killedID, err := RecordQueued(database, "cool30", "/tmp/project-delta", "python killed.py", "killed")
	if err != nil {
		t.Fatalf("record killed: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, end_time = ? WHERE job_id = ? AND end_time IS NULL`, StatusKilled, now-40, killedID); err != nil {
		t.Fatalf("mark killed: %v", err)
	}
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusKilled, killedID); err != nil {
		t.Fatalf("set killed requested_status: %v", err)
	}

	canceledID, err := RecordQueued(database, "cool30", "/tmp/project-epsilon", "python canceled.py", "canceled")
	if err != nil {
		t.Fatalf("record canceled: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, end_time = ? WHERE job_id = ? AND end_time IS NULL`, StatusCanceled, now-50, canceledID); err != nil {
		t.Fatalf("mark canceled: %v", err)
	}
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusCanceled, canceledID); err != nil {
		t.Fatalf("set canceled requested_status: %v", err)
	}

	oldID, err := RecordJobStarting(database, "cool30", "/tmp/project-old", "python old.py", "old")
	if err != nil {
		t.Fatalf("record old: %v", err)
	}
	if err := RecordCompletionByID(database, oldID, 0, cutoff-1); err != nil {
		t.Fatalf("complete old: %v", err)
	}

	jobs, err := ListRecentTerminalJobs(database, cutoff)
	if err != nil {
		t.Fatalf("ListRecentTerminalJobs: %v", err)
	}

	gotIDs := make([]int64, 0, len(jobs))
	for _, job := range jobs {
		gotIDs = append(gotIDs, job.ID)
		if job.EndTime == nil || *job.EndTime < cutoff {
			t.Fatalf("job %d has end_time before cutoff: %+v", job.ID, job.EndTime)
		}
	}
	wantIDs := []int64{completedOKID, completedFailID, deadID, killedID, canceledID}
	if len(gotIDs) != len(wantIDs) {
		t.Fatalf("recent terminal count = %d, want %d (ids=%v)", len(gotIDs), len(wantIDs), gotIDs)
	}
	for _, wantID := range wantIDs {
		found := false
		for _, gotID := range gotIDs {
			if gotID == wantID {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("missing job %d from recent terminal jobs: %v", wantID, gotIDs)
		}
	}
}

// TestListRecentTerminalJobsResolvesLatestAttemptForCandidates pins the
// consumer-visible semantics of the candidate-driven recent-terminal lookup.
// Candidacy is derived from any attempt's closed end_time (that is what the
// idx_job_attempts_recent_end prefilter can see), but inclusion is decided
// only by the authoritative job_status projection of the latest attempt, so
// every fixture here is judged exactly as a subscriber's activity tick would
// judge it.
func TestListRecentTerminalJobsResolvesLatestAttemptForCandidates(t *testing.T) {
	database := SetupTestDB(t)
	now := time.Now().Unix()
	since := now - 60

	// Latest attempt terminal inside the window: included.
	recentID, err := RecordJobStarting(database, "host-alpha", "/tmp/project-recent", "python recent.py", "recent")
	if err != nil {
		t.Fatalf("record recent: %v", err)
	}
	if err := RecordCompletionByID(database, recentID, 0, since+10); err != nil {
		t.Fatalf("complete recent: %v", err)
	}

	// Same end_time as recentID but a higher job ID: pins the id DESC
	// tiebreak in the public ordering.
	tieID, err := RecordJobStarting(database, "host-alpha", "/tmp/project-tie", "python tie.py", "tie")
	if err != nil {
		t.Fatalf("record tie: %v", err)
	}
	if err := RecordCompletionByID(database, tieID, 0, since+10); err != nil {
		t.Fatalf("complete tie: %v", err)
	}

	// An older ended attempt followed by a current running attempt: the
	// ended attempt sits inside the window, so the job is a candidate — but
	// the authoritative latest attempt is still open, so the job must be
	// excluded.
	requeuedID, err := RecordJobStarting(database, "host-alpha", "/tmp/project-requeued", "python requeued.py", "requeued")
	if err != nil {
		t.Fatalf("record requeued: %v", err)
	}
	if err := RecordCompletionByID(database, requeuedID, 0, since+30); err != nil {
		t.Fatalf("complete requeued attempt 1: %v", err)
	}
	if _, err := CreateAttempt(database, requeuedID, "host-alpha", nil, StatusRunning); err != nil {
		t.Fatalf("open requeued attempt 2: %v", err)
	}

	// Recent terminal attempt on a tombstoned job: excluded.
	tombstonedID, err := RecordJobStarting(database, "host-alpha", "/tmp/project-tombstoned", "python tombstoned.py", "tombstoned")
	if err != nil {
		t.Fatalf("record tombstoned: %v", err)
	}
	if err := RecordCompletionByID(database, tombstonedID, 0, since+20); err != nil {
		t.Fatalf("complete tombstoned: %v", err)
	}
	if _, err := database.Exec(`UPDATE jobs SET tombstoned = 1 WHERE id = ?`, tombstonedID); err != nil {
		t.Fatalf("mark tombstoned: %v", err)
	}

	// Legacy attemptless job: the view derives a terminal status from
	// requested_status, but its end_time stays NULL — it must remain
	// excluded rather than being invented from requested_status.
	if _, err := database.Exec(
		`INSERT INTO jobs (working_dir, command, requested_status, created_at) VALUES (?, ?, ?, ?)`,
		"/tmp/project-legacy", "python legacy.py", StatusCompleted, now,
	); err != nil {
		t.Fatalf("record attemptless: %v", err)
	}

	// Exact boundary: end_time == since is "at or after" and included.
	boundaryID, err := RecordJobStarting(database, "host-alpha", "/tmp/project-boundary", "python boundary.py", "boundary")
	if err != nil {
		t.Fatalf("record boundary: %v", err)
	}
	if err := RecordCompletionByID(database, boundaryID, 0, since); err != nil {
		t.Fatalf("complete boundary: %v", err)
	}

	// One second older than the boundary: excluded.
	oldID, err := RecordJobStarting(database, "host-alpha", "/tmp/project-old", "python old.py", "old")
	if err != nil {
		t.Fatalf("record old: %v", err)
	}
	if err := RecordCompletionByID(database, oldID, 0, since-1); err != nil {
		t.Fatalf("complete old: %v", err)
	}

	jobs, err := ListRecentTerminalJobs(database, since)
	if err != nil {
		t.Fatalf("ListRecentTerminalJobs: %v", err)
	}

	// Public result shape: end_time DESC with id DESC as the tiebreak.
	wantIDs := []int64{tieID, recentID, boundaryID}
	gotIDs := make([]int64, 0, len(jobs))
	for _, job := range jobs {
		gotIDs = append(gotIDs, job.ID)
	}
	if len(gotIDs) != len(wantIDs) {
		t.Fatalf("recent terminal ids = %v, want %v", gotIDs, wantIDs)
	}
	for i, wantID := range wantIDs {
		if gotIDs[i] != wantID {
			t.Fatalf("recent terminal ids = %v, want %v (position %d)", gotIDs, wantIDs, i)
		}
	}

	byID := make(map[int64]*Job, len(jobs))
	for _, job := range jobs {
		byID[job.ID] = job
	}
	for _, id := range []int64{tieID, recentID} {
		job := byID[id]
		if job.Status != StatusCompleted {
			t.Fatalf("job %d status = %q, want %q", id, job.Status, StatusCompleted)
		}
		if job.EndTime == nil || *job.EndTime != since+10 {
			t.Fatalf("job %d end_time = %v, want %d", id, job.EndTime, since+10)
		}
		if job.LatestRunID == nil {
			t.Fatalf("job %d has no latest_run_id", id)
		}
		if job.Tombstoned {
			t.Fatalf("job %d reported tombstoned", id)
		}
	}
	if boundary := byID[boundaryID]; boundary.EndTime == nil || *boundary.EndTime != since {
		t.Fatalf("boundary job end_time = %v, want exactly %d", boundary.EndTime, since)
	}
}

// TestListRecentTerminalJobsPropagatesQueryErrors pins the existing error
// surface: the lookup reports query failures through its (jobs, error)
// signature rather than swallowing them.
func TestListRecentTerminalJobsPropagatesQueryErrors(t *testing.T) {
	database := SetupTestDB(t)
	database.Close()
	if _, err := ListRecentTerminalJobs(database, time.Now().Unix()); err == nil {
		t.Fatal("ListRecentTerminalJobs on a closed database: want error, got nil")
	}
}

func TestFilterByFreshStatusPassesNonInventoryJobs(t *testing.T) {
	cloudInstanceID := int64(17)
	jobs := []*Job{
		{ID: 1, Host: "studio", Status: StatusQueued},                                                // inventory — matches
		{ID: 2, Host: "", Status: StatusQueued},                                                      // unplaced — always fresh
		{ID: 3, Host: LaunchHost(cloudInstanceID), Status: StatusQueued, LaunchID: &cloudInstanceID}, // rental — always fresh
		{ID: 4, Host: "cool30", Status: StatusRunning},                                               // inventory — no match
	}

	filtered := FilterByFreshStatus(jobs, []string{"studio"})
	wantIDs := []int64{1, 2, 3}
	if len(filtered) != len(wantIDs) {
		t.Fatalf("expected %d jobs, got %d", len(wantIDs), len(filtered))
	}
	for i, id := range wantIDs {
		if filtered[i].ID != id {
			t.Errorf("filtered[%d].ID = %d, want %d", i, filtered[i].ID, id)
		}
	}
}

func TestFilterByHostMatchesOnlyRequestedHosts(t *testing.T) {
	cloudInstanceID := int64(17)
	jobs := []*Job{
		{ID: 1, Host: "studio", Status: StatusQueued},
		{ID: 2, Host: "", Status: StatusQueued},
		{ID: 3, Host: LaunchHost(cloudInstanceID), Status: StatusQueued, LaunchID: &cloudInstanceID},
		{ID: 4, Host: "cool30", Status: StatusRunning},
	}

	filtered := FilterByHost(jobs, []string{"studio"})
	if len(filtered) != 1 {
		t.Fatalf("expected 1 studio job, got %d", len(filtered))
	}
	if filtered[0].ID != 1 {
		t.Fatalf("filtered job ID = %d, want 1", filtered[0].ID)
	}
}

func TestJobTargetKindAndDisplay(t *testing.T) {
	cloudInstanceID := int64(17)
	tests := []struct {
		name          string
		job           *Job
		wantKind      JobTargetKind
		wantDisplay   string
		wantRental    bool
		wantInventory bool
	}{
		{
			name:          "inventory host",
			job:           &Job{Host: "studio", Status: StatusQueued},
			wantKind:      JobTargetInventoryHost,
			wantDisplay:   "studio",
			wantRental:    false,
			wantInventory: true,
		},
		{
			name:          "unplaced",
			job:           &Job{Host: "", Status: StatusQueued},
			wantKind:      JobTargetUnplaced,
			wantDisplay:   "(unplaced)",
			wantRental:    false,
			wantInventory: false,
		},
		{
			name:          "rental instance id is canonical",
			job:           &Job{LaunchID: &cloudInstanceID, Status: StatusQueued},
			wantKind:      JobTargetRentalInstance,
			wantDisplay:   "wi17",
			wantRental:    true,
			wantInventory: false,
		},
		{
			name:          "legacy synthetic rental host still reads as rental",
			job:           &Job{Host: LaunchHost(cloudInstanceID), Status: StatusQueued},
			wantKind:      JobTargetRentalInstance,
			wantDisplay:   "wi17",
			wantRental:    true,
			wantInventory: false,
		},
		{
			name:          "legacy rental host alias still reads as rental",
			job:           &Job{Host: "rental:17", Status: StatusQueued},
			wantKind:      JobTargetRentalInstance,
			wantDisplay:   "wi17",
			wantRental:    true,
			wantInventory: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.job.TargetKind(); got != tt.wantKind {
				t.Fatalf("TargetKind() = %q, want %q", got, tt.wantKind)
			}
			if got := tt.job.TargetDisplay(); got != tt.wantDisplay {
				t.Fatalf("TargetDisplay() = %q, want %q", got, tt.wantDisplay)
			}
			if got := tt.job.IsRentalJob(); got != tt.wantRental {
				t.Fatalf("IsRentalJob() = %v, want %v", got, tt.wantRental)
			}
			if got := tt.job.HasInventoryHost(); got != tt.wantInventory {
				t.Fatalf("HasInventoryHost() = %v, want %v", got, tt.wantInventory)
			}
		})
	}
}

func TestListJobsWithMaxAgeForHostsIncludesNonInventoryJobs(t *testing.T) {
	database := SetupTestDB(t)

	studioJobID, err := RecordQueuedWithGPU(database, "studio", "/tmp/project-studio", "python train.py", "studio", "")
	if err != nil {
		t.Fatalf("record studio job: %v", err)
	}
	cool30JobID, err := RecordQueuedWithGPU(database, "cool30", "/tmp/project-cool30", "python eval.py", "cool30", "")
	if err != nil {
		t.Fatalf("record other host job: %v", err)
	}
	unplacedJobID, err := RecordQueuedWithGPU(database, "", "/tmp/project-unplaced", "python wait.py", "unplaced", "")
	if err != nil {
		t.Fatalf("record unplaced job: %v", err)
	}
	cloudJobID, err := RecordQueuedWithGPU(database, LaunchHost(17), "/tmp/project-cloud", "python cloud.py", "cloud", "")
	if err != nil {
		t.Fatalf("record cloud job: %v", err)
	}
	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A100",
	})
	if err != nil {
		t.Fatalf("create cloud instance: %v", err)
	}
	if err := SetJobLaunchID(database, cloudJobID, instanceID); err != nil {
		t.Fatalf("set cloud instance on job: %v", err)
	}

	// Freshness filter: studio is "fresh", cool30 is not.
	// Unplaced and cloud jobs should pass through regardless.
	jobs, err := ListJobsWithMaxAgeForHosts(database, "", []string{"studio"}, 0, 0, nil, "")
	if err != nil {
		t.Fatalf("ListJobsWithMaxAgeForHosts: %v", err)
	}

	gotIDs := make(map[int64]bool)
	for _, j := range jobs {
		gotIDs[j.ID] = true
	}

	if !gotIDs[studioJobID] {
		t.Errorf("studio job %d missing (inventory, host matches)", studioJobID)
	}
	if !gotIDs[unplacedJobID] {
		t.Errorf("unplaced job %d missing (should always pass)", unplacedJobID)
	}
	if gotIDs[cool30JobID] {
		t.Errorf("cool30 job %d present (inventory, host not in fresh set)", cool30JobID)
	}
	// Cloud job (cloud:17) passes SQL via cloud_instance_id IS NOT NULL;
	// in-memory FilterByFreshStatus also passes it via TargetKind().
}

func TestListUniqueActiveHostsIncludesDeferredOpHosts(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "unplaced", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := AddDeferredOperation(database, "cool30", OpRemoveQueued, jobID, ""); err != nil {
		t.Fatalf("add deferred op: %v", err)
	}

	hosts, err := ListUniqueActiveHosts(context.Background(), database)
	if err != nil {
		t.Fatalf("ListUniqueActiveHosts: %v", err)
	}
	if len(hosts) != 1 || hosts[0] != "cool30" {
		t.Fatalf("hosts = %v, want [cool30]", hosts)
	}
}

func TestLaunchAttempts(t *testing.T) {
	database := SetupTestDB(t)

	// Create an unplaced job and a cloud instance
	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "GPU training", "")
	if err != nil {
		t.Fatalf("record unplaced: %v", err)
	}

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create cloud instance: %v", err)
	}

	// Associate job with instance (should create attempt)
	if err := SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("set job cloud instance: %v", err)
	}

	// Verify attempt was created
	attempts, err := GetLaunchAttempts(database, jobID)
	if err != nil {
		t.Fatalf("get attempts: %v", err)
	}
	if len(attempts) != 1 {
		t.Fatalf("expected 1 attempt, got %d", len(attempts))
	}
	if attempts[0].JobID != jobID {
		t.Errorf("attempt JobID = %d, want %d", attempts[0].JobID, jobID)
	}
	if attempts[0].LaunchID != instanceID {
		t.Errorf("attempt LaunchID = %d, want %d", attempts[0].LaunchID, instanceID)
	}
	if attempts[0].EndedAt != nil {
		t.Error("attempt should not have ended yet")
	}

	// Close the attempt (both cloud_outcome and end_time)
	if err := CloseLaunchAttempt(database, jobID, "failed"); err != nil {
		t.Fatalf("close cloud attempt: %v", err)
	}
	exitCode := 1
	if err := CloseAttempt(database, jobID, StatusFailed, &exitCode, time.Now().Unix()); err != nil {
		t.Fatalf("close attempt: %v", err)
	}

	attempts, err = GetLaunchAttempts(database, jobID)
	if err != nil {
		t.Fatalf("get attempts after close: %v", err)
	}
	if attempts[0].EndedAt == nil {
		t.Error("attempt should have ended")
	}
	if attempts[0].Outcome != "failed" {
		t.Errorf("attempt outcome = %q, want %q", attempts[0].Outcome, "failed")
	}

	// Create second instance and associate (simulates retry)
	instanceID2, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create second instance: %v", err)
	}
	// Create a new attempt for the retry, then associate with the new instance
	if _, err := CreateAttempt(database, jobID, "", nil, StatusQueued); err != nil {
		t.Fatalf("create retry attempt: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceID2); err != nil {
		t.Fatalf("set job cloud instance 2: %v", err)
	}

	// Should now have 2 attempts
	attempts, err = GetLaunchAttempts(database, jobID)
	if err != nil {
		t.Fatalf("get attempts: %v", err)
	}
	if len(attempts) != 2 {
		t.Fatalf("expected 2 attempts, got %d", len(attempts))
	}
}

func TestCountLaunchAttempts_ExcludesOrphanedBeforeStart(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "test job", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}

	// Create instance that will fail before job starts.
	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("set launch: %v", err)
	}

	// Mark the attempt as orphaned (instance failed before job started).
	// The attempt has no start_time.
	if err := CloseLaunchAttempt(database, jobID, AttemptOutcomeOrphaned); err != nil {
		t.Fatalf("close attempt: %v", err)
	}

	count, err := CountLaunchAttempts(database, jobID)
	if err != nil {
		t.Fatalf("CountLaunchAttempts: %v", err)
	}
	if count != 0 {
		t.Fatalf("CountLaunchAttempts = %d, want 0 (orphaned before start should not count)", count)
	}

	// Create a second instance where the job actually starts.
	instanceID2, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create instance 2: %v", err)
	}
	if _, err := CreateAttempt(database, jobID, "", nil, StatusQueued); err != nil {
		t.Fatalf("create attempt 2: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceID2); err != nil {
		t.Fatalf("set launch 2: %v", err)
	}
	// Simulate job starting then being orphaned (instance dies mid-run).
	if _, err := database.Exec(
		`UPDATE job_attempts SET start_time = ? WHERE job_id = ? AND launch_id = ?`,
		time.Now().Unix(), jobID, instanceID2,
	); err != nil {
		t.Fatalf("set start_time: %v", err)
	}
	if err := CloseLaunchAttempt(database, jobID, AttemptOutcomeOrphaned); err != nil {
		t.Fatalf("close attempt 2: %v", err)
	}

	count, err = CountLaunchAttempts(database, jobID)
	if err != nil {
		t.Fatalf("CountLaunchAttempts: %v", err)
	}
	if count != 1 {
		t.Fatalf("CountLaunchAttempts = %d, want 1 (orphaned after start should count)", count)
	}
}

func TestLaunchAttemptTriggersSyncJobAssignment(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "GPU training", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	if err := SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID(after assignment): %v", err)
	}
	if job.LaunchID == nil || *job.LaunchID != instanceID {
		t.Fatalf("cloud_instance_id = %v, want %d", job.LaunchID, instanceID)
	}
	if job.Host != "" {
		t.Fatalf("host = %q, want empty", job.Host)
	}

	if err := CloseLaunchAttempt(database, jobID, AttemptOutcomeFailed); err != nil {
		t.Fatalf("CloseLaunchAttempt: %v", err)
	}

	job, err = GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID(after close): %v", err)
	}
	// The view reads cloud_instance_id from the latest attempt. A closed attempt
	// retains its cloud_instance_id (it ran on that instance).
	if job.LaunchID == nil || *job.LaunchID != instanceID {
		t.Fatalf("cloud_instance_id = %v, want %d (retained from closed attempt)", job.LaunchID, instanceID)
	}
}

func TestJobStatusChecksRejectInvalidValues(t *testing.T) {
	// Status and pending_status constraints are now on job_attempts, not jobs.
	// The jobs table no longer has these columns.
	database := SetupTestDB(t)

	// Create a job with a host so it gets an attempt.
	jobID, err := RecordQueuedWithGPU(database, "cool30", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	if _, err := database.Exec(`UPDATE job_attempts SET status = ? WHERE job_id = ? AND end_time IS NULL`, "bogus", jobID); err == nil {
		t.Fatal("expected invalid job_attempts.status update to fail")
	}
}

func TestLaunchStatusChecksRejectInvalidValues(t *testing.T) {
	database := SetupTestDB(t)

	if _, err := database.Exec(
		`INSERT INTO launches (status, provider, created_at) VALUES (?, ?, ?)`,
		"bogus", "vastai", time.Now().Unix(),
	); err == nil {
		t.Fatal("expected invalid launches.status insert to fail")
	}
}

func TestLaunchTerminationReasonChecksRejectInvalidValues(t *testing.T) {
	database := SetupTestDB(t)

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	if _, err := database.Exec(`UPDATE launches SET termination_reason = ? WHERE id = ?`, "bogus", instanceID); err == nil {
		t.Fatal("expected invalid launches.termination_reason update to fail")
	}
}

func TestCampaignStatusChecksRejectInvalidValues(t *testing.T) {
	database := SetupTestDB(t)

	if _, err := database.Exec(
		`INSERT INTO campaigns (status, created_at) VALUES (?, ?)`,
		"bogus", time.Now().Unix(),
	); err == nil {
		t.Fatal("expected invalid campaigns.status insert to fail")
	}
}

func TestPlacementTriggerRejectsNonEmptyHostForCloudJobs(t *testing.T) {
	// host and cloud_instance_id are no longer on the jobs table — they live
	// exclusively on job_attempts. The integrity trigger was removed.
	t.Skip("host/cloud_instance_id columns removed from jobs table")
}

func TestInitSchemaRepairsLegacyCloudPlacementAndLiveAttempts(t *testing.T) {
	t.Skip("legacy backfill removed")
	database := setupRawInitSchemaDB(t)

	if _, err := database.Exec(`
		CREATE TABLE jobs (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			host TEXT NOT NULL,
			session_name TEXT,
			working_dir TEXT NOT NULL,
			command TEXT NOT NULL,
			description TEXT,
			start_time INTEGER,
			end_time INTEGER,
			exit_code INTEGER,
			status TEXT NOT NULL DEFAULT 'running',
			error_message TEXT,
			backend TEXT DEFAULT 'queue-runner',
			remote_id TEXT,
			remote_state TEXT,
			failure_reason TEXT,
			tombstoned INTEGER NOT NULL DEFAULT 0,
			cloud_instance_id INTEGER,
			queued_at INTEGER,
			last_synced_status TEXT,
			pending_status TEXT,
			pending_at INTEGER,
			cost REAL,
			vastai_instance_id INTEGER,
			placement_meta TEXT,
			job_metadata TEXT,
			observed_inputs TEXT,
			error_diagnosis TEXT,
			error_diagnosis_backfilled INTEGER NOT NULL DEFAULT 0
		);
		CREATE TABLE cloud_instances (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			campaign_id INTEGER,
			status TEXT NOT NULL DEFAULT 'planned',
			provider TEXT NOT NULL DEFAULT 'vastai',
			gpu_spec TEXT,
			gpu_class TEXT,
			gpu_mem_gb INTEGER,
			vastai_instance_id TEXT,
			max_spend_cents INTEGER,
			max_time_seconds INTEGER,
			actual_spend_cents INTEGER,
			created_at INTEGER NOT NULL
			,launched_at INTEGER,
			ended_at INTEGER
		);
		CREATE TABLE job_cloud_attempts (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			job_id INTEGER NOT NULL,
			cloud_instance_id INTEGER NOT NULL,
			started_at INTEGER NOT NULL,
			ended_at INTEGER,
			outcome TEXT
		);`); err != nil {
		t.Fatalf("create legacy schema: %v", err)
	}

	if _, err := database.Exec(`INSERT INTO cloud_instances (id, status, provider, created_at) VALUES (1, ?, 'vastai', ?)`, LaunchStatusRunning, time.Now().Unix()); err != nil {
		t.Fatalf("insert cloud instance: %v", err)
	}
	if _, err := database.Exec(`INSERT INTO jobs (id, host, working_dir, command, status, tombstoned, cloud_instance_id) VALUES (1, ?, '/tmp/project', 'python train.py', ?, 0, NULL)`, LaunchHost(1), StatusQueued); err != nil {
		t.Fatalf("insert job: %v", err)
	}
	if _, err := database.Exec(`INSERT INTO job_cloud_attempts (job_id, cloud_instance_id, started_at) VALUES (1, 1, ?)`, time.Now().Unix()); err != nil {
		t.Fatalf("insert job_cloud_attempts: %v", err)
	}

	if _, err := initSchema(database); err != nil {
		t.Fatalf("initSchema: %v", err)
	}

	job, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	// After migration, cloud_instance_id is backfilled from the legacy
	// job_cloud_attempts table into job_attempts.
	if job.LaunchID == nil || *job.LaunchID != 1 {
		t.Fatalf("cloud_instance_id = %v, want 1 after repair", job.LaunchID)
	}
}

func TestResetLaunchJobsClosesAttempts(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "GPU training", "")
	if err != nil {
		t.Fatalf("record unplaced: %v", err)
	}

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create cloud instance: %v", err)
	}

	// Assign host then associate with instance
	if _, err := AssignJobHost(database, jobID, "cloud"); err != nil {
		t.Fatalf("assign host: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("set cloud instance: %v", err)
	}

	// Reset should close attempts with "orphaned"
	count, err := ResetLaunchJobs(database, instanceID, "orphaned")
	if err != nil {
		t.Fatalf("reset: %v", err)
	}
	if count != 1 {
		t.Errorf("reset count = %d, want 1", count)
	}

	attempts, err := GetLaunchAttempts(database, jobID)
	if err != nil {
		t.Fatalf("get attempts: %v", err)
	}
	if len(attempts) != 1 {
		t.Fatalf("expected 1 attempt, got %d", len(attempts))
	}
	if attempts[0].Outcome != "orphaned" {
		t.Errorf("attempt outcome = %q, want %q", attempts[0].Outcome, "orphaned")
	}
	if attempts[0].EndedAt == nil {
		t.Error("attempt should have ended")
	}
}

func TestJobStatusView_OnPremTerminalExitOverridesQueuedIntent(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "studio", "/tmp/project", "python train.py", "script failure", "")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}
	if err := MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatalf("mark running: %v", err)
	}
	if err := RecordCompletionByID(database, jobID, 1, time.Now().Unix()); err != nil {
		t.Fatalf("record completion: %v", err)
	}
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusQueued, jobID); err != nil {
		t.Fatalf("set requested_status queued: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Status != StatusFailed {
		t.Fatalf("status = %q, want %q", job.Status, StatusFailed)
	}
	if job.Host != "studio" {
		t.Fatalf("host = %q, want studio", job.Host)
	}
	if job.TargetKind() != JobTargetInventoryHost {
		t.Fatalf("target kind = %q, want %q", job.TargetKind(), JobTargetInventoryHost)
	}
}

func TestJobStatusView_OnPremPreflightRejectionStaysQueued(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "studio", "/tmp/project", "python train.py", "preflight", "")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}
	if err := CloseAttempt(database, jobID, StatusFailed, nil, 0); err != nil {
		t.Fatalf("close attempt: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET start_time = NULL, exit_code = NULL, failure_reason = ? WHERE job_id = ?`,
		"source mismatch", jobID,
	); err != nil {
		t.Fatalf("set preflight failure_reason: %v", err)
	}
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusQueued, jobID); err != nil {
		t.Fatalf("set requested_status queued: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Status != StatusQueued {
		t.Fatalf("status = %q, want %q", job.Status, StatusQueued)
	}
	if job.Host != "studio" {
		t.Fatalf("host = %q, want studio", job.Host)
	}
}

func TestJobStatusView_QueuedIntentKeepsFailedOutcomeForTerminalCloudAttempt(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "GPU training", "")
	if err != nil {
		t.Fatalf("record unplaced: %v", err)
	}

	instanceID, err := CreateLaunch(database, &Launch{
		Status:            LaunchStatusFailed,
		TerminationReason: TerminationReasonJobFailure,
		Provider:          "vastai",
		GPUSpec:           "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create cloud instance: %v", err)
	}

	if _, err := AssignJobHost(database, jobID, "cloud"); err != nil {
		t.Fatalf("assign host: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("set launch id: %v", err)
	}
	if err := UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("update queued->running: %v", err)
	}

	exitCode := 1
	endTime := time.Now().Unix()
	if err := CloseAttempt(database, jobID, StatusFailed, &exitCode, endTime); err != nil {
		t.Fatalf("close attempt failed: %v", err)
	}
	if err := CloseLaunchAttempt(database, jobID, AttemptOutcomeFailed); err != nil {
		t.Fatalf("set cloud outcome failed: %v", err)
	}

	// Simulate queue intent after failure (e.g., reset/retry intent).
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusQueued, jobID); err != nil {
		t.Fatalf("set requested_status queued: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Status != StatusFailed {
		t.Fatalf("job status = %q, want %q", job.Status, StatusFailed)
	}
}

func TestJobStatusView_QueuedIntentCompletedCloudKeepsTarget(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "GPU training", "")
	if err != nil {
		t.Fatalf("record unplaced: %v", err)
	}

	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create cloud instance: %v", err)
	}

	if _, err := AssignJobHost(database, jobID, "cloud"); err != nil {
		t.Fatalf("assign host: %v", err)
	}
	if err := SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("set launch id: %v", err)
	}
	if err := UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("update queued->running: %v", err)
	}

	exitCode := 0
	endTime := time.Now().Unix()
	if err := CloseAttempt(database, jobID, StatusCompleted, &exitCode, endTime); err != nil {
		t.Fatalf("close attempt completed: %v", err)
	}
	if err := CloseLaunchAttempt(database, jobID, AttemptOutcomeCompleted); err != nil {
		t.Fatalf("set cloud outcome completed: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Status != StatusCompleted {
		t.Fatalf("job status = %q, want %q", job.Status, StatusCompleted)
	}
	if got, want := job.TargetDisplay(), fmt.Sprintf("wi%d", instanceID); got != want {
		t.Fatalf("target display = %q, want %q", got, want)
	}
	if job.LaunchID == nil || *job.LaunchID != instanceID {
		t.Fatalf("launch_id = %v, want %d", job.LaunchID, instanceID)
	}
}

func TestSetJobEnvVars(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "hostA", "/tmp", "echo test", "test")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}

	env := []string{"FOO=bar", "CUDA_VISIBLE_DEVICES=0"}
	if err := SetJobEnvVars(database, jobID, env); err != nil {
		t.Fatalf("set env vars: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if got, want := job.EnvVars, env; len(got) != len(want) {
		t.Fatalf("env vars len = %d, want %d", len(got), len(want))
	} else {
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("env vars[%d] = %q, want %q", i, got[i], want[i])
			}
		}
	}

	if err := SetJobEnvVars(database, jobID, nil); err != nil {
		t.Fatalf("clear env vars: %v", err)
	}
	job, err = GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job after clear: %v", err)
	}
	if len(job.EnvVars) != 0 {
		t.Fatalf("expected env vars cleared, got %v", job.EnvVars)
	}
}

func TestSetJobCPUAllotment(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueued(database, "host", "/tmp", "echo ok", "desc")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}

	allotment := 40
	if err := SetJobCPUAllotment(database, jobID, &allotment); err != nil {
		t.Fatalf("set cpu allotment: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.CPUAllotment == nil || *job.CPUAllotment != allotment {
		t.Fatalf("expected CPU allotment %d, got %#v", allotment, job.CPUAllotment)
	}

	if err := SetJobCPUAllotment(database, jobID, nil); err != nil {
		t.Fatalf("clear cpu allotment: %v", err)
	}

	job, err = GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.CPUAllotment != nil {
		t.Fatalf("expected CPU allotment cleared, got %#v", job.CPUAllotment)
	}
}

func TestSetJobGPUMemGB(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueued(database, "host", "/tmp", "echo ok", "desc")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}

	gpuMem := 20
	if err := SetJobGPUMemGB(database, jobID, &gpuMem); err != nil {
		t.Fatalf("set gpu mem: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.GPUMemGB == nil || *job.GPUMemGB != gpuMem {
		t.Fatalf("expected GPU mem %d, got %#v", gpuMem, job.GPUMemGB)
	}

	if err := SetJobGPUMemGB(database, jobID, nil); err != nil {
		t.Fatalf("clear gpu mem: %v", err)
	}

	job, err = GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.GPUMemGB != nil {
		t.Fatalf("expected GPU mem cleared, got %#v", job.GPUMemGB)
	}
}

func TestSetJobTags(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "hostA", "/tmp", "echo test", "test")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}

	tags := []string{"exp-012", "processed", "exp-012", " "}
	if err := SetJobTags(database, jobID, tags); err != nil {
		t.Fatalf("set tags: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	want := []string{"exp-012", "processed"}
	if got := job.Tags; len(got) != len(want) {
		t.Fatalf("tags len = %d, want %d", len(got), len(want))
	} else {
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("tags[%d] = %q, want %q", i, got[i], want[i])
			}
		}
	}

	if err := SetJobTags(database, jobID, nil); err != nil {
		t.Fatalf("clear tags: %v", err)
	}
	job, err = GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job after clear: %v", err)
	}
	if len(job.Tags) != 0 {
		t.Fatalf("expected tags cleared, got %v", job.Tags)
	}
}

func TestSetJobTagsCanonicalizesLegacyPlacementAliases(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "hostA", "/tmp", "echo test", "test")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}

	if err := SetJobTags(database, jobID, []string{TagCloudLegacy, TagOnPremLegacy, TagCloudLegacy}); err == nil {
		t.Fatalf("expected conflicting placement tags to fail")
	}

	if err := SetJobTags(database, jobID, []string{TagCloudLegacy, "exp-012"}); err != nil {
		t.Fatalf("set tags: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	want := []string{TagRental, "exp-012"}
	if got := job.Tags; len(got) != len(want) {
		t.Fatalf("tags len = %d, want %d (%v)", len(got), len(want), got)
	} else {
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("tags[%d] = %q, want %q", i, got[i], want[i])
			}
		}
	}
}

func TestSetJobTagsProviderTagValidation(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "hostA", "/tmp", "echo test", "test")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}

	if err := SetJobTags(database, jobID, []string{"provider:unknown"}); err == nil {
		t.Fatalf("expected invalid provider tag to fail")
	}
	if err := SetJobTags(database, jobID, []string{TagProviderVastai, TagProviderRunpod}); err == nil {
		t.Fatalf("expected conflicting provider tags to fail")
	}
}

func TestSetJobTagsCanonicalizesProviderTag(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "hostA", "/tmp", "echo test", "test")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}

	if err := SetJobTags(database, jobID, []string{"provider:VastAI", "exp-012"}); err != nil {
		t.Fatalf("set tags: %v", err)
	}
	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if !job.HasTag(TagProviderVastai) {
		t.Fatalf("expected canonical provider tag, got %v", job.Tags)
	}
	provider, ok := RequestedProvider(job.Tags)
	if !ok || provider != "vastai" {
		t.Fatalf("RequestedProvider = %q,%v, want vastai,true", provider, ok)
	}
}

func TestAddAndRemoveJobTagSupportLegacyPlacementAliases(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "hostA", "/tmp", "echo test", "test")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}

	if err := AddJobTag(database, jobID, TagCloudLegacy); err != nil {
		t.Fatalf("add legacy rental tag: %v", err)
	}
	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if !job.HasTag(TagRental) {
		t.Fatalf("expected canonical rental tag, got %v", job.Tags)
	}

	if err := RemoveJobTag(database, jobID, TagRental); err != nil {
		t.Fatalf("remove canonical rental tag: %v", err)
	}
	job, err = GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job after remove: %v", err)
	}
	if len(job.Tags) != 0 {
		t.Fatalf("expected tags cleared, got %v", job.Tags)
	}
}

func TestFilterJobsByExcludedTags(t *testing.T) {
	jobWithTag := &Job{ID: 1, Tags: []string{"exp-012"}}
	jobWithoutTag := &Job{ID: 2, Tags: []string{"other"}}
	jobs := []*Job{jobWithTag, jobWithoutTag}

	filtered := FilterJobsByExcludedTags(jobs, []string{"exp-012"})
	if len(filtered) != 1 || filtered[0].ID != 2 {
		t.Fatalf("expected job 2 only, got %+v", filtered)
	}
}

func TestHostSyncTracking(t *testing.T) {
	database := SetupTestDB(t)

	now := time.Unix(1_700_000_000, 0)
	old := now.Add(-72 * time.Hour)

	if err := RecordHostSync(database, "host-beta", now); err != nil {
		t.Fatalf("RecordHostSync host-beta: %v", err)
	}
	if err := RecordHostSync(database, "host-alpha", old); err != nil {
		t.Fatalf("RecordHostSync host-alpha: %v", err)
	}

	times, err := LoadHostSyncTimes(database)
	if err != nil {
		t.Fatalf("LoadHostSyncTimes: %v", err)
	}
	if len(times) != 2 {
		t.Fatalf("expected 2 host sync entries, got %d", len(times))
	}
	if got := times["host-beta"]; !got.Equal(now) {
		t.Fatalf("host-beta last sync = %v, want %v", got, now)
	}
	if got := times["host-alpha"]; !got.Equal(old) {
		t.Fatalf("host-alpha last sync = %v, want %v", got, old)
	}

	recentHosts, err := ListHostsSyncedSince(database, now.Add(-48*time.Hour))
	if err != nil {
		t.Fatalf("ListHostsSyncedSince: %v", err)
	}
	if len(recentHosts) != 1 || recentHosts[0] != "host-beta" {
		t.Fatalf("expected [host-beta], got %v", recentHosts)
	}
}

func TestQueuedTransitionsClearRunMetadata(t *testing.T) {
	database := SetupTestDB(t)

	now := time.Now().Unix()
	exitCode := 1

	makeRunningJob := func(status string) int64 {
		jobID, err := RecordQueued(database, "hostA", "/tmp", "echo test", "test")
		if err != nil {
			t.Fatalf("record queued: %v", err)
		}
		if _, err := database.Exec(
			`UPDATE job_attempts SET status = ?, session_name = ?, start_time = ?, end_time = ?, exit_code = ?, error_message = ? WHERE job_id = ? AND end_time IS NULL`,
			status, fmt.Sprintf("rj-%d", jobID), now-100, now, exitCode, "boom", jobID,
		); err != nil {
			t.Fatalf("seed job fields: %v", err)
		}
		return jobID
	}

	jobID := makeRunningJob(StatusRunning)
	if err := UpdateJobRunningToQueued(database, jobID); err != nil {
		t.Fatalf("UpdateJobRunningToQueued: %v", err)
	}
	updated, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if updated.Status != StatusQueued {
		t.Fatalf("expected queued status, got %s", updated.Status)
	}
	if updated.SessionName != "" || updated.StartTime != 0 || updated.EndTime != nil || updated.ExitCode != nil || updated.ErrorMessage != "" {
		t.Fatalf("expected run metadata cleared after running->queued, got session=%q start=%d end=%v exit=%v err=%q",
			updated.SessionName, updated.StartTime, updated.EndTime, updated.ExitCode, updated.ErrorMessage)
	}

	jobID = makeRunningJob(StatusStarting)
	if err := UpdateJobStartingToQueued(database, jobID); err != nil {
		t.Fatalf("UpdateJobStartingToQueued: %v", err)
	}
	updated, err = GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if updated.Status != StatusQueued {
		t.Fatalf("expected queued status, got %s", updated.Status)
	}
	if updated.SessionName != "" || updated.StartTime != 0 || updated.EndTime != nil || updated.ExitCode != nil || updated.ErrorMessage != "" {
		t.Fatalf("expected run metadata cleared after starting->queued, got session=%q start=%d end=%v exit=%v err=%q",
			updated.SessionName, updated.StartTime, updated.EndTime, updated.ExitCode, updated.ErrorMessage)
	}

	jobID = makeRunningJob(StatusRunning)
	if err := MarkQueuedByID(database, jobID); err != nil {
		t.Fatalf("MarkQueuedByID: %v", err)
	}
	updated, err = GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if updated.Status != StatusQueued {
		t.Fatalf("expected queued status, got %s", updated.Status)
	}
	if updated.SessionName != "" || updated.StartTime != 0 || updated.EndTime != nil || updated.ExitCode != nil || updated.ErrorMessage != "" {
		t.Fatalf("expected run metadata cleared after mark queued, got session=%q start=%d end=%v exit=%v err=%q",
			updated.SessionName, updated.StartTime, updated.EndTime, updated.ExitCode, updated.ErrorMessage)
	}

	jobID = makeRunningJob(StatusRunning)
	if err := ClearPendingAndUpdateStatus(database, jobID, StatusQueued); err != nil {
		t.Fatalf("ClearPendingAndUpdateStatus queued: %v", err)
	}
	updated, err = GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if updated.Status != StatusQueued {
		t.Fatalf("expected queued status, got %s", updated.Status)
	}
	if updated.SessionName != "" || updated.StartTime != 0 || updated.EndTime != nil || updated.ExitCode != nil || updated.ErrorMessage != "" {
		t.Fatalf("expected run metadata cleared after clear pending queued, got session=%q start=%d end=%v exit=%v err=%q",
			updated.SessionName, updated.StartTime, updated.EndTime, updated.ExitCode, updated.ErrorMessage)
	}

	jobID = makeRunningJob(StatusRunning)
	if err := ClearPendingAndUpdateStatus(database, jobID, StatusDraft); err != nil {
		t.Fatalf("ClearPendingAndUpdateStatus draft: %v", err)
	}
	updated, err = GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if updated.Status != StatusDraft {
		t.Fatalf("expected draft status, got %s", updated.Status)
	}
	if updated.SessionName != "" || updated.StartTime != 0 || updated.EndTime != nil || updated.ExitCode != nil || updated.ErrorMessage != "" {
		t.Fatalf("expected run metadata cleared after clear pending draft, got session=%q start=%d end=%v exit=%v err=%q",
			updated.SessionName, updated.StartTime, updated.EndTime, updated.ExitCode, updated.ErrorMessage)
	}
}

func TestMarkRunningFromTerminalArchivesPreviousRun(t *testing.T) {
	t.Skip("job_runs archival removed; job_attempts tracks history")
}

func TestRequeueByIDArchivesPreviousRun(t *testing.T) {
	t.Skip("job_runs archival removed; job_attempts tracks history")
}

// TestRequeueByID_FailedCloudJob_ViewReportsQueued is a regression test for a
// bug where `weft edit --retry` on a failed rental/cloud job reported success
// locally but `jobs list` continued to show the job as failed. Root cause:
// the cloud branch of RequeueByID only updated attempts with end_time IS NULL,
// so a terminal attempt (exit_code=1, status='failed') was unchanged, and the
// job_status view kept computing 'failed' because its first cloud case only
// matches when the attempt's status='canceled' or cloud_outcome is
// orphaned|canceled. The fix makes the cloud path create a fresh queued
// attempt so the latest attempt drives the view to 'queued'.
func TestRequeueByID_FailedCloudJob_ViewReportsQueued(t *testing.T) {
	database := setupTestDB(t)

	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	// Failed cloud job: terminal attempt with exit_code=1, status='failed',
	// end_time set, launch_id pointing at the rental.
	insertTestJob(t, database, 1, "python train.py", "/tmp", StatusFailed,
		withHost("vastai:42"),
		withLaunch(launchID),
		withExitCode(1),
	)

	before, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID before: %v", err)
	}
	if before.Status != StatusFailed {
		t.Fatalf("before requeue: got status %q, want %q", before.Status, StatusFailed)
	}

	if err := RequeueByID(database, 1); err != nil {
		t.Fatalf("RequeueByID: %v", err)
	}

	after, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID after: %v", err)
	}
	if after.Status != StatusQueued {
		t.Fatalf("after requeue: got status %q, want %q (bug: view still reports failed)", after.Status, StatusQueued)
	}
	// Unplaced: the rental instance is gone, so the scheduler must re-place.
	if after.Host != "" {
		t.Fatalf("after requeue: got host %q, want empty (unplaced)", after.Host)
	}

	// Prior cloud attempt should be marked 'superseded' so retry budgeting
	// does not keep charging elapsed/spend from the failed chain.
	var outcome sql.NullString
	if err := database.QueryRow(
		`SELECT cloud_outcome FROM job_attempts WHERE job_id = 1 AND attempt_number = 1`,
	).Scan(&outcome); err != nil {
		t.Fatalf("query prior attempt outcome: %v", err)
	}
	if outcome.String != AttemptOutcomeSuperseded {
		t.Fatalf("prior attempt cloud_outcome = %q, want %q", outcome.String, AttemptOutcomeSuperseded)
	}

	// A fresh attempt (#2) should exist.
	var count int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = 1`).Scan(&count); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	if count != 2 {
		t.Fatalf("attempt count = %d, want 2 (original failed + fresh queued)", count)
	}
}

// TestRequeueByID_CanceledOnPremJob_ViewReportsQueued is a regression test for
// a bug where `weft restart` on a canceled on-prem job (e.g. wj2365 on studio)
// reported success locally but `weft jobs show` immediately showed the job
// canceled again. Root cause: the on-prem branch of RequeueByID created a
// fresh queued attempt but never cleared jobs.requested_status, so the
// job_status view's "user-level overrides always win" rule
// (`WHEN j.requested_status = 'canceled' THEN 'canceled'`) kept overriding
// the new attempt. The cloud branch (RequeueFreshAttemptByID) already cleared
// the flag; the on-prem branch did not. Fix: mirror that single UPDATE in
// the on-prem path. See specs/job-lifecycle.allium UserRequeuesJob.
func TestRequeueByID_CanceledOnPremJob_ViewReportsQueued(t *testing.T) {
	database := setupTestDB(t)

	// Canceled on-prem job: terminal attempt on an inventory host, no
	// launch_id (so RequeueByID takes the on-prem branch). insertTestJob
	// auto-stamps requested_status='canceled' when status=StatusCanceled.
	insertTestJob(t, database, 1, "python eval.py", "/tmp", StatusCanceled,
		withHost("studio"),
	)

	before, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID before: %v", err)
	}
	if before.Status != StatusCanceled {
		t.Fatalf("before requeue: got status %q, want %q", before.Status, StatusCanceled)
	}
	var beforeIntent sql.NullString
	if err := database.QueryRow(
		`SELECT requested_status FROM jobs WHERE id = 1`,
	).Scan(&beforeIntent); err != nil {
		t.Fatalf("query requested_status before: %v", err)
	}
	if beforeIntent.String != StatusCanceled {
		t.Fatalf("setup precondition: requested_status = %q, want %q", beforeIntent.String, StatusCanceled)
	}

	if err := RequeueByID(database, 1); err != nil {
		t.Fatalf("RequeueByID: %v", err)
	}

	after, err := GetJobByID(database, 1)
	if err != nil {
		t.Fatalf("GetJobByID after: %v", err)
	}
	if after.Status != StatusQueued {
		t.Fatalf("after requeue: got status %q, want %q (bug: view still reports canceled because requested_status not cleared)", after.Status, StatusQueued)
	}

	// requested_status should now reflect the user's new intent (queued),
	// matching what the cloud branch does at internal/db/db.go RequeueFreshAttemptByID.
	var afterIntent sql.NullString
	if err := database.QueryRow(
		`SELECT requested_status FROM jobs WHERE id = 1`,
	).Scan(&afterIntent); err != nil {
		t.Fatalf("query requested_status after: %v", err)
	}
	if afterIntent.String != StatusQueued {
		t.Fatalf("after requeue: requested_status = %q, want %q", afterIntent.String, StatusQueued)
	}
}

func TestUpdateQueuedToRunningCreatesLatestRun(t *testing.T) {
	t.Skip("job_runs archival removed; job_attempts tracks history via LatestRunID → attempt ID")
}

func TestGetGPU_DatabaseFieldTakesPrecedence(t *testing.T) {
	tests := []struct {
		name    string
		gpu     string
		command string
		want    string
	}{
		{
			name:    "database field only",
			gpu:     "3",
			command: "python train.py",
			want:    "3",
		},
		{
			name:    "database field overrides command",
			gpu:     "5",
			command: "env CUDA_VISIBLE_DEVICES=0 python train.py",
			want:    "5",
		},
		{
			name:    "empty database field falls back to command",
			gpu:     "",
			command: "env CUDA_VISIBLE_DEVICES=2 python train.py",
			want:    "2",
		},
		{
			name:    "multiple GPUs in database field",
			gpu:     "0,1,2",
			command: "python train.py",
			want:    "0,1,2",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &Job{GPU: tt.gpu, Command: tt.command}
			got := job.GetGPU()
			if got != tt.want {
				t.Errorf("GetGPU() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestGetGPU_EnvVars(t *testing.T) {
	tests := []struct {
		name    string
		gpu     string
		envVars []string
		command string
		want    string
	}{
		{
			name:    "env vars only",
			envVars: []string{"CUDA_VISIBLE_DEVICES=1"},
			command: "python train.py",
			want:    "1",
		},
		{
			name:    "env vars multiple GPUs",
			envVars: []string{"CUDA_VISIBLE_DEVICES=0,1"},
			command: "python train.py",
			want:    "0,1",
		},
		{
			name:    "env vars override database field",
			gpu:     "3",
			envVars: []string{"CUDA_VISIBLE_DEVICES=1"},
			command: "python train.py",
			want:    "1",
		},
		{
			name:    "env vars override command",
			envVars: []string{"CUDA_VISIBLE_DEVICES=1"},
			command: "CUDA_VISIBLE_DEVICES=0 python train.py",
			want:    "1",
		},
		{
			name:    "env vars with other vars",
			envVars: []string{"FOO=bar", "CUDA_VISIBLE_DEVICES=2", "BAZ=qux"},
			command: "python train.py",
			want:    "2",
		},
		{
			name:    "env vars without CUDA",
			envVars: []string{"FOO=bar"},
			command: "python train.py",
			want:    "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &Job{GPU: tt.gpu, EnvVars: tt.envVars, Command: tt.command}
			got := job.GetGPU()
			if got != tt.want {
				t.Errorf("GetGPU() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestNormalizeCommand(t *testing.T) {
	tests := []struct {
		name       string
		command    string
		wantDir    string
		wantCmd    string
		wantEnvLen int
	}{
		{
			name:       "simple command",
			command:    "python train.py",
			wantDir:    "",
			wantCmd:    "python train.py",
			wantEnvLen: 0,
		},
		{
			name:       "cd prefix",
			command:    "cd /foo/bar && python train.py",
			wantDir:    "/foo/bar",
			wantCmd:    "python train.py",
			wantEnvLen: 0,
		},
		{
			name:       "env prefix",
			command:    "env CUDA_VISIBLE_DEVICES=0 python train.py",
			wantDir:    "",
			wantCmd:    "python train.py",
			wantEnvLen: 1,
		},
		{
			name:       "export prefix",
			command:    "export TMPDIR=/tmp && python train.py",
			wantDir:    "",
			wantCmd:    "python train.py",
			wantEnvLen: 1,
		},
		{
			name:       "cd then export",
			command:    "cd /foo && export TMPDIR=/tmp && python train.py",
			wantDir:    "/foo",
			wantCmd:    "python train.py",
			wantEnvLen: 1,
		},
		{
			name:       "cd then env",
			command:    "cd /foo && env CUDA_VISIBLE_DEVICES=0 python train.py",
			wantDir:    "/foo",
			wantCmd:    "python train.py",
			wantEnvLen: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotDir, gotCmd, gotEnv := NormalizeCommand(tt.command)
			if gotDir != tt.wantDir {
				t.Errorf("NormalizeCommand() dir = %q, want %q", gotDir, tt.wantDir)
			}
			if gotCmd != tt.wantCmd {
				t.Errorf("NormalizeCommand() cmd = %q, want %q", gotCmd, tt.wantCmd)
			}
			if len(gotEnv) != tt.wantEnvLen {
				t.Errorf("NormalizeCommand() env len = %d, want %d (env: %v)", len(gotEnv), tt.wantEnvLen, gotEnv)
			}
		})
	}
}

func TestListJobsPendingReconciliation(t *testing.T) {
	db := setupTestDB(t)

	// Create jobs with different states
	job1ID, _ := RecordQueued(db, "host1", "/tmp", "cmd1", "no pending")
	job2ID, _ := RecordQueued(db, "host1", "/tmp", "cmd2", "has pending")
	job3ID, _ := RecordQueued(db, "host2", "/tmp", "cmd3", "different host")

	// Set pending status on job2 and job3
	SetPendingStatus(db, job2ID, StatusKilled)
	SetPendingStatus(db, job3ID, StatusCanceled)

	// List pending jobs for host1
	jobs, err := ListJobsPendingReconciliation(context.Background(), db, "host1")
	if err != nil {
		t.Fatalf("ListJobsPendingReconciliation failed: %v", err)
	}

	// Should only return job2 (host1 with pending status)
	if len(jobs) != 1 {
		t.Errorf("expected 1 job, got %d", len(jobs))
	}
	if len(jobs) > 0 && jobs[0].ID != job2ID {
		t.Errorf("expected job ID %d, got %d", job2ID, jobs[0].ID)
	}

	// List pending jobs for host2
	jobs, err = ListJobsPendingReconciliation(context.Background(), db, "host2")
	if err != nil {
		t.Fatalf("ListJobsPendingReconciliation failed: %v", err)
	}
	if len(jobs) != 1 {
		t.Errorf("expected 1 job for host2, got %d", len(jobs))
	}

	// Job without pending status should not be included
	_, _ = job1ID, job3ID // silence unused variable warnings
}

// TestSyncFunctionsUpdateLastSyncedStatus verifies that all sync operations
// update both status and last_synced_status together. This prevents bugs where
// a job's status shows one thing but last_synced_status shows another.
func TestEffectiveStatus(t *testing.T) {
	tests := []struct {
		name          string
		status        string
		pendingStatus *string
		host          string
		want          string
	}{
		{
			name:          "no pending status returns actual status",
			status:        StatusRunning,
			pendingStatus: nil,
			host:          "host-a",
			want:          StatusRunning,
		},
		{
			name:          "pending status overrides actual status",
			status:        StatusRunning,
			pendingStatus: ptr(StatusKilled),
			host:          "host-a",
			want:          StatusKilled,
		},
		{
			name:          "queued with pending canceled",
			status:        StatusQueued,
			pendingStatus: ptr(StatusCanceled),
			host:          "host-a",
			want:          StatusCanceled,
		},
		{
			name:          "running with pending paused",
			status:        StatusRunning,
			pendingStatus: ptr(StatusPaused),
			host:          "host-a",
			want:          StatusPaused,
		},
		{
			name:          "paused with pending running (resume)",
			status:        StatusPaused,
			pendingStatus: ptr(StatusRunning),
			host:          "host-a",
			want:          StatusRunning,
		},
		{
			name:          "hostless running is treated as queued",
			status:        StatusRunning,
			pendingStatus: nil,
			host:          "",
			want:          StatusQueued,
		},
		{
			name:          "hostless starting is treated as queued",
			status:        StatusStarting,
			pendingStatus: nil,
			host:          "",
			want:          StatusQueued,
		},
		{
			name:          "hostless paused is treated as queued",
			status:        StatusPaused,
			pendingStatus: nil,
			host:          "",
			want:          StatusQueued,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &Job{
				Status:        tt.status,
				PendingStatus: tt.pendingStatus,
				Host:          tt.host,
			}
			got := job.EffectiveStatus()
			if got != tt.want {
				t.Errorf("EffectiveStatus() = %q, want %q", got, tt.want)
			}
		})
	}
}

// ptr returns a pointer to the given string (helper for tests)
func ptr(s string) *string {
	return &s
}

func TestSyncFunctionsUpdateLastSyncedStatus(t *testing.T) {
	db := setupTestDB(t)

	t.Run("RecordCompletionByID updates last_synced_status", func(t *testing.T) {
		jobID, _ := RecordQueued(db, "host1", "/tmp", "cmd1", "test")
		MarkQueuedJobRunning(db, jobID) // First transition to running

		transitioned, err := RecordCompletionByIDWithTransition(db, jobID, 0, time.Now().Unix())
		if err != nil {
			t.Fatalf("RecordCompletionByID failed: %v", err)
		}
		if !transitioned {
			t.Fatal("RecordCompletionByIDWithTransition transitioned = false, want true")
		}

		job, _ := GetJobByID(db, jobID)
		if job.Status != StatusCompleted {
			t.Errorf("status = %s, want %s", job.Status, StatusCompleted)
		}
		if job.LastSyncedStatus != StatusCompleted {
			t.Errorf("last_synced_status = %s, want %s", job.LastSyncedStatus, StatusCompleted)
		}

		transitioned, err = RecordCompletionByIDWithTransition(db, jobID, 0, time.Now().Unix())
		if err != nil {
			t.Fatalf("RecordCompletionByID repeat failed: %v", err)
		}
		if transitioned {
			t.Fatal("RecordCompletionByIDWithTransition repeat transitioned = true, want false")
		}
	})

	t.Run("RecordCompletionByID accepts failed status", func(t *testing.T) {
		// This tests the race condition recovery: a job was marked failed locally
		// but the status file on remote shows it actually completed
		jobID, _ := RecordQueued(db, "host1", "/tmp", "cmd-failed", "test")
		MarkQueuedJobRunning(db, jobID)
		MarkDeadByID(db, jobID) // Mark as failed (simulating race condition)

		// Now sync finds status file showing completion
		err := RecordCompletionByID(db, jobID, 0, time.Now().Unix())
		if err != nil {
			t.Fatalf("RecordCompletionByID from failed status should not error: %v", err)
		}

		job, _ := GetJobByID(db, jobID)
		if job.Status != StatusCompleted {
			t.Errorf("status = %s, want %s", job.Status, StatusCompleted)
		}
	})

	t.Run("RecordCompletionByID accepts dead status", func(t *testing.T) {
		// Similar to above but starting from dead status
		jobID, _ := RecordQueued(db, "host1", "/tmp", "cmd-dead", "test")
		MarkQueuedJobRunning(db, jobID)
		// Simulate marking as dead (using direct SQL since there's no MarkDead function that sets StatusDead)
		db.Exec("UPDATE job_attempts SET status = ? WHERE job_id = ? AND end_time IS NULL", StatusDead, jobID)

		err := RecordCompletionByID(db, jobID, 0, time.Now().Unix())
		if err != nil {
			t.Fatalf("RecordCompletionByID from dead status should not error: %v", err)
		}

		job, _ := GetJobByID(db, jobID)
		if job.Status != StatusCompleted {
			t.Errorf("status = %s, want %s", job.Status, StatusCompleted)
		}
	})

	t.Run("MarkDeadByID updates last_synced_status", func(t *testing.T) {
		jobID, _ := RecordQueued(db, "host1", "/tmp", "cmd2", "test")
		MarkQueuedJobRunning(db, jobID)

		err := MarkDeadByID(db, jobID)
		if err != nil {
			t.Fatalf("MarkDeadByID failed: %v", err)
		}

		job, _ := GetJobByID(db, jobID)
		if job.Status != StatusFailed {
			t.Errorf("status = %s, want %s", job.Status, StatusFailed)
		}
		if job.LastSyncedStatus != StatusFailed {
			t.Errorf("last_synced_status = %s, want %s", job.LastSyncedStatus, StatusFailed)
		}
	})

	t.Run("MarkQueuedJobRunning updates last_synced_status", func(t *testing.T) {
		jobID, _ := RecordQueued(db, "host1", "/tmp", "cmd3", "test")

		err := MarkQueuedJobRunning(db, jobID)
		if err != nil {
			t.Fatalf("MarkQueuedJobRunning failed: %v", err)
		}

		job, _ := GetJobByID(db, jobID)
		if job.Status != StatusRunning {
			t.Errorf("status = %s, want %s", job.Status, StatusRunning)
		}
		if job.LastSyncedStatus != StatusRunning {
			t.Errorf("last_synced_status = %s, want %s", job.LastSyncedStatus, StatusRunning)
		}
	})

	t.Run("MarkQueuedByID updates last_synced_status", func(t *testing.T) {
		jobID, _ := RecordQueued(db, "host1", "/tmp", "cmd4", "test")
		MarkQueuedJobRunning(db, jobID) // First make it running

		err := MarkQueuedByID(db, jobID) // Then reset to queued (sync found it still queued)
		if err != nil {
			t.Fatalf("MarkQueuedByID failed: %v", err)
		}

		job, _ := GetJobByID(db, jobID)
		if job.Status != StatusQueued {
			t.Errorf("status = %s, want %s", job.Status, StatusQueued)
		}
		if job.LastSyncedStatus != StatusQueued {
			t.Errorf("last_synced_status = %s, want %s", job.LastSyncedStatus, StatusQueued)
		}
	})
}

func TestSetJobInputsOutputs(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "hostA", "/tmp", "python train.py", "test")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}

	// Set inputs
	inputs := []string{"hf:meta-llama/Llama-3-8B", "hf-dataset:allenai/dolma"}
	if err := SetJobInputs(database, jobID, inputs); err != nil {
		t.Fatalf("set inputs: %v", err)
	}

	// Set outputs
	outputs := []string{"checkpoint:llama-ft-v1"}
	if err := SetJobOutputs(database, jobID, outputs); err != nil {
		t.Fatalf("set outputs: %v", err)
	}

	// Read back
	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}

	if len(job.Inputs) != 2 {
		t.Fatalf("inputs len = %d, want 2", len(job.Inputs))
	}
	if job.Inputs[0] != "hf:meta-llama/Llama-3-8B" {
		t.Errorf("inputs[0] = %q, want %q", job.Inputs[0], "hf:meta-llama/Llama-3-8B")
	}
	if job.Inputs[1] != "hf-dataset:allenai/dolma" {
		t.Errorf("inputs[1] = %q, want %q", job.Inputs[1], "hf-dataset:allenai/dolma")
	}

	if len(job.Outputs) != 1 {
		t.Fatalf("outputs len = %d, want 1", len(job.Outputs))
	}
	if job.Outputs[0] != "checkpoint:llama-ft-v1" {
		t.Errorf("outputs[0] = %q, want %q", job.Outputs[0], "checkpoint:llama-ft-v1")
	}

	// Clear inputs
	if err := SetJobInputs(database, jobID, nil); err != nil {
		t.Fatalf("clear inputs: %v", err)
	}
	job, err = GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job after clear: %v", err)
	}
	if len(job.Inputs) != 0 {
		t.Fatalf("expected inputs cleared, got %v", job.Inputs)
	}
	if len(job.Outputs) != 1 {
		t.Fatalf("outputs should still be set, got %v", job.Outputs)
	}
}

func TestRecordQueuedSetsLastSyncedStatus(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueued(database, "hostA", "/tmp", "echo test", "test")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}

	if job.LastSyncedStatus != "" {
		t.Errorf("last_synced_status = %q, want empty", job.LastSyncedStatus)
	}
}

func TestUpdateLastSyncedStatusSkipsTerminalJobs(t *testing.T) {
	database := SetupTestDB(t)

	for _, terminalStatus := range []string{StatusFailed, StatusDead, StatusKilled, StatusCanceled} {
		t.Run(terminalStatus, func(t *testing.T) {
			jobID, err := RecordQueued(database, "hostA", "/tmp", "echo test", "test")
			if err != nil {
				t.Fatalf("record queued: %v", err)
			}

			// Set job to terminal status (trigger syncs to job_attempts)
			_, err = database.Exec("UPDATE job_attempts SET status = ?, last_synced_status = ? WHERE job_id = ? AND end_time IS NULL",
				terminalStatus, terminalStatus, jobID)
			if err != nil {
				t.Fatalf("set terminal status: %v", err)
			}

			// Attempt to overwrite last_synced_status
			err = UpdateLastSyncedStatus(database, jobID, StatusQueued)
			if err != nil {
				t.Fatalf("UpdateLastSyncedStatus: %v", err)
			}

			job, err := GetJobByID(database, jobID)
			if err != nil {
				t.Fatalf("get job: %v", err)
			}

			if job.LastSyncedStatus != terminalStatus {
				t.Errorf("last_synced_status = %q, want %q (should not be overwritten)", job.LastSyncedStatus, terminalStatus)
			}
		})
	}
}

func TestJobInputsOutputsEmptyByDefault(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "hostA", "/tmp", "echo test", "test")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}

	if job.Inputs != nil {
		t.Errorf("expected nil inputs for new job, got %v", job.Inputs)
	}
	if job.Outputs != nil {
		t.Errorf("expected nil outputs for new job, got %v", job.Outputs)
	}
}

// TestCleanupStaleAttempts_SkipsJobsWithCompletedAttempt verifies that
// cleanupStaleAttempts does not create replacement attempts for jobs that
// already have a completed attempt, even if another attempt is open on a
// failed launch. This prevents the bug where a blank replacement attempt
// loses the launch association.
func TestCleanupStaleAttempts_SkipsJobsWithCompletedAttempt(t *testing.T) {
	database := SetupTestDB(t)

	// Create a failed launch.
	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "A100",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Create a job and assign it to the failed launch.
	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatal(err)
	}

	// Simulate: a different mechanism already completed this job (e.g., R2 sync
	// from a different launch). Create a second completed attempt.
	if _, err := CreateAttempt(database, jobID, "vastai:12345", nil, StatusCompleted); err != nil {
		t.Fatal(err)
	}

	// Count attempts before repair.
	var countBefore int
	database.QueryRow("SELECT COUNT(*) FROM job_attempts WHERE job_id = ?", jobID).Scan(&countBefore)

	if err := cleanupStaleAttempts(database); err != nil {
		t.Fatalf("cleanupStaleAttempts: %v", err)
	}

	// Should NOT have created a new blank attempt.
	var countAfter int
	database.QueryRow("SELECT COUNT(*) FROM job_attempts WHERE job_id = ?", jobID).Scan(&countAfter)

	if countAfter != countBefore {
		t.Errorf("expected %d attempts (unchanged), got %d — cleanupStaleAttempts should skip jobs with a completed attempt", countBefore, countAfter)
	}

	// The job should still show as completed.
	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != StatusCompleted {
		t.Errorf("expected status=completed, got %q", job.Status)
	}
}

func TestStartupRepair_FixesCompletedCloudAttemptsMissingExitCode(t *testing.T) {
	database := SetupTestDB(t)

	launchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "A100",
	})
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatal(err)
	}
	if err := MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatal(err)
	}

	endTime := time.Now().Unix()
	if _, err := database.Exec(
		`UPDATE job_attempts
		 SET status = ?, end_time = ?, exit_code = NULL, last_synced_status = ?, cloud_outcome = ?
		 WHERE job_id = ? AND end_time IS NULL`,
		StatusCompleted, endTime, StatusRunning, AttemptOutcomeCompleted, jobID,
	); err != nil {
		t.Fatalf("inject broken completed attempt: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != StatusCompleted {
		t.Fatalf("pre-condition job status = %q, want %q", job.Status, StatusCompleted)
	}

	if err := startupRepair(database); err != nil {
		t.Fatal(err)
	}

	job, err = GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != StatusCompleted {
		t.Fatalf("job status after repair = %q, want %q", job.Status, StatusCompleted)
	}
	if job.ExitCode == nil || *job.ExitCode != 0 {
		t.Fatalf("job exit_code after repair = %v, want 0", job.ExitCode)
	}

	var lastSynced string
	if err := database.QueryRow(
		`SELECT COALESCE(last_synced_status, '') FROM job_attempts WHERE job_id = ? ORDER BY attempt_number DESC LIMIT 1`,
		jobID,
	).Scan(&lastSynced); err != nil {
		t.Fatalf("query repaired last_synced_status: %v", err)
	}
	if lastSynced != StatusCompleted {
		t.Fatalf("last_synced_status after repair = %q, want %q", lastSynced, StatusCompleted)
	}
}

// TestRepairOrphanedCompletedAttempts verifies that the repair migration
// correctly associates orphaned completed attempts with the correct launch
// by finding a sibling launch that ran other jobs from the same original launch.
func TestRepairOrphanedCompletedAttempts(t *testing.T) {
	database := SetupTestDB(t)

	// Create a failed launch (the original assignment that triggered cleanup).
	failedLaunchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "A100",
		GPUClass: "A100",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Create a completed replacement launch with same GPU class.
	goodLaunchID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "A100",
		GPUClass: "A100",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Create two jobs: jobA (orphaned) and jobB (properly completed on goodLaunch).
	// Both were originally assigned to failedLaunch.
	jobA, err := RecordQueuedWithGPU(database, "", "/tmp", "echo A", "test", "A100")
	if err != nil {
		t.Fatal(err)
	}
	jobB, err := RecordQueuedWithGPU(database, "", "/tmp", "echo B", "test", "A100")
	if err != nil {
		t.Fatal(err)
	}

	// Assign both jobs to the failed launch (creating attempt 2 on each).
	if err := SetJobLaunchID(database, jobA, failedLaunchID); err != nil {
		t.Fatal(err)
	}
	if err := SetJobLaunchID(database, jobB, failedLaunchID); err != nil {
		t.Fatal(err)
	}

	// Simulate cleanup: cancel the failed-launch attempts for jobA, create blank attempt 3.
	database.Exec(
		`UPDATE job_attempts SET status = 'canceled', end_time = 1000 WHERE job_id = ? AND launch_id = ?`,
		jobA, failedLaunchID,
	)
	if _, err := CreateAttempt(database, jobA, "", nil, StatusQueued); err != nil {
		t.Fatal(err)
	}
	// Mark jobA's blank attempt as completed (simulating R2 sync without launch_id).
	database.Exec(
		`UPDATE job_attempts SET status = 'completed', start_time = 200, end_time = 300, exit_code = 0
		 WHERE job_id = ? AND id = (SELECT MAX(id) FROM job_attempts WHERE job_id = ?)`,
		jobA, jobA,
	)

	// Simulate cleanup for jobB: cancel the failed-launch attempt, then properly
	// reassign to the good launch and complete.
	database.Exec(
		`UPDATE job_attempts SET status = 'canceled', end_time = 1000 WHERE job_id = ? AND launch_id = ?`,
		jobB, failedLaunchID,
	)
	if _, err := CreateAttempt(database, jobB, "", &goodLaunchID, StatusCompleted); err != nil {
		t.Fatal(err)
	}

	if err := startupRepair(database); err != nil {
		t.Fatal(err)
	}

	job, err := GetJobByID(database, jobA)
	if err != nil {
		t.Fatal(err)
	}

	if job.LaunchID == nil || *job.LaunchID != goodLaunchID {
		t.Errorf("expected launch_id=%d (good launch), got %v", goodLaunchID, job.LaunchID)
	}
	if job.Host != "" {
		t.Errorf("expected rental job host to be hidden, got %q", job.Host)
	}
}

// TestCleanupStaleAttempts_SkipsCompletedInstances verifies that
// cleanupStaleAttempts does not create replacement attempts for jobs on
// completed instances. These jobs should be finalized by R2 result sync.
func TestCleanupStaleAttempts_SkipsCompletedInstances(t *testing.T) {
	database := SetupTestDB(t)

	// Create a completed instance with an open (unfinalized) job attempt.
	instanceID, err := CreateLaunch(database, &Launch{
		Status:   LaunchStatusCompleted,
		Provider: "vastai",
		GPUSpec:  "A100",
	})
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "test", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatal(err)
	}

	// Record the original attempt ID.
	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	origRunID := job.LatestRunID

	if err := cleanupStaleAttempts(database); err != nil {
		t.Fatalf("cleanupStaleAttempts: %v", err)
	}

	// The attempt should NOT have been replaced — still the same run ID.
	job, err = GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LatestRunID == nil || origRunID == nil || *job.LatestRunID != *origRunID {
		t.Errorf("expected attempt to be preserved (run_id=%v), got run_id=%v", origRunID, job.LatestRunID)
	}
	if job.LaunchID == nil || *job.LaunchID != instanceID {
		t.Errorf("expected launch_id=%d, got %v", instanceID, job.LaunchID)
	}
}

func TestRewriteQueryForMissingCLIOverrides(t *testing.T) {
	query := `SELECT id, placement_reasons, cli_overrides, launch_id FROM job_status WHERE tombstoned = 0`
	rewritten, ok := rewriteQueryForMissingCLIOverrides(query, fmt.Errorf("SQL logic error: no such column: job_status.cli_overrides (1)"))
	if !ok {
		t.Fatal("expected rewrite for missing cli_overrides")
	}
	if strings.Contains(rewritten, "placement_reasons, cli_overrides, launch_id") {
		t.Fatalf("rewrite did not replace cli_overrides expression: %q", rewritten)
	}
	if !strings.Contains(rewritten, "NULL AS cli_overrides") {
		t.Fatalf("rewrite missing NULL alias: %q", rewritten)
	}
}

// A sell-out before create or a price-authorization hold ends the attempt
// canceled with no start time. Neither is the job's failure: five of them must
// not exhaust the per-job cloud attempt budget.
func TestCountLaunchAttempts_ExcludesCanceledBeforeStart(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "test job", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	for i := 0; i < 5; i++ {
		if i > 0 {
			if _, err := CreateAttempt(database, jobID, "", nil, StatusQueued); err != nil {
				t.Fatalf("create attempt %d: %v", i, err)
			}
		}
		launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusFailed, Provider: "runpod", GPUSpec: "A100-PCIE"})
		if err != nil {
			t.Fatalf("create launch %d: %v", i, err)
		}
		if err := SetJobLaunchID(database, jobID, launchID); err != nil {
			t.Fatalf("set launch %d: %v", i, err)
		}
		if err := CloseLaunchAttempt(database, jobID, AttemptOutcomeCancelled); err != nil {
			t.Fatalf("close attempt %d: %v", i, err)
		}
	}
	count, err := CountLaunchAttempts(database, jobID)
	if err != nil {
		t.Fatalf("CountLaunchAttempts: %v", err)
	}
	if count != 0 {
		t.Fatalf("CountLaunchAttempts = %d after five canceled-before-start attempts, want 0", count)
	}
}
