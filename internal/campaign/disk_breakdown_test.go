package campaign

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
)

// Collecting diagnostics must preserve the placement requirement and expose
// the components and bound that actually determine it.
func TestComputeGroupDiskEstimate_BreakdownMatchesEstimateGroupDisk(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python bench.py", "", "")
	if err != nil {
		t.Fatal(err)
	}
	digest := strings.Repeat("b", 64)
	if err := db.InsertJobPayload(database, db.JobPayload{
		JobID: jobID, Name: "dataset", StoredPath: "payloads/" + digest,
		SizeBytes: 150_000_000_000, SHA256: digest, R2Key: "assets/" + digest,
	}); err != nil {
		t.Fatal(err)
	}
	floor := 200
	job := &db.Job{
		ID:      jobID,
		Command: "python bench.py",
		Metadata: &db.JobMetadata{
			Disk: &db.JobDiskMetadata{DiskGB: floor},
		},
	}
	group := InstanceGroup{Jobs: []*db.Job{job}}

	want, _, err := EstimateGroupDisk(context.Background(), group, database, nil)
	if err != nil {
		t.Fatal(err)
	}
	estimate := &DiskEstimate{}
	_, _, err = estimateGroupDiskWith(context.Background(), group, database, nil, nil, estimate)
	if err != nil {
		t.Fatal(err)
	}
	if estimate.RequiredGB != want {
		t.Fatalf("breakdown RequiredGB = %d, EstimateGroupDisk = %d; breakdown and placement total diverged", estimate.RequiredGB, want)
	}

	// 150GB payload → 150 GB; default image, no CUDA → base 6 + non-CUDA 3.
	if estimate.Payloads.GB != 150 {
		t.Fatalf("payloads gb = %d, want 150 (ceil of the recorded payload bytes)", estimate.Payloads.GB)
	}
	if estimate.InputTotalGB != 159 {
		t.Fatalf("input total = %d, want 159 (150 payload + 6 base + 3 non-CUDA)", estimate.InputTotalGB)
	}
	if estimate.Binding != DiskBindingExplicitFloor {
		t.Fatalf("binding = %q, want %q (the 200GB explicit floor outbids the 159GB input sum)", estimate.Binding, DiskBindingExplicitFloor)
	}
	if estimate.FloorGB != 200 || estimate.RequiredGB != 200 {
		t.Fatalf("floor/required = %d/%d, want 200/200", estimate.FloorGB, estimate.RequiredGB)
	}
}

// The precedence stack: every input can only raise the estimate; the explicit
// ceiling is applied last and can lower it below the minimum and the floor.
func TestComputeGroupDiskEstimate_BindingPrecedence(t *testing.T) {
	cases := []struct {
		name         string
		job          *db.Job
		wantBinding  string
		wantRequired int
	}{
		{
			name:         "tiny job sits at the default minimum",
			job:          &db.Job{ID: 1, Command: "echo hi"},
			wantBinding:  DiskBindingMinDefault,
			wantRequired: DefaultMinDiskGB,
		},
		{
			name: "explicit floor outbids the minimum",
			job: &db.Job{ID: 2, Command: "echo hi",
				Metadata: &db.JobMetadata{Disk: &db.JobDiskMetadata{DiskGB: 96}}},
			wantBinding:  DiskBindingExplicitFloor,
			wantRequired: 96,
		},
		{
			name: "ceiling wins over a contradictory floor",
			job: &db.Job{ID: 3, Command: "echo hi",
				Metadata: &db.JobMetadata{Disk: &db.JobDiskMetadata{DiskGB: 96, DiskMaxGB: 55}}},
			wantBinding:  DiskBindingExplicitCap,
			wantRequired: 55,
		},
		{
			name: "ceiling above the estimate is a no-op",
			job: &db.Job{ID: 4, Command: "echo hi",
				Metadata: &db.JobMetadata{Disk: &db.JobDiskMetadata{DiskMaxGB: 90}}},
			wantBinding:  DiskBindingMinDefault,
			wantRequired: DefaultMinDiskGB,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			estimate := &DiskEstimate{}
			_, _, err := estimateGroupDiskWith(context.Background(), InstanceGroup{Jobs: []*db.Job{tc.job}}, nil, nil, nil, estimate)
			if err != nil {
				t.Fatalf("computeGroupDiskEstimate: %v", err)
			}
			if estimate.Binding != tc.wantBinding {
				t.Fatalf("binding = %q, want %q", estimate.Binding, tc.wantBinding)
			}
			if estimate.RequiredGB != tc.wantRequired {
				t.Fatalf("required = %d, want %d", estimate.RequiredGB, tc.wantRequired)
			}
		})
	}

}

// When usable history exists it must outbid the input sum, and the breakdown
// must say so; when it is missing, the breakdown names the missingness instead
// of presenting a zero or a small number.
func TestComputeGroupDiskEstimate_HistoryWinsAndIsNamedWhenMissing(t *testing.T) {
	database := db.SetupTestDB(t)
	const project, command = "disk-breakdown-proj", "python bench.py"
	addHistoricalDiskRecord(t, database, project, command, 70_000_000_000)

	job := &db.Job{ID: 42, Project: project, Command: command}
	estimate := &DiskEstimate{}
	_, _, err := estimateGroupDiskWith(context.Background(), InstanceGroup{Jobs: []*db.Job{job}}, database, nil, nil, estimate)
	if err != nil {
		t.Fatal(err)
	}
	if !estimate.History.Found || !estimate.History.Applied {
		t.Fatalf("history = %+v, want found and applied", estimate.History)
	}
	const wantGB = 86 // ceil(70 × 1.15 + 5).
	if estimate.History.GB != wantGB || estimate.RequiredGB != wantGB {
		t.Fatalf("history/required = %d/%d, want %d (empirical requirement from the recorded peak)", estimate.History.GB, estimate.RequiredGB, wantGB)
	}
	if estimate.Binding != DiskBindingHistory {
		t.Fatalf("binding = %q, want %q", estimate.Binding, DiskBindingHistory)
	}

	noHistory := &db.Job{ID: 43, Project: project, Command: "python other.py"}
	_, _, err = estimateGroupDiskWith(context.Background(), InstanceGroup{Jobs: []*db.Job{noHistory}}, database, nil, nil, estimate)
	if err != nil {
		t.Fatal(err)
	}
	if estimate.History.Found || estimate.History.Applied {
		t.Fatalf("history = %+v, want not found and not applied", estimate.History)
	}
	if estimate.History.NotUsableReason == "" {
		t.Fatal("missing history must be named, not silently zero")
	}
	if estimate.Binding != DiskBindingMinDefault || estimate.RequiredGB != DefaultMinDiskGB {
		t.Fatalf("no-history estimate = (%q, %d), want (%q, %d)", estimate.Binding, estimate.RequiredGB, DiskBindingMinDefault, DefaultMinDiskGB)
	}
}

// Unresolved input refs keep their conservative fallback, and the breakdown
// names it as a fallback state — never as a zero and never as absence.
func TestEstimateJobDiskBreakdown_NamesUnresolvedFallback(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/models/breakdown/good-model/tree/main":
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(`[{"path":"model.bin","size":10000000000}]`))
		case "/api/datasets/wikitext":
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(`{"id":"wikitext"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	t.Setenv("HOME", t.TempDir())
	t.Cleanup(dataloc.OverrideHFURLsForTesting(server.URL, server.Client()))

	job := &db.Job{
		ID:      1,
		Project: "hf-fallback-proj",
		Command: "python train.py",
		Inputs:  []string{"hf:breakdown/good-model", "hf:wikitext"},
	}
	estimate, err := EstimateJobDiskBreakdown(context.Background(), job, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if estimate.HF.State != DiskHFStateFallback {
		t.Fatalf("hf state = %q, want %q", estimate.HF.State, DiskHFStateFallback)
	}
	if len(estimate.HF.UnresolvedRefs) != 1 || estimate.HF.UnresolvedRefs[0] != "hf:wikitext" {
		t.Fatalf("unresolved refs = %v, want [hf:wikitext]", estimate.HF.UnresolvedRefs)
	}
	if estimate.HF.ResolvedBytes != 10_000_000_000 {
		t.Fatalf("resolved bytes = %d, want 10GB from the test API", estimate.HF.ResolvedBytes)
	}
	if estimate.HF.UnresolvedFallbackBytes != int64(UnresolvedHFFallbackGB)*1_000_000_000 {
		t.Fatalf("fallback bytes = %d, want the %dGB per-ref budget", estimate.HF.UnresolvedFallbackBytes, UnresolvedHFFallbackGB)
	}
	// ceil((10 + 20) * 1.5) = 45 — one ceil over the combined raw sum.
	if estimate.HF.GB != 45 {
		t.Fatalf("hf gb = %d, want 45", estimate.HF.GB)
	}
}

// Without an R2 client the needs component is zero because the evidence is
// unreachable, and the breakdown must say that instead of implying no need
// has a footprint.
func TestEstimateJobDiskBreakdown_NeedsWithoutR2AreNamedOmitted(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "python eval.py", "eval")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("load job: %v", err)
	}
	job.Needs = []string{"dataset:producer@v1"}

	estimate, err := EstimateJobDiskBreakdown(context.Background(), job, database, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !estimate.Needs.Omitted || estimate.Needs.OmitReason == "" {
		t.Fatalf("needs = %+v, want omitted with a named reason", estimate.Needs)
	}
	if estimate.Needs.Bytes != 0 || estimate.Needs.GB != 0 {
		t.Fatalf("needs bytes = %d/%d, want the omitted zero", estimate.Needs.Bytes, estimate.Needs.GB)
	}
}

// Heavy command dependencies: the breakdown's aggregated per-dep entries must
// sum to exactly the term the input total uses.
func TestComputeGroupDiskEstimate_HeavyDepsSumMatchesInputTotal(t *testing.T) {
	group := InstanceGroup{Jobs: []*db.Job{
		{ID: 1, Command: "uv run --with vllm bench.py"},
		{ID: 2, Command: "uv run --with vllm bench2.py"},
	}}
	estimate := &DiskEstimate{}
	_, _, err := estimateGroupDiskWith(context.Background(), group, nil, nil, nil, estimate)
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, dep := range estimate.HeavyCommandDeps {
		total += dep.GB
	}
	want := commandDepHeadroomGB(group)
	if total != want {
		t.Fatalf("heavy deps breakdown sums to %d, want %d (the input total's term)", total, want)
	}
	scalar, _, err := EstimateGroupDisk(context.Background(), group, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if estimate.RequiredGB != scalar || estimate.InputTotalGB != scalar {
		t.Fatalf("diagnostic requirement = %d, scalar = %d, input sum = %d; collecting heavy-dependency evidence changed the placement requirement", estimate.RequiredGB, scalar, estimate.InputTotalGB)
	}
	// vllm pulls torch transitively: 2 attempts × (vllm + torch).
	if want != 2*(heavyDepAttemptGB["vllm"]+heavyDepAttemptGB["torch"]) {
		t.Fatalf("commandDepHeadroomGB = %d, want per-attempt vllm+torch twice", want)
	}
	found := map[string]int{}
	for _, dep := range estimate.HeavyCommandDeps {
		found[dep.Dep] = dep.GB
	}
	if found["vllm"] != 2*heavyDepAttemptGB["vllm"] || found["torch"] != 2*heavyDepAttemptGB["torch"] {
		t.Fatalf("heavy deps = %v, want per-attempt values aggregated over both jobs", estimate.HeavyCommandDeps)
	}
	// Declared-on-command heavy deps select the full CUDA setup overhead even
	// without pyproject CUDA deps.
	if estimate.Overhead.CUDAState != DiskCUDAStateFull || !estimate.Overhead.CUDADetected {
		t.Fatalf("overhead = %+v, want full CUDA setup detected via the command deps", estimate.Overhead)
	}
	if estimate.Overhead.GB != BaseOverheadGB+CUDAOverheadGB {
		t.Fatalf("overhead gb = %d, want %d (default image + full CUDA setup)", estimate.Overhead.GB, BaseOverheadGB+CUDAOverheadGB)
	}
}

// A canceled context aborts the estimate as an error — never as a confident
// zero-floor breakdown.

func TestFreshPyTorchImageEstimateRequiresRuntimeConformance(t *testing.T) {
	dir := writeReuseProject(t, `"torch"`)
	group := InstanceGroup{
		Image: "pytorch/pytorch:2.7.0-cuda12.8-cudnn9-runtime",
		Jobs:  []*db.Job{{ID: 1, WorkingDir: dir, Command: "python train.py"}},
	}
	estimate := &DiskEstimate{}
	if _, _, err := estimateGroupDiskWith(context.Background(), group, nil, nil, nil, estimate); err != nil {
		t.Fatal(err)
	}
	if estimate.Overhead.CUDAState != DiskCUDAStateFull || estimate.Overhead.CUDAGB != CUDAOverheadGB || !estimate.Overhead.CUDADetected {
		t.Fatalf("fresh PyTorch image overhead = %+v, want full detected CUDA headroom", estimate.Overhead)
	}
}

func TestDiskOverheadBreakdownClassifiesReducedPyTorchOnlyWithEligibility(t *testing.T) {
	image := "pytorch/pytorch:2.7.0-cuda12.8-cudnn9-runtime"
	reduced := diskOverheadBreakdown(image, BaseOverheadGB+imageOverheadGB(image)+CUDAOverheadWithPyTorchImageGB, true)
	if reduced.CUDAState != DiskCUDAStateReducedPyTorch || !reduced.CUDADetected {
		t.Fatalf("eligible reduced overhead = %+v, want detected reduced PyTorch state", reduced)
	}
	unproven := diskOverheadBreakdown(image, BaseOverheadGB+imageOverheadGB(image)+CUDAOverheadWithPyTorchImageGB, false)
	if unproven.CUDAState != DiskCUDAStateUnverifiedPyTorch || !unproven.CUDADetected {
		t.Fatalf("unproven reduced overhead = %+v, want detected but unverified PyTorch CUDA", unproven)
	}
}

func TestEstimateJobDiskBreakdown_CancelledContextIsError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := EstimateJobDiskBreakdown(ctx, &db.Job{ID: 1, Command: "echo hi"}, nil, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled estimate = %v, want context.Canceled", err)
	}
}

func TestDiskBreakdownNeedsDistinguishesUnknownFromMeasuredZero(t *testing.T) {
	for _, tc := range []struct {
		name    string
		denied  bool
		present bool
		bytes   int64
		omitted bool
	}{
		{name: "forbidden", denied: true, omitted: true},
		{name: "payload missing", omitted: true},
		{name: "published empty file", present: true},
		{name: "published nonempty file", present: true, bytes: 3_000_000_001},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			producerID, err := db.RecordQueued(database, "", "", "produce", "producer")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.CreateAttempt(database, producerID, "host-alpha", nil, db.StatusRunning); err != nil {
				t.Fatal(err)
			}
			exit := 0
			if err := db.CloseAttempt(database, producerID, db.StatusCompleted, &exit, time.Now().Unix()); err != nil {
				t.Fatal(err)
			}
			_, key := recordProducerPublication(t, database, producerID, "outputs/payload", db.PublicationExecutionComplete, db.PublicationStateReady)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				w.Header().Set("Content-Type", "application/xml")
				if tc.denied {
					w.WriteHeader(http.StatusForbidden)
					fmt.Fprint(w, "<Error><Code>AccessDenied</Code></Error>")
					return
				}
				if req.URL.Query().Get("list-type") != "2" {
					t.Errorf("unexpected R2 request: %s", req.URL)
					http.NotFound(w, req)
					return
				}
				fmt.Fprint(w, "<ListBucketResult>")
				if tc.present {
					fmt.Fprintf(w, "<Contents><Key>%s</Key><Size>%d</Size></Contents>", key, tc.bytes)
				}
				fmt.Fprint(w, "</ListBucketResult>")
			}))
			defer server.Close()
			client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "fixture", AccessKeyID: "test", SecretAccessKey: "test"})
			if err != nil {
				t.Fatal(err)
			}
			job := &db.Job{ID: producerID + 1, Command: "consume", Needs: []string{fmt.Sprintf("outputs/payload:%d", producerID)}}
			report, err := EstimateJobDiskBreakdown(context.Background(), job, database, client)
			if err != nil {
				t.Fatal(err)
			}
			if report.Needs.Omitted != tc.omitted || (report.Needs.OmitReason != "") != tc.omitted {
				t.Fatalf("needs state = %+v, want omitted=%t", report.Needs, tc.omitted)
			}
			if report.Needs.Bytes != tc.bytes {
				t.Fatalf("needs bytes = %d, want %d", report.Needs.Bytes, tc.bytes)
			}
			if tc.bytes > 0 && report.Needs.GB != 4 {
				t.Fatalf("3 GB + 1 byte requires 4 GB, got %d", report.Needs.GB)
			}
		})
	}
}

func TestDiskBreakdownNoNeedsIsKnownZeroWithoutR2(t *testing.T) {
	report, err := EstimateJobDiskBreakdown(context.Background(), &db.Job{ID: 1, Command: "echo ready"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if report.Needs.Omitted || report.Needs.Bytes != 0 || report.Needs.OmitReason != "" {
		t.Fatalf("no declared needs = %+v, want known zero rather than missing evidence", report.Needs)
	}
}

func TestDiskBreakdownCancelsInFlightHFMetadata(t *testing.T) {
	for _, tc := range []struct {
		name         string
		input        string
		datasetProbe bool
	}{
		{name: "model", input: "hf:cancel-fixture/model"},
		{name: "pinned file", input: "hf-file:scope/repo@" + strings.Repeat("a", 40) + "/weights.bin"},
		{name: "dataset probe", input: "hf:cancel-fixture/dataset", datasetProbe: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			started, canceled := make(chan struct{}, 1), make(chan struct{}, 1)
			release := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				if tc.datasetProbe && strings.Contains(request.URL.Path, "/tree/main") {
					http.NotFound(w, request)
					return
				}
				// Drain POST bodies so net/http can observe a closed client
				// connection while the handler waits for cancellation.
				if _, err := io.Copy(io.Discard, request.Body); err != nil {
					return
				}
				started <- struct{}{}
				select {
				case <-request.Context().Done():
					canceled <- struct{}{}
				case <-release:
				}
			}))
			defer server.Close()
			defer close(release)
			client := server.Client()
			client.Timeout = 3 * time.Second
			t.Cleanup(dataloc.OverrideHFURLsForTesting(server.URL, client))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			type result struct {
				estimate *DiskEstimate
				err      error
			}
			done := make(chan result, 1)
			go func() {
				estimate, err := EstimateJobDiskBreakdown(ctx, &db.Job{ID: 1, Command: "consume", Inputs: []string{tc.input}}, nil, nil)
				done <- result{estimate, err}
			}()
			select {
			case <-started:
			case <-time.After(3 * time.Second):
				t.Fatal("HF metadata request never entered its controlled endpoint")
			}
			cancel()
			select {
			case got := <-done:
				if !errors.Is(got.err, context.Canceled) || got.estimate != nil {
					t.Fatalf("canceled metadata estimate = %+v, %v; want cancellation without a partial report", got.estimate, got.err)
				}
			case <-time.After(time.Second):
				t.Fatal("disk estimate ignored caller cancellation during HF metadata I/O")
			}
			select {
			case <-canceled:
			case <-time.After(time.Second):
				t.Fatal("estimate returned without canceling its HF HTTP request")
			}
		})
	}
}

func TestDiskBreakdownUnsupportedInputIsNotMeasuredZero(t *testing.T) {
	estimate, err := EstimateJobDiskBreakdown(context.Background(), &db.Job{ID: 1, Command: "consume", Inputs: []string{"hf-dataset:scope/dataset"}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if estimate.HF.State != DiskHFStateIncomplete || estimate.HF.RawBytes != 0 {
		t.Fatalf("unsupported input evidence = %+v; want an explicit incomplete contribution", estimate.HF)
	}
}
