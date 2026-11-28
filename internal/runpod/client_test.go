package runpod

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
)

func TestCatalogRejectsHTTPProblem(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"title":"Unauthorized","detail":"invalid API key"}`))
	}))
	defer server.Close()
	old := v2EndpointURL
	v2EndpointURL = server.URL
	t.Cleanup(func() { v2EndpointURL = old })
	_, err := fetchCatalogGPUs(context.Background(), cloud.RunpodCloudTypeCommunity, 1, "")
	if err == nil || !strings.Contains(err.Error(), "401") || !strings.Contains(err.Error(), "invalid API key") {
		t.Fatalf("catalog error = %v", err)
	}
}

func TestCatalogRejectsMissingGPUs(t *testing.T) {
	for _, payload := range []string{"null", "{}", `{"gpus":null}`} {
		t.Run(payload, func(t *testing.T) {
			t.Setenv("RUNPOD_API_KEY", "test-key")
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(payload)) }))
			defer server.Close()
			old := v2EndpointURL
			v2EndpointURL = server.URL
			t.Cleanup(func() { v2EndpointURL = old })
			if _, err := fetchCatalogGPUs(context.Background(), cloud.RunpodCloudTypeCommunity, 1, ""); err == nil {
				t.Fatalf("accepted %s", payload)
			}
		})
	}
}

func TestV2TemplateCommandAllowsCommas(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/templates" {
			t.Errorf("request: %s %s", r.Method, r.URL.Path)
		}
		var body struct {
			Cmd []string `json:"cmd"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if len(body.Cmd) != 3 || body.Cmd[2] != "echo a,b" {
			t.Errorf("cmd = %v", body.Cmd)
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"tpl-1","name":"weft-bootstrap-test","image":"runpod/base","args":"","cmd":["bash","-lc","echo a,b"]}`))
	}))
	defer server.Close()
	old := v2EndpointURL
	v2EndpointURL = server.URL
	t.Cleanup(func() { v2EndpointURL = old })
	_, err := NewCloudClient().createTemplate(context.Background(), BootstrapTemplateSpec{Name: "weft-bootstrap-test", Image: "runpod/base", StartCommand: "bash -lc echo a,b"})
	if err != nil {
		t.Fatal(err)
	}
}

func TestSelfDestructCmdDoesNotMaskDeleteFailure(t *testing.T) {
	client := NewCloudClient()
	cmd := client.SelfDestructCmd("pod-123", "")
	if strings.Contains(cmd, "|| true") {
		t.Fatalf("SelfDestructCmd masks delete failures: %q", cmd)
	}
	if strings.Contains(cmd, "2>/dev/null") {
		t.Fatalf("SelfDestructCmd hides delete stderr: %q", cmd)
	}
	if !strings.Contains(cmd, `curl --fail`) || !strings.Contains(cmd, `-X DELETE`) || !strings.Contains(cmd, `https://api.runpod.io/v2/pods/${RUNPOD_POD_ID:-pod-123}`) || !strings.Contains(cmd, `Authorization: Bearer ${RUNPOD_API_KEY:-}`) {
		t.Fatalf("SelfDestructCmd = %q, want v2 DELETE with pod key", cmd)
	}
	if strings.ContainsAny(cmd, ",'\u0027") || strings.Contains(cmd, "runpodctl") {
		t.Fatalf("SelfDestructCmd cannot contain comma, quote or CLI: %q", cmd)
	}
}

func TestBuildCreatePodBody_DefaultTemplateAndExplicitImage(t *testing.T) {
	body, err := buildCreatePodBody("NVIDIA L4", cloud.CreateOpts{Image: cloud.DefaultRunpodImage, RunpodCloudType: cloud.RunpodCloudTypeSecure})
	if err != nil || body.TemplateID != officialRunpodUbuntuTemplateID || body.Image != "" || body.Cloud != "SECURE" || body.Name == "" || !body.StartSSH {
		t.Fatalf("default image request = %+v, %v", body, err)
	}
	body, err = buildCreatePodBody("NVIDIA L4", cloud.CreateOpts{Image: "runpod/pytorch:stable", MinCUDAVersion: "12.8", RunpodRegistryID: "reg-123"})
	if err != nil || body.Image != "runpod/pytorch:stable" || body.TemplateID != "" || body.GPU.MinCudaVersion != "12.8" || body.Registry != "reg-123" {
		t.Fatalf("explicit image request = %+v, %v", body, err)
	}
	_, err = buildCreatePodBody("RTX 4090", cloud.CreateOpts{Image: "ubuntu:22.04", OnStartCmd: "echo hello"})
	if !errors.Is(err, ErrPerPodStartupUnsupported) {
		t.Fatalf("startup error = %v", err)
	}
}

func TestParseCreatedPodID_JSON(t *testing.T) {
	data, err := json.Marshal(Pod{ID: "pod-123"})
	if err != nil {
		t.Fatalf("marshal pod: %v", err)
	}
	id, err := parseCreatedPodID(data)
	if err != nil {
		t.Fatalf("parseCreatedPodID: %v", err)
	}
	if id != "pod-123" {
		t.Fatalf("id = %q, want %q", id, "pod-123")
	}
}

func TestParsePodRejectsNullOrMissingIdentity(t *testing.T) {
	for _, input := range []string{"null", `{ "desiredStatus": "RUNNING" }`} {
		if _, err := parsePod([]byte(input)); err == nil {
			t.Fatalf("parsePod(%q) returned nil error", input)
		}
	}
}

func TestParsePodsRejectsMissingIdentity(t *testing.T) {
	if _, err := parsePods([]byte(`[{"desiredStatus":"RUNNING"}]`)); err == nil {
		t.Fatal("parsePods accepted a row without a provider ID")
	}
}

func TestParsePodsRejectsEmptyOrNullResponse(t *testing.T) {
	for _, payload := range []string{"", "null"} {
		if _, err := parsePods([]byte(payload)); err == nil {
			t.Fatalf("parsePods accepted malformed response %q", payload)
		}
	}
}

func TestCatalogOffersExactL4AndStock(t *testing.T) {
	var gpus []catalogGPU
	for _, id := range []string{"NVIDIA L4", "NVIDIA L40", "NVIDIA L40S"} {
		gpu := catalogGPU{ID: id, Name: id, Memory: 24, Community: true, Availability: "HIGH"}
		gpu.Price.Community = 0.44
		gpu.MaxCount.Community = 2
		gpus = append(gpus, gpu)
	}
	offers, err := offersFromCatalog(gpus, cloud.OfferConstraints{GPUClass: "l4", MinGPUMemGB: 20})
	if err != nil || len(offers) != 1 || offers[0].ProviderID != "NVIDIA L4" || offers[0].StockStatus != "High" {
		t.Fatalf("offers = %+v, err = %v", offers, err)
	}
	gpus[0].Availability = "NONE"
	offers, err = offersFromCatalog(gpus, cloud.OfferConstraints{GPUClass: "l4"})
	if err != nil || len(offers) != 0 {
		t.Fatalf("none stock: %+v, %v", offers, err)
	}
}

func TestCatalogOffersMaxGPUMemGB(t *testing.T) {
	gpu40 := catalogGPU{ID: "a100-40", Name: "A100 40GB", Memory: 40, Community: true, Availability: "HIGH"}
	gpu40.Price.Community = 1.5
	gpu40.MaxCount.Community = 1
	gpu80 := catalogGPU{ID: "a100-80", Name: "A100 80GB", Memory: 80, Community: true, Availability: "HIGH"}
	gpu80.Price.Community = 2.0
	gpu80.MaxCount.Community = 1
	offers, err := offersFromCatalog([]catalogGPU{gpu40, gpu80}, cloud.OfferConstraints{MaxGPUMemGB: 40})
	if err != nil {
		t.Fatal(err)
	}
	if len(offers) != 1 || offers[0].ProviderID != "a100-40" {
		t.Fatalf("offers = %+v, want only a100-40", offers)
	}
}

func TestCatalogAvailabilityAndPrices(t *testing.T) {
	for _, tc := range []struct {
		availability string
		want         string
	}{
		{"NONE", ""}, {"LOW", "Low"}, {"MEDIUM", "Medium"}, {"HIGH", "High"}, {"", ""},
	} {
		gpu := catalogGPU{ID: "NVIDIA L4", Name: "L4", Community: true, Memory: 24, Availability: tc.availability}
		gpu.Price.Community = 0.5
		gpu.MaxCount.Community = 2
		offers, err := offersFromCatalog([]catalogGPU{gpu}, cloud.OfferConstraints{NumGPUs: 2})
		if err != nil {
			t.Fatal(err)
		}
		if tc.want == "" && len(offers) != 0 {
			t.Fatalf("%s: %+v", tc.availability, offers)
		}
		if tc.want != "" && (len(offers) != 1 || offers[0].StockStatus != tc.want || offers[0].CostPerHour != 1) {
			t.Fatalf("%s: %+v", tc.availability, offers)
		}
		gpu.Price.Community = 0 // no catalog on-demand price: never invent a bid rate
		offers, err = offersFromCatalog([]catalogGPU{gpu}, cloud.OfferConstraints{})
		if err != nil || len(offers) != 0 {
			t.Fatalf("zero-price offer: %+v, %v", offers, err)
		}
	}
}

func TestCatalogOffersRejectsMissingIdentity(t *testing.T) {
	_, err := offersFromCatalog([]catalogGPU{{Name: "anonymous"}}, cloud.OfferConstraints{})
	if err == nil {
		t.Fatal("catalog accepted GPU without an ID")
	}
}

func TestSearchOffersUsesV2CatalogOnEachCall(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != http.MethodGet || r.URL.Path != "/catalog/gpus" || r.URL.Query().Get("cloud") != "COMMUNITY" || r.URL.Query().Get("product") != "POD" || r.URL.Query().Get("include") != "AVAILABILITY" || r.URL.Query().Get("count") != "2" {
			t.Errorf("request = %s %s", r.Method, r.URL)
		}
		wantCUDA := "12.8"
		if calls == 2 {
			wantCUDA = ""
		}
		if got := r.URL.Query().Get("minCudaVersion"); got != wantCUDA {
			t.Errorf("minCudaVersion = %q, want %q", got, wantCUDA)
		}
		_, _ = w.Write([]byte(`{"gpus":[{"id":"offer-4090","name":"RTX 4090","memory":24,"secure":true,"community":true,"price":{"secure":0.74,"community":0.44},"maxCount":{"secure":8,"community":4},"availability":"HIGH"}]}`))
	}))
	defer server.Close()
	old := v2EndpointURL
	v2EndpointURL = server.URL
	t.Cleanup(func() { v2EndpointURL = old })
	for i := range 2 {
		constraints := cloud.OfferConstraints{NumGPUs: 2}
		if i == 0 {
			constraints.MinCUDAVersion = "12.8"
		}
		offers, err := NewCloudClient().SearchOffers(constraints)
		if err != nil || len(offers) != 1 || offers[0].CostPerHour != 0.88 || offers[0].StockStatus != "High" {
			t.Fatalf("offers = %+v, err = %v", offers, err)
		}
	}
	if calls != 2 {
		t.Fatalf("calls = %d", calls)
	}
}

func TestSearchOffersUsesClientCloudType(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("cloud") != "SECURE" {
			t.Errorf("query = %s", r.URL.RawQuery)
		}
		_, _ = w.Write([]byte(`{"gpus":[{"id":"offer-4090","name":"RTX 4090","memory":24,"secure":true,"community":true,"price":{"secure":0.74,"community":0.44},"maxCount":{"secure":8,"community":4},"availability":"HIGH"}]}`))
	}))
	defer server.Close()
	old := v2EndpointURL
	v2EndpointURL = server.URL
	t.Cleanup(func() { v2EndpointURL = old })
	offers, err := NewCloudClientWithCloudType(cloud.RunpodCloudTypeSecure).SearchOffers(cloud.OfferConstraints{})
	if err != nil || len(offers) != 1 || offers[0].CostPerHour != 0.74 {
		t.Fatalf("offers = %+v, err = %v", offers, err)
	}
}

func TestCreateInstanceCreditExhaustion(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	status := http.StatusPaymentRequired
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/pods" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"title":"Payment Required","detail":"Insufficient balance"}`))
	}))
	defer server.Close()
	old := v2EndpointURL
	v2EndpointURL = server.URL
	t.Cleanup(func() { v2EndpointURL = old })
	for _, tc := range []struct {
		status int
		credit bool
	}{{402, true}, {400, false}, {403, false}} {
		status = tc.status
		_, err := NewCloudClient().CreateInstance("NVIDIA L4", cloud.CreateOpts{Image: "ubuntu:22.04"})
		if errors.Is(err, cloud.ErrAccountCreditExhausted) != tc.credit {
			t.Fatalf("status %d: error = %v; credit = %v", status, err, tc.credit)
		}
	}
}

func TestCheckAPIKeyV2(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	valid := true
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/account/ssh-keys" || r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		if !valid {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"title":"Unauthorized","detail":"invalid key"}`))
			return
		}
		_, _ = w.Write([]byte(`{"keys":[]}`))
	}))
	defer server.Close()
	old := v2EndpointURL
	v2EndpointURL = server.URL
	t.Cleanup(func() { v2EndpointURL = old })
	if err := NewCloudClient().CheckAPIKey(); err != nil {
		t.Fatal(err)
	}
	valid = false
	if err := NewCloudClient().CheckAPIKey(); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("invalid key: %v", err)
	}
}

func TestPodFromMapCapturesMachineMetadata(t *testing.T) {
	pod := podFromMap(map[string]any{
		"id":           "pod-123",
		"status":       "RUNNING",
		"dataCenterId": "EU-SE-1",
		"machine": map[string]any{
			"id": "machine-9",
		},
	})
	inst := podToInstance(pod)
	if inst.MachineID != "machine-9" {
		t.Fatalf("MachineID = %q, want machine-9", inst.MachineID)
	}
	if inst.DataCenter != "EU-SE-1" {
		t.Fatalf("DataCenter = %q, want EU-SE-1", inst.DataCenter)
	}
}

func TestPodFromMapCapturesNestedDataCenter(t *testing.T) {
	pod := podFromMap(map[string]any{
		"id":     "pod-123",
		"status": "RUNNING",
		"machine": map[string]any{
			"id": "machine-9",
			"dataCenter": map[string]any{
				"id": "US-KS-2",
			},
		},
	})
	if pod.MachineID != "machine-9" {
		t.Fatalf("MachineID = %q, want machine-9", pod.MachineID)
	}
	if pod.DataCenter != "US-KS-2" {
		t.Fatalf("DataCenter = %q, want US-KS-2", pod.DataCenter)
	}
}

func TestShowInstanceUsesV2DetailWithoutMachineIdentity(t *testing.T) {
	prev := fetchPodDetailFunc
	t.Cleanup(func() { fetchPodDetailFunc = prev })
	fetchPodDetailFunc = func(_ context.Context, podID string) (*Pod, error) {
		if podID != "pod-123" {
			t.Fatalf("podID = %q, want pod-123", podID)
		}
		return &Pod{ID: podID, Status: "RUNNING", DataCenter: "US-KS-2"}, nil
	}

	inst, err := NewCloudClient().ShowInstance("pod-123")
	if err != nil {
		t.Fatalf("ShowInstance: %v", err)
	}
	if inst.MachineID != "" {
		t.Fatalf("MachineID = %q, want empty on v2", inst.MachineID)
	}
	if inst.DataCenter != "US-KS-2" {
		t.Fatalf("DataCenter = %q, want US-KS-2", inst.DataCenter)
	}
}

func TestWaitReadyReturnsNotFoundAfterPodDisappears(t *testing.T) {
	prev := fetchPodDetailFunc
	t.Cleanup(func() { fetchPodDetailFunc = prev })
	calls := 0
	fetchPodDetailFunc = func(context.Context, string) (*Pod, error) {
		calls++
		if calls == 1 {
			return &Pod{ID: "pod-123", Status: "STARTING"}, nil
		}
		return nil, cloud.ErrInstanceNotFound
	}
	_, err := NewCloudClient().waitReady("pod-123", 100*time.Millisecond, time.Millisecond)
	if !errors.Is(err, cloud.ErrInstanceNotFound) {
		t.Fatalf("WaitReady error = %v, want ErrInstanceNotFound", err)
	}
}

func TestWaitReadyAllowsInitialPodNotFound(t *testing.T) {
	prev := fetchPodDetailFunc
	t.Cleanup(func() { fetchPodDetailFunc = prev })
	calls := 0
	fetchPodDetailFunc = func(context.Context, string) (*Pod, error) {
		calls++
		if calls == 1 {
			return nil, cloud.ErrInstanceNotFound
		}
		return &Pod{ID: "pod-123", Status: "RUNNING"}, nil
	}
	inst, err := NewCloudClient().waitReady("pod-123", 100*time.Millisecond, time.Millisecond)
	if err != nil {
		t.Fatalf("WaitReady: %v", err)
	}
	if inst.ProviderID != "pod-123" || inst.Status != cloud.ProviderStatusRunning {
		t.Fatalf("instance = %+v, want running pod-123", inst)
	}
}

func TestV2SSHRequiresDirectEndpoint(t *testing.T) {
	servePodSSH(t, `{"ssh":{"direct":null,"proxy":{"host":"ssh.runpod.io","port":22,"username":"token","command":"ssh token@ssh.runpod.io"}}}`)
	_, err := NewCloudClient().fetchSSHCommand(context.Background(), "pod-123")
	if !isPodNotReadyError(err) {
		t.Fatalf("proxy-only pod must not be used for bootstrap: %v", err)
	}
}

func TestInjectNonInteractiveSSHOptions(t *testing.T) {
	t.Cleanup(func() { cloud.SetSSHIdentityFile("") })
	cloud.SetSSHIdentityFile("")
	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "typical runpodctl command",
			in:   "ssh -i /tmp/runpod_key -p 22000 root@1.2.3.4",
			want: "ssh -F /dev/null -o BatchMode=yes -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o IdentitiesOnly=yes -o IdentityAgent=none -i /tmp/runpod_key -p 22000 root@1.2.3.4",
		},
		{
			name: "leading whitespace",
			in:   "  ssh root@host",
			want: "ssh -F /dev/null -o BatchMode=yes -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o IdentitiesOnly=yes -o IdentityAgent=none root@host",
		},
		{
			name: "does not duplicate existing identities option",
			in:   "ssh -o IdentitiesOnly=yes -i /tmp/runpod_key -p 22000 root@1.2.3.4",
			want: "ssh -F /dev/null -o BatchMode=yes -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o IdentityAgent=none -o IdentitiesOnly=yes -i /tmp/runpod_key -p 22000 root@1.2.3.4",
		},
		{
			name: "recognizes split option form",
			in:   "ssh -o IdentitiesOnly=yes -o BatchMode=yes -i /tmp/runpod_key root@host",
			want: "ssh -F /dev/null -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o IdentityAgent=none -o IdentitiesOnly=yes -o BatchMode=yes -i /tmp/runpod_key root@host",
		},
		{
			name: "non-ssh command left alone",
			in:   "scp file root@host:/tmp/",
			want: "scp file root@host:/tmp/",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := injectNonInteractiveSSHOptions(tc.in)
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestInjectNonInteractiveSSHOptions_UsesConfiguredIdentity(t *testing.T) {
	t.Cleanup(func() { cloud.SetSSHIdentityFile("") })
	cloud.SetSSHIdentityFile("/tmp/weft_cloud_ed25519")

	got := injectNonInteractiveSSHOptions("ssh root@host")
	want := "ssh -F /dev/null -o BatchMode=yes -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o IdentitiesOnly=yes -o IdentityAgent=none -i '/tmp/weft_cloud_ed25519' root@host"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestInjectNonInteractiveSSHOptions_ConfiguredIdentityReplacesRunpodIdentity(t *testing.T) {
	t.Cleanup(func() { cloud.SetSSHIdentityFile("") })
	cloud.SetSSHIdentityFile("/tmp/weft_cloud_ed25519")

	got := injectNonInteractiveSSHOptions("ssh -i /tmp/RunPod-Key-Go -p 22000 root@1.2.3.4")
	want := "ssh -F /dev/null -o BatchMode=yes -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o IdentitiesOnly=yes -o IdentityAgent=none -i '/tmp/weft_cloud_ed25519' -p 22000 root@1.2.3.4"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestProbeDriverVersion(t *testing.T) {
	servePodSSH(t, `{"ssh":{"proxy":null,"direct":{"host":"1.2.3.4","port":22000,"username":"root","command":"ssh -p 22000 root@1.2.3.4"}}}`)
	client := NewCloudClient()

	var gotCommand string
	client.runLocalCommand = func(_ context.Context, command string) ([]byte, error) {
		gotCommand = command
		return []byte("550.127.05\n"), nil
	}

	got, err := client.ProbeDriverVersion(context.Background(), "pod-123")
	if err != nil {
		t.Fatalf("ProbeDriverVersion: %v", err)
	}
	if got != "550.127.05\n" {
		t.Fatalf("driver output = %q, want 550.127.05", got)
	}
	for _, want := range []string{
		"-o BatchMode=yes",
		"-o StrictHostKeyChecking=no",
		"nvidia-smi --query-gpu=driver_version --format=csv,noheader",
	} {
		if !strings.Contains(gotCommand, want) {
			t.Fatalf("probe command %q missing %q", gotCommand, want)
		}
	}
}

func TestBootstrapFromR2WithProgressQuotesAdversarialBucketAndKey(t *testing.T) {
	servePodSSH(t, `{"ssh":{"direct":{"host":"1.2.3.4","port":22000,"username":"root","command":"ssh -p 22000 root@1.2.3.4"},"proxy":null}}`)
	client := NewCloudClient()

	var gotCommand string
	client.runLocalCommand = func(_ context.Context, command string) ([]byte, error) {
		gotCommand = command
		return []byte("ok\n"), nil
	}

	// Adversarial bucket/key containing spaces and shell variable references.
	// Under the old double-quoted rclone path these would be expanded by the
	// remote shell; under the fixed single-quoted path they are literal.
	bucket := `my bucket`
	bootstrapKey := `bootstrap/42.sh $HOME`
	if err := client.BootstrapFromR2WithProgress(context.Background(), "pod-123", bucket, bootstrapKey, nil); err != nil {
		t.Fatalf("BootstrapFromR2WithProgress: %v", err)
	}

	// The command must be a single ssh invocation followed by one quoted remote
	// command argument. The rclone path must be single-quoted on the remote side
	// so that shell metacharacters in bucket/key are treated as literal path
	// components, not as remote command substitutions.
	if !strings.HasPrefix(gotCommand, "ssh ") {
		t.Fatalf("command does not start with ssh: %q", gotCommand)
	}
	if strings.Contains(gotCommand, `"r2:`) {
		t.Fatalf("command uses double-quoted rclone path: %q", gotCommand)
	}
	if !strings.Contains(gotCommand, "rclone cat '") {
		t.Fatalf("command does not single-quote the rclone path: %q", gotCommand)
	}
	// Confirm the literal bucket/key are present inside the quoted remote command.
	if !strings.Contains(gotCommand, bucket) {
		t.Fatalf("command missing bucket: %q", gotCommand)
	}
	if !strings.Contains(gotCommand, bootstrapKey) {
		t.Fatalf("command missing bootstrap key: %q", gotCommand)
	}
}

func TestBootstrapFromR2WithProgressSafelyQuotesCommandSubstitution(t *testing.T) {
	servePodSSH(t, `{"ssh":{"direct":{"host":"1.2.3.4","port":22000,"username":"root","command":"ssh -p 22000 root@1.2.3.4"},"proxy":null}}`)
	client := NewCloudClient()

	var gotCommand string
	client.runLocalCommand = func(_ context.Context, command string) ([]byte, error) {
		gotCommand = command
		return []byte("ok\n"), nil
	}

	bucket := `bucket`
	bootstrapKey := `bootstrap/$(whoami).sh`
	if err := client.BootstrapFromR2WithProgress(context.Background(), "pod-123", bucket, bootstrapKey, nil); err != nil {
		t.Fatalf("BootstrapFromR2WithProgress: %v", err)
	}

	// The rclone path must be single-quoted so the remote shell treats
	// $(whoami) as literal characters, not as a command substitution.
	if strings.Contains(gotCommand, `"r2:`) {
		t.Fatalf("command uses double-quoted rclone path: %q", gotCommand)
	}
	if !strings.Contains(gotCommand, "rclone cat '") {
		t.Fatalf("command does not single-quote the rclone path: %q", gotCommand)
	}
}

func TestWaitForSSHCommand_RespectsContextDeadline(t *testing.T) {
	servePodSSH(t, `{"ssh":{"direct":null,"proxy":{"host":"ssh.runpod.io","port":22,"username":"token","command":"ssh token@ssh.runpod.io"}}}`)
	client := NewCloudClient()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := client.waitForSSHCommand(ctx, "pod-123")
	if err == nil {
		t.Fatal("expected timeout error")
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("waitForSSHCommand took too long after deadline: %s", elapsed)
	}
}

// The catalog filters replace the runpodctl output parser's: cloud type picks
// the price and drops unsupported types, and memory floors and generation
// classes filter as placement does.
func TestCatalogOffersCloudTypeMemoryAndClass(t *testing.T) {
	gpu := func(id, name string, mem int, secure bool, securePrice, communityPrice float64) catalogGPU {
		g := catalogGPU{ID: id, Name: name, Memory: mem, Secure: secure, Community: true, Availability: "MEDIUM"}
		g.Price.Secure, g.Price.Community = securePrice, communityPrice
		g.MaxCount.Secure, g.MaxCount.Community = 8, 8
		return g
	}
	gpus := []catalogGPU{
		gpu("NVIDIA GeForce RTX 4090", "RTX 4090", 24, true, 0.74, 0.44),
		gpu("NVIDIA A100 80GB PCIe", "A100 80GB", 80, true, 1.89, 1.19),
		gpu("NVIDIA GeForce RTX 2080 Ti", "RTX 2080 Ti", 11, false, 0, 0.10),
	}

	offers, err := offersFromCatalog(gpus, cloud.OfferConstraints{})
	if err != nil || len(offers) != 3 || offers[0].CostPerHour != 0.44 || offers[0].StockStatus != "Medium" {
		t.Fatalf("community offers = %+v, %v; want 3 at community price", offers, err)
	}
	offers, err = offersFromCatalog(gpus, cloud.OfferConstraints{RunpodCloudType: cloud.RunpodCloudTypeSecure})
	if err != nil || len(offers) != 2 || offers[0].CostPerHour != 0.74 {
		t.Fatalf("secure offers = %+v, %v; want 2 at secure price", offers, err)
	}
	offers, err = offersFromCatalog(gpus, cloud.OfferConstraints{MinGPUMemGB: 80})
	if err != nil || len(offers) != 1 || offers[0].GPUName != "A100 80GB" {
		t.Fatalf("80GB offers = %+v, %v; want the A100", offers, err)
	}
	offers, err = offersFromCatalog(gpus, cloud.OfferConstraints{GPUClass: "ampere+", MinGPUMemGB: 24})
	if err != nil || len(offers) != 2 {
		t.Fatalf("ampere+ offers = %+v, %v; want the 4090 and the A100, not the 2080 Ti", offers, err)
	}
}

func TestCreateInstanceAllocationEvidence(t *testing.T) {
	for _, tc := range []struct {
		name, body                    string
		status, podPosts              int
		startup, registry, missingKey bool
		unknown                       bool
	}{
		{name: "unsupported startup", startup: true},
		{name: "registry setup failure", registry: true, status: http.StatusUnauthorized, body: `{"title":"Unauthorized"}`},
		{name: "SSH file failure", missingKey: true},
		{name: "documented credit rejection", status: http.StatusPaymentRequired, body: `{"title":"Insufficient balance"}`, podPosts: 1},
		{name: "request timeout", status: http.StatusRequestTimeout, body: `{"title":"Request timeout"}`, podPosts: 1, unknown: true},
		{name: "server failure", status: http.StatusInternalServerError, body: `{"title":"Server error"}`, podPosts: 1, unknown: true},
		{name: "missing allocation identity", status: http.StatusOK, body: `{}`, podPosts: 1, unknown: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("RUNPOD_API_KEY", "test-key")
			pods := make(chan struct{}, 8)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && r.URL.Path == "/pods" {
					pods <- struct{}{}
				}
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			old := v2EndpointURL
			v2EndpointURL = server.URL
			t.Cleanup(func() { v2EndpointURL = old })
			opts := cloud.CreateOpts{Image: "ubuntu:22.04"}
			if tc.startup {
				opts.OnStartCmd = "echo setup"
			}
			if tc.registry {
				opts.RegistryAuth = &cloud.RegistryAuth{Host: "registry.invalid", Username: "test", Password: "test"}
			}
			if tc.missingKey {
				opts.SSHPublicKeyFile = t.TempDir() + "/missing.pub"
			}
			inst, err := NewCloudClient().CreateInstance("NVIDIA L4", opts)
			if err == nil || inst != nil {
				t.Fatalf("failed create result: instance=%+v error=%v", inst, err)
			}
			want := cloud.CreateAllocationNone
			if tc.unknown {
				want = cloud.CreateAllocationUnknown
			}
			if got := cloud.CreateAllocation(err); got != want || len(pods) != tc.podPosts {
				t.Fatalf("disposition=%v want=%v, pod POSTs=%d want=%d; error=%v", got, want, len(pods), tc.podPosts, err)
			}
		})
	}
}
