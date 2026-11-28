package campaign

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/secrets"
	"github.com/osteele/weft/internal/vastai"
)

// vastListingStub stands in for the vastai CLI on PATH so clients built by the
// production constructors run their real listing and credential paths.
type vastListingStub struct {
	dir string
}

func shellQuoteTest(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

func installVastListingStub(t *testing.T) *vastListingStub {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", filepath.Join(dir, "secrets.json"))
	t.Setenv("HOME", dir)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(dir, "config"))
	t.Setenv("VAST_API_KEY", "")
	stub := &vastListingStub{dir: dir}
	script := "#!/bin/sh\n" +
		"printf '%s\\n' \"$*\" >> " + shellQuoteTest(stub.path("calls")) + "\n" +
		"if [ \"$1 $2\" = \"show instances\" ] && [ \"$(cat " + shellQuoteTest(stub.path("mode")) + ")\" = ok ]; then\n" +
		"  cat " + shellQuoteTest(stub.path("listing")) + "\n" +
		"  exit 0\n" +
		"fi\n" +
		"echo 'requests.exceptions.ConnectionError: Max retries exceeded' >&2\n" +
		"exit 1\n"
	stub.fail(t)
	pending := stub.path("vastai.tmp")
	if err := os.WriteFile(pending, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(pending, stub.path("vastai")); err != nil {
		t.Fatal(err)
	}
	// A child forked concurrently by another test can briefly inherit the
	// write descriptor (ETXTBSY); wait it out, as stubVastSearch does.
	deadline := time.Now().Add(10 * time.Second)
	for {
		err := exec.Command(stub.path("vastai")).Run()
		var exitErr *exec.ExitError
		if err == nil || errors.As(err, &exitErr) {
			break
		}
		if !errors.Is(err, syscall.ETXTBSY) || time.Now().After(deadline) {
			t.Fatalf("stub not executable: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := os.Remove(stub.path("calls")); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return stub
}

func (s *vastListingStub) path(name string) string { return filepath.Join(s.dir, name) }

func (s *vastListingStub) account(t *testing.T, key string) {
	t.Helper()
	if err := secrets.Set(vastai.VastLauncherKeySecret, key); err != nil {
		t.Fatal(err)
	}
}

func (s *vastListingStub) list(t *testing.T, rawJSON string) {
	t.Helper()
	if err := os.WriteFile(s.path("listing"), []byte(rawJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.path("mode"), []byte("ok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func (s *vastListingStub) fail(t *testing.T) {
	t.Helper()
	if err := os.WriteFile(s.path("mode"), []byte("fail\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func (s *vastListingStub) calls(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(s.path("calls"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSpace(string(data)), "\n")
}

// rediscoveredVastClient builds a client exactly as cloudproviders.Discover's
// Vast.ai loader does after its availability check: a fresh vastai.Client
// wrapped in a fresh CloudClient. Every call is a new client value.
func rediscoveredVastClient() cloud.Client {
	return vastai.NewCloudClient(vastai.NewClient())
}

func TestProviderListingLastGoodSurvivesClientRediscovery(t *testing.T) {
	stub := installVastListingStub(t)
	stub.account(t, "vast-launcher-key-a")
	r := NewReconciler()
	r.deadConfirmTime = -1

	stub.list(t, `[{"id":101,"actual_status":"exited"}]`)
	first := rediscoveredVastClient()
	before := r.batchFetchProviderInstances(context.Background(), []cloud.Client{first})["vastai"]
	if before.err != nil || before.instances["101"].Status != "exited" || before.lastGood.observedAt.IsZero() {
		t.Fatalf("successful pass did not record an observation: %+v", before)
	}
	observedAt := before.lastGood.observedAt

	// A pass in which discovery could not reach Vast.ai: no Vast client at
	// all, but the provider is still configured. Absence is unknown.
	r.ForgetUnconfiguredProviderListings([]cloud.Provider{cloud.ProviderVastai, cloud.ProviderRunpod})
	runpodOnly := &cloud.MockClient{ProviderVal: cloud.ProviderRunpod, AccountIdentityVal: "runpod-account"}
	r.batchFetchProviderInstances(context.Background(), []cloud.Client{runpodOnly})

	const gap = 5 * time.Millisecond
	time.Sleep(gap)
	stub.fail(t)
	second := rediscoveredVastClient()
	if second == first {
		t.Fatal("rediscovery reused the client value; the test would not exercise identity keying")
	}
	outage := r.batchFetchProviderInstances(context.Background(), []cloud.Client{second})["vastai"]
	if outage.err == nil || outage.instances != nil {
		t.Fatalf("failed listing became a current observation: %+v", outage)
	}
	if !outage.lastGood.observedAt.Equal(observedAt) || outage.lastGood.instances["101"].Status != "exited" {
		t.Fatalf("rediscovered client lost the last-good observation: %+v", outage)
	}
	if age := time.Since(outage.lastGood.observedAt); age < gap {
		t.Fatalf("last-good age was refreshed: %s", age)
	}
	// Another outage with yet another fresh client: age keeps growing.
	again := r.batchFetchProviderInstances(context.Background(), []cloud.Client{rediscoveredVastClient()})["vastai"]
	if !again.lastGood.observedAt.Equal(observedAt) {
		t.Fatalf("repeated outage refreshed the observation time: %+v", again)
	}

	// The retained facts remain advisory on the production reconcile path.
	database := setupTestDB(t)
	defer database.Close()
	launch, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "A100"})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetLaunchProviderID(database, launch, "101"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ReconcileLaunches(context.Background(), database, []cloud.Client{rediscoveredVastClient()}, nil); err != nil {
		t.Fatal(err)
	}
	got, err := db.GetLaunch(database, launch)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != db.LaunchStatusRunning {
		t.Fatalf("stale last-good terminal fact changed the launch to %q", got.Status)
	}
	transitions, err := db.GetProviderStatusTransitions(database, launch)
	if err != nil {
		t.Fatal(err)
	}
	for _, transition := range transitions {
		if transition.NewStatus == "exited" {
			t.Fatalf("stale provider fact became authoritative: %+v", transition)
		}
	}
	listings := 0
	for _, call := range stub.calls(t) {
		if strings.HasPrefix(call, "show instances") {
			listings++
		}
		if strings.HasPrefix(call, "destroy") {
			t.Fatalf("stale facts authorized a provider action: %q", call)
		}
	}
	if listings != 4 {
		t.Fatalf("positive control: want 4 CLI listings through fresh clients, got %d: %q", listings, stub.calls(t))
	}
	if final := r.batchFetchProviderInstances(context.Background(), []cloud.Client{rediscoveredVastClient()})["vastai"]; !final.lastGood.observedAt.Equal(observedAt) {
		t.Fatalf("reconcile pass disturbed the aged observation: %+v", final)
	}
}

func TestProviderListingAccountsOfOneProviderDoNotShareFacts(t *testing.T) {
	stub := installVastListingStub(t)
	r := NewReconciler()

	stub.account(t, "vast-launcher-key-a")
	identityA, err := rediscoveredVastClient().(cloud.AccountIdentifier).AccountIdentity()
	if err != nil || identityA == "" || strings.Contains(identityA, "vast-launcher-key-a") {
		t.Fatalf("account A identity: %q, %v", identityA, err)
	}
	stub.list(t, `[{"id":101,"actual_status":"exited"}]`)
	if a := r.batchFetchProviderInstances(context.Background(), []cloud.Client{rediscoveredVastClient()})["vastai"]; a.err != nil || a.lastGood.instances["101"].Status != "exited" {
		t.Fatalf("account A observation: %+v", a)
	}

	// Same provider, different configured account: no inherited facts.
	stub.account(t, "vast-launcher-key-b")
	identityB, err := rediscoveredVastClient().(cloud.AccountIdentifier).AccountIdentity()
	if err != nil || identityB == identityA {
		t.Fatalf("accounts share an identity: a=%q b=%q err=%v", identityA, identityB, err)
	}
	stub.fail(t)
	if b := r.batchFetchProviderInstances(context.Background(), []cloud.Client{rediscoveredVastClient()})["vastai"]; b.err == nil || !b.lastGood.observedAt.IsZero() || len(b.lastGood.instances) != 0 {
		t.Fatalf("account B inherited account A's facts: %+v", b)
	}
	stub.list(t, `[{"id":202,"actual_status":"running"}]`)
	if b := r.batchFetchProviderInstances(context.Background(), []cloud.Client{rediscoveredVastClient()})["vastai"]; b.err != nil || len(b.lastGood.instances) != 1 || b.lastGood.instances["202"].Status != "running" {
		t.Fatalf("account B observation mixed accounts: %+v", b)
	}
	stub.fail(t)
	if b := r.batchFetchProviderInstances(context.Background(), []cloud.Client{rediscoveredVastClient()})["vastai"]; len(b.lastGood.instances) != 1 || b.lastGood.instances["202"].Status != "running" {
		t.Fatalf("account B outage returned another account's facts: %+v", b)
	}

	// Switching back: A was retired when B became the configured account, and
	// B's facts are not A's.
	stub.account(t, "vast-launcher-key-a")
	if a := r.batchFetchProviderInstances(context.Background(), []cloud.Client{rediscoveredVastClient()})["vastai"]; !a.lastGood.observedAt.IsZero() {
		t.Fatalf("account A received facts after reconfiguration: %+v", a)
	}

	// An unreadable credential is an unknown identity: observed, never cached.
	if err := os.WriteFile(filepath.Join(stub.dir, "secrets.json"), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := rediscoveredVastClient().(cloud.AccountIdentifier).AccountIdentity(); err == nil {
		t.Fatal("positive control: corrupt secret store still produced an account identity")
	}
	if u := r.batchFetchProviderInstances(context.Background(), []cloud.Client{rediscoveredVastClient()})["vastai"]; u.err == nil || !u.lastGood.observedAt.IsZero() {
		t.Fatalf("unidentified client received cached facts: %+v", u)
	}
}

func TestForgetUnconfiguredProviderListingsKeepsConfiguredUnknowns(t *testing.T) {
	r := NewReconciler()
	vast := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, AccountIdentityVal: "vast-account", ListAllInstancesFunc: func() ([]cloud.Instance, error) {
		return []cloud.Instance{{ProviderID: "1", Status: "running"}}, nil
	}}
	r.batchFetchProviderInstances(context.Background(), []cloud.Client{vast})
	vast.ListAllInstancesFunc = func() ([]cloud.Instance, error) { return nil, errors.New("unreachable") }

	r.ForgetUnconfiguredProviderListings([]cloud.Provider{cloud.ProviderVastai})
	if kept := r.batchFetchProviderInstances(context.Background(), []cloud.Client{vast})["vastai"]; kept.lastGood.observedAt.IsZero() {
		t.Fatalf("configured but unreachable provider lost its facts: %+v", kept)
	}
	r.ForgetUnconfiguredProviderListings([]cloud.Provider{cloud.ProviderRunpod})
	if dropped := r.batchFetchProviderInstances(context.Background(), []cloud.Client{vast})["vastai"]; !dropped.lastGood.observedAt.IsZero() {
		t.Fatalf("unconfigured provider kept its facts: %+v", dropped)
	}
}
