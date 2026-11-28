package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	awstypes "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/instanceintent"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

// fakeReaperObject is one object in the fake R2 bucket.
type fakeReaperObject struct {
	body []byte
	mod  time.Time
}

// fakeReaperPut records one PutObject call.
type fakeReaperPut struct {
	key  string
	body []byte
}

// fakeReaperStore implements campaign.ReaperStore over an in-memory map.
// Keys absent from the map read as confirmed not-found; headErrs/getErrs
// simulate unknown reads; putErrs simulate intent write failures.
type fakeReaperStore struct {
	mu       sync.Mutex
	objects  map[string]fakeReaperObject
	headErrs map[string]error
	getErrs  map[string]error
	putErrs  map[string]error
	listErrs map[string]error
	puts     []fakeReaperPut
}

func newFakeReaperStore() *fakeReaperStore {
	return &fakeReaperStore{objects: make(map[string]fakeReaperObject)}
}

func (f *fakeReaperStore) HeadObject(_ context.Context, key string) (*r2.ObjectInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err, ok := f.headErrs[key]; ok {
		return nil, err
	}
	obj, ok := f.objects[key]
	if !ok {
		return nil, &awstypes.NoSuchKey{}
	}
	return &r2.ObjectInfo{Key: key, SizeBytes: int64(len(obj.body)), LastModified: obj.mod}, nil
}

func (f *fakeReaperStore) GetObjectWithMeta(_ context.Context, key string) ([]byte, time.Time, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err, ok := f.getErrs[key]; ok {
		return nil, time.Time{}, err
	}
	obj, ok := f.objects[key]
	if !ok {
		return nil, time.Time{}, &awstypes.NoSuchKey{}
	}
	return obj.body, obj.mod, nil
}

func (f *fakeReaperStore) ListObjectsLimited(_ context.Context, prefix string, maxObjects int) ([]r2.ObjectInfo, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err, ok := f.listErrs[prefix]; ok {
		return nil, false, err
	}
	var out []r2.ObjectInfo
	for key, obj := range f.objects {
		if strings.HasPrefix(key, prefix) {
			out = append(out, r2.ObjectInfo{Key: key, LastModified: obj.mod})
			if len(out) >= maxObjects {
				return out, true, nil
			}
		}
	}
	return out, false, nil
}

func (f *fakeReaperStore) PutObject(_ context.Context, key string, body io.Reader, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	data, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	f.puts = append(f.puts, fakeReaperPut{key: key, body: data})
	if err, ok := f.putErrs[key]; ok {
		return err
	}
	f.objects[key] = fakeReaperObject{body: data, mod: time.Now()}
	return nil
}

// putBodiesFor returns the bodies of every PutObject to key, in order.
func (f *fakeReaperStore) putBodiesFor(key string) [][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out [][]byte
	for _, p := range f.puts {
		if p.key == key {
			out = append(out, p.body)
		}
	}
	return out
}

var reapNow = time.Date(2026, 10, 2, 12, 0, 0, 0, time.UTC)

// reapFixture wires one fake provider client plus a fake R2 bucket.
type reapFixture struct {
	client    *cloud.MockClient
	store     *fakeReaperStore
	destroyed []string
}

func newReapFixture(instances []cloud.Instance) *reapFixture {
	f := &reapFixture{store: newFakeReaperStore()}
	f.client = &cloud.MockClient{
		ProviderVal: "vastai",
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return instances, nil
		},
		DestroyInstanceFunc: func(id string) error {
			f.destroyed = append(f.destroyed, id)
			return nil
		},
	}
	return f
}

func (f *reapFixture) reap(t *testing.T, apply bool) string {
	t.Helper()
	var out bytes.Buffer
	opts := campaign.ReaperSweepOptions{
		Thresholds: campaign.DefaultReaperThresholds(),
		Apply:      apply,
		Now:        reapNow,
	}
	reapSweepOnce(context.Background(), &out, []cloud.Client{f.client}, f.store, opts, false)
	return out.String()
}

// seedNoMarkers gives launchID a manifest written at manifestAge ago and no
// activity markers at all — the wi8144 incident shape.
func (f *reapFixture) seedNoMarkers(id int64, manifestAge time.Duration) {
	f.store.objects[r2keys.CampaignManifest(id)] = fakeReaperObject{
		body: []byte(`{"jobs": [], "supervisor": {"max_lifetime_seconds": 7200}}`),
		mod:  reapNow.Add(-manifestAge),
	}
}

// seedHealthy gives launchID a fresh heartbeat.
func (f *reapFixture) seedHealthy(id int64, manifestAge time.Duration) {
	f.seedNoMarkers(id, manifestAge)
	f.store.objects[r2keys.InstanceHeartbeat(id)] = fakeReaperObject{
		body: []byte("{}"),
		mod:  reapNow.Add(-time.Minute),
	}
}

func TestReapDryRunDestroysNothing(t *testing.T) {
	instances := []cloud.Instance{
		{ProviderID: "vast-8144", Label: "weft/i8144", Status: "running"},
		{ProviderID: "vast-9000", Label: "weft/i9000", Status: "running"},
	}
	f := newReapFixture(instances)
	f.seedNoMarkers(8144, 150*time.Minute)
	f.seedHealthy(9000, time.Hour)

	out := f.reap(t, false)

	if len(f.destroyed) != 0 {
		t.Fatalf("dry run destroyed %v, want none", f.destroyed)
	}
	if !strings.Contains(out, "weft/i8144") || !strings.Contains(out, "would destroy") || !strings.Contains(out, "NeverBooted") {
		t.Errorf("dry-run output missing would-destroy verdict for wi8144:\n%s", out)
	}
	if !strings.Contains(out, "weft/i9000") || !strings.Contains(out, "ok") {
		t.Errorf("dry-run output missing ok verdict for wi9000:\n%s", out)
	}
}

func TestReapApplyDestroysOnlyFiringInstances(t *testing.T) {
	instances := []cloud.Instance{
		{ProviderID: "vast-8144", Label: "weft/i8144", Status: "running"}, // NeverBooted
		{ProviderID: "vast-8145", Label: "weft/i8145", Status: "running"}, // BootstrapStuck
		{ProviderID: "vast-9000", Label: "weft/i9000", Status: "running"}, // healthy
		{ProviderID: "unrelated", Label: "someone-else", Status: "running"},
	}
	f := newReapFixture(instances)
	f.seedNoMarkers(8144, 150*time.Minute)
	f.seedNoMarkers(8145, 150*time.Minute)
	f.store.objects[r2keys.BootstrapStage(8145)] = fakeReaperObject{
		body: []byte("extracting-sources"),
		mod:  reapNow.Add(-150 * time.Minute),
	}
	f.seedHealthy(9000, time.Hour)

	out := f.reap(t, true)

	if len(f.destroyed) != 2 || f.destroyed[0] != "vast-8144" || f.destroyed[1] != "vast-8145" {
		t.Fatalf("destroyed = %v, want [vast-8144 vast-8145]", f.destroyed)
	}
	for _, id := range []int64{8144, 8145} {
		key := r2keys.InstanceTerminationIntent(id)
		var intents []instanceintent.Marker
		for _, body := range f.store.putBodiesFor(key) {
			var m instanceintent.Marker
			if err := json.Unmarshal(body, &m); err != nil {
				t.Fatalf("intent for wi%d does not parse: %v", id, err)
			}
			intents = append(intents, m)
		}
		if len(intents) == 0 {
			t.Fatalf("no termination intent written for wi%d", id)
		}
		final := intents[len(intents)-1]
		if final.State != instanceintent.StateSucceeded {
			t.Errorf("wi%d final intent state = %q, want %q", id, final.State, instanceintent.StateSucceeded)
		}
		if !strings.HasPrefix(final.Detail, "reaper:") {
			t.Errorf("wi%d intent detail = %q, want reaper:<rule> prefix", id, final.Detail)
		}
	}
	if !strings.Contains(out, "destroyed") {
		t.Errorf("apply output missing destroyed verdicts:\n%s", out)
	}
	if strings.Contains(out, "unrelated") {
		t.Errorf("unlabeled instance appeared in output:\n%s", out)
	}
}

func TestReapApplyDestroyProceedsWhenIntentWriteFails(t *testing.T) {
	instances := []cloud.Instance{
		{ProviderID: "vast-8144", Label: "weft/i8144", Status: "running"},
	}
	f := newReapFixture(instances)
	f.seedNoMarkers(8144, 150*time.Minute)
	f.store.putErrs = map[string]error{
		r2keys.InstanceTerminationIntent(8144): errors.New("r2 unavailable"),
	}

	out := f.reap(t, true)

	if len(f.destroyed) != 1 || f.destroyed[0] != "vast-8144" {
		t.Fatalf("destroyed = %v, want [vast-8144] despite intent write failure", f.destroyed)
	}
	if !strings.Contains(out, "termination intent write failed") {
		t.Errorf("output missing intent-write warning:\n%s", out)
	}
}

func TestReapListingFailureReportedAndProviderSkipped(t *testing.T) {
	healthy := newReapFixture([]cloud.Instance{
		{ProviderID: "vast-8144", Label: "weft/i8144", Status: "running"},
	})
	healthy.seedNoMarkers(8144, 150*time.Minute)
	broken := &cloud.MockClient{
		ProviderVal: "runpod",
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return nil, errors.New("provider api unreachable")
		},
		DestroyInstanceFunc: func(string) error { return nil },
	}

	var out bytes.Buffer
	opts := campaign.ReaperSweepOptions{
		Thresholds: campaign.DefaultReaperThresholds(),
		Apply:      true,
		Now:        reapNow,
	}
	reapSweepOnce(context.Background(), &out, []cloud.Client{broken, healthy.client}, healthy.store, opts, false)

	if len(healthy.destroyed) != 1 || healthy.destroyed[0] != "vast-8144" {
		t.Fatalf("destroyed = %v, want [vast-8144] from the healthy provider", healthy.destroyed)
	}
	if !strings.Contains(out.String(), "runpod: listing failed") {
		t.Errorf("output missing listing failure report:\n%s", out.String())
	}
}

// TestReapUnknownMarkerSkipsDestroy: an unreadable heartbeat makes every
// rule that consults it unevaluable; with no other rule firing, nothing is
// destroyed and the instance is reported skipped.
func TestReapUnknownMarkerSkipsDestroy(t *testing.T) {
	instances := []cloud.Instance{
		{ProviderID: "vast-8144", Label: "weft/i8144", Status: "running"},
	}
	f := newReapFixture(instances)
	// 100m: past the never-booted bound, short of the 2h lifetime plus 30m
	// margin, so only heartbeat-dependent rules could fire.
	f.seedNoMarkers(8144, 100*time.Minute)
	f.store.headErrs = map[string]error{
		r2keys.InstanceHeartbeat(8144): errors.New("timeout"),
	}

	out := f.reap(t, true)

	if len(f.destroyed) != 0 {
		t.Fatalf("destroyed %v with heartbeat marker unknown, want none", f.destroyed)
	}
	if !strings.Contains(out, "skipped") || !strings.Contains(out, "heartbeat marker unknown") {
		t.Errorf("output missing unknown-marker skip verdict:\n%s", out)
	}
}

func TestReapUnlabeledInstanceNeverTouched(t *testing.T) {
	instances := []cloud.Instance{
		{ProviderID: "unrelated", Label: "team-jupyter", Status: "running"},
	}
	f := newReapFixture(instances)

	out := f.reap(t, true)

	if len(f.destroyed) != 0 {
		t.Fatalf("destroyed unlabeled instance %v, want none", f.destroyed)
	}
	if strings.Contains(out, "team-jupyter") {
		t.Errorf("unlabeled instance appeared in output:\n%s", out)
	}
}

// Grace extension and resubmission write per-request objects under the
// grace prefix (grace/<id>/extend/<req>.txt, grace/<id>/status), never a
// bare extend key. Any of them moves the authorized end, so the lifetime
// rule must not fire.
func TestReapLifetimeRespectsGraceActivityUnderRealKeyLayout(t *testing.T) {
	instances := []cloud.Instance{{ProviderID: "vast-7001", Label: "weft/i7001", Status: "running"}}
	f := newReapFixture(instances)
	f.seedHealthy(7001, 5*time.Hour) // 2h lifetime + 30m margin long passed
	f.store.objects[r2keys.GraceStatus(7001)] = fakeReaperObject{body: []byte(`{"state":"resubmitted"}`), mod: reapNow.Add(-2 * time.Hour)}
	f.reap(t, true)
	if len(f.destroyed) != 0 {
		t.Fatalf("destroyed %v despite grace activity", f.destroyed)
	}
}

// The provider reports an outbid interruptible as stopped; a stale
// heartbeat within the reconciler's pause window is not grounds to destroy.
func TestReapPausedInstanceWithStaleHeartbeatSurvives(t *testing.T) {
	instances := []cloud.Instance{{ProviderID: "vast-7002", Label: "weft/i7002", Status: cloud.ProviderStatusStopped}}
	f := newReapFixture(instances)
	f.store.objects[r2keys.CampaignManifest(7002)] = fakeReaperObject{body: []byte(`{"jobs": []}`), mod: reapNow.Add(-4 * time.Hour)}
	f.store.objects[r2keys.InstanceHeartbeat(7002)] = fakeReaperObject{body: []byte("{}"), mod: reapNow.Add(-3 * time.Hour)}
	f.reap(t, true)
	if len(f.destroyed) != 0 {
		t.Fatalf("destroyed paused instance %v within the pause window", f.destroyed)
	}
}

// The launcher died between the provider create and the manifest upload:
// the launch-requested marker still dates the launch.
func TestReapDatesManifestlessLaunchFromLaunchRequested(t *testing.T) {
	instances := []cloud.Instance{{ProviderID: "vast-7003", Label: "weft/i7003", Status: "running"}}
	f := newReapFixture(instances)
	f.store.objects[r2keys.InstanceLaunchRequested(7003)] = fakeReaperObject{body: []byte("t"), mod: reapNow.Add(-2 * time.Hour)}
	f.reap(t, true)
	if len(f.destroyed) != 1 {
		t.Fatalf("destroyed = %v, want the never-booted manifest-less launch", f.destroyed)
	}
}

// The CLI must carry the paused hold: built field by field, it was zero and a
// paused instance hit the ordinary 60m AgentGone threshold.
func TestReapThresholdsFromFlagsKeepPausedHold(t *testing.T) {
	if got := reapThresholdsFromFlags().PausedHold; got != campaign.DefaultReaperPausedHold {
		t.Fatalf("PausedHold = %s, want %s", got, campaign.DefaultReaperPausedHold)
	}
}

// A pod that disappears between the listing and the delete is confirmed gone:
// the reap succeeds rather than leaving its intent marker in destroying.
func TestReapApplyTreatsNotFoundOnDestroyAsSuccess(t *testing.T) {
	instances := []cloud.Instance{
		{ProviderID: "pod-8144", Label: "weft/i8144", Status: "running"},
	}
	f := newReapFixture(instances)
	f.client.DestroyInstanceFunc = func(string) error { return cloud.ErrInstanceNotFound }
	f.seedNoMarkers(8144, 150*time.Minute)

	out := f.reap(t, true)

	bodies := f.store.putBodiesFor(r2keys.InstanceTerminationIntent(8144))
	if len(bodies) == 0 {
		t.Fatalf("no termination intent written")
	}
	var final instanceintent.Marker
	if err := json.Unmarshal(bodies[len(bodies)-1], &final); err != nil {
		t.Fatalf("intent does not parse: %v", err)
	}
	if final.State != instanceintent.StateSucceeded || final.LastError != "" {
		t.Errorf("final intent = state %q last_error %q, want succeeded with no error", final.State, final.LastError)
	}
	if !strings.Contains(out, "destroyed") {
		t.Errorf("output missing destroyed verdict:\n%s", out)
	}
}
