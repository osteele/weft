package campaign

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/jobspend"
	"testing"
	"time"
)

type spendObjectFixture struct {
	request        map[string][]byte
	published      map[string][]byte
	transportError error
}

func (s *spendObjectFixture) get(_ context.Context, key string) ([]byte, error) {
	if s.transportError != nil {
		return nil, s.transportError
	}
	return s.request[key], nil
}
func (s *spendObjectFixture) put(_ context.Context, key string, data []byte) error {
	s.published[key] = append([]byte(nil), data...)
	return nil
}

func TestRenewalReconcilePublishesOnlyCommittedGrant(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	job, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo funded", "funded", "")
	if err != nil {
		t.Fatal(err)
	}
	ordinary, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo ordinary", "ordinary", "")
	if err != nil {
		t.Fatal(err)
	}
	capCents := 100
	if err = db.SetJobCLIResourceOverrides(database, job, &db.CLIResourceOverrides{MaxSpendCents: &capCents}); err != nil {
		t.Fatal(err)
	}
	launch, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", CostPerHourCents: 360, InstanceType: cloud.InstanceTypeOnDemand})
	if err != nil {
		t.Fatal(err)
	}
	if err = db.SetLaunchProviderID(database, launch, "spend-renewal-fixture"); err != nil {
		t.Fatal(err)
	}
	attempt, err := db.CreateAttempt(database, job, "", &launch, db.StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	ordinaryAttempt, err := db.CreateAttempt(database, ordinary, "", &launch, db.StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	if g, e := db.AuthorizeJobRentalSpend(database, ordinary, ordinaryAttempt, 0); e != nil || g != nil {
		t.Fatalf("ordinary work incorrectly restricted: %+v %v", g, e)
	}
	if err = db.BeginJobRentalAdmission(database, job, attempt); err != nil {
		t.Fatal(err)
	}
	initial, err := db.AuthorizeJobRentalSpend(database, job, attempt, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.MarkJobRentalAdmissionOffered(database, job, attempt); err != nil {
		t.Fatal(err)
	}
	started := time.Unix(1800000000, 0)
	request := jobspend.RenewalRequest{Grant: *initial, StartedUnixNano: started.UnixNano(), ObservedUnixNano: started.Add(time.Second).UnixNano(), Micros: 1000}
	wire, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	objects := &spendObjectFixture{request: map[string][]byte{jobspend.RenewalKey(job, attempt): wire}, published: map[string][]byte{}}
	if err = reconcileJobSpendRenewalsWithTransport(context.Background(), database, objects); err != nil {
		t.Fatal(err)
	}
	var got jobspend.Grant
	if err = json.Unmarshal(objects.published[jobspend.GrantKey(job, attempt)], &got); err != nil {
		t.Fatal("committed grant was not published", err)
	}
	saved, err := db.JobRentalGrantGeneration(database, attempt, got.Generation)
	if err != nil || saved.ReservationMicros != got.ReservationMicros || got.Generation != 2 {
		t.Fatalf("publication not DB-backed: %+v %+v %v", got, saved, err)
	}
	if len(objects.published) != 1 {
		t.Fatalf("ordinary work acquired grant: %v", objects.published)
	}
	objects.published = map[string][]byte{}
	objects.transportError = errors.New("R2 unavailable")
	if err = reconcileJobSpendRenewalsWithTransport(context.Background(), database, objects); err != nil {
		t.Fatal("unrelated reconciliation blocked", err)
	}
	if len(objects.published) != 0 {
		t.Fatal("transport failure published a grant")
	}
	foreign := request
	foreign.Grant.AttemptID = ordinaryAttempt
	wire, _ = json.Marshal(foreign)
	objects.transportError = nil
	objects.request[jobspend.RenewalKey(job, attempt)] = wire
	if err = reconcileJobSpendRenewalsWithTransport(context.Background(), database, objects); err != nil {
		t.Fatal(err)
	}
	if len(objects.published) != 0 {
		t.Fatal("foreign custody published a grant")
	}
}
