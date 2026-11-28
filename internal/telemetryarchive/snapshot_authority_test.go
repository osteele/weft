package telemetryarchive

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/osteele/weft/internal/db"
)

// The interleaving occurs at the external object-store boundary, after the
// caller has captured its SQL rows and before it can commit their receipt.
type interleavedSnapshotStore struct {
	ObjectStore
	afterGet func()
	afterPut func()
}

func (s *interleavedSnapshotStore) GetObjectReader(ctx context.Context, key string) (io.ReadCloser, error) {
	body, err := s.ObjectStore.GetObjectReader(ctx, key)
	if err == nil && s.afterGet != nil {
		hook := s.afterGet
		s.afterGet = nil
		hook()
	}
	return body, err
}

func (s *interleavedSnapshotStore) PutObjectConditional(ctx context.Context, key string, body io.Reader, contentType, ifMatch, ifNoneMatch string) (string, error) {
	etag, err := s.ObjectStore.PutObjectConditional(ctx, key, body, contentType, ifMatch, ifNoneMatch)
	if err == nil && s.afterPut != nil {
		hook := s.afterPut
		s.afterPut = nil
		hook()
	}
	return etag, err
}

func TestStaleSnapshotPublicationCannotReplaceNewerCustody(t *testing.T) {
	for _, initial := range []bool{true, false} {
		name := "roll-forward"
		if initial {
			name = "first-snapshot"
		}
		t.Run(name, func(t *testing.T) {
			isolateClientRoots(t)
			database := db.SetupTestDB(t)
			jobID, runID := runningAttempt(t, database)
			ctx := t.Context()
			store := NewMemoryStore()
			prefix := []db.TimeseriesSample{{Ts: 10, CPUPct: 25, RSSKB: 100}}
			insert := func(samples []db.TimeseriesSample) {
				t.Helper()
				if err := db.InsertTimeseriesForRun(database, jobID, runID, samples); err != nil {
					t.Fatal(err)
				}
			}
			insert(prefix)
			if !initial {
				if err := ArchiveTimeseriesRows(ctx, database, store, jobID, runID); err != nil {
					t.Fatal(err)
				}
				prefix = append(prefix, db.TimeseriesSample{Ts: 11, CPUPct: 30, RSSKB: 120})
				insert(prefix[1:])
			}
			newest := append(append([]db.TimeseriesSample(nil), prefix...), db.TimeseriesSample{Ts: 12, CPUPct: 40, RSSKB: 140})
			var newer *db.RawTelemetryObject
			advance := func() {
				insert(newest[len(newest)-1:])
				if err := ArchiveTimeseriesRows(ctx, database, store, jobID, runID); err != nil {
					t.Fatalf("concurrent newer publication: %v", err)
				}
				var err error
				newer, err = db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind)
				if err != nil || newer == nil {
					t.Fatalf("newer custody: %+v, %v", newer, err)
				}
			}
			interleaved := &interleavedSnapshotStore{ObjectStore: store}
			if initial {
				interleaved.afterPut = advance
			} else {
				interleaved.afterGet = advance
			}
			err := ArchiveTimeseriesRows(ctx, database, interleaved, jobID, runID)
			current, readErr := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind)
			if newer == nil || readErr != nil || current == nil || current.R2Key != newer.R2Key || current.SHA256 != newer.SHA256 {
				t.Fatalf("stale publication rewound custody: current=%+v newer=%+v read=%v archive=%v", current, newer, readErr, err)
			}
			if !errors.Is(err, db.ErrRawTelemetryIdentityConflict) {
				t.Fatalf("stale publisher was not refused: %v", err)
			}
			summary, err := db.GetTimeseriesSummaryByRun(database, runID)
			if err != nil || summary == nil || summary.SampleCount != len(newest) {
				t.Fatalf("newer summary was replaced: %+v, %v", summary, err)
			}
			want, err := EncodeTimeseries(newest)
			if err != nil {
				t.Fatal(err)
			}
			if body, ok := store.Object(current.R2Key); !ok || !bytes.Equal(body, want) {
				t.Fatalf("authoritative R2 body lost newer observations: %q, %v", body, ok)
			}
		})
	}
}

func TestStaleLocalBankCannotRewindSnapshotReceipt(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := timeseriesFixture(t, database)
	stored := insertLegacyLocalObject(t, database, jobID, runID, db.TimeseriesRawKind, raw)
	store := NewMemoryStore()
	receipt, err := PublishSnapshot(t.Context(), store, jobID, runID, db.TimeseriesRawKind,
		bytes.NewReader(raw), Expectation{Size: int64(len(raw)), SHA256: digestOf(raw)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.BindRawTelemetryReceipt(t.Context(), database, receiptObject(receipt, 1)); err != nil {
		t.Fatal(err)
	}
	stale, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind)
	if err != nil || stale == nil || !stale.Durable() || stale.StoredPath != stored {
		t.Fatalf("pending receipt: %+v, %v", stale, err)
	}
	if err := db.InsertTimeseriesForRun(database, jobID, runID, []db.TimeseriesSample{{Ts: 12, CPUPct: 40, RSSKB: 140}}); err != nil {
		t.Fatal(err)
	}
	if err := ArchiveTimeseriesRows(t.Context(), database, store, jobID, runID); err != nil {
		t.Fatal(err)
	}
	newer, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind)
	if err != nil || newer == nil || newer.SHA256 == stale.SHA256 || newer.StoredPath != "" {
		t.Fatalf("newer receipt and completed release: %+v, %v", newer, err)
	}
	_, bankErr := BankLocalObject(t.Context(), database, store, *stale)
	current, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind)
	if err != nil || current == nil || current.R2Key != newer.R2Key || current.SHA256 != newer.SHA256 || current.StoredPath != "" {
		t.Fatalf("stale release rewound custody: current=%+v newer=%+v read=%v bank=%v", current, newer, err, bankErr)
	}
	if !errors.Is(bankErr, db.ErrRawTelemetryIdentityConflict) {
		t.Fatalf("stale release was not refused: %v", bankErr)
	}
}

func TestCompleteRawReadKeepsR2AuthorityOverLateRows(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := timeseriesFixture(t, database)
	store := NewMemoryStore()
	if err := PublishTimeseries(t.Context(), database, store, jobID, runID, timeseriesStream(t, raw), ""); err != nil {
		t.Fatal(err)
	}
	if err := db.InsertTimeseriesForRun(database, jobID, runID, []db.TimeseriesSample{{Ts: 12, CPUPct: 40, RSSKB: 140}}); err != nil {
		t.Fatal(err)
	}
	rows, err := db.GetTimeseriesByRun(database, runID)
	if err != nil || len(rows) != 1 {
		t.Fatalf("late observation was not present: %v, %v", rows, err)
	}
	read, err := ReadRaw(t.Context(), database, func() (ObjectReader, error) { return store, nil }, jobID, runID, db.TimeseriesRawKind)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Close()
	if !read.Object.Complete() || !read.DigestVerified || read.Source == SourceUnion || !bytes.Equal(rawBytes(t, read), raw) {
		t.Fatalf("complete R2 authority was downgraded: source=%s object=%+v verified=%v", read.Source, read.Object, read.DigestVerified)
	}
	rows, err = db.GetTimeseriesByRun(database, runID)
	if err != nil || len(rows) != 1 {
		t.Fatalf("read changed the retained late observation: %v, %v", rows, err)
	}
}
