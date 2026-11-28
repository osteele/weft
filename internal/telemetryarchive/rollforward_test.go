package telemetryarchive

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"slices"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/hosttelemetry"
)

// rollforwardCase drives one raw kind through the audited defect: bank the
// known prefix, observe a later provisional tail, and rerun archival.
type rollforwardCase[T any] struct {
	kind   string
	prefix []T
	tail   []T
	insert func(*testing.T, *sql.DB, int64, int64, []T)
	encode func([]T) ([]byte, error)
	// archive is the real entry point under test.
	archive func(context.Context, *sql.DB, ObjectStore, int64, int64) error
	count   func(*testing.T, *sql.DB, int64) int
	// verifyDerived proves the retained summary or rollup was enlarged to the
	// union; finalizeComplete publishes and binds the later complete stream.
	verifyDerived    func(*testing.T, *sql.DB, int64)
	finalizeComplete func(*testing.T, context.Context, *sql.DB, ObjectStore, int64, int64, []byte)
}

// runRollforward proves, for one kind: the prefix banks as a content-addressed
// snapshot; a later tail does not wedge archival forever; rerunning obtains a
// different content-addressed snapshot covering N+M and removes only covered
// rows; the known N+M bytes are recoverable through the R2 interface after the
// OS body is evicted; unchanged archival is a no-op; and a later real complete
// producer stream still succeeds and is complete.
func runRollforward[T any](t *testing.T, tc rollforwardCase[T]) {
	t.Helper()
	_, cacheRoot := isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID := runningAttempt(t, database)
	ctx := context.Background()
	store := NewMemoryStore()

	prefix, err := tc.encode(tc.prefix)
	if err != nil {
		t.Fatal(err)
	}
	tc.insert(t, database, jobID, runID, tc.prefix)
	if err := tc.archive(ctx, database, store, jobID, runID); err != nil {
		t.Fatalf("bank known prefix: %v", err)
	}
	first, err := db.GetRawTelemetryObject(database, runID, tc.kind)
	if err != nil || first == nil || !first.Durable() || first.Complete() {
		t.Fatalf("prefix custody = %+v, %v", first, err)
	}
	canonical, err := db.RawTelemetryKey(tc.kind, jobID, runID)
	if err != nil {
		t.Fatal(err)
	}
	if first.R2Key == canonical {
		t.Fatalf("prefix bound the complete stream key %s", canonical)
	}
	if remote, ok := store.Object(first.R2Key); !ok || !bytes.Equal(remote, prefix) {
		t.Fatalf("prefix snapshot bytes = %q, %v", remote, ok)
	}
	if n := tc.count(t, database, runID); n != 0 {
		t.Fatalf("banked prefix retained %d covered rows", n)
	}
	prefixKey, prefixSHA := first.R2Key, first.SHA256

	// A later provisional checkpoint adds observations the snapshot does not
	// hold. For host, ingestion retains only the tail beyond the rollup.
	tc.insert(t, database, jobID, runID, tc.tail)
	if n := tc.count(t, database, runID); n != len(tc.tail) {
		t.Fatalf("tail ingestion left %d rows, want only the %d-sample tail", n, len(tc.tail))
	}

	// Rerunning archival must extend custody instead of refusing the new rows
	// forever, and must publish a different content-addressed snapshot.
	want, err := tc.encode(append(slices.Clone(tc.prefix), tc.tail...))
	if err != nil {
		t.Fatal(err)
	}
	if err := tc.archive(ctx, database, store, jobID, runID); err != nil {
		t.Fatalf("roll snapshot forward: %v", err)
	}
	second, err := db.GetRawTelemetryObject(database, runID, tc.kind)
	if err != nil || second == nil || !second.Durable() || second.Complete() {
		t.Fatalf("rolled custody = %+v, %v", second, err)
	}
	digest := digestOf(want)
	snapshotKey, err := db.RawTelemetrySnapshotKey(tc.kind, jobID, runID, digest)
	if err != nil {
		t.Fatal(err)
	}
	if second.R2Key != snapshotKey || second.R2Key == prefixKey || second.SHA256 != digest || second.SizeBytes != int64(len(want)) {
		t.Fatalf("rolled receipt = %+v, want fresh content-addressed snapshot %s (%d bytes)", second, snapshotKey, len(want))
	}
	if remote, ok := store.Object(snapshotKey); !ok || !bytes.Equal(remote, want) {
		t.Fatalf("rolled snapshot bytes = %q, %v", remote, ok)
	}
	if _, ok := store.Object(canonical); ok {
		t.Fatal("roll-forward reserved the complete producer stream's key")
	}
	if remote, ok := store.Object(prefixKey); !ok || digestOf(remote) != prefixSHA {
		t.Fatalf("earlier snapshot lost or changed after roll-forward: %v", ok)
	}
	if n := tc.count(t, database, runID); n != 0 {
		t.Fatalf("rolled snapshot retained %d covered rows", n)
	}
	tc.verifyDerived(t, database, runID)

	// The known N+M bytes are recoverable through the R2 interface alone.
	if err := os.RemoveAll(cacheRoot); err != nil {
		t.Fatal(err)
	}
	recovered, err := ReadRaw(ctx, database, func() (ObjectReader, error) { return store, nil }, jobID, runID, tc.kind)
	if err != nil {
		t.Fatal(err)
	}
	if recovered.Source != SourceR2 || recovered.Object.Complete() || recovered.Object.R2Key != snapshotKey || !bytes.Equal(rawBytes(t, recovered), want) {
		t.Fatalf("recovered provenance = %+v from %s", recovered.Object, recovered.Source)
	}
	if err := recovered.Close(); err != nil {
		t.Fatal(err)
	}

	// Archival with no new rows is a no-op: custody does not move.
	repeatBefore, err := db.GetRawTelemetryObject(database, runID, tc.kind)
	if err != nil {
		t.Fatal(err)
	}
	if err := tc.archive(ctx, database, store, jobID, runID); err != nil {
		t.Fatalf("repeat archival: %v", err)
	}
	repeatAfter, err := db.GetRawTelemetryObject(database, runID, tc.kind)
	if err != nil || repeatAfter == nil || repeatAfter.R2Key != repeatBefore.R2Key ||
		repeatAfter.SHA256 != repeatBefore.SHA256 || repeatAfter.SizeBytes != repeatBefore.SizeBytes {
		t.Fatalf("unchanged archival moved custody: %+v -> %+v, %v", repeatBefore, repeatAfter, err)
	}

	// A later real complete producer stream still succeeds and is complete.
	tc.finalizeComplete(t, ctx, database, store, jobID, runID, want)
	final, err := db.GetRawTelemetryObject(database, runID, tc.kind)
	if err != nil || final == nil || !final.Complete() || final.R2Key != canonical || final.SHA256 != digest {
		t.Fatalf("complete custody = %+v, %v", final, err)
	}
	sealed, err := ReadRaw(ctx, database, func() (ObjectReader, error) { return store, nil }, jobID, runID, tc.kind)
	if err != nil {
		t.Fatal(err)
	}
	if !sealed.Object.Complete() || sealed.Object.R2Key != canonical || !bytes.Equal(rawBytes(t, sealed), want) {
		t.Fatalf("complete provenance = %+v", sealed.Object)
	}
	if err := sealed.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestArchiveTimeseriesRowsRollSnapshotForward(t *testing.T) {
	runRollforward(t, rollforwardCase[db.TimeseriesSample]{
		kind:   db.TimeseriesRawKind,
		prefix: []db.TimeseriesSample{{Ts: 10, CPUPct: 25, RSSKB: 100}, {Ts: 11, CPUPct: 30, RSSKB: 120}},
		tail:   []db.TimeseriesSample{{Ts: 12, CPUPct: 35, RSSKB: 140}},
		insert: func(t *testing.T, database *sql.DB, jobID, runID int64, samples []db.TimeseriesSample) {
			t.Helper()
			if err := db.InsertTimeseriesForRun(database, jobID, runID, samples); err != nil {
				t.Fatal(err)
			}
		},
		encode: EncodeTimeseries,
		archive: func(ctx context.Context, database *sql.DB, store ObjectStore, jobID, runID int64) error {
			return ArchiveTimeseriesRows(ctx, database, store, jobID, runID)
		},
		count: func(t *testing.T, database *sql.DB, runID int64) int {
			t.Helper()
			rows, err := db.GetTimeseriesByRun(database, runID)
			if err != nil {
				t.Fatal(err)
			}
			return len(rows)
		},
		verifyDerived: func(t *testing.T, database *sql.DB, runID int64) {
			t.Helper()
			summary, err := db.GetTimeseriesSummaryByRun(database, runID)
			if err != nil || summary == nil || summary.SampleCount != 3 || summary.PeakRSSKB != 140 {
				t.Fatalf("enlarged summary = %+v, %v", summary, err)
			}
		},
		finalizeComplete: func(t *testing.T, ctx context.Context, database *sql.DB, store ObjectStore, jobID, runID int64, raw []byte) {
			t.Helper()
			if err := PublishTimeseries(ctx, database, store, jobID, runID, timeseriesStream(t, raw), ""); err != nil {
				t.Fatalf("complete producer stream: %v", err)
			}
		},
	})
}

func TestArchiveRichRowsRollSnapshotForward(t *testing.T) {
	runRollforward(t, rollforwardCase[db.TelemetrySample]{
		kind:   db.TelemetryRawKind,
		prefix: []db.TelemetrySample{{Ts: 10, ElapsedS: 1, ProcRSSKB: 42}, {Ts: 11, ElapsedS: 2, ProcRSSKB: 43}},
		tail:   []db.TelemetrySample{{Ts: 12, ElapsedS: 3, ProcRSSKB: 44}},
		insert: func(t *testing.T, database *sql.DB, jobID, runID int64, samples []db.TelemetrySample) {
			t.Helper()
			if err := db.InsertTelemetrySamplesForRun(database, jobID, runID, samples); err != nil {
				t.Fatal(err)
			}
		},
		encode: EncodeRich,
		archive: func(ctx context.Context, database *sql.DB, store ObjectStore, jobID, runID int64) error {
			return ArchiveRichRows(ctx, database, store, jobID, runID)
		},
		count: func(t *testing.T, database *sql.DB, runID int64) int {
			t.Helper()
			rows, err := db.GetTelemetryByRun(database, runID)
			if err != nil {
				t.Fatal(err)
			}
			return len(rows)
		},
		verifyDerived: func(t *testing.T, database *sql.DB, runID int64) {
			t.Helper()
			rollup, err := db.GetRichTelemetryRollup(database, runID)
			if err != nil || rollup == nil || rollup.SampleCount != 3 || rollup.TSMax != 12 {
				t.Fatalf("enlarged rollup = %+v, %v", rollup, err)
			}
		},
		finalizeComplete: func(t *testing.T, ctx context.Context, database *sql.DB, store ObjectStore, jobID, runID int64, raw []byte) {
			t.Helper()
			if err := PublishRich(ctx, database, store, jobID, runID, richStream(t, raw)); err != nil {
				t.Fatalf("complete producer stream: %v", err)
			}
		},
	})
}

func rollforwardHostSample(ts int64) hosttelemetry.Sample {
	return hosttelemetry.Sample{
		Version: hosttelemetry.Version, Ts: ts, TsUnixNano: ts * 1_000_000_000,
		ElapsedS: float64(ts - 10), ElapsedClock: "monotonic", CollectionDurationS: 0.01,
		Observations: []hosttelemetry.Observation{{Source: "procfs", Scope: "host", Status: "observed"}},
	}
}

func TestArchiveHostRowsRollSnapshotForward(t *testing.T) {
	runRollforward(t, rollforwardCase[hosttelemetry.Sample]{
		kind:   db.HostTelemetryRawKind,
		prefix: []hosttelemetry.Sample{rollforwardHostSample(10), rollforwardHostSample(12)},
		tail:   []hosttelemetry.Sample{rollforwardHostSample(14)},
		insert: func(t *testing.T, database *sql.DB, jobID, runID int64, samples []hosttelemetry.Sample) {
			t.Helper()
			if err := db.InsertHostTelemetrySamples(database, jobID, runID, samples); err != nil {
				t.Fatal(err)
			}
		},
		encode: EncodeHost,
		archive: func(ctx context.Context, database *sql.DB, store ObjectStore, jobID, runID int64) error {
			return ArchiveHostRows(ctx, database, store, jobID, runID)
		},
		count: func(t *testing.T, database *sql.DB, runID int64) int {
			t.Helper()
			rows, err := db.GetHostTelemetryByRun(database, runID)
			if err != nil {
				t.Fatal(err)
			}
			return len(rows)
		},
		verifyDerived: func(t *testing.T, database *sql.DB, runID int64) {
			t.Helper()
			rollup, err := db.GetHostTelemetryRollup(database, runID)
			if err != nil || rollup == nil || rollup.SampleCount != 3 ||
				rollup.TsNanoMin != 10_000_000_000 || rollup.TsNanoMax != 14_000_000_000 {
				t.Fatalf("enlarged host rollup = %+v, %v", rollup, err)
			}
		},
		finalizeComplete: func(t *testing.T, ctx context.Context, database *sql.DB, store ObjectStore, jobID, runID int64, raw []byte) {
			t.Helper()
			receipt, err := PublishHost(ctx, store, jobID, runID, hostStream(t, raw))
			if err != nil {
				t.Fatalf("complete producer stream: %v", err)
			}
			if err := FinalizeHost(ctx, database, jobID, runID, hostStream(t, raw), receipt); err != nil {
				t.Fatalf("complete host finalization: %v", err)
			}
		},
	})
}

// overlapCase banks a snapshot, then inserts rows that either duplicate the
// recorded prefix or conflict with one of its identities, and reruns archival.
type overlapCase[T any] struct {
	kind     string
	prefix   []T
	rows     []T
	conflict bool
	insert   func(*testing.T, *sql.DB, int64, int64, []T)
	archive  func(context.Context, *sql.DB, ObjectStore, int64, int64) error
	count    func(*testing.T, *sql.DB, int64) int
}

// runOverlap proves that a conflicting overlap refuses archival with custody
// and rows unchanged, and that equal overlaps deduplicate into the recorded
// bytes: the snapshot key never moves and nothing new is uploaded.
func runOverlap[T any](t *testing.T, tc overlapCase[T]) {
	t.Helper()
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID := runningAttempt(t, database)
	ctx := context.Background()
	store := NewMemoryStore()

	tc.insert(t, database, jobID, runID, tc.prefix)
	if err := tc.archive(ctx, database, store, jobID, runID); err != nil {
		t.Fatalf("bank known prefix: %v", err)
	}
	recorded, err := db.GetRawTelemetryObject(database, runID, tc.kind)
	if err != nil || recorded == nil || !recorded.Durable() {
		t.Fatalf("prefix custody = %+v, %v", recorded, err)
	}
	puts := store.Puts

	tc.insert(t, database, jobID, runID, tc.rows)
	err = tc.archive(ctx, database, store, jobID, runID)
	if tc.conflict {
		if !errors.Is(err, ErrRowsNotCovered) {
			t.Fatalf("conflicting overlap = %v, want refusal with rows retained", err)
		}
		if n := tc.count(t, database, runID); n != len(tc.rows) {
			t.Fatalf("refused archival changed the rows: %d remain", n)
		}
	} else {
		if err != nil {
			t.Fatalf("duplicate rows: %v", err)
		}
		if n := tc.count(t, database, runID); n != 0 {
			t.Fatalf("duplicate rows were not re-evicted: %d remain", n)
		}
	}
	after, err := db.GetRawTelemetryObject(database, runID, tc.kind)
	if err != nil || after == nil || after.R2Key != recorded.R2Key || after.SizeBytes != recorded.SizeBytes ||
		after.SHA256 != recorded.SHA256 || after.ETag != recorded.ETag {
		t.Fatalf("custody moved during overlap handling: %+v -> %+v, %v", recorded, after, err)
	}
	if store.Puts != puts {
		t.Fatalf("overlap handling uploaded %d new objects", store.Puts-puts)
	}
	canonical, err := db.RawTelemetryKey(tc.kind, jobID, runID)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := store.Object(canonical); ok {
		t.Fatal("overlap handling reserved the complete producer stream's key")
	}
}

func TestArchiveRowsRefuseConflictingSnapshotOverlap(t *testing.T) {
	t.Run("timeseries", func(t *testing.T) {
		runOverlap(t, overlapCase[db.TimeseriesSample]{
			kind:     db.TimeseriesRawKind,
			prefix:   []db.TimeseriesSample{{Ts: 10, CPUPct: 25, RSSKB: 100}, {Ts: 11, CPUPct: 30, RSSKB: 120}},
			rows:     []db.TimeseriesSample{{Ts: 10, CPUPct: 99, RSSKB: 100}},
			conflict: true,
			insert: func(t *testing.T, database *sql.DB, jobID, runID int64, samples []db.TimeseriesSample) {
				t.Helper()
				if err := db.InsertTimeseriesForRun(database, jobID, runID, samples); err != nil {
					t.Fatal(err)
				}
			},
			archive: func(ctx context.Context, database *sql.DB, store ObjectStore, jobID, runID int64) error {
				return ArchiveTimeseriesRows(ctx, database, store, jobID, runID)
			},
			count: func(t *testing.T, database *sql.DB, runID int64) int {
				t.Helper()
				rows, err := db.GetTimeseriesByRun(database, runID)
				if err != nil {
					t.Fatal(err)
				}
				return len(rows)
			},
		})
	})
	t.Run("rich", func(t *testing.T) {
		runOverlap(t, overlapCase[db.TelemetrySample]{
			kind:     db.TelemetryRawKind,
			prefix:   []db.TelemetrySample{{Ts: 10, ElapsedS: 1, ProcRSSKB: 42}, {Ts: 11, ElapsedS: 2, ProcRSSKB: 43}},
			rows:     []db.TelemetrySample{{Ts: 10, ElapsedS: 1, ProcRSSKB: 999}},
			conflict: true,
			insert: func(t *testing.T, database *sql.DB, jobID, runID int64, samples []db.TelemetrySample) {
				t.Helper()
				if err := db.InsertTelemetrySamplesForRun(database, jobID, runID, samples); err != nil {
					t.Fatal(err)
				}
			},
			archive: func(ctx context.Context, database *sql.DB, store ObjectStore, jobID, runID int64) error {
				return ArchiveRichRows(ctx, database, store, jobID, runID)
			},
			count: func(t *testing.T, database *sql.DB, runID int64) int {
				t.Helper()
				rows, err := db.GetTelemetryByRun(database, runID)
				if err != nil {
					t.Fatal(err)
				}
				return len(rows)
			},
		})
	})
	t.Run("host", func(t *testing.T) {
		conflicting := rollforwardHostSample(10)
		conflicting.ElapsedS = 9
		runOverlap(t, overlapCase[hosttelemetry.Sample]{
			kind:     db.HostTelemetryRawKind,
			prefix:   []hosttelemetry.Sample{rollforwardHostSample(10), rollforwardHostSample(12)},
			rows:     []hosttelemetry.Sample{conflicting},
			conflict: true,
			insert: func(t *testing.T, database *sql.DB, jobID, runID int64, samples []hosttelemetry.Sample) {
				t.Helper()
				if err := db.InsertHostTelemetrySamples(database, jobID, runID, samples); err != nil {
					t.Fatal(err)
				}
			},
			archive: func(ctx context.Context, database *sql.DB, store ObjectStore, jobID, runID int64) error {
				return ArchiveHostRows(ctx, database, store, jobID, runID)
			},
			count: func(t *testing.T, database *sql.DB, runID int64) int {
				t.Helper()
				rows, err := db.GetHostTelemetryByRun(database, runID)
				if err != nil {
					t.Fatal(err)
				}
				return len(rows)
			},
		})
	})
}

func TestArchiveRowsDeduplicateEqualSnapshotOverlap(t *testing.T) {
	t.Run("timeseries", func(t *testing.T) {
		prefix := []db.TimeseriesSample{{Ts: 10, CPUPct: 25, RSSKB: 100}, {Ts: 11, CPUPct: 30, RSSKB: 120}}
		runOverlap(t, overlapCase[db.TimeseriesSample]{
			kind: db.TimeseriesRawKind, prefix: prefix, rows: append([]db.TimeseriesSample(nil), prefix...),
			insert: func(t *testing.T, database *sql.DB, jobID, runID int64, samples []db.TimeseriesSample) {
				t.Helper()
				if err := db.InsertTimeseriesForRun(database, jobID, runID, samples); err != nil {
					t.Fatal(err)
				}
			},
			archive: func(ctx context.Context, database *sql.DB, store ObjectStore, jobID, runID int64) error {
				return ArchiveTimeseriesRows(ctx, database, store, jobID, runID)
			},
			count: func(t *testing.T, database *sql.DB, runID int64) int {
				t.Helper()
				rows, err := db.GetTimeseriesByRun(database, runID)
				if err != nil {
					t.Fatal(err)
				}
				return len(rows)
			},
		})
	})
	t.Run("rich", func(t *testing.T) {
		prefix := []db.TelemetrySample{{Ts: 10, ElapsedS: 1, ProcRSSKB: 42}, {Ts: 11, ElapsedS: 2, ProcRSSKB: 43}}
		runOverlap(t, overlapCase[db.TelemetrySample]{
			kind: db.TelemetryRawKind, prefix: prefix, rows: append([]db.TelemetrySample(nil), prefix...),
			insert: func(t *testing.T, database *sql.DB, jobID, runID int64, samples []db.TelemetrySample) {
				t.Helper()
				if err := db.InsertTelemetrySamplesForRun(database, jobID, runID, samples); err != nil {
					t.Fatal(err)
				}
			},
			archive: func(ctx context.Context, database *sql.DB, store ObjectStore, jobID, runID int64) error {
				return ArchiveRichRows(ctx, database, store, jobID, runID)
			},
			count: func(t *testing.T, database *sql.DB, runID int64) int {
				t.Helper()
				rows, err := db.GetTelemetryByRun(database, runID)
				if err != nil {
					t.Fatal(err)
				}
				return len(rows)
			},
		})
	})
}

// A complete stream is immutable authority: observations it cannot hold are
// refused, never rolled into a replacement snapshot.
func TestCompleteStreamRefusesRowsItDoesNotHold(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID := runningAttempt(t, database)
	ctx := context.Background()
	store := NewMemoryStore()
	if err := db.InsertTimeseriesForRun(database, jobID, runID, []db.TimeseriesSample{{Ts: 10, CPUPct: 25, RSSKB: 100}}); err != nil {
		t.Fatal(err)
	}
	raw := []byte("{\"ts\":10,\"cpu_pct\":25,\"rss_kb\":100}\n")
	if err := PublishTimeseries(ctx, database, store, jobID, runID, timeseriesStream(t, raw), ""); err != nil {
		t.Fatal(err)
	}
	before, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind)
	if err != nil || before == nil || !before.Complete() {
		t.Fatalf("complete custody = %+v, %v", before, err)
	}
	puts := store.Puts
	if err := db.InsertTimeseriesForRun(database, jobID, runID, []db.TimeseriesSample{{Ts: 12, CPUPct: 40, RSSKB: 160}}); err != nil {
		t.Fatal(err)
	}
	if err := ArchiveTimeseriesRows(ctx, database, store, jobID, runID); !errors.Is(err, ErrRowsNotCovered) {
		t.Fatalf("rows beyond a complete stream = %v, want refusal", err)
	}
	after, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind)
	if err != nil || after == nil || after.R2Key != before.R2Key || after.SHA256 != before.SHA256 || !after.Complete() {
		t.Fatalf("complete custody changed without coverage: %+v -> %+v, %v", before, after, err)
	}
	if store.Puts != puts {
		t.Fatalf("refusal uploaded %d new objects", store.Puts-puts)
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 1 || rows[0].Ts != 12 {
		t.Fatalf("uncovered row changed: %+v, %v", rows, err)
	}
}

// A read over a snapshot plus unbanked observations exposes the verified
// union with provisional provenance, leaves custody and rows untouched, and
// refuses a conflicting overlap.
func TestReadRawUnionsSnapshotWithUnbankedObservations(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	tmpRoot := emptySpoolRoot(t)
	jobID, runID := runningAttempt(t, database)
	ctx := context.Background()
	store := NewMemoryStore()
	open := func() (ObjectReader, error) { return store, nil }

	prefix := []db.TelemetrySample{{Ts: 10, ElapsedS: 1, ProcRSSKB: 42}, {Ts: 11, ElapsedS: 2, ProcRSSKB: 43}}
	if err := db.InsertTelemetrySamplesForRun(database, jobID, runID, prefix); err != nil {
		t.Fatal(err)
	}
	if err := ArchiveRichRows(ctx, database, store, jobID, runID); err != nil {
		t.Fatalf("bank known prefix: %v", err)
	}
	snapshot, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind)
	if err != nil || snapshot == nil || !snapshot.Durable() || snapshot.Complete() {
		t.Fatalf("prefix custody = %+v, %v", snapshot, err)
	}

	// Without newer rows the read keeps its recorded provenance.
	plain, err := ReadRaw(ctx, database, open, jobID, runID, db.TelemetryRawKind)
	if err != nil || plain.Source == SourceUnion || plain.Object.R2Key != snapshot.R2Key || plain.Object.Complete() {
		t.Fatalf("plain snapshot read = %+v from %q, %v", plain.Object, plain.Source, err)
	}
	if err := plain.Close(); err != nil {
		t.Fatal(err)
	}

	// With unbanked rows the read is the verified union, not the older
	// snapshot, and it carries no R2 identity of its own.
	tail := []db.TelemetrySample{{Ts: 12, ElapsedS: 3, ProcRSSKB: 44}}
	if err := db.InsertTelemetrySamplesForRun(database, jobID, runID, tail); err != nil {
		t.Fatal(err)
	}
	want, err := EncodeRich(append(slices.Clone(prefix), tail...))
	if err != nil {
		t.Fatal(err)
	}
	merged, err := ReadRaw(ctx, database, open, jobID, runID, db.TelemetryRawKind)
	if err != nil {
		t.Fatalf("merged read: %v", err)
	}
	if merged.Source != SourceUnion || merged.DigestVerified ||
		merged.Object.R2Key != "" || merged.Object.SizeBytes != 0 || merged.Object.SHA256 != "" || merged.Object.Complete() {
		t.Fatalf("merged read = %+v from %q; a provisional merge must not claim the prefix's receipt", merged.Object, merged.Source)
	}
	if merged.CacheErr != nil {
		t.Fatalf("merged read reported a cache error: %v", merged.CacheErr)
	}
	if !bytes.Equal(rawBytes(t, merged), want) {
		t.Fatal("merged read did not expose the recorded prefix plus the unbanked tail")
	}
	if err := merged.Close(); err != nil {
		t.Fatal(err)
	}

	// A read never mutates custody or rows to satisfy itself.
	after, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind)
	if err != nil || after == nil || after.R2Key != snapshot.R2Key || after.SHA256 != snapshot.SHA256 || after.SizeBytes != snapshot.SizeBytes {
		t.Fatalf("read moved custody: %+v -> %+v, %v", snapshot, after, err)
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 1 || rows[0].Ts != 12 {
		t.Fatalf("read changed unbanked rows: %+v, %v", rows, err)
	}

	// A conflicting overlap refuses the read.
	conflicting := []db.TelemetrySample{{Ts: 10, ElapsedS: 1, ProcRSSKB: 999}}
	if err := db.InsertTelemetrySamplesForRun(database, jobID, runID, conflicting); err != nil {
		t.Fatal(err)
	}
	if got, err := ReadRaw(ctx, database, open, jobID, runID, db.TelemetryRawKind); !errors.Is(err, ErrRowsNotCovered) || got != nil {
		t.Fatalf("conflicting read = %+v, %v; want refusal", got, err)
	}
	if after2, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind); err != nil || after2 == nil || after2.R2Key != snapshot.R2Key {
		t.Fatalf("conflict moved custody: %+v, %v", after2, err)
	}
	spoolRootEmpty(t, tmpRoot)
}
