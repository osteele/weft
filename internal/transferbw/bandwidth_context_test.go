package transferbw

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"testing"
	"time"
)

func TestBandwidthQueryDeadlineWhilePoolIsOccupied(t *testing.T) {
	for _, tc := range []struct {
		name  string
		query func(context.Context, *sql.DB, string, string) (*BandwidthEstimate, error)
	}{
		{name: "source and destination", query: ComputeBandwidth},
		{name: "all sources to destination", query: func(ctx context.Context, database *sql.DB, _, dest string) (*BandwidthEstimate, error) {
			return ComputeBandwidthToDest(ctx, database, dest)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupTestDB(t)
			database.SetMaxOpenConns(1)
			source, dest := HFEndpoint(), OnPremEndpoint("host-alpha")
			for range 2 {
				if err := RecordObservation(database, source, dest, 1000, time.Second); err != nil {
					t.Fatal(err)
				}
			}
			positive, err := tc.query(t.Context(), database, source.Key(), dest.Key())
			if err != nil || positive == nil || positive.ObservationCount != 2 || math.Abs(positive.EMABytesPerSec-1000) > 1e-6 {
				t.Fatalf("positive bandwidth control = %+v, error %v; want two observations at 1000 bytes/s", positive, err)
			}
			held, err := database.Conn(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer held.Close()
			// A broken background query must fail the assertion, not hang the suite.
			safetyRelease := time.AfterFunc(3*time.Second, func() { held.Close() })
			defer safetyRelease.Stop()
			waitsBefore := database.Stats().WaitCount
			ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
			defer cancel()
			result, err := tc.query(ctx, database, source.Key(), dest.Key())
			if !errors.Is(err, context.DeadlineExceeded) || result != nil {
				t.Fatalf("occupied-pool query = %+v, error %v; want deadline with no partial estimate", result, err)
			}
			if database.Stats().WaitCount <= waitsBefore {
				t.Fatal("deadline instrument did not exercise a real database connection wait")
			}
		})
	}
}
