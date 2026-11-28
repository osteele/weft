package placement

import (
	"context"
	"testing"
	"time"

	"github.com/osteele/weft/internal/inventory"
)

func TestScoreHostRejectsStaticGPUBoundsBeforeUnavailableDBPool(t *testing.T) {
	cases := []struct {
		name        string
		constraints Constraints
		host        inventory.HostSpec
	}{
		{
			name:        "class mismatch",
			constraints: Constraints{GPUClass: "h100nvl"},
			host:        inventory.HostSpec{Name: "a100-only", GPUs: []inventory.GPUSpec{{Name: "NVIDIA A100 80GB", Class: "a100", Memory: "80GB", Indices: []int{0}}}},
		},
		{
			name:        "physical VRAM maximum",
			constraints: Constraints{GPUMemMaxGB: 20},
			host:        inventory.HostSpec{Name: "large-gpu", GPUs: []inventory.GPUSpec{{Name: "NVIDIA A100 80GB", Class: "a100", Memory: "80GB", Indices: []int{0}}}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			database := setupTestDB(t)
			database.SetMaxOpenConns(1)
			blocker, err := database.Conn(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan struct{})
			var score Score
			defer func() {
				blocker.Close()
				<-done
			}()
			go func() {
				score = scoreHost(context.Background(), database, tc.host, tc.constraints, nil, nil)
				close(done)
			}()
			select {
			case <-done:
				if score.Eligible {
					t.Fatalf("statically incompatible host became eligible: %+v", score)
				}
				if len(score.Reasons) == 0 {
					t.Fatalf("missing GPU incompatibility reason: %+v", score)
				}
			case <-time.After(300 * time.Millisecond):
				t.Fatal("GPU-incompatible score waited on the unavailable DB connection pool")
			}
		})
	}
}
