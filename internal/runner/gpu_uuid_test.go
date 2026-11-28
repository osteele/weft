package runner

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func withGPUUUIDQuery(t *testing.T, output string, err error) {
	t.Helper()
	previous := runGPUUUIDQuery
	runGPUUUIDQuery = func(context.Context) (string, error) { return output, err }
	t.Cleanup(func() { runGPUUUIDQuery = previous })
}

func TestObserveGPUUUIDsMapsMixedDevicesInRequestOrder(t *testing.T) {
	withGPUUUIDQuery(t, "0, GPU-alpha\n1, GPU-beta\n2, MIG-alpha/1/2\n", nil)
	devices := []string{"2", "0"}
	got, err := ObserveGPUUUIDs(context.Background(), devices)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"MIG-alpha/1/2", "GPU-alpha"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ObserveGPUUUIDs() = %v, want %v", got, want)
	}
	if !reflect.DeepEqual(devices, []string{"2", "0"}) {
		t.Fatalf("caller devices mutated: %v", devices)
	}
}

func TestObserveGPUUUIDsDirectUUID(t *testing.T) {
	withGPUUUIDQuery(t, "0, GPU-alpha\n", nil)
	got, err := ObserveGPUUUIDs(context.Background(), []string{"GPU-alpha"})
	if err != nil || !reflect.DeepEqual(got, []string{"GPU-alpha"}) {
		t.Fatalf("ObserveGPUUUIDs() = %v, %v", got, err)
	}
}

func TestObserveGPUUUIDsRejectsMissingAndDuplicateRequests(t *testing.T) {
	withGPUUUIDQuery(t, "0, GPU-alpha\n", nil)
	for _, devices := range [][]string{{"1"}, {"0", "0"}, {"0", "GPU-alpha"}, {"GPU-alpha", "GPU-alpha"}} {
		if got, err := ObserveGPUUUIDs(context.Background(), devices); err == nil || got != nil {
			t.Errorf("ObserveGPUUUIDs(%v) = %v, %v; want error and nil", devices, got, err)
		}
	}
}

func TestObserveGPUUUIDsRejectsBadObservations(t *testing.T) {
	for _, output := range []string{"", " \n", "0, GPU-alpha\nnot-a-row\n", "x, GPU-alpha\n", "0, not-a-uuid\n", "0, GPU-alpha\n0, GPU-beta\n", "0, GPU-alpha\n1, GPU-alpha\n"} {
		t.Run(strings.ReplaceAll(output, "\n", "_"), func(t *testing.T) {
			withGPUUUIDQuery(t, output, nil)
			if got, err := ObserveGPUUUIDs(context.Background(), []string{"0"}); err == nil || got != nil {
				t.Fatalf("ObserveGPUUUIDs() = %v, %v; want error and nil", got, err)
			}
		})
	}
}

func TestObserveGPUUUIDsRejectsCommandFailureAndCancellation(t *testing.T) {
	withGPUUUIDQuery(t, "", errors.New("synthetic command failure"))
	if got, err := ObserveGPUUUIDs(context.Background(), []string{"0"}); err == nil || got != nil {
		t.Fatalf("command failure returned %v, %v", got, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	previous := runGPUUUIDQuery
	runGPUUUIDQuery = func(ctx context.Context) (string, error) {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		return "0, GPU-alpha\n", nil
	}
	t.Cleanup(func() { runGPUUUIDQuery = previous })
	if got, err := ObserveGPUUUIDs(ctx, []string{"0"}); err == nil || got != nil {
		t.Fatalf("canceled observation returned %v, %v", got, err)
	}
}

func TestObserveGPUUUIDsRejectsEmptyRequest(t *testing.T) {
	if got, err := ObserveGPUUUIDs(context.Background(), nil); err == nil || got != nil {
		t.Fatalf("ObserveGPUUUIDs(nil) = %v, %v; want error and nil", got, err)
	}
}

func TestObserveGPUUUIDsRejectsDuplicateIndexWithAlternateSpelling(t *testing.T) {
	withGPUUUIDQuery(t, "0, GPU-alpha\n00, GPU-beta\n", nil)
	if got, err := ObserveGPUUUIDs(context.Background(), []string{"0"}); err == nil || got != nil {
		t.Fatalf("ambiguous observation returned %v, %v", got, err)
	}
}

func TestObserveGPUUUIDsRejectsMalformedUUIDWhitespace(t *testing.T) {
	withGPUUUIDQuery(t, "0, GPU- alpha\n", nil)
	if _, err := ObserveGPUUUIDs(context.Background(), []string{"0"}); err == nil {
		t.Fatal("malformed UUID accepted")
	}
}
