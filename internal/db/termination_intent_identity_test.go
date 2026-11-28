package db

import (
	"errors"
	"testing"

	"github.com/osteele/weft/internal/instanceintent"
)

func TestRecordLaunchDestroyIntentRejectsProviderAndIDConflicts(t *testing.T) {
	for _, tc := range []struct{ name, provider, rowID, receiptProvider, receiptID string }{
		{name: "same textual ID different provider", provider: "runpod", rowID: "shared", receiptProvider: "vastai", receiptID: "shared"},
		{name: "changed ID", provider: "vastai", rowID: "new", receiptProvider: "vastai", receiptID: "old"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupTestDB(t)
			defer database.Close()
			id, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: tc.provider, GPUSpec: "RTX 4090"})
			if err != nil {
				t.Fatal(err)
			}
			if err := SetLaunchProviderID(database, id, tc.rowID); err != nil {
				t.Fatal(err)
			}
			if err := UpdateLaunchTerminationIntent(database, id, &instanceintent.Marker{Provider: tc.receiptProvider, ProviderInstanceID: tc.receiptID, State: instanceintent.StateOpen}); err != nil {
				t.Fatal(err)
			}
			if _, err := RecordLaunchDestroyIntent(database, id, LaunchStatusCancelled, TerminationReasonCancelled); !errors.Is(err, ErrTerminationIntentIdentityConflict) {
				t.Fatalf("record error = %v, want identity conflict", err)
			}
			launch, err := GetLaunch(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if launch.TerminationIntent.Provider != tc.receiptProvider || launch.TerminationIntent.ProviderInstanceID != tc.receiptID {
				t.Fatalf("receipt changed: %+v", launch.TerminationIntent)
			}
		})
	}
}

func TestRecordLaunchDestroyIntentPreventsSameIDProviderRebind(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	id, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX 4090"})
	if err != nil {
		t.Fatal(err)
	}
	if err := SetLaunchProviderID(database, id, "shared-provider-id"); err != nil {
		t.Fatal(err)
	}
	if _, err := RecordLaunchDestroyIntent(database, id, LaunchStatusCancelled, TerminationReasonCancelled); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec("UPDATE launches SET provider = ? WHERE id = ?", "runpod", id); err != nil {
		t.Fatal(err)
	}
	if _, err := RecordLaunchDestroyIntent(database, id, LaunchStatusCancelled, TerminationReasonCancelled); !errors.Is(err, ErrTerminationIntentIdentityConflict) {
		t.Fatalf("resource rebind accepted the previous provider's same-ID receipt: %v", err)
	}
}

func TestCompareAndSwapTerminationIntentRejectsReplacement(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	id, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX 4090"})
	if err != nil {
		t.Fatal(err)
	}
	if err := SetLaunchProviderID(database, id, "provider-id"); err != nil {
		t.Fatal(err)
	}
	expected, err := RecordLaunchDestroyIntent(database, id, LaunchStatusCancelled, TerminationReasonCancelled)
	if err != nil {
		t.Fatal(err)
	}
	replacement := *expected
	replacement.RequestedAtUnix++
	if err := UpdateLaunchTerminationIntent(database, id, &replacement); err != nil {
		t.Fatal(err)
	}
	replacement.State = instanceintent.StateSucceeded
	updated, err := CompareAndSwapLaunchTerminationIntent(database, id, expected, &replacement, "vastai", "provider-id")
	if err != nil {
		t.Fatal(err)
	}
	if updated {
		t.Fatal("CAS overwrote a replaced receipt")
	}
}
