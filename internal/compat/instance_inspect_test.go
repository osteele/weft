package compat

import (
	"testing"
)

// validInstanceInspect returns a contract document; tests mutate one field
// at a time to check rejection of invalid evidence.
func validInstanceInspect() InstanceInspect {
	provider := "vastai"
	providerID := "vast-123"
	boundTo := providerID
	host := "ssh6.vast.ai"
	user := "root"
	port := 22984
	source := InstanceInspectSourceProviderAPI
	observedAt := int64(1769900000)
	maxTime := int64(600)
	remaining := int64(500)
	anchor := InstanceInspectAnchorDeclaredMaxTime
	age := int64(0)
	return InstanceInspect{
		SchemaVersion:      InstanceInspectSchemaVersion,
		InstanceID:         "wi42",
		Provider:           &provider,
		ProviderInstanceID: &providerID,
		RecordedStatus:     "running",
		Endpoint: InstanceInspectEndpoint{
			State: InstanceInspectEndpointBound, Host: &host, User: &user,
			Port: &port, BoundTo: &boundTo, Source: &source, ObservedAtUnix: &observedAt,
		},
		Budget: InstanceInspectBudget{
			Declared: InstanceInspectDeclaredBudget{MaxTimeSeconds: &maxTime},
			ProjectAttribution: InstanceInspectProjectAttribution{
				State:    InstanceInspectProjectSingle,
				Projects: []string{"alpha"},
			},
		},
		Lifetime: InstanceInspectLifetime{
			ObservedAtUnix:  observedAt,
			ClockProvenance: InstanceInspectClockProvenance,
			Assessment: InstanceInspectAssessment{
				Category:         InstanceInspectActive,
				Basis:            "declared time budget 600s from the provider-running anchor",
				RemainingSeconds: &remaining,
				Anchor:           &anchor,
			},
		},
		ProviderObservation: InstanceInspectProviderObservation{
			Source:         InstanceInspectSourceProviderAPI,
			State:          InstanceInspectObservationObserved,
			ProviderStatus: strPtr("running"),
			ObservedAtUnix: &observedAt,
			AgeSeconds:     &age,
		},
		Unknown: []InstanceInspectUnknownField{},
	}
}

func strPtr(s string) *string { return &s }

func TestInstanceInspectValidateRejectsViolations(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*InstanceInspect)
	}{
		{
			name:   "wrong schema version",
			mutate: func(d *InstanceInspect) { d.SchemaVersion = "weft.instance-inspect/v2" },
		},
		{
			name:   "bare numeric instance id",
			mutate: func(d *InstanceInspect) { d.InstanceID = "42" },
		},
		{
			name:   "blank provider instance id",
			mutate: func(d *InstanceInspect) { blank := "  "; d.ProviderInstanceID = &blank },
		},
		{
			name: "bound endpoint without port",
			mutate: func(d *InstanceInspect) {
				d.Endpoint.Port = nil
			},
		},
		{
			name: "bound endpoint bound to another instance",
			mutate: func(d *InstanceInspect) {
				other := "other-pod"
				d.Endpoint.BoundTo = &other
			},
		},
		{
			name: "bound endpoint without observation source",
			mutate: func(d *InstanceInspect) {
				d.Endpoint.Source = nil
			},
		},
		{
			name: "unknown endpoint without cause",
			mutate: func(d *InstanceInspect) {
				d.Endpoint = InstanceInspectEndpoint{State: InstanceInspectEndpointUnknown}
			},
		},
		{
			name: "unknown endpoint shipping a host",
			mutate: func(d *InstanceInspect) {
				d.Endpoint = InstanceInspectEndpoint{State: InstanceInspectEndpointUnknown, UnknownCause: strPtr("no observation"), Host: strPtr("ssh6.vast.ai")}
			},
		},
		{
			name:   "undeclared budget reported as zero",
			mutate: func(d *InstanceInspect) { zero := int64(0); d.Budget.Declared.MaxSpendCents = &zero },
		},
		{
			name: "single project attribution with two projects",
			mutate: func(d *InstanceInspect) {
				d.Budget.ProjectAttribution = InstanceInspectProjectAttribution{
					State: InstanceInspectProjectSingle, Projects: []string{"alpha", "beta"},
				}
			},
		},
		{
			name: "ambiguous project attribution without cause",
			mutate: func(d *InstanceInspect) {
				d.Budget.ProjectAttribution = InstanceInspectProjectAttribution{
					State: InstanceInspectProjectAmbiguous, Projects: []string{"alpha", "beta"},
				}
			},
		},
		{
			name:   "zero lifetime observation timestamp",
			mutate: func(d *InstanceInspect) { d.Lifetime.ObservedAtUnix = 0 },
		},
		{
			name: "active without remaining seconds",
			mutate: func(d *InstanceInspect) {
				d.Lifetime.Assessment.RemainingSeconds = nil
			},
		},
		{
			name: "active with nonpositive remaining seconds",
			mutate: func(d *InstanceInspect) {
				zero := int64(0)
				d.Lifetime.Assessment.RemainingSeconds = &zero
			},
		},
		{
			name: "unknown category carrying an anchor",
			mutate: func(d *InstanceInspect) {
				d.Lifetime.Assessment.Category = InstanceInspectUnknown
				d.Lifetime.Assessment.RemainingSeconds = nil
			},
		},
		{
			name:   "empty basis",
			mutate: func(d *InstanceInspect) { d.Lifetime.Assessment.Basis = "" },
		},
		{
			name:   "empty clock provenance",
			mutate: func(d *InstanceInspect) { d.Lifetime.ClockProvenance = "" },
		},
		{
			name:   "observation without age",
			mutate: func(d *InstanceInspect) { d.ProviderObservation.AgeSeconds = nil },
		},
		{
			name: "not_requested source claiming an observation",
			mutate: func(d *InstanceInspect) {
				d.ProviderObservation = InstanceInspectProviderObservation{Source: InstanceInspectSourceNotRequested, State: InstanceInspectObservationNotObserved, Error: strPtr("boom")}
			},
		},
		{
			name: "unknown entry without a cause",
			mutate: func(d *InstanceInspect) {
				d.Unknown = []InstanceInspectUnknownField{{Field: "provider"}}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			doc := validInstanceInspect()
			tc.mutate(&doc)
			err := doc.Validate()
			if err == nil {
				t.Fatalf("Validate accepted an invalid document")
			}
		})
	}
}
