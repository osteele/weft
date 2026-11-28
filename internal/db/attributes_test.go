package db

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestParseJobAttribute(t *testing.T) {
	tests := []struct {
		spec  string
		key   string
		value string
	}{
		{"submitter=agent-review", "submitter", "agent-review"},
		{"model=claude-opus-4.6", "model", "claude-opus-4.6"},
		{"review.procedure=v1", "review.procedure", "v1"},
		{"a=b=c", "a", "b=c"}, // value may contain '='
		{"subject_id=12345", "subject_id", "12345"},
		{"k=-", "k", "-"},
	}
	for _, tc := range tests {
		key, value, err := ParseJobAttribute(tc.spec)
		if err != nil {
			t.Errorf("ParseJobAttribute(%q) = error %v, want (%q, %q)", tc.spec, err, tc.key, tc.value)
			continue
		}
		if key != tc.key || value != tc.value {
			t.Errorf("ParseJobAttribute(%q) = (%q, %q), want (%q, %q)", tc.spec, key, value, tc.key, tc.value)
		}
	}
}

func TestParseJobAttributeRejections(t *testing.T) {
	longValue := strings.Repeat("v", MaxJobAttributeValueBytes+1)
	exactlyMaxValue := strings.Repeat("v", MaxJobAttributeValueBytes)
	longKey := "a" + strings.Repeat("b", 64) // 65 characters
	tests := []struct {
		spec string
		want string
	}{
		{"noequals", "must use KEY=VALUE"},
		{"=value", "must match"},
		{"NoCase=value", "must match"},
		{"1digit=value", "must match"},
		{"_under=value", "must match"},
		{"has space=value", "must match"},
		{longKey + "=value", "must match"},
		{"key=", "got an empty value"},
		{"key=" + longValue, "the maximum is"},
		{"key=\xff\xfe", "not valid UTF-8"},
		{"key=line1\nline2", "control character"},
		{"key=tab\tchar", "control character"},
		{"key=\x00nul", "control character"},
		{"key=\x7fdel", "control character"},
		{"key=" + exactlyMaxValue, ""},
	}
	for _, tc := range tests {
		_, _, err := ParseJobAttribute(tc.spec)
		if tc.want == "" {
			if err != nil {
				t.Errorf("ParseJobAttribute(%q) = error %v, want accepted", tc.spec, err)
			}
			continue
		}
		if err == nil {
			t.Errorf("ParseJobAttribute(%q) accepted, want error containing %q", tc.spec, tc.want)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("ParseJobAttribute(%q) = %q, want error containing %q", tc.spec, err, tc.want)
		}
		if !strings.Contains(err.Error(), "--attr") {
			t.Errorf("ParseJobAttribute(%q) = %q, want the error to name the offending argument", tc.spec, err)
		}
	}
}

func TestParseJobAttributeMapRejectsDuplicates(t *testing.T) {
	_, err := ParseJobAttributeMap([]string{"a=1", "a=2"})
	if err == nil {
		t.Fatal("ParseJobAttributeMap accepted a duplicate key")
	}
	if !strings.Contains(err.Error(), `duplicate attribute key "a"`) {
		t.Fatalf("duplicate error = %q", err)
	}
	attributes, err := ParseJobAttributeMap([]string{"a=1", "b=2"})
	if err != nil {
		t.Fatalf("ParseJobAttributeMap: %v", err)
	}
	if len(attributes) != 2 || attributes["a"] != "1" || attributes["b"] != "2" {
		t.Fatalf("attributes = %v", attributes)
	}
	if got, err := ParseJobAttributeMap(nil); err != nil || got != nil {
		t.Fatalf("ParseJobAttributeMap(nil) = %v, %v; want nil, nil", got, err)
	}
}

func TestValidateJobAttributesRejectsTooMany(t *testing.T) {
	attributes := make(map[string]string, MaxJobAttributes+1)
	for i := range MaxJobAttributes + 1 {
		attributes[fmt.Sprintf("key%032d", i)] = "v"
	}
	if err := ValidateJobAttributes(attributes); err == nil {
		t.Fatal("ValidateJobAttributes accepted more than MaxJobAttributes entries")
	} else if !strings.Contains(err.Error(), "at most 32 attributes") {
		t.Fatalf("error = %q", err)
	}
	delete(attributes, fmt.Sprintf("key%032d", MaxJobAttributes))
	if err := ValidateJobAttributes(attributes); err != nil {
		t.Fatalf("ValidateJobAttributes(%d entries) = %v", MaxJobAttributes, err)
	}
}

func TestJobMetadataAttributesRoundTrip(t *testing.T) {
	encoded, err := json.Marshal(&JobMetadata{Attributes: map[string]string{
		"submitter": "agent-offload", "model": "gpt-5.2",
	}})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(encoded), `"attributes"`) {
		t.Fatalf("encoded metadata %s missing attributes key", encoded)
	}
	var decoded JobMetadata
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	want := map[string]string{"submitter": "agent-offload", "model": "gpt-5.2"}
	if len(decoded.Attributes) != len(want) {
		t.Fatalf("decoded attributes = %v, want %v", decoded.Attributes, want)
	}
	for key, value := range want {
		if decoded.Attributes[key] != value {
			t.Fatalf("decoded attributes = %v, want %v", decoded.Attributes, want)
		}
	}

	// An empty map is omitted, so older readers see no change.
	empty, err := json.Marshal(&JobMetadata{Attributes: map[string]string{}})
	if err != nil {
		t.Fatalf("marshal empty: %v", err)
	}
	if strings.Contains(string(empty), "attributes") {
		t.Fatalf("empty attribute map encoded as %s, want omitted", empty)
	}
}

func TestFilterJobsByAttributes(t *testing.T) {
	withAttrs := &Job{ID: 1, Metadata: &JobMetadata{Attributes: map[string]string{
		"submitter": "agent-review", "subject": "alpha",
	}}}
	otherAttrs := &Job{ID: 2, Metadata: &JobMetadata{Attributes: map[string]string{
		"submitter": "agent-offload",
	}}}
	noAttrs := &Job{ID: 3, Metadata: &JobMetadata{Source: &JobSourceMetadata{Hash: "h"}}}
	noMeta := &Job{ID: 4}
	jobs := []*Job{withAttrs, otherAttrs, noAttrs, noMeta, nil}

	if got := FilterJobsByAttributes(jobs, nil); len(got) != len(jobs) {
		t.Fatalf("nil filter changed the job list: %d -> %d", len(jobs), len(got))
	}
	got := FilterJobsByAttributes(jobs, map[string]string{"submitter": "agent-review"})
	if len(got) != 1 || got[0].ID != 1 {
		t.Fatalf("submitter=agent-review filter returned %v", got)
	}
	got = FilterJobsByAttributes(jobs, map[string]string{"submitter": "agent-review", "subject": "alpha"})
	if len(got) != 1 || got[0].ID != 1 {
		t.Fatalf("two-key filter returned %v", got)
	}
	got = FilterJobsByAttributes(jobs, map[string]string{"submitter": "agent-review", "subject": "missing"})
	if len(got) != 0 {
		t.Fatalf("conjunctive filter returned %v, want none", got)
	}
	got = FilterJobsByAttributes(jobs, map[string]string{"subject": "alpha"})
	if len(got) != 1 || got[0].ID != 1 {
		t.Fatalf("subject=alpha filter returned %v", got)
	}
	if got := FilterJobsByAttributes(jobs, map[string]string{"missing": "x"}); len(got) != 0 {
		t.Fatalf("unknown-key filter returned %v, want none", got)
	}
}
