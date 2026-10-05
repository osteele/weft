package cmd

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/osteele/weft/internal/r2"
)

func TestR2ListingJSONContract(t *testing.T) {
	modified := time.Date(2026, 10, 5, 12, 0, 0, 0, time.UTC)
	const key = "prefix/空白 \"quoted\"\nresult.json"
	var out bytes.Buffer
	if err := writeR2Listing(&out, "prefix/", []r2.ObjectInfo{
		{Key: key, SizeBytes: 28668318, LastModified: modified, ETag: "\"abc\""},
		{Key: "prefix/empty", SizeBytes: 0},
	}, true); err != nil {
		t.Fatal(err)
	}
	var doc struct {
		SchemaVersion string            `json:"schema_version"`
		Prefix        string            `json:"prefix"`
		Objects       []json.RawMessage `json:"objects"`
	}
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.SchemaVersion != "weft.r2-ls/v1" || doc.Prefix != "prefix/" || len(doc.Objects) != 2 {
		t.Fatalf("invalid listing envelope: %s", out.Bytes())
	}
	var first struct {
		Key          string    `json:"key"`
		SizeBytes    int64     `json:"size_bytes"`
		LastModified time.Time `json:"last_modified"`
		ETag         string    `json:"etag"`
	}
	if err := json.Unmarshal(doc.Objects[0], &first); err != nil {
		t.Fatal(err)
	}
	if first.Key != key || first.SizeBytes != 28668318 || !first.LastModified.Equal(modified) || first.ETag != "\"abc\"" {
		t.Fatalf("object metadata did not round-trip: %+v", first)
	}
	var second map[string]json.RawMessage
	if err := json.Unmarshal(doc.Objects[1], &second); err != nil {
		t.Fatal(err)
	}
	if string(second["size_bytes"]) != "0" || second["last_modified"] != nil || second["etag"] != nil {
		t.Fatalf("zero bytes must remain known while absent metadata stays omitted: %s", doc.Objects[1])
	}
}

func TestR2ListingEmptyJSON(t *testing.T) {
	var out bytes.Buffer
	if err := writeR2Listing(&out, "missing/", nil, true); err != nil {
		t.Fatal(err)
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if string(doc["objects"]) != "[]" {
		t.Fatalf("empty listing must be an array: %s", out.Bytes())
	}
}

type failingR2ListingWriter struct{}

func (failingR2ListingWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestR2ListingWriteFailure(t *testing.T) {
	for _, asJSON := range []bool{false, true} {
		err := writeR2Listing(failingR2ListingWriter{}, "prefix/", []r2.ObjectInfo{{Key: "prefix/file"}}, asJSON)
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("JSON=%v: error = %v, want closed pipe", asJSON, err)
		}
	}
}
