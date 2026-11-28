package artifacts

import (
	"encoding/json"
	"testing"
)

func TestParseManifestLineOptionalMarker(t *testing.T) {
	manifest, err := ParseManifest("output/model.pt\nlogs/vllm_server.log\toptional\n  logs/b.log \t optional \n", 9)
	if err != nil {
		t.Fatal(err)
	}
	want := []ArtifactSpec{
		{Path: "output/model.pt"},
		{Path: "logs/vllm_server.log", Optional: true},
		{Path: "logs/b.log", Optional: true},
	}
	if len(manifest.Artifacts) != len(want) {
		t.Fatalf("artifacts = %+v, want %+v", manifest.Artifacts, want)
	}
	for i := range want {
		if manifest.Artifacts[i] != want[i] {
			t.Errorf("artifact %d = %+v, want %+v (the marker must be stripped so Path stays bare)", i, manifest.Artifacts[i], want[i])
		}
	}
}

// A tab followed by anything other than the marker is part of the path, so an
// unknown attribute is never silently treated as optional.
func TestParseManifestLineUnknownAttributeIsLiteralPath(t *testing.T) {
	manifest, err := ParseManifest("a.log\trequired\n", 9)
	if err != nil {
		t.Fatal(err)
	}
	if got := manifest.Artifacts[0]; got.Optional || got.Path != "a.log\trequired" {
		t.Fatalf("artifact = %+v, want a literal path that is not optional", got)
	}
}

// The marker with no path in front of it is not a declaration of an optional
// empty path.
func TestParseManifestLineMarkerWithoutPath(t *testing.T) {
	manifest, err := ParseManifest("x.log\n\toptional\n", 9)
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range manifest.Artifacts {
		if a.Optional && a.Path == "" {
			t.Fatalf("artifacts = %+v, want no optional empty path", manifest.Artifacts)
		}
	}
}

func TestParseManifestJSONOptionalAndAppendedLines(t *testing.T) {
	content := `{"job_id": 5, "artifacts": [{"path": "output/result.json"}, {"path": "logs/a.log", "optional": true}]}` +
		"\nlogs/b.log\toptional\n"
	manifest, err := ParseManifest(content, 0)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, a := range manifest.Artifacts {
		got[a.Path] = a.Optional
	}
	if got["output/result.json"] || !got["logs/a.log"] || !got["logs/b.log"] {
		t.Fatalf("optional flags = %+v", got)
	}
}

// A path declared both required and optional is required: a --produces
// contract outranks an optional declaration a script appended.
func TestParseManifestRequiredDeclarationWins(t *testing.T) {
	content := `{"job_id": 5, "artifacts": [{"path": "output/result.json"}]}` + "\noutput/result.json\toptional\n"
	manifest, err := ParseManifest(content, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range manifest.Artifacts {
		if a.Optional {
			t.Fatalf("artifact %+v is optional, but the path is also declared required", a)
		}
	}

	reversed, err := ParseManifest("output/result.json\toptional\noutput/result.json\n", 5)
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range reversed.Artifacts {
		if a.Optional {
			t.Fatalf("artifact %+v is optional, but the path is also declared required", a)
		}
	}
}

// Rewriting the manifest as JSON must keep optionality, or a rewrite by
// RecordDeclaredArtifacts would turn every optional declaration into a
// required one.
func TestOptionalSurvivesJSONRoundTrip(t *testing.T) {
	data, err := json.Marshal(Manifest{JobID: 1, Artifacts: []ArtifactSpec{
		{Path: "a"}, {Path: "b", Optional: true},
	}})
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := ParseManifest(string(data), 0)
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Artifacts[0].Optional || !manifest.Artifacts[1].Optional {
		t.Fatalf("artifacts = %+v", manifest.Artifacts)
	}
}
