package runner

import (
	"os"
	"testing"

	"github.com/osteele/weft/internal/artifacts"
)

func TestUploadStatusForDirsExcusesAbsentEntries(t *testing.T) {
	ok := OutputDirUpload{Dir: "ok", Status: UploadStatusOK}
	failed := OutputDirUpload{Dir: "failed", Status: UploadStatusFailed}
	absent := OutputDirUpload{Dir: "absent", Status: UploadStatusAbsent}
	cases := []struct {
		name string
		dirs []OutputDirUpload
		want string
	}{
		{"empty", nil, UploadStatusOK},
		{"all ok", []OutputDirUpload{ok, ok}, UploadStatusOK},
		{"only absent", []OutputDirUpload{absent}, UploadStatusOK},
		{"ok and absent", []OutputDirUpload{ok, absent}, UploadStatusOK},
		{"all failed", []OutputDirUpload{failed, failed}, UploadStatusFailed},
		{"failed and absent is failed, not partial", []OutputDirUpload{failed, absent}, UploadStatusFailed},
		{"ok and failed", []OutputDirUpload{ok, failed}, UploadStatusPartial},
		{"ok failed absent", []OutputDirUpload{ok, failed, absent}, UploadStatusPartial},
	}
	for _, tc := range cases {
		if got := UploadStatusForDirs(tc.dirs); got != tc.want {
			t.Errorf("%s: status = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// A --produces path a script also declared optional becomes required, and the
// rewrite keeps the other optional declarations optional.
func TestRecordDeclaredArtifactsProducesOverridesOptional(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	const jobID = int64(91)
	path := ExpandTilde(artifacts.RemoteManifestPath(jobID))
	if err := artifacts.WriteManifestFile(path, artifacts.Manifest{JobID: jobID, Artifacts: []artifacts.ArtifactSpec{
		{Path: "output/result.json", Optional: true},
		{Path: "logs/aux.log", Optional: true},
	}}); err != nil {
		t.Fatal(err)
	}

	if err := RecordDeclaredArtifacts(jobID, []string{"output/result.json"}, nil); err != nil {
		t.Fatal(err)
	}

	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	manifest, err := artifacts.ReadManifestFile(path, jobID)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, a := range manifest.Artifacts {
		got[a.Path] = a.Optional
	}
	if got["output/result.json"] {
		t.Errorf("produced path is still optional: %+v", manifest.Artifacts)
	}
	if !got["logs/aux.log"] {
		t.Errorf("unrelated optional declaration lost its flag: %+v", manifest.Artifacts)
	}
}
