package artifacts

import (
	"os"
	"strings"
	"testing"
)

func TestCaptureAndReadSystemBlob(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	stored, size, digest, err := CaptureSystemBlob("telemetry", []byte("one\ntwo\n"))
	if err != nil {
		t.Fatalf("capture: %v", err)
	}
	got, err := ReadSystemBlob(stored, size, digest)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(got) != "one\ntwo\n" {
		t.Fatalf("bytes = %q", got)
	}
	path, err := LocalPathFromStored(stored)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("tampered"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadSystemBlob(stored, size, digest); err == nil {
		t.Fatal("tampered blob read succeeded")
	}
}

func TestRemoveSystemBlobReleasesOnlyContentAddressedBlobs(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	stored, _, _, err := CaptureSystemBlob("telemetry", []byte("one\n"))
	if err != nil {
		t.Fatal(err)
	}
	other, _, _, err := CaptureSystemBlob("telemetry", []byte("two\n"))
	if err != nil {
		t.Fatal(err)
	}
	for _, refused := range []string{"system/telemetry", "system", "1/output/result.json", "../system/telemetry/sha256/" + strings.Repeat("a", 64)} {
		if err := RemoveSystemBlob(refused); err == nil {
			t.Fatalf("RemoveSystemBlob(%q) accepted a non-blob path", refused)
		}
	}
	if err := RemoveSystemBlob(stored); err != nil {
		t.Fatal(err)
	}
	if err := RemoveSystemBlob(stored); err != nil {
		t.Fatalf("removing an absent blob: %v", err)
	}
	path, err := LocalPathFromStored(stored)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("blob still present: %v", err)
	}
	otherPath, err := LocalPathFromStored(other)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(otherPath); err != nil {
		t.Fatalf("unrelated blob removed: %v", err)
	}
}

func TestReadSystemBlobRejectsTraversal(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	if _, err := ReadSystemBlob("../secret", 1, "00"); err == nil {
		t.Fatal("traversal path accepted")
	}
}
