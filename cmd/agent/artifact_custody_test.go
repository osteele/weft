package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/runner"
)

func TestArtifactCustodyServesDeletedSource(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	const jobID, runID = int64(42), int64(81)
	const rel = ".agent-execution/offload/result.json"
	attempt := newRetainedAttempt(t, jobID, runID, t.TempDir(), rel, "original attempt result")
	manager := &bgWorkManager{descriptorDir: publicationDescriptorDir("inventory")}
	if _, err := manager.retainPublicationSources(&attempt.pw, true); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(attempt.workDir); err != nil {
		t.Fatal(err)
	}
	// A successor can replace the job-level manifest; retained retrieval must
	// still use the requested run's snapshot and logical declaration.
	if err := artifacts.WriteManifestFile(runner.ExpandTilde(artifacts.RemoteManifestPath(jobID)), artifacts.Manifest{
		JobID: jobID, Artifacts: []artifacts.ArtifactSpec{{Path: "successor.txt"}},
	}); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := runArtifactCustody([]string{"42", "81"}, &out); err != nil {
		t.Fatal(err)
	}
	var result artifacts.CustodyManifest
	if err := json.Unmarshal(out.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if err := result.Validate(jobID, runID); err != nil {
		t.Fatal(err)
	}
	if !result.Retained || len(result.Manifest.Artifacts) != 1 || result.Manifest.Artifacts[0].Path != rel || result.Manifest.Artifacts[0].Name != "result" {
		t.Fatalf("wrong retained declaration: %+v", result)
	}
	data, err := os.ReadFile(result.Sources[rel])
	if err != nil || string(data) != "original attempt result" {
		t.Fatalf("retained bytes = %q, %v", data, err)
	}
	other, err := retainedArtifactManifest(jobID, runID+1)
	if err != nil || other.Retained {
		t.Fatalf("custody leaked across attempts: %+v, %v", other, err)
	}
}

func TestArtifactCustodyResolvesCustomAndAbsoluteDeclarations(t *testing.T) {
	for _, absolute := range []bool{false, true} {
		t.Run(map[bool]string{false: "custom root", true: "absolute"}[absolute], func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			attempt := newRetainedAttempt(t, 42, 81, t.TempDir(), "unused.json", "unused")
			custom := t.TempDir()
			file := filepath.Join(custom, "result.json")
			writeRetainedFile(t, file, "custom result", attempt.outputMtime)
			declaration := "result.json"
			if absolute {
				declaration = file
			}
			manifest := artifacts.Manifest{JobID: 42, ArtifactRoot: custom, Artifacts: []artifacts.ArtifactSpec{{Path: declaration}}}
			if err := artifacts.WriteManifestFile(runner.ExpandTilde(artifacts.RemoteManifestPath(42)), manifest); err != nil {
				t.Fatal(err)
			}
			manager := &bgWorkManager{descriptorDir: publicationDescriptorDir("inventory")}
			if _, err := manager.retainPublicationSources(&attempt.pw, true); err != nil {
				t.Fatal(err)
			}
			if err := os.RemoveAll(custom); err != nil {
				t.Fatal(err)
			}
			result, err := retainedArtifactManifest(42, 81)
			if err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(result.Sources[declaration])
			if err != nil || string(data) != "custom result" {
				t.Fatalf("resolved bytes = %q, %v", data, err)
			}
		})
	}
}

func TestArtifactCustodyRejectsUnknownOwnership(t *testing.T) {
	for _, damage := range []string{"incomplete", "wrong run", "missing named custody", "uncovered source", "ambiguous"} {
		t.Run(damage, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			attempt := newRetainedAttempt(t, 42, 81, t.TempDir(), "result.json", "result")
			manager := &bgWorkManager{descriptorDir: publicationDescriptorDir("inventory")}
			if _, err := manager.retainPublicationSources(&attempt.pw, true); err != nil {
				t.Fatal(err)
			}
			custody := attempt.pw.custodyDir
			switch damage {
			case "incomplete":
				if err := os.Remove(filepath.Join(custody, custodyRecordName)); err != nil {
					t.Fatal(err)
				}
			case "wrong run", "uncovered source":
				_, rec, err := probePublicationCustody(custody, 42, 81)
				if err != nil {
					t.Fatal(err)
				}
				if damage == "wrong run" {
					rec.RunID++
				} else {
					rec.Sources = nil
				}
				writeCustodyJSON(t, filepath.Join(custody, custodyRecordName), rec)
			case "missing named custody":
				writeCustodyJSON(t, filepath.Join(manager.descriptorDir, "42-81.json"), publicationDescriptor{
					Version: publicationDescriptorVersion, JobID: 42, RunID: 81, CustodyDir: custody,
				})
				if err := os.RemoveAll(custody); err != nil {
					t.Fatal(err)
				}
			case "ambiguous":
				other := newRetainedAttempt(t, 42, 81, t.TempDir(), "result.json", "other")
				second := &bgWorkManager{descriptorDir: publicationDescriptorDir("another-scope")}
				if _, err := second.retainPublicationSources(&other.pw, true); err != nil {
					t.Fatal(err)
				}
			}
			var out bytes.Buffer
			if err := runArtifactCustody([]string{"42", "81"}, &out); err == nil {
				t.Fatal("unknown ownership was accepted")
			}
			if out.Len() != 0 {
				t.Fatalf("error emitted a usable response: %s", out.String())
			}
		})
	}
}

func writeCustodyJSON(t *testing.T, path string, value any) {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}
