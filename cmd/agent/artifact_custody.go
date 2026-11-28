package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"

	"github.com/osteele/weft/internal/artifacts"
)

// artifact-custody is read-only: it neither resumes publication nor touches
// the queue runner. Only an exact attempt's validated snapshot can be served.
func runArtifactCustody(args []string, out io.Writer) error {
	if len(args) != 2 {
		return fmt.Errorf("usage: weft-agent artifact-custody JOB_ID RUN_ID")
	}
	jobID, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil || jobID <= 0 {
		return fmt.Errorf("invalid job ID %q", args[0])
	}
	runID, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil || runID <= 0 {
		return fmt.Errorf("invalid run ID %q", args[1])
	}
	manifest, err := retainedArtifactManifest(jobID, runID)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(manifest)
}

func retainedArtifactManifest(jobID, runID int64) (artifacts.CustodyManifest, error) {
	result := artifacts.CustodyManifest{Version: 1, JobID: jobID, RunID: runID}
	root := publicationDescriptorRoot()
	if root == "" {
		return result, fmt.Errorf("cannot locate publication custody: home directory unavailable")
	}
	scopes, err := os.ReadDir(root)
	if err != nil {
		if confirmedAbsent(err) {
			return result, nil
		}
		return result, fmt.Errorf("list publication custody: %w", err)
	}
	for _, scope := range scopes {
		if !scope.IsDir() {
			continue
		}
		custody := filepath.Join(root, scope.Name(), "retained", fmt.Sprintf("%d-%d", jobID, runID))
		descriptorPath := filepath.Join(root, scope.Name(), fmt.Sprintf("%d-%d.json", jobID, runID))
		var descriptor publicationDescriptor
		if data, err := os.ReadFile(descriptorPath); err == nil {
			if err := json.Unmarshal(data, &descriptor); err != nil {
				return result, fmt.Errorf("read publication descriptor %s: %w", descriptorPath, err)
			}
			if descriptor.Version < 1 || descriptor.Version > publicationDescriptorVersion || descriptor.JobID != jobID || descriptor.RunID != runID {
				return result, fmt.Errorf("invalid publication descriptor version/attempt in %s", descriptorPath)
			}
			if descriptor.CustodyDir != "" && filepath.Clean(descriptor.CustodyDir) != custody {
				return result, fmt.Errorf("publication descriptor names unexpected custody %s", descriptor.CustodyDir)
			}
		} else if !confirmedAbsent(err) {
			return result, fmt.Errorf("read publication descriptor %s: %w", descriptorPath, err)
		}
		state, rec, err := probePublicationCustody(custody, jobID, runID)
		if err != nil {
			return result, err
		}
		if state == custodyAbsent {
			if descriptor.CustodyDir != "" {
				return result, fmt.Errorf("publication descriptor names missing custody %s", custody)
			}
			continue
		}
		if result.Retained {
			return result, fmt.Errorf("ambiguous retained custody for attempt %d/%d", jobID, runID)
		}
		if descriptor.CustodyDir != "" {
			pw := postJobWork{jobID: jobID, runID: runID, workDir: descriptor.WorkDir}
			if err := adoptPublicationCustody(custody, rec, &pw); err != nil {
				return result, err
			}
			if err := descriptorCustodyConsistent(descriptor, pw); err != nil {
				return result, err
			}
		}
		if !rec.Manifest {
			return result, fmt.Errorf("retained custody for attempt %d/%d has no artifact manifest", jobID, runID)
		}
		// Read directly: ReadManifestFile deliberately treats a missing file as
		// an empty manifest, which would hide concurrent custody cleanup here.
		data, err := os.ReadFile(filepath.Join(custody, custodyManifestName))
		if err != nil {
			return result, fmt.Errorf("read retained artifact manifest: %w", err)
		}
		manifest, err := artifacts.ParseManifest(string(data), jobID)
		if err != nil {
			return result, fmt.Errorf("parse retained artifact manifest: %w", err)
		}
		sources := &publicationSources{root: filepath.Join(custody, custodyRootName), payload: rec.Payload, sources: rec.Sources}
		result.Retained = true
		result.Manifest = manifest
		result.Sources = make(map[string]string, len(manifest.Artifacts))
		for _, spec := range manifest.Artifacts {
			source, err := sources.resolve(attemptArtifactSource(manifest, rec.WorkDir, spec.Path))
			if err != nil {
				return result, err
			}
			result.Sources[spec.Path] = source
		}
	}
	return result, result.Validate(jobID, runID)
}
