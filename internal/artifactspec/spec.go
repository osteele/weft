package artifactspec

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/osteele/weft/internal/ids"
)

// ArtifactSpec represents a parsed artifact dependency specification.
//
// Two forms are supported:
//   - Job-output edge: Path + immutable Version label. AssetName is empty.
//     The version defaults to a producer job ID but can be republished by a
//     different job's explicit --produces declaration.
//   - Named asset:     AssetName set. Path and Version are zero/empty;
//     the staging path comes from the named_assets row.
type ArtifactSpec struct {
	Path      string // relative path, e.g. "output/model.pt"
	Version   int64  // immutable version label; produces defaults 0 to own job ID
	AssetName string // non-empty for named-asset form (asset:NAME)
}

// IsAsset reports whether this spec references a named asset rather than a
// producer-job artifact.
func (s ArtifactSpec) IsAsset() bool { return s.AssetName != "" }

// ParseProducesSpec parses a --produces spec: "path" or "path:version".
func ParseProducesSpec(spec string) ArtifactSpec {
	path, version, ok := splitPathVersion(spec, false)
	if !ok {
		return ArtifactSpec{Path: spec}
	}
	return ArtifactSpec{Path: path, Version: version}
}

// ParseNeedsSpec parses a --needs spec. Accepts two forms:
//   - "path:version" — job artifact keyed by an immutable version label.
//   - "asset:NAME"   — named asset published via `weft data publish`.
func ParseNeedsSpec(spec string) (ArtifactSpec, error) {
	if name, ok := parseAssetSpec(spec); ok {
		if name == "" {
			return ArtifactSpec{}, fmt.Errorf("needs spec %q: asset name is empty", spec)
		}
		return ArtifactSpec{AssetName: name}, nil
	}
	path, version, ok := splitPathVersion(spec, true)
	if !ok {
		return ArtifactSpec{}, fmt.Errorf("needs spec %q must include :version suffix or use asset:NAME form", spec)
	}
	if version <= 0 {
		return ArtifactSpec{}, fmt.Errorf("needs spec %q has invalid version %d: must be positive", spec, version)
	}
	if strings.HasSuffix(strings.ReplaceAll(strings.TrimSpace(path), `\`, "/"), "/") {
		return ArtifactSpec{}, fmt.Errorf("needs spec %q names a directory; --needs requires a single file", spec)
	}
	return ArtifactSpec{Path: path, Version: version}, nil
}

// ValidateNeedsSpecs rejects malformed --needs values before they are persisted.
func ValidateNeedsSpecs(specs []string) error {
	for _, spec := range specs {
		if _, err := ParseNeedsSpec(spec); err != nil {
			return err
		}
	}
	return nil
}

// parseAssetSpec returns (name, true) if spec matches "asset:NAME".
func parseAssetSpec(spec string) (string, bool) {
	const prefix = "asset:"
	if !strings.HasPrefix(spec, prefix) {
		return "", false
	}
	return spec[len(prefix):], true
}

// splitPathVersion splits on the last colon. Needs accept public job IDs;
// produces retain numeric-only version labels. Invalid suffixes return false.
func splitPathVersion(spec string, allowPublicJobID bool) (string, int64, bool) {
	idx := strings.LastIndex(spec, ":")
	if idx < 0 || idx == len(spec)-1 {
		return "", 0, false
	}
	token := spec[idx+1:]
	// Neither version syntax permits surrounding whitespace.
	if token != strings.TrimSpace(token) {
		return "", 0, false
	}
	var version int64
	var err error
	if allowPublicJobID {
		version, err = ids.ParseJobID(token)
	} else {
		version, err = strconv.ParseInt(token, 10, 64)
	}
	if err != nil {
		return "", 0, false
	}
	path := spec[:idx]
	return path, version, true
}
