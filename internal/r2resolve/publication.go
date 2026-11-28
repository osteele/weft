package r2resolve

import (
	"fmt"
	"path"
	"strings"

	"github.com/osteele/weft/internal/db"
)

// PublicationArtifact finds the most specific declaration covering a need.
// A directory declaration also fences its members. Equal-specificity bindings
// must agree; a historical/duplicate join is not evidence of readiness.
func PublicationArtifact(state *db.AttemptPublicationState, artifactPath string) (*db.AttemptPublicationArtifact, error) {
	if state == nil {
		return nil, nil
	}
	clean := func(p string) string {
		return path.Clean(strings.TrimPrefix(strings.TrimSpace(strings.ReplaceAll(p, `\`, "/")), "/"))
	}
	wanted := clean(artifactPath)
	var matched *db.AttemptPublicationArtifact
	best := ""
	for _, a := range state.Artifacts {
		p := clean(a.Path)
		if p != "." && (p == wanted || strings.HasPrefix(wanted, p+"/")) && len(p) > len(best) {
			best = p
		}
	}
	for i := range state.Artifacts {
		a := &state.Artifacts[i]
		p := clean(a.Path)
		if p != best {
			continue
		}
		if matched != nil {
			if !SameReadyPayload(matched, a) {
				return nil, fmt.Errorf("ambiguous publication for %q", artifactPath)
			}
			continue
		}
		matched = a
	}
	if matched == nil {
		return nil, nil
	}
	result := *matched
	if best != wanted && result.PayloadKey != "" {
		// Keep the declared namespace; never substitute a different backing.
		result.PayloadKey = strings.TrimSuffix(result.PayloadKey, "/") + strings.TrimPrefix(wanted, best)
	}
	return &result, nil
}
