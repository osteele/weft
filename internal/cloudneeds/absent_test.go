package cloudneeds

import (
	"errors"
	"testing"

	"github.com/osteele/weft/internal/db"
)

// A consumer that requires an artifact the producer declared optional and did
// not make can never be satisfied: the classification must be terminal
// (Missing), not a wait (Pending) or an unobserved state (Unknown) that the
// needs observer would keep retrying.
func TestClassifyMissingArtifactAbsentOptionalIsTerminal(t *testing.T) {
	state := &db.AttemptPublicationState{
		AttemptID: 7, JobID: 5,
		DrainState: db.PublicationStateReady,
		Artifacts: []db.AttemptPublicationArtifact{
			{Name: "aux", Path: "logs/aux.log", State: db.PublicationStateAbsent},
		},
	}

	err := classifyMissingArtifact("logs/aux.log:5", "logs/aux.log", 5, state)

	if !errors.Is(err, ErrArtifactPublicationMissing) {
		t.Fatalf("err = %v, want ErrArtifactPublicationMissing", err)
	}
	if errors.Is(err, ErrArtifactPublicationUnknown) || errors.Is(err, ErrArtifactPublicationPending) {
		t.Fatalf("err = %v must not be retryable", err)
	}
}

func TestReadyArtifactPublicationRefusesAbsent(t *testing.T) {
	state := &db.AttemptPublicationState{
		AttemptID: 7, JobID: 5,
		DrainState: db.PublicationStateReady,
		Artifacts: []db.AttemptPublicationArtifact{
			{Name: "aux", Path: "logs/aux.log", State: db.PublicationStateAbsent},
		},
	}

	key, err := readyArtifactPublication("logs/aux.log:5", "logs/aux.log", 5, state)

	if key != "" || !errors.Is(err, ErrArtifactPublicationMissing) {
		t.Fatalf("key = %q err = %v, want terminal missing", key, err)
	}
}
