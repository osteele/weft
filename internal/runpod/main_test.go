package runpod

import (
	"os"
	"testing"
)

// unreachableEndpoint is a closed local port. Every test that talks to a
// RunPod API must point the endpoint at its own httptest server; one that
// forgets fails fast here instead of calling the live API with whatever key
// the environment holds.
const unreachableEndpoint = "http://127.0.0.1:1"

func TestMain(m *testing.M) {
	v2EndpointURL = unreachableEndpoint
	os.Exit(m.Run())
}
