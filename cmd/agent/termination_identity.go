package main

import (
	"encoding/json"
	"os"
	"strings"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/instanceintent"
)

const terminationIdentityEnv = "WEFT_TERMINATION_IDENTITY"

type terminationIdentity struct {
	Provider string `json:"provider,omitempty"`
	ID       string `json:"provider_instance_id,omitempty"`
}

// Captured before manifest/job environment can change it. runInstance checks
// the manifest declaration before starting any goroutines. Sidecar re-execs
// receive this exact snapshot, including an explicitly unbound snapshot.
var nativeTerminationIdentity = loadTerminationIdentity()

func runtimeTerminationIdentity() terminationIdentity {
	provider := cloud.Provider(os.Getenv(cloud.AdmissionProviderEnv))
	name := cloud.ProviderRuntimeIDEnv(provider)
	if name == "" {
		return terminationIdentity{}
	}
	id := os.Getenv(name)
	if id == "" || strings.TrimSpace(id) != id {
		return terminationIdentity{}
	}
	// Evidence from both provider namespaces is ambiguous, even when the
	// strings happen to match. Never choose a provider from presence alone.
	for _, other := range []string{"CONTAINER_ID", "RUNPOD_POD_ID"} {
		if other != name && os.Getenv(other) != "" {
			return terminationIdentity{}
		}
	}
	return terminationIdentity{Provider: string(provider), ID: id}
}

func loadTerminationIdentity() terminationIdentity {
	identity := runtimeTerminationIdentity()
	if data, present := os.LookupEnv(terminationIdentityEnv); present {
		var inherited terminationIdentity
		if json.Unmarshal([]byte(data), &inherited) != nil || inherited != identity {
			return terminationIdentity{}
		}
	}
	return identity
}

func admitTerminationIdentity(manifest cloud.CampaignManifest) {
	if manifest.Provider != nativeTerminationIdentity.Provider {
		nativeTerminationIdentity = terminationIdentity{}
	}
	// Manifest Env must not retarget the provider command or the identity
	// inherited by the sidecar. Conflicting declarations invalidate binding;
	// the provider-injected environment itself is left untouched.
	for name, value := range manifest.Env {
		if terminationIdentityEnvironment(name) && value != os.Getenv(name) {
			nativeTerminationIdentity = terminationIdentity{}
		}
	}
}

func terminationIdentityEnvironment(name string) bool {
	switch name {
	case cloud.AdmissionProviderEnv, terminationIdentityEnv, "CONTAINER_ID", "RUNPOD_POD_ID":
		return true
	default:
		return false
	}
}

func bindNativeTerminationIntent(marker *instanceintent.Marker) {
	marker.Provider = nativeTerminationIdentity.Provider
	marker.ProviderInstanceID = nativeTerminationIdentity.ID
}
