package cloud

// ProviderRuntimeIDEnv names the provider-injected runtime identity. Unknown
// providers have no namespace; callers must not fall back to another provider.
func ProviderRuntimeIDEnv(provider Provider) string {
	switch provider {
	case ProviderVastai:
		return "CONTAINER_ID"
	case ProviderRunpod:
		return "RUNPOD_POD_ID"
	default:
		return ""
	}
}

// AdmissionProviderEnv carries the bootstrap's declared provider to native
// workers. It is identity metadata, not a credential or a Weft launch ID.
const AdmissionProviderEnv = "WEFT_ADMISSION_PROVIDER"
