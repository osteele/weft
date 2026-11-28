package campaign

import (
	"math"
	"strconv"
	"strings"
	"sync"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/vastai"
)

// TargetSpecFromOffer normalizes a provider offer into placement's
// source-agnostic eligibility target.
func TargetSpecFromOffer(offer cloud.Offer) placement.TargetSpec {
	device := targetDeviceFromCloudGPU(offer.Provider, offer.GPUName, offer.GPUName, offer.GPUMemGB, offer.NumGPUs)
	spec := placement.TargetSpec{
		Name:                            offer.Key(),
		Provider:                        string(offer.Provider),
		Platform:                        rentalPlatform(offer.Provider),
		Devices:                         []placement.TargetDevice{device},
		GPUInventoryKnown:               true,
		CUDAVersion:                     strings.TrimSpace(formatCloudCUDAVersion(offer.CUDAVersion)),
		MachineKey:                      offerMachineClaimKey(offer),
		MaxComputeCapUnknownFailsClosed: true,
	}
	if version, major, ok := parseDriverMajor(offer.DriverVersion); ok {
		spec.NVIDIADriverVersion = version
		spec.NVIDIADriverMajor = major
	}
	return spec
}

// TargetSpecFromCloudInstance normalizes a running/reusable rental into an
// eligibility target.
func TargetSpecFromCloudInstance(inst db.Launch) placement.TargetSpec {
	provider := cloud.Provider(strings.TrimSpace(inst.Provider))
	device := targetDeviceFromCloudGPU(provider, inst.GPUClass, inst.ResolvedGPUName, float64(inst.GPUMemGB), inst.NumGPUs)
	spec := placement.TargetSpec{
		Name:                            inst.ProviderInstanceID,
		Provider:                        inst.Provider,
		Platform:                        rentalPlatform(provider),
		Devices:                         []placement.TargetDevice{device},
		GPUInventoryKnown:               true,
		CUDAVersion:                     strings.TrimSpace(formatCloudCUDAVersion(inst.CUDAVersion)),
		MachineKey:                      db.ProviderMachineKey(inst.Provider, inst.MachineID),
		MaxComputeCapUnknownFailsClosed: true,
	}
	// Reuse must use the host's observed driver when available: offer metadata
	// can be stale, and the agent's startup gate is not repeated for new jobs.
	if inst.GPUProbe != nil && inst.GPUProbe.Status == "ok" && inst.GPUProbe.DriverMajor() > 0 {
		spec.NVIDIADriverVersion = inst.GPUProbe.DriverVersion
		spec.NVIDIADriverMajor = inst.GPUProbe.DriverMajor()
	} else if version, major, ok := parseDriverMajor(inst.DriverVersion); ok {
		spec.NVIDIADriverVersion = version
		spec.NVIDIADriverMajor = major
	}
	return spec
}

// The platform follows the agent execution contract, not the GPU model.
func rentalPlatform(provider cloud.Provider) string {
	switch provider {
	case cloud.ProviderVastai, cloud.ProviderRunpod:
		return cloudOS + "/" + cloudArch
	default:
		return ""
	}
}

func groupMatchesPlatform(group InstanceGroup, delivered string) bool {
	if group.Platform != "" && group.Platform != delivered {
		return false
	}
	for _, job := range group.Jobs {
		if job != nil && job.RequestedPlatform() != "" && job.RequestedPlatform() != delivered {
			return false
		}
	}
	return true
}

func filterOffersByPlatform(group InstanceGroup, offers []cloud.Offer) ([]cloud.Offer, int) {
	if groupMatchesPlatform(group, "") {
		return offers, 0
	}
	allowed := make([]cloud.Offer, 0, len(offers))
	for _, offer := range offers {
		if groupMatchesPlatform(group, rentalPlatform(offer.Provider)) {
			allowed = append(allowed, offer)
		}
	}
	return allowed, len(offers) - len(allowed)
}

func targetDeviceFromCloudGPU(provider cloud.Provider, class, resolvedName string, memGB float64, count int) placement.TargetDevice {
	mem := 0
	if memGB > 0 {
		mem = int(math.Round(memGB))
	}
	device := placement.TargetDeviceFromGPU(class, resolvedName, mem, count, nil)
	if memGB > 0 {
		device.MemoryMiB = int(math.Floor(memGB * 1024))
	}
	// Vast.ai and RunPod marketplaces are NVIDIA-only: family requests send
	// no gpu_name filter at all because every offer is an NVIDIA part
	// (internal/vastai/gpu_mapping.go resolveGPUFilter). That established
	// provider contract — not the offer name — is what justifies forcing the
	// family here. A device whose name carries no vendor evidence under any
	// other provider stays at the shared recognition result (""): unknown
	// fails closed under family constraints instead of being silently read
	// as NVIDIA.
	if provider == cloud.ProviderVastai || provider == cloud.ProviderRunpod {
		device.Family = "nvidia"
	}
	for i, raw := range [2]string{class, resolvedName} {
		if i == 1 && raw == class {
			continue
		}
		for _, alias := range cloudGPUAliasesForName(raw) {
			device.AddClassAlias(alias)
		}
	}
	return device
}

const maxCloudGPUAliasCacheEntries = 1024

var cloudGPUAliasCache = struct {
	sync.RWMutex
	values map[string][]string
}{values: make(map[string][]string)}

// cloudGPUAliasesForName returns immutable catalogue-derived aliases. Exact
// labels preserve provider punctuation semantics; the bound prevents arbitrary
// provider labels from accumulating indefinitely in the daemon.
func cloudGPUAliasesForName(raw string) []string {
	cloudGPUAliasCache.RLock()
	aliases, ok := cloudGPUAliasCache.values[raw]
	cloudGPUAliasCache.RUnlock()
	if ok {
		return aliases
	}

	cloudGPUAliasCache.Lock()
	defer cloudGPUAliasCache.Unlock()
	if aliases, ok := cloudGPUAliasCache.values[raw]; ok {
		return aliases
	}
	aliases = resolveCloudGPUAliases(raw)
	if len(cloudGPUAliasCache.values) >= maxCloudGPUAliasCacheEntries {
		clear(cloudGPUAliasCache.values)
	}
	cloudGPUAliasCache.values[raw] = aliases
	return aliases
}

func resolveCloudGPUAliases(raw string) []string {
	var aliases []string
	add := func(alias string) {
		norm := inventory.NormalizeGPUClass(alias)
		if norm == "" {
			return
		}
		for _, existing := range aliases {
			if existing == norm {
				return
			}
		}
		aliases = append(aliases, norm)
	}
	add(raw)
	for _, known := range placement.KnownTargetGPUClasses() {
		if vastai.GPUClassMatchesOfferName(known, raw) {
			add(known)
		}
	}
	return aliases
}

func formatCloudCUDAVersion(v float64) string {
	if v <= 0 {
		return ""
	}
	return strings.TrimRight(strings.TrimRight(strconv.FormatFloat(v, 'f', 2, 64), "0"), ".")
}
