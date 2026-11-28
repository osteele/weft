package gpucatalog

import "strings"

// Brand evidence must start the normalized name, not occur inside another word.
// Catalogued models are resolved by callers before this fallback.
var nvidiaBrandTokens = [...]string{
	"nvidia", "geforce", "quadro", "tesla", "rtx", "gtx",
}

// FamilyForBrandedName reports the vendor family a normalized GPU class or
// full device name positively brands — "nvidia" — or "" when the name carries
// no vendor evidence. Uncatalogued positively branded parts ("Quadro RTX
// 8000") satisfy broad family constraints through this convention; a name with
// no brand evidence ("Future Accelerator Z9", "somethingweird") stays unknown
// and keeps failing closed.
//
// Branding is the only fact this reports. It never establishes generation,
// compute capability, CUDA support, driver, memory, or interconnect facts:
// those come from the catalog entry for the specific part, and an
// uncatalogued part has none, so generation and capability constraints remain
// fail-closed against it. Apple parts are fully catalogued, so family
// recognition for them comes from their catalog generations, not from tokens.
func FamilyForBrandedName(normalizedName string) string {
	if normalizedName == "" {
		return ""
	}
	for _, token := range nvidiaBrandTokens {
		if strings.HasPrefix(normalizedName, token) {
			return "nvidia"
		}
	}
	// Titan's named model spellings distinguish the brand from unrelated
	// words such as "titanium"; numeric model suffixes remain recognizable.
	switch normalizedName {
	case "titan", "titanx", "titanxp", "titanv", "titanrtx", "titanz", "titanblack":
		return "nvidia"
	}
	if suffix, ok := strings.CutPrefix(normalizedName, "titan"); ok &&
		(suffix == "" || suffix[0] >= '0' && suffix[0] <= '9') {
		return "nvidia"
	}
	return ""
}
