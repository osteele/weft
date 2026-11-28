package gpucatalog

import (
	"sort"
	"strings"
)

// VariantVerdict says what a GPU name shows about a requested form-factor
// variant (sxm2, pcie, nvl, ...).
type VariantVerdict int

const (
	// VariantUnknown: the name carries no variant evidence.
	VariantUnknown VariantVerdict = iota
	// VariantConfirmed: the name carries the requested variant.
	VariantConfirmed
	// VariantContradicted: the name carries a different variant.
	VariantContradicted
)

var variantSuffixesLongestFirst = func() []string {
	out := make([]string, 0, len(variantSuffixes))
	for s := range variantSuffixes {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		if len(out[i]) != len(out[j]) {
			return len(out[i]) > len(out[j])
		}
		return out[i] < out[j]
	})
	return out
}()

// SplitVariant splits a normalized class into its base part and trailing
// variant suffix ("v100sxm2" -> "v100", "sxm2").
func SplitVariant(norm string) (base, variant string, ok bool) {
	for _, s := range variantSuffixesLongestFirst {
		if strings.HasSuffix(norm, s) && len(norm) > len(s) {
			return norm[:len(norm)-len(s)], s, true
		}
	}
	return norm, "", false
}

// VariantEvidence judges a requested variant against a normalized full device
// name (nvidia-smi) and the catalogued part found in it. The catalogued part
// counts as evidence when the device name carries no package variant: for
// example, "NVIDIA H100 80GB HBM3" is the SXM part.
func VariantEvidence(variant, normFull, catalogued string) VariantVerdict {
	if named := detectedVariant(normFull); named != "" {
		if named == variant {
			return VariantConfirmed
		}
		return VariantContradicted
	}
	if implied := detectedVariant(catalogued); implied != "" {
		if implied == variant {
			return VariantConfirmed
		}
		return VariantContradicted
	}
	return VariantUnknown
}

// detectedVariant returns the most specific package variant in a normalized
// name. Longer variants mask their prefixes: "sxm2" is not "sxm".
func detectedVariant(text string) string {
	for _, variant := range variantSuffixesLongestFirst {
		if !strings.Contains(text, variant) {
			continue
		}
		prefixOnly := false
		for _, longer := range variantSuffixesLongestFirst {
			if len(longer) > len(variant) && strings.Contains(longer, variant) && strings.Contains(text, longer) {
				prefixOnly = true
				break
			}
		}
		if !prefixOnly {
			return variant
		}
	}
	return ""
}
