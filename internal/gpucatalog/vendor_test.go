package gpucatalog

import "testing"

// FamilyForBrandedName is the one vendor/family convention shared by
// placement's class matcher, full-name matcher, inventory target
// normalization, and the cloud target path. These cases pin its positive and
// negative boundaries; the consumer-visible behavior is covered by the
// placement, campaign, and runner suites.
func TestFamilyForBrandedName(t *testing.T) {
	tests := []struct {
		normalized string
		want       string
	}{
		// Uncatalogued positively branded NVIDIA names, including the
		// incident's device and provider spellings.
		{"quadrortx8000", "nvidia"},
		{"geforcertx4090", "nvidia"},
		{"nvidiacustompart", "nvidia"},
		{"teslamysterypart", "nvidia"},
		{"rtx9990super", "nvidia"},
		{"gtx9990", "nvidia"},
		{"titan9990", "nvidia"},
		{"titanv", "nvidia"},
		{"titanrtx", "nvidia"},
		// Catalogued names keep their brand.
		{"rtx3090", "nvidia"},
		{"teslav100", "nvidia"},
		// No vendor evidence stays unknown — including Apple, whose parts are
		// recognized through catalogued generations instead of tokens.
		{"", ""},
		{"somethingweird", ""},
		{"futureacceleratorz9", ""},
		{"m2max", ""},
		{"amdinstinctmi300x", ""},
		{"notnvidia", ""},
		{"smartxaccelerator", ""},
		{"titaniumaccelerator", ""},
	}
	for _, tt := range tests {
		if got := FamilyForBrandedName(tt.normalized); got != tt.want {
			t.Errorf("FamilyForBrandedName(%q) = %q, want %q", tt.normalized, got, tt.want)
		}
	}
}
