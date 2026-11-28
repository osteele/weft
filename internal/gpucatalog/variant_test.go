package gpucatalog

import "testing"

func TestSplitVariant(t *testing.T) {
	for norm, want := range map[string][2]string{
		"v100sxm2": {"v100", "sxm2"},
		"a100sxm4": {"a100", "sxm4"},
		"h100pcie": {"h100", "pcie"},
		"h100sxm":  {"h100", "sxm"},
	} {
		base, variant, ok := SplitVariant(norm)
		if !ok || base != want[0] || variant != want[1] {
			t.Errorf("SplitVariant(%q) = %q, %q, %v; want %q, %q", norm, base, variant, ok, want[0], want[1])
		}
	}
	for _, norm := range []string{"v100", "rtx5880", "pcie"} {
		if _, _, ok := SplitVariant(norm); ok {
			t.Errorf("SplitVariant(%q) found a variant", norm)
		}
	}
}

func TestVariantEvidence(t *testing.T) {
	cases := []struct {
		variant, full, catalogued string
		want                      VariantVerdict
	}{
		{"sxm2", "teslav100sxm232gb", "teslav100", VariantConfirmed},
		{"sxm2", "teslav100pcie32gb", "teslav100", VariantContradicted},
		{"sxm2", "teslav100sxm432gb", "teslav100", VariantContradicted},
		{"sxm2", "teslav10032gb", "teslav100", VariantUnknown},
		{"pcie", "nvidiah10080gbhbm3", "h100sxm", VariantContradicted},
		{"sxm", "nvidiah10080gbhbm3", "h100sxm", VariantConfirmed},
		{"sxm", "nvidiaa100sxm440gb", "a100sxm4", VariantContradicted},
		{"sxm", "teslav100sxm232gb", "teslav100", VariantContradicted},
		{"sxm2", "teslav100sxm232gb", "teslav100", VariantConfirmed},
	}
	for _, tc := range cases {
		if got := VariantEvidence(tc.variant, tc.full, tc.catalogued); got != tc.want {
			t.Errorf("VariantEvidence(%q, %q, %q) = %v, want %v", tc.variant, tc.full, tc.catalogued, got, tc.want)
		}
	}
}
