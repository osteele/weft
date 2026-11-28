package artifactspec

import "testing"

func TestParseProducesSpec(t *testing.T) {
	tests := []struct {
		name    string
		spec    string
		path    string
		version int64
	}{
		{"path only", "output/model.pt", "output/model.pt", 0},
		{"with version", "output/model.pt:100", "output/model.pt", 100},
		{"no version suffix", "results/checkpoint.bin", "results/checkpoint.bin", 0},
		{"public job suffix remains a literal produces path", "output/model.pt:wj100", "output/model.pt:wj100", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := ParseProducesSpec(tt.spec)
			if spec.Path != tt.path {
				t.Errorf("path = %q, want %q", spec.Path, tt.path)
			}
			if spec.Version != tt.version {
				t.Errorf("version = %d, want %d", spec.Version, tt.version)
			}
		})
	}
}

func TestParseNeedsSpec(t *testing.T) {
	tests := []struct {
		name    string
		spec    string
		path    string
		version int64
		wantErr bool
	}{
		{"valid", "output/model.pt:100", "output/model.pt", 100, false},
		{"directory target", "output/checkpoints/:100", "", 0, true},
		{"no version", "output/model.pt", "", 0, true},
		{"invalid version", "output/model.pt:abc", "", 0, true},
		{"zero version", "output/model.pt:0", "", 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec, err := ParseNeedsSpec(tt.spec)
			if (err != nil) != tt.wantErr {
				t.Fatalf("error = %v, wantErr %v", err, tt.wantErr)
			}
			if tt.wantErr {
				return
			}
			if spec.Path != tt.path {
				t.Errorf("path = %q, want %q", spec.Path, tt.path)
			}
			if spec.Version != tt.version {
				t.Errorf("version = %d, want %d", spec.Version, tt.version)
			}
			if spec.IsAsset() {
				t.Errorf("IsAsset() = true for non-asset spec %q", tt.spec)
			}
		})
	}
}

func TestParseNeedsSpec_Asset(t *testing.T) {
	t.Run("valid asset", func(t *testing.T) {
		spec, err := ParseNeedsSpec("asset:exp207-eval-llama8b")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !spec.IsAsset() {
			t.Fatalf("IsAsset() = false; want true")
		}
		if spec.AssetName != "exp207-eval-llama8b" {
			t.Errorf("AssetName = %q, want %q", spec.AssetName, "exp207-eval-llama8b")
		}
		if spec.Version != 0 {
			t.Errorf("Version = %d, want 0 for asset form", spec.Version)
		}
	})
	t.Run("empty asset name", func(t *testing.T) {
		if _, err := ParseNeedsSpec("asset:"); err == nil {
			t.Fatalf("expected error for asset: with empty name")
		}
	})
}

func TestNeedsVersionPublicJobIDNotationMatchesNumeric(t *testing.T) {
	for _, token := range []string{"wj100", "WJ100"} {
		t.Run(token, func(t *testing.T) {
			prefixed, err := ParseNeedsSpec("output/model.pt:" + token)
			if err != nil {
				t.Fatalf("ParseNeedsSpec prefixed: %v", err)
			}
			numeric, err := ParseNeedsSpec("output/model.pt:100")
			if err != nil {
				t.Fatalf("ParseNeedsSpec numeric: %v", err)
			}
			if prefixed != numeric || prefixed.Path != "output/model.pt" || prefixed.Version != 100 {
				t.Fatalf("prefixed = %#v, numeric = %#v", prefixed, numeric)
			}
			if err := ValidateNeedsSpecs([]string{"output/model.pt:" + token}); err != nil {
				t.Fatalf("ValidateNeedsSpecs prefixed: %v", err)
			}
		})
	}
}

func TestNeedsVersionRejectsMalformedBoundaries(t *testing.T) {
	for _, spec := range []string{
		"output/model.pt:wj",
		"output/model.pt:wj0",
		"output/model.pt:wj-1",
		"output/model.pt:wj9223372036854775808",
		"output/model.pt: wj100",
		"output/model.pt:wj100 ",
		"output/model.pt:100x",
		"output/checkpoints/:wj100",
	} {
		t.Run(spec, func(t *testing.T) {
			if _, err := ParseNeedsSpec(spec); err == nil {
				t.Fatalf("ParseNeedsSpec(%q) accepted malformed need", spec)
			}
		})
	}
}
