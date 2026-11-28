package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadProjectConfig_Found(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, ProjectConfigFile)
	content := `[sync]
extra_paths = ["~/sources/vidur/data/profiling/compute/", "~/data/calibration/"]
sibling_roots = ["../research-expkit"]
exclude_dirs = ["data"]
`
	if err := os.WriteFile(configPath, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadProjectConfig(dir)
	if err != nil {
		t.Fatal(err)
	}
	if cfg == nil {
		t.Fatal("expected non-nil config")
	}
	if len(cfg.Sync.ExtraPaths) != 2 {
		t.Fatalf("got %d extra_paths, want 2", len(cfg.Sync.ExtraPaths))
	}
	if cfg.Sync.ExtraPaths[0] != "~/sources/vidur/data/profiling/compute/" {
		t.Errorf("extra_paths[0] = %q, want ~/sources/vidur/data/profiling/compute/", cfg.Sync.ExtraPaths[0])
	}
	if len(cfg.Sync.ExcludeDirs) != 1 || cfg.Sync.ExcludeDirs[0] != "data" {
		t.Errorf("exclude_dirs = %v, want [data]", cfg.Sync.ExcludeDirs)
	}
	if len(cfg.Sync.SiblingRoots) != 1 || cfg.Sync.SiblingRoots[0] != "../research-expkit" {
		t.Errorf("sibling_roots = %v, want [../research-expkit]", cfg.Sync.SiblingRoots)
	}
}

func TestLoadProjectConfig_WalkUp(t *testing.T) {
	root := t.TempDir()
	configPath := filepath.Join(root, ProjectConfigFile)
	content := `[sync]
extra_paths = ["~/data/"]
`
	if err := os.WriteFile(configPath, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	// Create a subdirectory
	subdir := filepath.Join(root, "src", "pkg")
	if err := os.MkdirAll(subdir, 0755); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadProjectConfig(subdir)
	if err != nil {
		t.Fatal(err)
	}
	if cfg == nil {
		t.Fatal("expected non-nil config from parent directory")
	}
	if len(cfg.Sync.ExtraPaths) != 1 {
		t.Fatalf("got %d extra_paths, want 1", len(cfg.Sync.ExtraPaths))
	}
}

func TestLoadProjectConfig_NotFound(t *testing.T) {
	dir := t.TempDir()
	cfg, err := LoadProjectConfig(dir)
	if err != nil {
		t.Fatal(err)
	}
	if cfg != nil {
		t.Errorf("expected nil config when no project config exists, got %v", cfg)
	}
}

func TestLoadProjectConfig_EmptyDir(t *testing.T) {
	cfg, err := LoadProjectConfig("")
	if err != nil {
		t.Fatal(err)
	}
	if cfg != nil {
		t.Errorf("expected nil config for empty dir, got %v", cfg)
	}
}

func TestProjectInputs(t *testing.T) {
	t.Run("no config file returns nil", func(t *testing.T) {
		tmpDir := t.TempDir()
		inputs := ProjectInputs(tmpDir)
		if inputs != nil {
			t.Errorf("expected nil, got %v", inputs)
		}
	})

	t.Run("empty dir returns nil", func(t *testing.T) {
		inputs := ProjectInputs("")
		if inputs != nil {
			t.Errorf("expected nil, got %v", inputs)
		}
	})

	t.Run("config with inputs", func(t *testing.T) {
		tmpDir := t.TempDir()
		cfgContent := "inputs = [\"hf:gpt2\", \"hf:meta-llama/Llama-3.1-8B\"]\n"
		os.WriteFile(filepath.Join(tmpDir, ".weft.toml"), []byte(cfgContent), 0644)

		inputs := ProjectInputs(tmpDir)
		if len(inputs) != 2 {
			t.Fatalf("expected 2 inputs, got %d", len(inputs))
		}
		if inputs[0] != "hf:gpt2" {
			t.Errorf("inputs[0] = %q, want %q", inputs[0], "hf:gpt2")
		}
		if inputs[1] != "hf:meta-llama/Llama-3.1-8B" {
			t.Errorf("inputs[1] = %q, want %q", inputs[1], "hf:meta-llama/Llama-3.1-8B")
		}
	})

	t.Run("config without inputs returns nil", func(t *testing.T) {
		tmpDir := t.TempDir()
		cfgContent := "[sync]\nextra_paths = [\"~/data/\"]\n"
		os.WriteFile(filepath.Join(tmpDir, ".weft.toml"), []byte(cfgContent), 0644)

		inputs := ProjectInputs(tmpDir)
		if inputs != nil {
			t.Errorf("expected nil, got %v", inputs)
		}
	})
}

func TestProjectExcludeDirs(t *testing.T) {
	tmpDir := t.TempDir()
	cfgContent := "[sync]\nexclude_dirs = [\"data\", \"artifacts\"]\n"
	if err := os.WriteFile(filepath.Join(tmpDir, ".weft.toml"), []byte(cfgContent), 0644); err != nil {
		t.Fatal(err)
	}

	excludes := ProjectExcludeDirs(tmpDir)
	if len(excludes) != 2 {
		t.Fatalf("expected 2 exclude dirs, got %d", len(excludes))
	}
	if excludes[0] != "data" || excludes[1] != "artifacts" {
		t.Fatalf("unexpected exclude dirs: %v", excludes)
	}
}

func TestProjectCloudRequirements(t *testing.T) {
	tmpDir := t.TempDir()
	cfgContent := "[cloud]\nmin_driver = \"535\"\nmin_cuda = \"12.9\"\nimage_pull_secret = \"ghcr.io\"\n"
	if err := os.WriteFile(filepath.Join(tmpDir, ".weft.toml"), []byte(cfgContent), 0644); err != nil {
		t.Fatal(err)
	}

	minDriver, minCUDA := ProjectCloudRequirements(tmpDir)
	if minDriver != "535" || minCUDA != "12.9" {
		t.Fatalf("ProjectCloudRequirements() = (%q, %q), want (535, 12.9)", minDriver, minCUDA)
	}
	if got := ProjectImagePullSecret(tmpDir); got != "ghcr.io" {
		t.Fatalf("ProjectImagePullSecret() = %q, want ghcr.io", got)
	}
}

func TestProjectCloudImageOverrides(t *testing.T) {
	tmpDir := t.TempDir()
	cfgContent := "[cloud.image-overrides]\n\"train*.py\" = \"ghcr.io/example/train:cuda129\"\n\"scripts/infer.py\" = \"ghcr.io/example/infer:cuda124\"\n"
	if err := os.WriteFile(filepath.Join(tmpDir, ".weft.toml"), []byte(cfgContent), 0644); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadProjectConfig(tmpDir)
	if err != nil {
		t.Fatal(err)
	}
	if cfg == nil {
		t.Fatal("expected project config")
	}
	if got := cfg.Cloud.ImageOverrides["train*.py"]; got != "ghcr.io/example/train:cuda129" {
		t.Fatalf("train override = %q", got)
	}
	if got := cfg.Cloud.ImageOverrides["scripts/infer.py"]; got != "ghcr.io/example/infer:cuda124" {
		t.Fatalf("infer override = %q", got)
	}
}

func TestProjectOutputsConfig_EffectiveDirs(t *testing.T) {
	t.Run("empty config returns defaults", func(t *testing.T) {
		cfg := ProjectOutputsConfig{}
		dirs := cfg.EffectiveDirs()
		if len(dirs) != 2 || dirs[0] != "output/" || dirs[1] != "outputs/" {
			t.Errorf("unexpected default dirs: %v", dirs)
		}
	})

	t.Run("custom dirs override defaults", func(t *testing.T) {
		cfg := ProjectOutputsConfig{Dirs: []string{"results/"}}
		dirs := cfg.EffectiveDirs()
		if len(dirs) != 1 || dirs[0] != "results/" {
			t.Errorf("unexpected dirs: %v", dirs)
		}
	})
}

func TestProjectOutputDirs(t *testing.T) {
	t.Run("no config file returns defaults", func(t *testing.T) {
		tmpDir := t.TempDir()
		dirs := ProjectOutputDirs(tmpDir)
		if len(dirs) != 2 {
			t.Errorf("expected 2 default dirs, got %d", len(dirs))
		}
	})

	t.Run("config with outputs section", func(t *testing.T) {
		tmpDir := t.TempDir()
		cfgContent := "[outputs]\ndirs = [\"results/\"]\n"
		os.WriteFile(filepath.Join(tmpDir, ".weft.toml"), []byte(cfgContent), 0644)

		dirs := ProjectOutputDirs(tmpDir)
		if len(dirs) != 1 || dirs[0] != "results/" {
			t.Errorf("unexpected dirs: %v", dirs)
		}
	})

	t.Run("empty dir returns defaults", func(t *testing.T) {
		dirs := ProjectOutputDirs("")
		if len(dirs) != 2 {
			t.Errorf("expected 2 default dirs, got %d", len(dirs))
		}
	})
}

func TestProjectAutoPilotConfig(t *testing.T) {
	t.Run("defaults when absent", func(t *testing.T) {
		tmpDir := t.TempDir()
		if got := ProjectAutoPilotRebalanceEnabled(tmpDir); !got {
			t.Fatalf("ProjectAutoPilotRebalanceEnabled() = %v, want true", got)
		}
		if got := ProjectAutoPilotRebalanceCostCeiling(tmpDir); got != 1.10 {
			t.Fatalf("ProjectAutoPilotRebalanceCostCeiling() = %v, want 1.10", got)
		}
	})

	t.Run("reads values from config", func(t *testing.T) {
		tmpDir := t.TempDir()
		cfgContent := "[autopilot]\nrebalance_enabled = false\nrebalance_cost_ceiling = 1.25\n"
		if err := os.WriteFile(filepath.Join(tmpDir, ".weft.toml"), []byte(cfgContent), 0o644); err != nil {
			t.Fatalf("write .weft.toml: %v", err)
		}

		if got := ProjectAutoPilotRebalanceEnabled(tmpDir); got {
			t.Fatalf("ProjectAutoPilotRebalanceEnabled() = %v, want false", got)
		}
		if got := ProjectAutoPilotRebalanceCostCeiling(tmpDir); got != 1.25 {
			t.Fatalf("ProjectAutoPilotRebalanceCostCeiling() = %v, want 1.25", got)
		}
	})
}

func TestProjectShortNameFromConfig(t *testing.T) {
	t.Run("reads short_name from project table", func(t *testing.T) {
		dir := t.TempDir()
		content := "[project]\nshort_name = \"augur\"\n"
		if err := os.WriteFile(filepath.Join(dir, ProjectConfigFile), []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
		if got := ProjectShortName(dir); got != "augur" {
			t.Fatalf("ProjectShortName() = %q, want augur", got)
		}
	})

	t.Run("missing key yields no short name", func(t *testing.T) {
		dir := t.TempDir()
		content := "[sync]\nexclude_dirs = [\"data\"]\n"
		if err := os.WriteFile(filepath.Join(dir, ProjectConfigFile), []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
		if got := ProjectShortName(dir); got != "" {
			t.Fatalf("ProjectShortName() = %q, want empty", got)
		}
	})

	t.Run("no config file yields no short name", func(t *testing.T) {
		if got := ProjectShortName(t.TempDir()); got != "" {
			t.Fatalf("ProjectShortName() = %q, want empty", got)
		}
	})

	t.Run("malformed config yields no short name without error", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, ProjectConfigFile), []byte("[project\nshort_name = "), 0644); err != nil {
			t.Fatal(err)
		}
		if got := ProjectShortName(dir); got != "" {
			t.Fatalf("ProjectShortName() = %q, want empty", got)
		}
	})
}
