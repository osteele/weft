package config

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	toml "github.com/pelletier/go-toml"
	"gopkg.in/yaml.v3"
)

const (
	// ProjectConfigFile is the preferred filename for per-project weft configuration.
	ProjectConfigFile = ".weft.toml"
	// LegacyProjectConfigFile remains supported for backward compatibility.
	LegacyProjectConfigFile = ".weft.yaml"
)

// ProjectConfig holds per-project configuration loaded from .weft.toml.
type ProjectConfig struct {
	Sync      ProjectSyncConfig      `yaml:"sync" toml:"sync"`
	Outputs   ProjectOutputsConfig   `yaml:"outputs" toml:"outputs"`
	Cloud     ProjectCloudConfig     `yaml:"cloud" toml:"cloud"`
	AutoPilot ProjectAutoPilotConfig `yaml:"autopilot" toml:"autopilot"`
	Project   ProjectIdentityConfig  `yaml:"project" toml:"project"`
	Inputs    []string               `yaml:"inputs" toml:"inputs"`
	Submit    SubmitConfig           `yaml:"submit" toml:"submit"`
}

// ProjectIdentityConfig holds per-project identity settings used for display.
type ProjectIdentityConfig struct {
	// ShortName is a short display name for this project in job list views
	// (e.g. "augur" for llm-performance-models). Display only: machine
	// output and job submission keep the real project name.
	ShortName string `yaml:"short_name" toml:"short_name"`
}

// ProjectCloudConfig holds per-project cloud instance settings.
type ProjectCloudConfig struct {
	// Image overrides the default Docker image for cloud instances.
	Image string `yaml:"image" toml:"image"`
	// ImageOverrides maps script glob patterns to Docker image defaults.
	ImageOverrides map[string]string `yaml:"image_overrides" toml:"image-overrides"`
	// MinDriver is the minimum NVIDIA driver version required by the image.
	MinDriver string `yaml:"min_driver" toml:"min_driver"`
	// MinCUDA is the minimum provider CUDA compatibility required by the image.
	MinCUDA string `yaml:"min_cuda" toml:"min_cuda"`
	// ImagePullSecret selects a configured registry credential for private images.
	ImagePullSecret string `yaml:"image_pull_secret" toml:"image_pull_secret"`
}

// ProjectAutoPilotConfig holds per-project autopilot tuning.
type ProjectAutoPilotConfig struct {
	// RebalanceEnabled controls queue re-balance across existing instances.
	// nil defaults to true.
	RebalanceEnabled *bool `yaml:"rebalance_enabled" toml:"rebalance_enabled"`
	// RebalanceCostCeiling caps destination/source cost ratio for re-balance.
	// Zero or negative uses default 1.10.
	RebalanceCostCeiling float64 `yaml:"rebalance_cost_ceiling" toml:"rebalance_cost_ceiling"`
	// RebalanceStrategy selects the score profile for re-balance.
	// Valid values: cheap, balanced, fast. Empty defaults to fast.
	RebalanceStrategy string `yaml:"rebalance_strategy" toml:"rebalance_strategy"`
	// RebalanceScoreEpsilon is the relative improvement threshold for moves.
	// Zero or negative uses default 0.01.
	RebalanceScoreEpsilon float64 `yaml:"rebalance_score_epsilon" toml:"rebalance_score_epsilon"`
}

const (
	defaultRebalanceEnabled     = true
	defaultRebalanceCostCeiling = 1.10
	defaultRebalanceStrategy    = "fast"
	defaultRebalanceEpsilon     = 0.01
)

// ProjectOutputsConfig holds output collection settings for convention-based output discovery.
type ProjectOutputsConfig struct {
	// Dirs lists relative directory patterns to collect as outputs.
	// Default: ["output/", "outputs/"]
	Dirs []string `yaml:"dirs" toml:"dirs"`
}

// DefaultOutputDirs is the default list of output directories to scan.
var DefaultOutputDirs = []string{"output/", "outputs/"}

// EffectiveDirs returns the configured output dirs or defaults.
func (c *ProjectOutputsConfig) EffectiveDirs() []string {
	return EffectiveOutputDirs(c.Dirs)
}

// EffectiveOutputDirs returns dirs, or DefaultOutputDirs when empty — the
// single resolver for the empty-means-default convention (spec: § Artifact
// uploads in specs/job-lifecycle.allium).
func EffectiveOutputDirs(dirs []string) []string {
	if len(dirs) > 0 {
		return dirs
	}
	return DefaultOutputDirs
}

// ProjectSyncConfig holds sync-related per-project settings.
type ProjectSyncConfig struct {
	// ExtraPaths lists additional local paths to sync to remote hosts before
	// job execution. These are typically out-of-tree data directories.
	ExtraPaths []string `yaml:"extra_paths" toml:"extra_paths"`
	// SiblingRoots lists true sibling source roots to mount adjacent to the
	// project root on inventory hosts and rentals.
	SiblingRoots []string `yaml:"sibling_roots" toml:"sibling_roots"`
	// ExcludeDirs lists additional path-component patterns excluded from source
	// sync and campaign tarballs for this project only.
	ExcludeDirs []string `yaml:"exclude_dirs" toml:"exclude_dirs"`
}

// LoadProjectConfig searches for .weft.toml (falling back to .weft.yaml)
// starting from dir and walking up to the filesystem root. Returns nil (no
// error) if no config file is found.
func LoadProjectConfig(dir string) (*ProjectConfig, error) {
	cfg, _, err := LoadProjectConfigWithPath(dir)
	return cfg, err
}

// LoadProjectConfigWithPath searches for a project config and returns both the
// parsed config and the path it was loaded from.
func LoadProjectConfigWithPath(dir string) (*ProjectConfig, string, error) {
	if dir == "" {
		return nil, "", nil
	}

	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, "", fmt.Errorf("resolve directory %s: %w", dir, err)
	}

	for {
		for _, name := range []string{ProjectConfigFile, LegacyProjectConfigFile} {
			path := filepath.Join(dir, name)
			data, err := os.ReadFile(path)
			if err == nil {
				var cfg ProjectConfig
				switch filepath.Ext(path) {
				case ".toml":
					if err := toml.Unmarshal(data, &cfg); err != nil {
						return nil, "", err
					}
				default:
					if err := yaml.Unmarshal(data, &cfg); err != nil {
						return nil, "", err
					}
				}
				return &cfg, path, nil
			}
			if !os.IsNotExist(err) {
				return nil, "", err
			}
		}

		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}

	return nil, "", nil
}

// ProjectExtraPaths returns the extra sync paths from the project config at
// localDir, or nil if no config is found.
func ProjectExtraPaths(localDir string) []string {
	if cfg := loadProjectConfigOrWarn(localDir); cfg != nil {
		return cfg.Sync.ExtraPaths
	}
	return nil
}

// ProjectSiblingRoots returns the declared sibling roots from the project
// config at localDir, or nil if no config is found.
func ProjectSiblingRoots(localDir string) []string {
	if cfg := loadProjectConfigOrWarn(localDir); cfg != nil {
		return cfg.Sync.SiblingRoots
	}
	return nil
}

// ProjectExcludeDirs returns additional source exclude patterns from the
// project config at localDir, or nil if no config is found.
func ProjectExcludeDirs(localDir string) []string {
	if cfg := loadProjectConfigOrWarn(localDir); cfg != nil {
		return cfg.Sync.ExcludeDirs
	}
	return nil
}

// ProjectOutputDirs returns the effective output directories from the project
// config at localDir. Returns the defaults if no config is found.
func ProjectOutputDirs(localDir string) []string {
	return projectOutputsConfig(localDir).EffectiveDirs()
}

// ProjectInputs returns the input data assets from the project config at
// localDir, or nil if no config is found.
func ProjectInputs(localDir string) []string {
	if cfg := loadProjectConfigOrWarn(localDir); cfg != nil {
		return cfg.Inputs
	}
	return nil
}

// ProjectCloudImage returns the cloud image override from the project config at
// localDir, or empty string if no config or image is found.
func ProjectCloudImage(localDir string) string {
	if cfg := loadProjectConfigOrWarn(localDir); cfg != nil {
		return cfg.Cloud.Image
	}
	return ""
}

// ProjectCloudRequirements returns explicit cloud image requirements from the
// project config at localDir.
func ProjectCloudRequirements(localDir string) (minDriver, minCUDA string) {
	if cfg := loadProjectConfigOrWarn(localDir); cfg != nil {
		return cfg.Cloud.MinDriver, cfg.Cloud.MinCUDA
	}
	return "", ""
}

// ProjectImagePullSecret returns the registry credential key from the project
// config at localDir.
func ProjectImagePullSecret(localDir string) string {
	if cfg := loadProjectConfigOrWarn(localDir); cfg != nil {
		return cfg.Cloud.ImagePullSecret
	}
	return ""
}

// ProjectAutoPilotRebalanceEnabled returns whether queue re-balance is enabled
// for the project at localDir. Defaults to true when unset or no config exists.
func ProjectAutoPilotRebalanceEnabled(localDir string) bool {
	if cfg := loadProjectConfigOrWarn(localDir); cfg != nil && cfg.AutoPilot.RebalanceEnabled != nil {
		return *cfg.AutoPilot.RebalanceEnabled
	}
	return defaultRebalanceEnabled
}

// ProjectAutoPilotRebalanceCostCeiling returns the re-balance cost ceiling for
// the project at localDir. Defaults to 1.10 when unset or invalid.
func ProjectAutoPilotRebalanceCostCeiling(localDir string) float64 {
	if cfg := loadProjectConfigOrWarn(localDir); cfg != nil {
		if v := cfg.AutoPilot.RebalanceCostCeiling; v > 0 {
			return v
		}
	}
	return defaultRebalanceCostCeiling
}

// ProjectAutoPilotRebalanceStrategy returns the configured re-balance strategy
// for the project at localDir. Defaults to "fast" when unset or invalid.
func ProjectAutoPilotRebalanceStrategy(localDir string) string {
	if cfg := loadProjectConfigOrWarn(localDir); cfg != nil {
		switch strategy := strings.ToLower(strings.TrimSpace(cfg.AutoPilot.RebalanceStrategy)); strategy {
		case "cheap", "balanced", "fast":
			return strategy
		}
	}
	return defaultRebalanceStrategy
}

// ProjectAutoPilotRebalanceScoreEpsilon returns the relative improvement
// threshold for accepting a queue re-balance move. Defaults to 0.01.
func ProjectAutoPilotRebalanceScoreEpsilon(localDir string) float64 {
	if cfg := loadProjectConfigOrWarn(localDir); cfg != nil {
		if v := cfg.AutoPilot.RebalanceScoreEpsilon; v > 0 {
			return v
		}
	}
	return defaultRebalanceEpsilon
}

// ProjectShortName returns the display short name for the project at
// localDir from [project] short_name in .weft.toml, or "" when no config or
// no short name is set. Display only.
func ProjectShortName(localDir string) string {
	if cfg := loadProjectConfigOrWarn(localDir); cfg != nil {
		return strings.TrimSpace(cfg.Project.ShortName)
	}
	return ""
}

// loadProjectConfigOrWarn loads the project config, logging a warning on error.
// Returns nil when localDir is empty, no config file exists, or the config fails to parse.
func loadProjectConfigOrWarn(localDir string) *ProjectConfig {
	if localDir == "" {
		return nil
	}
	cfg, err := LoadProjectConfig(localDir)
	if err != nil {
		slog.Warn("error loading project config", "component", "config", "dir", localDir, "error", err)
		return nil
	}
	return cfg
}

// projectOutputsConfig loads the outputs section from the project config,
// returning a zero value if no config is found.
func projectOutputsConfig(localDir string) *ProjectOutputsConfig {
	if cfg := loadProjectConfigOrWarn(localDir); cfg != nil {
		return &cfg.Outputs
	}
	return &ProjectOutputsConfig{}
}
