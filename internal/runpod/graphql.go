package runpod

import (
	"fmt"
	"os"
	"strings"

	toml "github.com/pelletier/go-toml"
)

// ReadAPIKey returns the account key from the environment or RunPod config.
func ReadAPIKey() (string, error) {
	if key := strings.TrimSpace(os.Getenv("RUNPOD_API_KEY")); key != "" {
		return key, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	tree, err := toml.LoadFile(home + "/.runpod/config.toml")
	if err != nil {
		return "", fmt.Errorf("read runpod api key: %w", err)
	}
	raw := tree.GetPath([]string{"default", "api_key"})
	key, _ := raw.(string)
	key = strings.TrimSpace(key)
	if key == "" {
		return "", fmt.Errorf("runpod api key not found; set RUNPOD_API_KEY or configure ~/.runpod/config.toml")
	}
	return key, nil
}

func readAPIKey() (string, error) { return ReadAPIKey() }
