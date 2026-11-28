package cmd

import (
	"fmt"
	"os"

	"github.com/osteele/weft/internal/placementintent"
)

var editHostPlacementIntentFile string

func readHostPlacementIntentFile(path string) (*placementintent.Intent, error) {
	if path == "" {
		return nil, fmt.Errorf("--host-placement-intent requires an original intent file")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("read host placement intent: %w", err)
	}
	defer file.Close()
	return placementintent.Decode(file)
}
