package runner

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/sysload"
)

const gpuUUIDQueryTimeout = 5 * time.Second

// runGPUUUIDQuery is the sole external-command seam for fresh UUID observations.
var runGPUUUIDQuery = func(ctx context.Context) (string, error) {
	out, err := exec.CommandContext(ctx, "nvidia-smi",
		"--query-gpu=index,uuid", "--format=csv,noheader,nounits").Output()
	if err != nil {
		return "", fmt.Errorf("query nvidia-smi GPU UUIDs: %w", err)
	}
	return string(out), nil
}

// ObserveGPUUUIDs freshly resolves requested numeric GPU indices or UUIDs to
// NVIDIA identities. It deliberately does not consult discovery inventory or cached GPU state.
func ObserveGPUUUIDs(ctx context.Context, devices []string) ([]string, error) {
	if ctx == nil {
		return nil, fmt.Errorf("GPU UUID observation requires a context")
	}
	if len(devices) == 0 {
		return nil, fmt.Errorf("GPU UUID observation requires at least one device")
	}
	for i, device := range devices {
		if device == "" || strings.TrimSpace(device) != device {
			return nil, fmt.Errorf("invalid requested GPU device %q", device)
		}
		if !allDecimalDigits(device) && !validGPUUUID(device) {
			return nil, fmt.Errorf("GPU device %q is not a numeric index or NVIDIA UUID", device)
		}
		for j := 0; j < i; j++ {
			if devices[j] == device {
				return nil, fmt.Errorf("duplicate requested GPU device %q", device)
			}
		}
	}

	queryCtx, cancel := context.WithTimeout(ctx, sysload.ScaleBudget(gpuUUIDQueryTimeout))
	defer cancel()
	out, err := runGPUUUIDQuery(queryCtx)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("GPU UUID observation canceled: %w", err)
	}

	indexToUUID := make(map[string]string)
	uuidToIndex := make(map[string]string)
	reader := csv.NewReader(strings.NewReader(out))
	reader.FieldsPerRecord = 2
	reader.TrimLeadingSpace = true
	for row := 1; ; row++ {
		record, readErr := reader.Read()
		if readErr != nil {
			if readErr == io.EOF {
				break
			}
			return nil, fmt.Errorf("malformed nvidia-smi UUID row %d: %w", row, readErr)
		}
		index, uuid := strings.TrimSpace(record[0]), strings.TrimSpace(record[1])
		if !allDecimalDigits(index) || !validGPUUUID(uuid) {
			return nil, fmt.Errorf("malformed nvidia-smi UUID row %d", row)
		}
		n, convErr := strconv.ParseUint(index, 10, 64)
		if convErr != nil {
			return nil, fmt.Errorf("invalid GPU index in nvidia-smi row %d", row)
		}
		canonicalIndex := strconv.FormatUint(n, 10)
		if _, exists := indexToUUID[canonicalIndex]; exists {
			return nil, fmt.Errorf("duplicate or ambiguous GPU index %s", index)
		}
		if _, exists := uuidToIndex[uuid]; exists {
			return nil, fmt.Errorf("duplicate or ambiguous GPU UUID %s", uuid)
		}
		indexToUUID[canonicalIndex] = uuid
		uuidToIndex[uuid] = canonicalIndex
	}
	if len(indexToUUID) == 0 {
		return nil, fmt.Errorf("nvidia-smi returned an empty GPU UUID inventory")
	}

	selected := make([]string, len(devices))
	seen := make(map[string]struct{}, len(devices))
	for i, device := range devices {
		var uuid string
		if allDecimalDigits(device) {
			n, convErr := strconv.ParseUint(device, 10, 64)
			if convErr == nil {
				uuid = indexToUUID[strconv.FormatUint(n, 10)]
			}
		} else if _, ok := uuidToIndex[device]; ok {
			uuid = device
		}
		if uuid == "" {
			return nil, fmt.Errorf("requested GPU device %q was not present in fresh nvidia-smi observation", device)
		}
		if _, exists := seen[uuid]; exists {
			return nil, fmt.Errorf("requested GPU devices contain aliases for the same device %q", device)
		}
		seen[uuid] = struct{}{}
		selected[i] = uuid
	}
	return selected, nil
}

func allDecimalDigits(value string) bool {
	if value == "" {
		return false
	}
	for i := 0; i < len(value); i++ {
		if value[i] < '0' || value[i] > '9' {
			return false
		}
	}
	return true
}

// UUID token checks are intentionally limited to NVIDIA prefixes and safe token
// characters; MIG identities can include slash-separated instance identifiers.
func validGPUUUID(value string) bool {
	if strings.TrimSpace(value) != value || len(value) <= 4 ||
		(!strings.HasPrefix(value, "GPU-") && !strings.HasPrefix(value, "MIG-")) {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '/' || c == '_') {
			return false
		}
	}
	return true
}
