package vastai

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/osteele/weft/internal/cloud"
)

const vastaiInstanceEndpoint = "https://console.vast.ai/api/v0/instances/"

// showInstanceFromAPI preserves the provider's explicit null observation. An
// omitted instance, rejected request, malformed response or wrong identity is
// unknown rather than evidence authorizing teardown or job release.
func showInstanceFromAPI(ctx context.Context, apiKey, endpoint string, instanceID int) (*Instance, error) {
	if instanceID <= 0 {
		return nil, fmt.Errorf("show instance: invalid instance ID %d", instanceID)
	}
	apiKey = strings.TrimSpace(apiKey)
	if apiKey == "" {
		return nil, fmt.Errorf("show instance: missing Vast.ai API key")
	}
	url := strings.TrimRight(endpoint, "/") + "/" + strconv.Itoa(instanceID) + "/?owner=me"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("show instance: build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+apiKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("show instance: request failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("show instance: HTTP %d", resp.StatusCode)
	}
	// Preinitialization distinguishes an omitted field (invalid zero-ID row)
	// from explicit JSON null, without copying the potentially large row.
	reply := struct {
		Instances *Instance `json:"instances"`
		Success   bool      `json:"success"`
		Error     string    `json:"error"`
		Message   string    `json:"msg"`
	}{Instances: &Instance{}, Success: true}
	body := &io.LimitedReader{R: resp.Body, N: 1 << 20}
	decoder := json.NewDecoder(body)
	if err := decoder.Decode(&reply); err != nil {
		return nil, fmt.Errorf("show instance: invalid provider response: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF || body.N == 0 {
		return nil, fmt.Errorf("show instance: oversized or trailing provider response")
	}
	if !reply.Success || reply.Error != "" {
		return nil, fmt.Errorf("show instance: provider rejected lookup: %s", truncate(strings.TrimSpace(reply.Error+" "+reply.Message), 200))
	}
	if reply.Instances == nil {
		return nil, fmt.Errorf("instance %d: %w", instanceID, cloud.ErrInstanceNotFound)
	}
	if reply.Instances.ID <= 0 {
		return nil, fmt.Errorf("show instance: provider returned instance without a valid id")
	}
	if reply.Instances.ID != instanceID {
		return nil, fmt.Errorf("show instance: requested %d, received %d", instanceID, reply.Instances.ID)
	}
	return reply.Instances, nil
}
